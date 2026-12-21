//! Session and administrator reporting over the physical model-call ledger.

use serde::Serialize;

use crate::{Db, DbError};

/// Optional observations taken when one physical attempt ends. None is unknown.
#[derive(Debug, Clone, Copy, Default)]
pub struct CallMetrics {
    /// Present only for calls observed by the generation HTTP transport.
    pub transport: Option<zk_protocol::model::LlmTransport>,
    /// Catalog estimate for this request only, in yuan.
    pub estimated_cost_cny: Option<f64>,
    /// Distinguishes an explicit zero from an absent provider field.
    pub cache_read_reported: Option<bool>,
    /// Included in the creation count.
    pub cache_long_write_tokens: Option<i64>,
    /// Only multi-batch, successful streams have a usable sample.
    pub stream_duration_us: Option<i64>,
    /// True for conversation calls, false for auxiliary calls.
    pub conversation: Option<bool>,
    /// Configured capacity of the physical model at settlement.
    pub context_window: Option<u32>,
}

/// The sum of recorded input and output. An incomplete account reports a lower
/// bound on tokens and never supplies an apparently complete price or hit rate.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Totals {
    /// Cached tokens are already included in this number.
    pub input_tokens: i64,
    /// Reported generation.
    pub output_tokens: i64,
    /// Input plus output.
    pub total_tokens: i64,
    /// Null for partial or absent cache reporting.
    pub cache_read_tokens: Option<i64>,
    /// Only present if every call has settled with a known price.
    pub estimated_cost_cny: Option<f64>,
    /// USD reference used by budget accounting, independent of the CNY catalog.
    /// Missing historical charges never become zero or inherit current prices.
    pub ledger_cost_usd: Option<f64>,
    /// Every attempt has settled and reported usage.
    pub usage_complete: bool,
    /// Number of ongoing attempts awaiting settlement.
    pub pending_calls: i64,
}

/// Input as reported by the latest successful conversational request.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextUsage {
    /// Provider report, inclusive of cache.
    pub input_tokens: i64,
    /// Actual model capacity, captured at completion.
    pub max_tokens: i64,
}

/// Latest root task (including its retries and children) and all session tasks.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUsage {
    /// Identity to prevent rendering the previous run while a new one starts.
    pub run_id: Option<String>,
    /// False during the interval between local submission and durable run start.
    pub active: bool,
    /// Totals for the user turn.
    pub turn: Totals,
    /// Totals across the session.
    pub session: Totals,
    /// Weighted by duration, never includes auxiliary calls or tool waits.
    pub output_tps: Option<f64>,
    /// No estimator or default window when the actual request is unknown.
    pub context: Option<ContextUsage>,
}

/// Supported attribution dimensions. The SQL expression is never caller text.
#[derive(Clone, Copy)]
pub enum GroupBy {
    /// Actual physical model including fallback.
    Model,
    /// Owner run's agent type.
    AgentType,
}

/// Aggregation over a UTC run-start date interval. A run involving multiple
/// models counts once in each model bucket, with each call charged only once.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageGroup {
    /// Model ID or agent type.
    pub key: String,
    /// Distinct runs with model activity.
    pub runs: i64,
    /// Recorded input plus output.
    pub total_tokens: i64,
    /// Input inclusive of cache.
    pub input_tokens: i64,
    /// Output.
    pub output_tokens: i64,
    /// Known reads only.
    pub cache_read_tokens: i64,
    /// Known writes only.
    pub cache_create_tokens: i64,
    /// Lower bound when unpriced runs are present.
    pub total_cost_cny: f64,
    /// Runs with missing prices or pending calls.
    pub unpriced_runs: i64,
}

// The root owns the entire task tree even when a child has an internal session.
// Runs with no physical calls can still have aggregate usage (e.g. test or
// external adapters). Never add such a run's rollup on top of physical calls.
pub(crate) const SCOPE: &str = "
    WITH scoped AS (
        SELECT root.id AS root_id, r.id AS run_id, r.started_at,
               COALESCE(c.model,r.model) AS model, COALESCE(r.agent_type,'unknown') AS agent_type,
               CASE WHEN c.call_id IS NULL THEN r.input_tokens WHEN c.status!='started' THEN c.input_tokens END AS input_tokens,
               CASE WHEN c.call_id IS NULL THEN r.output_tokens WHEN c.status!='started' THEN c.output_tokens END AS output_tokens,
               CASE WHEN c.call_id IS NULL THEN r.cache_read_tokens WHEN c.status!='started' THEN c.cache_read_tokens END AS reads,
               CASE WHEN c.call_id IS NULL THEN r.cache_create_tokens WHEN c.status!='started' THEN c.cache_create_tokens END AS writes,
               CASE WHEN c.status='started' THEN 0 ELSE COALESCE(c.usage_complete,r.usage_complete) END AS complete,
               COALESCE(c.status='started',0) AS pending,
               CASE WHEN c.status!='started' THEN c.estimated_cost_cny END AS cost,
               c.cache_read_reported AS reported,
               CASE WHEN c.call_id IS NULL THEN NULLIF(r.cost_nanos_usd,0)
                    WHEN c.status!='started' THEN c.cost_nanos_usd END AS usd_nanos,
               CASE WHEN owner.id=root.id AND c.status='completed' AND c.conversation=1
                         AND c.output_tokens>0 AND c.stream_duration_us>0
                    THEN c.stream_duration_us END AS sample_us
        FROM tasks root JOIN tasks owner ON owner.root_task_id=root.id
        JOIN run_envelopes r ON r.task_id=owner.id
        LEFT JOIN llm_calls c ON c.run_id=r.id
        WHERE (root.session_id=?1 OR (?1 IS NULL AND EXISTS (
            SELECT 1 FROM sessions s WHERE s.id=root.session_id
            AND s.kind='root' AND s.content_retention='persistent'
        ))) AND root.parent_task_id IS NULL
          AND (c.call_id IS NOT NULL OR r.total_tokens>0 OR r.usage_complete=0)
    )";

/// Apply the same root ownership, retry and auxiliary-call rules used by REST.
/// Finalized costs are read in USD nanos. A subtotal must travel with coverage.
pub(crate) fn cost_summary_in_snapshot(
    conn: &rusqlite::Connection,
    session_id: &str,
) -> Result<crate::RestoreCostSummary, DbError> {
    let sql = format!(
        "{SCOPE}
        SELECT COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
               COALESCE(SUM(reads),0), COALESCE(SUM(writes),0),
               COALESCE(SUM(usd_nanos),0) / 1000000000.0,
               COALESCE(MIN(complete),1),
               COALESCE(MIN(complete=1 AND usd_nanos IS NOT NULL),1)
        FROM scoped"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let mut read = |scope: Option<&str>| {
        statement.query_row([scope], |row| {
            let usage = zk_protocol::Usage {
                input_tokens: row.get(0)?,
                output_tokens: row.get(1)?,
                cache_read_input_tokens: row.get(2)?,
                cache_creation_input_tokens: row.get(3)?,
                ..zk_protocol::Usage::default()
            };
            let priced: bool = row.get(6)?;
            Ok((
                usage,
                row.get(4)?,
                row.get::<_, bool>(5)?,
                if priced { "known" } else { "unknown" }.to_owned(),
            ))
        })
    };
    let (usage, session_cost, usage_complete, session_pricing_status) = read(Some(session_id))?;
    let (_, total_cost, _, total_pricing_status) = read(None)?;
    let turn_cost = conn.query_row(
        &format!(
            "{SCOPE}
        SELECT CASE WHEN MIN(complete=1 AND usd_nanos IS NOT NULL)=1
                    THEN SUM(usd_nanos)/1000000000.0 END
        FROM scoped WHERE root_id=(
            SELECT task_id FROM run_envelopes WHERE session_id=?1 AND parent_run_id IS NULL
            ORDER BY started_at DESC,rowid DESC LIMIT 1)"
        ),
        [session_id],
        |row| row.get(0),
    )?;
    Ok(crate::RestoreCostSummary {
        turn_cost,
        session_cost,
        total_cost,
        usage,
        usage_complete,
        session_pricing_status,
        total_pricing_status,
    })
}

fn root_exists(conn: &rusqlite::Connection, id: &str) -> Result<bool, DbError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND kind='root')",
        [id],
        |row| row.get(0),
    )?)
}

impl Db {
    /// Consistent read with no access to message bodies, routes or diagnostics.
    ///
    /// # Errors
    /// Returns the database read error if acquiring the snapshot fails.
    pub async fn session_usage(&self, session_id: &str) -> Result<Option<SessionUsage>, DbError> {
        use rusqlite::OptionalExtension as _;

        let id = session_id.to_owned();
        self.with_reader(move |conn| {
            let tx = conn.unchecked_transaction()?;
            if !root_exists(&tx, &id)? {
                return Ok(None);
            }
            let latest: Option<(String,String,bool)> = tx.query_row(
                "SELECT id,task_id,status NOT IN ('completed','cancelled','failed','interrupted') FROM run_envelopes
                 WHERE session_id=?1 AND parent_run_id IS NULL
                 ORDER BY started_at DESC,rowid DESC LIMIT 1",
                [&id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
            ).optional()?;
            let active = latest.as_ref().is_some_and(|(_,_,active)| *active);
            let (run_id, root_id) = latest.map(|(run,task,_)|(run,task)).unzip();
            let sql = format!("{SCOPE}
                SELECT COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
                       CASE WHEN MIN(complete=1 AND (input_tokens=0 OR COALESCE(reported,0)=1))=1
                            THEN SUM(reads) END,
                       CASE WHEN MIN(complete=1 AND cost IS NOT NULL)=1 THEN SUM(cost) END,
                       COALESCE(MIN(complete),1), COALESCE(SUM(pending),0),
                       1000000.0 * SUM(CASE WHEN sample_us IS NOT NULL THEN output_tokens END)
                           / SUM(sample_us),
                       CASE WHEN MIN(complete=1 AND usd_nanos IS NOT NULL)=1
                            THEN SUM(usd_nanos) / 1000000000.0 END
                FROM scoped WHERE ?2 IS NULL OR root_id=?2");
            let totals = |root: Option<&str>| tx.query_row(&sql, rusqlite::params![id,root], |row| {
                let input_tokens: i64 = row.get(0)?;
                let output_tokens = row.get(1)?;
                Ok((Totals {
                    input_tokens, output_tokens, total_tokens: input_tokens.saturating_add(output_tokens),
                    cache_read_tokens: row.get(2)?, estimated_cost_cny: row.get(3)?,
                    usage_complete: row.get(4)?, pending_calls: row.get(5)?,
                    ledger_cost_usd: row.get(7)?,
                }, row.get::<_,Option<f64>>(6)?))
            });
            let (session, _) = totals(None)?;
            let (turn, output_tps) = totals(root_id.as_deref())?;
            let context = tx.query_row(
                "SELECT input_tokens, context_window FROM llm_calls
                 WHERE run_id=?1 AND conversation=1 AND status='completed'
                 ORDER BY finished_at DESC,rowid DESC LIMIT 1",
                [&run_id], |row| {
                    let input = row.get::<_,Option<i64>>(0)?;
                    let window = row.get::<_,Option<i64>>(1)?;
                    Ok(input.zip(window).filter(|(input,window)| *input>0 && *window>0)
                        .map(|(input_tokens,max_tokens)| ContextUsage {input_tokens,max_tokens}))
                },
            ).optional()?.flatten();
            tx.commit()?;
            Ok(Some(SessionUsage {run_id, active, turn, session, output_tps, context}))
        }).await
    }

    /// Group observed charges for one root session, inclusive UTC dates.
    ///
    /// # Errors
    /// Returns the database read error on failure.
    pub async fn usage_groups(
        &self,
        session_id: &str,
        from: String,
        to: String,
        group_by: GroupBy,
    ) -> Result<Option<Vec<UsageGroup>>, DbError> {
        self.group_report(Some(session_id.to_owned()), from, to, group_by)
            .await
    }

    /// Group only persistent root sessions. Caller must verify admin access.
    ///
    /// # Errors
    /// Returns the database read error on failure.
    pub async fn admin_usage_groups(
        &self,
        from: String,
        to: String,
        group_by: GroupBy,
    ) -> Result<Vec<UsageGroup>, DbError> {
        self.group_report(None, from, to, group_by)
            .await
            .map(Option::unwrap_or_default)
    }

    async fn group_report(
        &self,
        id: Option<String>,
        from: String,
        to: String,
        group_by: GroupBy,
    ) -> Result<Option<Vec<UsageGroup>>, DbError> {
        self.with_reader(move |conn| {
            let tx = conn.unchecked_transaction()?;
            if let Some(sid) = id.as_deref()
                && !root_exists(&tx, sid)?
            {
                return Ok(None);
            }
            let group = match group_by {
                GroupBy::Model => "model",
                GroupBy::AgentType => "agent_type",
            };
            let sql = format!(
                "{SCOPE}
                SELECT {group}, COUNT(DISTINCT run_id),
                    COALESCE(SUM(input_tokens),0) + COALESCE(SUM(output_tokens),0) AS tokens,
                    COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
                    COALESCE(SUM(reads),0), COALESCE(SUM(writes),0),
                    COALESCE(SUM(cost),0.0),
                    COUNT(DISTINCT CASE WHEN cost IS NULL OR complete=0 THEN run_id END)
                FROM scoped WHERE date(started_at) BETWEEN ?2 AND ?3
                GROUP BY {group} ORDER BY tokens DESC,{group} ASC"
            );
            let groups = tx
                .prepare(&sql)?
                .query_map(rusqlite::params![id, from, to], |row| {
                    Ok(UsageGroup {
                        key: row.get(0)?,
                        runs: row.get(1)?,
                        total_tokens: row.get(2)?,
                        input_tokens: row.get(3)?,
                        output_tokens: row.get(4)?,
                        cache_read_tokens: row.get(5)?,
                        cache_create_tokens: row.get(6)?,
                        total_cost_cny: row.get(7)?,
                        unpriced_runs: row.get(8)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            tx.commit()?;
            Ok(Some(groups))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CasOutcome, LlmUsageCompletion, NewLlmCall};

    async fn record(
        db: &Db,
        run: &str,
        id: &str,
        model: &str,
        input: i64,
        output: i64,
        metrics: CallMetrics,
    ) {
        db.start_llm_call(&NewLlmCall {
            call_id: id.into(),
            run_id: run.into(),
            task_id: run.into(),
            model: model.into(),
            provider: "fixture".into(),
            route: None,
            provider_request_id: None,
        })
        .await
        .unwrap();
        let report = LlmUsageCompletion {
            input_tokens: Some(input),
            output_tokens: Some(output),
            cache_read_tokens: Some(4),
            cache_create_tokens: Some(2),
            cost_nanos_usd: Some(1_000_000),
            usage_complete: true,
            ..LlmUsageCompletion::default()
        };
        assert_eq!(
            db.finish_llm_call_with_metrics(id, "completed", &report, metrics)
                .await
                .unwrap(),
            CasOutcome::Applied
        );
        assert_eq!(
            db.finish_llm_call(id, "completed", &report).await.unwrap(),
            CasOutcome::InvalidTransition
        );
    }

    async fn assert_restore_and_scope_costs(
        db: &Db,
        sid: &str,
        usage: &SessionUsage,
        sample: CallMetrics,
    ) {
        let summary = db.cost_summary(sid).await.unwrap();
        assert_eq!(summary.turn_cost, usage.turn.ledger_cost_usd);
        assert_eq!(Some(summary.session_cost), usage.session.ledger_cost_usd);
        assert_eq!(summary.usage.input_tokens, usage.session.input_tokens);
        let (temporary, _lease) = db
            .create_ephemeral_session("fixture", "/tmp", "DONT_ASK")
            .await
            .unwrap();
        db.start_run("private", &temporary, None, Some("query"), "requested")
            .await
            .unwrap();
        record(db, "private", "temp", "model-a", 2, 7, sample).await;
        let reopened = db
            .get_session_runtime_restore(sid)
            .await
            .unwrap()
            .unwrap()
            .cost_summary;
        assert_eq!(summary, reopened);
        let temp = db.cost_summary(&temporary).await.unwrap();
        assert_eq!(Some(temp.session_cost), Some(0.001));
        assert_eq!(Some(temp.total_cost), usage.session.ledger_cost_usd);
    }

    #[tokio::test]
    async fn settlement_scopes_and_weights_streams_without_counting_retries_twice() {
        let db = Db::open_in_memory().unwrap();
        let sid = db.create_session("fixture", "/tmp").await.unwrap().id;
        let unrelated = db.create_session("fixture", "/tmp").await.unwrap().id;
        assert!(db.session_usage("absent").await.unwrap().is_none());
        db.start_run("first", &sid, None, Some("query"), "requested")
            .await
            .unwrap();
        record(
            &db,
            "first",
            "old",
            "old-model",
            100,
            10,
            CallMetrics::default(),
        )
        .await;
        db.start_run("latest", &sid, None, Some("query"), "requested")
            .await
            .unwrap();
        db.start_run(
            "child",
            &sid,
            Some("latest"),
            Some("subagent"),
            "child-model",
        )
        .await
        .unwrap();
        let mut sample = CallMetrics {
            transport: None,
            estimated_cost_cny: Some(0.25),
            cache_read_reported: Some(true),
            conversation: Some(true),
            context_window: Some(1_000),
            stream_duration_us: Some(1_000_000),
            cache_long_write_tokens: Some(1),
        };
        record(&db, "latest", "one", "model-a", 100, 10, sample).await;
        sample.stream_duration_us = Some(3_000_000);
        sample.context_window = Some(2_000);
        record(&db, "latest", "two", "model-b", 200, 70, sample).await;
        sample.conversation = Some(false);
        record(&db, "latest", "auxiliary", "model-a", 30, 5, sample).await;
        record(&db, "child", "three", "child-model", 50, 10, sample).await;
        let usage = db.session_usage(&sid).await.unwrap().unwrap();
        assert_eq!(usage.run_id.as_deref(), Some("latest"));
        assert_eq!(usage.turn.total_tokens, 475);
        assert_eq!(usage.session.total_tokens, 585);
        assert_eq!(usage.turn.cache_read_tokens, Some(16));
        assert_eq!(usage.session.cache_read_tokens, None);
        assert_eq!(usage.turn.estimated_cost_cny, Some(1.0));
        assert_eq!(usage.session.estimated_cost_cny, None);
        assert_eq!(usage.turn.ledger_cost_usd, Some(0.004));
        assert_eq!(usage.session.ledger_cost_usd, Some(0.005));
        assert_eq!(usage.output_tps, Some(20.0));
        assert_restore_and_scope_costs(&db, &sid, &usage, sample).await;
        let context = usage.context.unwrap();
        assert_eq!((context.input_tokens, context.max_tokens), (200, 2_000));
        let unrelated = db.session_usage(&unrelated).await.unwrap().unwrap();
        assert_eq!(unrelated.session.total_tokens, 0);
        assert_eq!(unrelated.session.estimated_cost_cny, None);
        assert_eq!(unrelated.session.ledger_cost_usd, None);

        let (from, to) = ("2000-01-01".to_owned(), "2999-01-01".to_owned());
        let models = db
            .usage_groups(&sid, from.clone(), to.clone(), GroupBy::Model)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(models.len(), 4);
        assert_eq!(models[0].key, "model-b");
        assert_eq!(models[1].runs, 1);
        assert_eq!(models[1].total_tokens, 145);
        assert_eq!(models[2].unpriced_runs, 1);
        let groups = db
            .usage_groups(&sid, from, to, GroupBy::AgentType)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].key, "query");
        assert_eq!(groups[0].runs, 2);
        assert_eq!(groups[0].unpriced_runs, 1);
        assert_eq!(groups[1].total_tokens, 60);
    }

    #[tokio::test]
    async fn pending_and_missing_usage_never_mean_free() {
        let db = Db::open_in_memory().unwrap();
        let sid = db.create_session("fixture", "/tmp").await.unwrap().id;
        db.start_run("new", &sid, None, None, "custom")
            .await
            .unwrap();
        db.start_llm_call(&NewLlmCall {
            call_id: "pending".into(),
            run_id: "new".into(),
            task_id: "new".into(),
            provider: "fixture".into(),
            model: "custom".into(),
            route: None,
            provider_request_id: None,
        })
        .await
        .unwrap();
        let pending = db.session_usage(&sid).await.unwrap().unwrap();
        assert_eq!(pending.turn.pending_calls, 1);
        assert!(!pending.turn.usage_complete);
        assert!(!pending.session.usage_complete);
        assert!(pending.turn.estimated_cost_cny.is_none());
        assert!(pending.turn.ledger_cost_usd.is_none());
        let summary = db.cost_summary(&sid).await.unwrap();
        assert!(!summary.usage_complete);
        assert_eq!(summary.session_pricing_status, "unknown");
        assert_eq!(summary.total_pricing_status, "unknown");
        assert_eq!(summary.turn_cost, None);
        record(
            &db,
            "new",
            "settled",
            "fixture",
            100,
            5,
            CallMetrics {
                estimated_cost_cny: Some(0.004),
                cache_read_reported: Some(true),
                ..CallMetrics::default()
            },
        )
        .await;
        let partial = db.session_usage(&sid).await.unwrap().unwrap();
        assert_eq!(partial.turn.total_tokens, 105);
        assert_eq!(partial.turn.pending_calls, 1);
        assert!(!partial.turn.usage_complete);
        assert!(partial.turn.estimated_cost_cny.is_none());
        assert!(partial.turn.ledger_cost_usd.is_none());
        let partial = db.cost_summary(&sid).await.unwrap();
        assert_eq!(Some(partial.session_cost), Some(0.001));
        assert_eq!(partial.session_pricing_status, "unknown");
        assert_eq!(partial.turn_cost, None);
        db.finish_llm_call("pending", "cancelled", &LlmUsageCompletion::default())
            .await
            .unwrap();
        let missing = db.session_usage(&sid).await.unwrap().unwrap();
        assert!(!missing.session.usage_complete);
        assert_eq!(missing.turn.pending_calls, 0);
        assert!(missing.turn.estimated_cost_cny.is_none());
        assert!(missing.turn.ledger_cost_usd.is_none());
        assert!(missing.turn.cache_read_tokens.is_none());
        assert!(missing.output_tps.is_none());
        assert!(missing.context.is_none());
    }
}

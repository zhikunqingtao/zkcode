//! Real process-boundary coverage for opt-in read-only report recovery.
//! All model traffic goes to a loopback SSE fixture. No user state is inherited.
#![cfg(unix)]

use std::{
    convert::Infallible,
    fs,
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::PathBuf,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{Json, Router, body::Body, extract::State, routing::post};
use futures::{StreamExt, stream};
use reqwest::Client;
use rusqlite::{Connection, ErrorCode};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::{Notify, Semaphore},
    time::{sleep, timeout},
};

const MODEL: &str = "dashscope/qwen4-max";
const CLIENT_ORIGIN: &str = "http://127.0.0.1:8082";
const OBSERVATION: &str = "only-in-the-read-receipt";
const REPORT: &str = "final report from the recorded read";
const WAIT: Duration = Duration::from_secs(15);

const CHILD_PROMPTS: [&str; 2] = ["Review entry A", "Review entry B"];
const FINDINGS: [&str; 2] = ["Finding from child A", "Finding from child B"];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Query {
    Read,
    Family,
}

struct Provider {
    query: Query,
    requests: Mutex<Vec<Value>>,
    release_children: Semaphore,
    in_flight: Notify,
    hold_report: bool,
}

fn agent_batch() -> Value {
    let calls: Vec<_> = CHILD_PROMPTS
        .iter()
        .enumerate()
        .map(|(index, prompt)| {
            let args = json!({
                "prompt": prompt, "description": format!("Review item {index}"),
                "waitMode": "background", "isolation": "readOnly"
            });
            json!({
                "index": index, "id": format!("agent_{index}"), "type": "function",
                "function": {"name": "Agent", "arguments": args.to_string()}
            })
        })
        .collect();
    json!({"tool_calls": calls})
}

async fn completion(
    State(provider): State<Arc<Provider>>,
    Json(request): Json<Value>,
) -> ([(&'static str, &'static str); 1], Body) {
    let headers = [("content-type", "text/event-stream")];
    let child = CHILD_PROMPTS.iter().position(|prompt| {
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "user" && m["content"] == *prompt)
    });
    let first = {
        let mut calls = provider.requests.lock().unwrap();
        calls.push(request);
        calls.len() == 1
    };
    if !first && child.is_none() && provider.hold_report {
        // Start an actual SSE response without producing a completion or usage.
        let open = stream::once(async { Ok::<_, Infallible>(": pending\n\n") }).chain(
            stream::once(async move {
                provider.in_flight.notify_one();
                std::future::pending().await
            }),
        );
        return (headers, Body::from_stream(open));
    }
    let delta = if let Some(index) = child {
        // Let the test choose the completion boundary, independent of scheduler speed.
        provider.release_children.acquire().await.unwrap().forget();
        json!({"content": FINDINGS[index]})
    } else if first && provider.query == Query::Family {
        agent_batch()
    } else if first {
        json!({"tool_calls": [{
            "index": 0, "id": "read_once", "type": "function",
            "function": {
                "name": "Read",
                "arguments": json!({"file_path": "evidence.txt"}).to_string()
            }
        }]})
    } else {
        json!({"content": REPORT})
    };
    let chunk = json!({"choices": [{"index": 0, "delta": delta, "finish_reason": null}]});
    let finish = if first { "tool_calls" } else { "stop" };
    let end = json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
        "usage": {"prompt_tokens": 120, "completion_tokens": 24, "total_tokens": 144}
    });
    (
        headers,
        Body::from(format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n")),
    )
}

struct Fixture {
    root: PathBuf,
    server: Command,
    origin: String,
    client: Client,
    provider: Arc<Provider>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Fixture {
    async fn new(query: Query, hold_report: bool) -> Self {
        let root = std::env::temp_dir().join(format!("zk-report-{}", uuid::Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let root = root.canonicalize().unwrap();
        for name in ["home", "tmp", "empty-bin", "workspace", "static"] {
            fs::create_dir(root.join(name)).unwrap();
        }
        let workspace = root.join("workspace");
        fs::write(workspace.join("evidence.txt"), OBSERVATION).unwrap();
        // Startup validates the seed catalog even with demo credentials disabled.
        Connection::open(root.join("seed.db"))
            .unwrap()
            .execute_batch(
                "PRAGMA application_id=1514885956; PRAGMA user_version=1;
                 CREATE TABLE public_demo_credentials(provider,api_key,purpose);
                 INSERT INTO public_demo_credentials VALUES
                    ('dashscope-token-plan','sk-sp-'||hex(zeroblob(20)),'public-first-run-demo');",
            )
            .unwrap();

        let provider = Arc::new(Provider {
            query,
            hold_report,
            release_children: Semaphore::new(0),
            requests: Mutex::default(),
            in_flight: Notify::new(),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let routes = Router::new()
            .fallback(post(completion))
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        let mut server = Command::new(env!("CARGO_BIN_EXE_zk-server"));
        server
            .env_clear()
            .current_dir(&workspace)
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .env("HOME", root.join("home"))
            .env("TMPDIR", root.join("tmp"))
            .env("PATH", root.join("empty-bin"))
            .env("ZK_DB_PATH", root.join("runtime.db"))
            .env("ZK_STATIC_DIR", root.join("static"))
            .env("ZK_DEMO_CREDENTIAL_DB", root.join("seed.db"))
            .env("ZK_LOG_FILE", "off")
            .env("ZK_PORT", "0")
            .env("ZK_CORS_ALLOWED_ORIGINS", CLIENT_ORIGIN)
            .env("ZK_PYTHON_UDS", root.join("disabled.sock"))
            .env("MCP_REGISTRY_PATH", root.join("mcp.json"))
            .env("ZK_WORKSPACE_DEFAULT_ROOT", &workspace)
            .env("ZK_WORKSPACE_ALLOWED_ROOTS", &workspace)
            .env("ZK_AGENT_ENABLED", (query == Query::Family).to_string())
            .env("ZK_LLM_BASE_URL", &endpoint)
            .env("LLM_PROVIDER_DASHSCOPE_BASE_URL", &endpoint)
            .envs([
                ("ZK_HOST", "127.0.0.1"),
                ("ZK_LOG", "zk_server=info"),
                ("NO_PROXY", "127.0.0.1"),
                ("ALL_PROXY", "http://127.0.0.1:1"),
                ("ZK_DEV_ALLOW_DEMO_CREDENTIAL", "0"),
                ("ZK_PYTHON_ENABLED", "false"),
                ("ZK_AGENT_WRITE_ENABLED", "false"),
                ("ZK_WORKTREE_ENABLED", "false"),
                ("ZK_SWARM_ENABLED", "false"),
                ("ZK_DEFAULT_MODEL", MODEL),
                ("LLM_PROVIDER_DASHSCOPE_MODELS", MODEL),
                ("LLM_PROVIDER_DASHSCOPE_API_KEY", "loopback-only"),
                ("ZK_AUTO_RESUME_SAFE_TASKS", "true"),
                ("ZK_ROOT_TASK_TOKEN_BUDGET", "1000000"),
                ("ZK_ROOT_TASK_COST_BUDGET_USD", "100"),
                ("ZK_ROOT_TASK_DEADLINE_SECONDS", "300"),
            ]);
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(WAIT)
            .build()
            .unwrap();
        Self {
            root,
            server,
            origin: String::new(),
            client,
            provider,
        }
    }

    async fn start(&mut self) -> Child {
        let mut child = self.server.spawn().unwrap();
        self.origin = Self::listening_address(&mut child).await;
        child
    }

    async fn listening_address(child: &mut Child) -> String {
        // Discover the kernel-assigned listener only after the process has
        // claimed recovery. Never drop a port reservation and race a rebind.
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let address = timeout(WAIT, async {
            while let Some(line) = lines.next_line().await.unwrap() {
                let Ok(event) = serde_json::from_str::<Value>(&line) else {
                    eprintln!("{line}");
                    continue;
                };
                if event["fields"]["message"] == "zk-server listening" {
                    let addr: std::net::SocketAddr =
                        event["fields"]["addr"].as_str().unwrap().parse().unwrap();
                    assert!(addr.ip().is_loopback() && addr.port() != 0);
                    return format!("http://{addr}");
                }
            }
            panic!("zk-server exited during startup");
        })
        .await
        .expect("server readiness");
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        address
    }

    async fn submit(&self) -> tokio::task::JoinHandle<()> {
        let (mode, tools, prompt) = match self.provider.query {
            Query::Read => (
                "DONT_ASK",
                json!(["Read"]),
                "Read evidence.txt once and provide a final report.",
            ),
            Query::Family => (
                "AUTO_APPROVE",
                json!(["Agent", "Read"]),
                "Delegate two reviews and report both findings.",
            ),
        };
        let session: Value = self
            .client
            .post(format!("{}/api/sessions", self.origin))
            .header("origin", CLIENT_ORIGIN)
            .json(&json!({"model": MODEL, "permissionMode": mode}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let payload = json!({
            "sessionId": session["sessionId"], "model": MODEL,
            "requestId": uuid::Uuid::new_v4().to_string(),
            "prompt": prompt, "maxTurns": 2, "tools": tools, "timeoutSeconds": 240, "maxBudgetUsd": 80
        });
        let request = self
            .client
            .post(format!("{}/api/query", self.origin))
            .header("origin", CLIENT_ORIGIN)
            .json(&payload);
        tokio::spawn(async move {
            assert!(
                request.send().await.is_err(),
                "query returned before the crash"
            );
        })
    }
}

fn count(db: &Connection, source: &str) -> i64 {
    db.query_row(&format!("SELECT count(*) FROM {source}"), [], |r| r.get(0))
        .unwrap()
}

#[track_caller]
fn expect_count(db: &Connection, n: i64, source: &str) {
    assert_eq!(count(db, source), n, "{source}");
}

// Stall either the second call of the original Run or the first call of its
// successor. SIGKILL rolls back only the admission, leaving earlier commits.
const STALL_SECOND_CALL: &str = "
    CREATE TRIGGER stall BEFORE INSERT ON llm_calls
    WHEN EXISTS(SELECT 1 FROM llm_calls WHERE run_id=NEW.run_id AND status='completed')
      OR EXISTS(SELECT 1 FROM run_envelopes WHERE id=NEW.run_id AND attempt=2)
    BEGIN
        SELECT count(*) FROM (
            WITH RECURSIVE delay(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM delay WHERE n<100000000)
            SELECT n FROM delay
        );
    END;";

const READY: &str = "run_envelopes r JOIN agent_checkpoints c
    ON c.id=r.checkpoint_id AND c.run_id=r.id WHERE r.attempt=1 AND r.status='running'
    AND c.turn_count=1 AND c.tool_call_count=1
    AND json_extract(c.messages_json,'$.reason')='reportReady'
    AND json_extract(c.messages_json,'$.restorable')=1
    AND json_extract(c.messages_json,'$.truncated')=0";

async fn wait_before_admission(db: &Connection, ready: &str) {
    db.busy_timeout(Duration::from_millis(100)).unwrap();
    timeout(WAIT, async {
        loop {
            if count(db, ready) == 1 {
                match db.execute_batch("BEGIN IMMEDIATE; ROLLBACK") {
                    Err(err) if err.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => break,
                    other => other.unwrap(),
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("second admission never entered the fixture trigger");
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Boundary {
    BeforeAdmission,
    InFlight,
}

async fn wait_for(label: &str, ready: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !ready() {
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out awaiting {label}"));
}

async fn assert_recovered(db: &Connection, children: i64) {
    wait_for("durable report", || {
        count(db, "task_results WHERE status='complete'") == 1 + children
    })
    .await;
    expect_count(db, 2 + children, "run_envelopes");
    expect_count(db, 1 + children, "task_results");
    expect_count(
        db,
        2 + children,
        "llm_calls WHERE status='completed' AND usage_complete=1
         AND input_tokens=120 AND output_tokens=24",
    );
    let users = "messages WHERE origin='conversation' AND role='user'";
    expect_count(db, 1 + children, users);
    let settled = "tasks WHERE parent_task_id IS NULL AND status='succeeded' AND usage_complete=1
        AND budget_consumed_tokens=(SELECT sum(input_tokens+output_tokens) FROM llm_calls)
        AND budget_reserved_tokens=0 AND budget_reserved_cost_nanos_usd=0
        AND budget_consumed_cost_nanos_usd=(SELECT sum(cost_nanos_usd) FROM llm_calls)";
    expect_count(db, 1, settled);
    let workbench = "SELECT count(*) FROM run_envelopes r
         JOIN run_workbench_bindings b ON b.root_run_id=r.id
         JOIN task_results t ON t.run_id=r.id AND t.final_message_id=b.result_message_id
         JOIN messages m ON m.id=t.final_message_id AND m.run_id=r.id
         JOIN messages u ON u.id=b.request_message_id AND u.role='user' AND u.origin='conversation'
         WHERE r.attempt=2 AND r.status='completed' AND m.role='assistant'
           AND m.session_id=u.session_id AND u.run_id<>r.id AND t.status='complete'
           AND instr(m.content_json,?1)>0";
    let bound: i64 = db.query_row(workbench, [REPORT], |row| row.get(0)).unwrap();
    assert_eq!(
        bound, 1,
        "recovered report must bind to the original user request"
    );
}

fn assert_refused(db: &Connection) {
    expect_count(
        db,
        1,
        "tasks WHERE status='needsAttention' AND usage_complete=0",
    );
    expect_count(
        db,
        1,
        "llm_calls WHERE status='failed' AND usage_complete=0
        AND input_tokens IS NULL AND output_tokens IS NULL",
    );
    expect_count(db, 0, "task_results");
    expect_count(
        db,
        0,
        "run_workbench_bindings WHERE result_message_id IS NOT NULL",
    );
    expect_count(db, 1, "run_envelopes");
    expect_count(
        db,
        1,
        "run_envelopes WHERE status='interrupted' AND usage_complete=0",
    );
}

async fn exercise(boundary: Boundary) {
    let mut app = Fixture::new(Query::Read, boundary == Boundary::InFlight).await;
    let mut child = app.start().await;
    let db = Connection::open(app.root.join("runtime.db")).unwrap();
    if boundary == Boundary::BeforeAdmission {
        db.execute_batch(STALL_SECOND_CALL).unwrap();
    }
    let query = app.submit().await;
    match boundary {
        Boundary::BeforeAdmission => wait_before_admission(&db, READY).await,
        Boundary::InFlight => timeout(WAIT, app.provider.in_flight.notified())
            .await
            .expect("second SSE not started"),
    }
    child.kill().await.unwrap();
    assert_eq!(child.wait().await.unwrap().signal(), Some(9));
    query.await.unwrap();
    expect_count(&db, 1, READY);
    expect_count(
        &db,
        1,
        "llm_calls WHERE status='completed'
        AND usage_complete=1 AND input_tokens=120 AND output_tokens=24",
    );
    if boundary == Boundary::BeforeAdmission {
        expect_count(&db, 1, "llm_calls");
        assert_eq!(app.provider.requests.lock().unwrap().len(), 1);
        db.execute_batch("DROP TRIGGER stall").unwrap();
    } else {
        expect_count(
            &db,
            1,
            "llm_calls WHERE status='started'
            AND usage_complete=0 AND input_tokens IS NULL AND output_tokens IS NULL",
        );
    }

    // Startup inspects and claims work before serving traffic. Boot twice to
    // check idempotence after both success and a refused recovery.
    for _ in 0..2 {
        let mut restarted = app.start().await;
        match boundary {
            Boundary::BeforeAdmission => assert_recovered(&db, 0).await,
            Boundary::InFlight => assert_refused(&db),
        }
        expect_count(&db, 2, "llm_calls");
        expect_count(&db, 1, "tool_invocations");
        let read = "tool_invocations WHERE tool_name='Read'
            AND status='succeeded' AND side_effect_class='read'";
        expect_count(&db, 1, read);
        restarted.kill().await.unwrap();
    }
    let calls = app.provider.requests.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["tools"].as_array().unwrap().len(), 1);
    assert_eq!(calls[0]["tools"][0]["function"]["name"], "Read");
    assert_eq!(calls[0]["model"], calls[1]["model"]);
    let receipts: Vec<_> = calls[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "tool")
        .collect();
    assert_eq!(receipts.len(), 1);
    assert!(receipts[0]["content"].to_string().contains(OBSERVATION));
    if boundary == Boundary::BeforeAdmission {
        assert!(calls[1]["tools"].as_array().is_none_or(Vec::is_empty));
    }
}

#[tokio::test]
async fn crash_before_admission_resumes_once_without_replaying_read() {
    exercise(Boundary::BeforeAdmission).await;
}

#[tokio::test]
async fn crash_during_second_sse_refuses_recovery_with_unknown_usage() {
    exercise(Boundary::InFlight).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FamilyBoundary {
    NoReceipts,
    OneReceipt,
    AllReceipts,
    ChildInFlight,
    ReportInFlight,
}

const FAMILY_READY: &str = "run_envelopes r JOIN agent_checkpoints c
    ON c.id=r.checkpoint_id AND c.run_id=r.id WHERE r.attempt=1 AND r.parent_run_id IS NULL
    AND c.tool_call_count=2 AND c.turn_count=1
    AND json_array_length(c.messages_json,'$.messages')=4
    AND json_extract(c.messages_json,'$.reason')='familyReady'
    AND json_extract(c.messages_json,'$.restorable')=1
    AND json_extract(c.messages_json,'$.truncated')=0";

async fn interrupt_family(app: &mut Fixture, boundary: FamilyBoundary) -> (Connection, i64) {
    let mut server = app.start().await;
    let db = Connection::open(app.root.join("runtime.db")).unwrap();
    let consumed = match boundary {
        FamilyBoundary::NoReceipts => 0,
        FamilyBoundary::AllReceipts => 2,
        _ => 1,
    };
    // Child results and parent consumption are separate transactions. Roll back
    // only attempted receipt writes, leaving the real terminal results intact.
    if consumed == 2 {
        db.execute_batch(STALL_SECOND_CALL).unwrap();
    } else {
        db.execute_batch(&format!(
            "CREATE TRIGGER stall BEFORE INSERT ON task_result_receipts
            WHEN (SELECT count(*) FROM task_result_receipts)>={consumed}
            BEGIN SELECT RAISE(ABORT,'hold receipt for crash test'); END;"
        ))
        .unwrap();
    }
    let query = app.submit().await;
    wait_for("family checkpoint and both child requests", || {
        count(&db, FAMILY_READY) == 1 && app.provider.requests.lock().unwrap().len() == 3
    })
    .await;
    let finished = if boundary == FamilyBoundary::ChildInFlight {
        1
    } else {
        2
    };
    app.provider.release_children.add_permits(finished);
    wait_for("durable child results", || {
        count(&db, "task_results WHERE status='complete'") == i64::try_from(finished).unwrap()
            && count(&db, "task_result_receipts") == consumed
    })
    .await;
    if consumed == 2 {
        wait_before_admission(&db, FAMILY_READY).await;
    }
    server.kill().await.unwrap();
    assert_eq!(server.wait().await.unwrap().signal(), Some(9));
    query.await.unwrap();
    db.execute_batch("DROP TRIGGER stall").unwrap();
    expect_count(&db, 1, FAMILY_READY);
    expect_count(&db, 3, "llm_calls");
    expect_count(
        &db,
        2,
        "task_dependencies WHERE lifecycle_policy='attached' AND required=1",
    );
    expect_count(&db, consumed, "messages WHERE origin='task_result'");
    expect_count(
        &db,
        consumed,
        "task_dependencies WHERE consumed_result_version=1",
    );
    (db, consumed)
}

fn assert_receipts(db: &Connection, consumed: i64) {
    // The new parent carries both settled child charges and its own first turn.
    let carried = "agent_checkpoints c JOIN run_envelopes r ON r.checkpoint_id=c.id
        WHERE r.attempt=2 AND json_extract(c.messages_json,'$.familyTakeover')=1
        AND json_extract(c.messages_json,'$.recoveryProof.budget.consumedTokens')=432
        AND json_extract(c.messages_json,'$.recoveryProof.budget.consumedCostNanosUsd')
          =(SELECT sum(cost_nanos_usd) FROM run_envelopes WHERE attempt=1)";
    expect_count(db, 1, carried);
    expect_count(db, 2, "task_result_receipts");
    expect_count(db, 2, "messages WHERE origin='task_result'");
    let paired = "task_dependencies d
        JOIN task_result_receipts r ON d.child_task_id=r.producer_task_id
          AND d.parent_task_id=r.consumer_task_id AND d.consumed_result_version=r.result_version
        JOIN task_results t ON t.task_id=r.producer_task_id AND t.result_version=r.result_version
        JOIN messages m ON m.id=r.message_id AND m.source_task_id=t.task_id
          AND m.task_id=d.parent_task_id AND m.origin='task_result'
        JOIN run_envelopes p ON p.id=m.run_id AND p.task_id=d.parent_task_id
        WHERE d.lifecycle_policy='attached' AND d.required=1 AND t.status='complete'";
    expect_count(db, consumed, &format!("{paired} AND p.attempt=1"));
    expect_count(db, 2 - consumed, &format!("{paired} AND p.attempt=2"));
}

fn assert_family_request(app: &Fixture, db: &Connection) {
    let calls = app.provider.requests.lock().unwrap();
    assert_eq!(calls.len(), 4);
    for child in &calls[1..3] {
        let tools = child["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["function"]["name"], "Read");
    }
    let report = &calls[3];
    assert_eq!(report["model"], calls[0]["model"]);
    assert!(report["tools"].as_array().is_none_or(Vec::is_empty));
    let messages = report["messages"].as_array().unwrap();
    let mut query = db
        .prepare(
            "SELECT json_extract(content_json,'$[0].text') FROM messages
        WHERE origin='task_result' ORDER BY seq_num",
        )
        .unwrap();
    let receipts: Vec<String> = query
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let delivered: Vec<_> = messages
        .iter()
        .filter(|m| m["role"] == "user")
        .filter_map(|m| m["content"].as_str())
        .filter(|text| FINDINGS.iter().any(|finding| text.contains(finding)))
        .collect();
    assert!(
        delivered == receipts,
        "report must include exactly the recorded results in transcript order"
    );
    for (index, finding) in FINDINGS.iter().enumerate() {
        let id = format!("agent_{index}");
        assert_eq!(
            messages
                .iter()
                .filter(|m| m["role"] == "tool" && m["tool_call_id"] == id)
                .count(),
            1
        );
        assert_eq!(
            delivered
                .iter()
                .filter(|text| text.contains(finding))
                .count(),
            1
        );
    }
}

async fn exercise_family(boundary: FamilyBoundary) {
    let again = boundary == FamilyBoundary::ReportInFlight;
    let mut app = Fixture::new(Query::Family, again).await;
    let (db, consumed) = interrupt_family(&mut app, boundary).await;
    if again {
        let mut resumed = app.start().await;
        timeout(WAIT, app.provider.in_flight.notified())
            .await
            .expect("recovered report stream");
        resumed.kill().await.unwrap();
        assert_eq!(resumed.wait().await.unwrap().signal(), Some(9));
        expect_count(
            &db,
            1,
            "llm_calls WHERE status='started' AND usage_complete=0",
        );
        assert_receipts(&db, consumed);
    }
    for _ in 0..2 {
        let mut restarted = app.start().await;
        if again || boundary == FamilyBoundary::ChildInFlight {
            expect_count(
                &db,
                1,
                "tasks WHERE parent_task_id IS NULL AND status='needsAttention'",
            );
            expect_count(
                &db,
                0,
                "task_results r JOIN tasks t ON t.id=r.task_id WHERE t.parent_task_id IS NULL",
            );
            expect_count(
                &db,
                1 + i64::from(again),
                "run_envelopes WHERE parent_run_id IS NULL",
            );
            expect_count(
                &db,
                1,
                "llm_calls WHERE status='failed' AND usage_complete=0
                AND input_tokens IS NULL AND output_tokens IS NULL",
            );
        } else {
            assert_recovered(&db, 2).await;
        }
        expect_count(&db, 3, "tasks");
        expect_count(&db, 2, "tool_invocations WHERE invocation_kind='tool'");
        expect_count(
            &db,
            2,
            "tool_invocations WHERE tool_name='Agent' AND status='succeeded' AND side_effect_class='read'",
        );
        if boundary == FamilyBoundary::ChildInFlight {
            expect_count(&db, 3, "llm_calls");
            assert_eq!(app.provider.requests.lock().unwrap().len(), 3);
        } else {
            expect_count(&db, 4, "llm_calls");
            assert_receipts(&db, consumed);
            assert_family_request(&app, &db);
        }
        restarted.kill().await.unwrap();
    }
}

#[tokio::test]
async fn report_consumes_both_durable_child_results_when_neither_was_delivered() {
    exercise_family(FamilyBoundary::NoReceipts).await;
}

#[tokio::test]
async fn report_consumes_only_the_missing_child_result() {
    exercise_family(FamilyBoundary::OneReceipt).await;
}

#[tokio::test]
async fn report_preserves_both_consumed_child_results() {
    exercise_family(FamilyBoundary::AllReceipts).await;
}

#[tokio::test]
async fn incomplete_child_prevents_parent_recovery() {
    exercise_family(FamilyBoundary::ChildInFlight).await;
}

#[tokio::test]
async fn second_crash_during_family_report_never_replays_requests_or_receipts() {
    exercise_family(FamilyBoundary::ReportInFlight).await;
}

#[tokio::test]
async fn competing_successors_claim_a_single_parent_and_consume_once() {
    let mut app = Fixture::new(Query::Family, false).await;
    let (db, consumed) = interrupt_family(&mut app, FamilyBoundary::OneReceipt).await;
    // No client calls these successors. Let the OS bind independently so
    // only the data-directory lease can exclude a competing owner.
    let mut first = app.server.spawn().unwrap();
    let mut second = app.server.spawn().unwrap();
    let (loser, mut owner) = timeout(WAIT, async {
        tokio::select! {
            _ = first.wait() => (first, second),
            _ = second.wait() => (second, first),
        }
    })
    .await
    .expect("only one successor may hold the data directory");
    let output = loser.wait_with_output().await.unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("data directory is already in use"));
    Fixture::listening_address(&mut owner).await;
    assert_recovered(&db, 2).await;
    expect_count(
        &db,
        1,
        "config WHERE key='runtime.startupEpoch' AND value='2'",
    );
    assert_receipts(&db, consumed);
    assert_family_request(&app, &db);
    owner.kill().await.unwrap();
}

#[tokio::test]
async fn crash_after_takeover_before_report_admission_keeps_receipts_without_replaying() {
    let mut app = Fixture::new(Query::Family, false).await;
    let (db, consumed) = interrupt_family(&mut app, FamilyBoundary::OneReceipt).await;
    db.execute_batch(STALL_SECOND_CALL).unwrap();
    let mut resumed = app.server.env("ZK_LOG", "off").spawn().unwrap();
    wait_before_admission(&db, "run_envelopes WHERE attempt=2 AND status='running'").await;
    resumed.kill().await.unwrap();
    assert_eq!(resumed.wait().await.unwrap().signal(), Some(9));
    db.execute_batch("DROP TRIGGER stall").unwrap();
    app.server.env("ZK_LOG", "zk_server=info");
    assert_receipts(&db, consumed);

    for _ in 0..2 {
        let mut restarted = app.start().await;
        expect_count(
            &db,
            1,
            "tasks t JOIN run_envelopes r ON r.id=t.current_run_id
             WHERE t.parent_task_id IS NULL AND t.status='needsAttention'
             AND r.attempt=2 AND r.status='interrupted' AND t.budget_consumed_tokens=432",
        );
        expect_count(&db, 4, "run_envelopes");
        expect_count(&db, 3, "llm_calls");
        expect_count(&db, 2, "task_results");
        assert_receipts(&db, consumed);
        assert_eq!(app.provider.requests.lock().unwrap().len(), 3);
        restarted.kill().await.unwrap();
    }
}

fn assert_unclaimed(app: &Fixture, db: &Connection) {
    expect_count(db, 3, "run_envelopes");
    expect_count(db, 3, "llm_calls");
    expect_count(db, 2, "task_results WHERE status='complete'");
    expect_count(db, 0, "task_result_receipts");
    expect_count(db, 0, "messages WHERE origin='task_result'");
    expect_count(
        db,
        0,
        "agent_checkpoints WHERE json_extract(messages_json,'$.reason')='contextRecovered'",
    );
    expect_count(
        db,
        2,
        "task_dependencies WHERE consumed_result_version IS NULL",
    );
    let previous = "tasks t JOIN run_envelopes r ON t.current_run_id=r.id
        WHERE t.parent_task_id IS NULL AND t.status='needsAttention'
        AND r.status='interrupted' AND r.attempt=1 AND t.budget_consumed_tokens=288";
    expect_count(db, 1, previous);
    assert_eq!(app.provider.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn disabling_agents_refuses_even_completed_children_without_consuming_them() {
    let mut app = Fixture::new(Query::Family, false).await;
    let (db, _) = interrupt_family(&mut app, FamilyBoundary::NoReceipts).await;
    app.server.env("ZK_AGENT_ENABLED", "false");
    let mut restarted = app.start().await;
    assert_unclaimed(&app, &db);
    restarted.kill().await.unwrap();
}

#[tokio::test]
async fn failure_on_second_receipt_rolls_back_both_receipts_and_the_parent_attempt() {
    let mut app = Fixture::new(Query::Family, false).await;
    let (db, _) = interrupt_family(&mut app, FamilyBoundary::NoReceipts).await;
    // The successful no-receipts case uses this same cut. Inject the fault
    // after the first receipt and dependency update, in the takeover transaction.
    db.execute_batch(
        "CREATE TRIGGER refuse_second BEFORE INSERT ON task_result_receipts
         WHEN (SELECT count(*) FROM task_result_receipts)=1
         BEGIN SELECT RAISE(ABORT,'fixture refused second receipt'); END;",
    )
    .unwrap();
    let mut restarted = app.start().await;
    assert_unclaimed(&app, &db);
    restarted.kill().await.unwrap();
}

#[tokio::test]
async fn final_claim_failure_rolls_back_the_complete_takeover() {
    let mut app = Fixture::new(Query::Family, false).await;
    let (db, _) = interrupt_family(&mut app, FamilyBoundary::NoReceipts).await;
    // Fail at the last transition, after both receipts, their dependency
    // versions, and the root budget transfer have been written.
    db.execute_batch(
        "CREATE TRIGGER block_claim BEFORE UPDATE OF status ON run_envelopes
         WHEN NEW.status='running' AND NEW.attempt=2
           AND (SELECT count(*) FROM task_result_receipts)=2
         BEGIN SELECT RAISE(ABORT,'reject final claim'); END;",
    )
    .unwrap();
    let mut restarted = app.start().await;
    assert_unclaimed(&app, &db);
    restarted.kill().await.unwrap();
    db.execute_batch("DROP TRIGGER block_claim").unwrap();
    // The previous boot already inspected the interrupted run. Never claim
    // the same report in a later epoch just because the fault disappeared.
    let mut again = app.start().await;
    assert_unclaimed(&app, &db);
    again.kill().await.unwrap();
}

#[tokio::test]
async fn missing_agent_receipt_owner_blocks_family_recovery() {
    let mut app = Fixture::new(Query::Family, false).await;
    let (db, _) = interrupt_family(&mut app, FamilyBoundary::NoReceipts).await;
    // Keep the checkpoint and both child results intact. A single detached
    // launch receipt is enough to invalidate the entire parent batch.
    let changed = db
        .execute(
            "UPDATE messages SET task_id=NULL WHERE id=(
            SELECT id FROM messages WHERE origin='tool_result' AND task_id IS NOT NULL
            ORDER BY seq_num LIMIT 1
         )",
            [],
        )
        .unwrap();
    assert_eq!(changed, 1);
    let mut restarted = app.start().await;
    assert_unclaimed(&app, &db);
    restarted.kill().await.unwrap();
}

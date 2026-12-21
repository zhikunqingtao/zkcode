//! Consume an interrupted parent's completed child results without reassigning
//! the children, replaying tools or waking the original execution.
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::task_dependencies::{OWNED_ATTEMPTS, RECOVERY_SUCCESSORS};
use crate::task_runtime::{append_result_receipt, render_task_result_receipt, sha256_hex};
use crate::{DbError, StoredBlock, TaskResultReceiptRecord};

pub(crate) struct Receipt {
    pub(crate) task_id: String,
    pub(crate) text: String,
    version: i64,
    digest: String,
    consumed: bool,
}

/// Existing receipts retain transcript order. Only then append the unconsumed
/// results in child creation order. Count all owners independently so a failed
/// join cannot silently drop an unresolved sibling.
pub(crate) fn plan(
    conn: &Connection,
    parent_task: &str,
    creator: &str,
) -> Result<Option<Vec<Receipt>>, DbError> {
    let (children, edges, receipts, messages): (i64, i64, i64, i64) = conn.query_row(
        "SELECT
            (SELECT COUNT(*) FROM tasks WHERE parent_task_id=?1 OR creator_run_id=?2),
            (SELECT COUNT(*) FROM task_dependencies WHERE parent_task_id=?1),
            (SELECT COUNT(*) FROM task_result_receipts WHERE consumer_task_id=?1),
            (SELECT COUNT(*) FROM messages WHERE (task_id=?1 OR run_id=?2) AND origin='task_result')",
        params![parent_task, creator],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    if children == 0 || children != edges || receipts != messages {
        return Ok(None);
    }
    let sql = format!(
        "SELECT child.id, attempt.id, attempt.session_id, result.result_version, result.content_sha256,
                result.byte_len, CAST(COALESCE(result.inline_text,blob.payload) AS BLOB),
                answer.id, answer.content_json, message.content_json
         {OWNED_ATTEMPTS}
         JOIN task_dependencies edge ON edge.child_task_id=child.id AND edge.parent_task_id=parent.id
         JOIN task_results result ON result.task_id=child.id AND result.run_id=attempt.id
         JOIN messages answer ON answer.id=result.final_message_id AND answer.task_id=child.id
              AND answer.run_id=attempt.id AND answer.session_id=attempt.session_id AND answer.role='assistant'
              AND answer.origin='conversation' AND answer.source_task_id IS NULL
         LEFT JOIN task_result_blobs blob ON blob.sha256=result.blob_sha256
         LEFT JOIN task_result_receipts receipt ON receipt.consumer_task_id=parent.id AND receipt.producer_task_id=child.id
         LEFT JOIN messages message ON message.id=receipt.message_id AND message.session_id=creator.session_id
              AND message.task_id=parent.id AND message.run_id=creator.id AND message.role='user'
              AND message.origin='task_result' AND message.source_task_id=child.id
         WHERE parent.id=?1 AND parent.id=root.id AND parent.current_run_id=creator.id
           AND creator.id=?2 AND creator.status='interrupted' AND creator.exit_reason='serviceRestart'
           AND parent.status='needsAttention' AND source.kind='root' AND source.content_retention='persistent'
           AND transcript.kind='internal' AND transcript.content_retention='persistent'
           AND child.task_type='agent' AND child.lifecycle_policy='attached'
           AND edge.lifecycle_policy='attached' AND edge.required=1
           AND child.status='succeeded' AND attempt.status='completed' AND result.status='complete'
           AND result.content_sha256 IS NOT NULL AND result.ephemeral_content_ref IS NULL
           AND (result.blob_sha256 IS NULL OR result.blob_sha256=result.content_sha256)
           AND NOT EXISTS(SELECT 1 FROM task_results other WHERE other.task_id=child.id AND other.result_id<>result.result_id)
           AND edge.consumed_result_version IS receipt.result_version
           AND (receipt.receipt_id IS NULL OR (receipt.result_version=result.result_version
                AND receipt.result_sha256=result.content_sha256 AND message.id IS NOT NULL))
         ORDER BY message.seq_num IS NULL,message.seq_num,child.created_at,child.rowid"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![parent_task, creator])?;
    let mut planned = Vec::new();
    while let Some(row) = rows.next()? {
        let task_id: String = row.get(0)?;
        let version = row.get(3)?;
        let digest: String = row.get(4)?;
        let rusqlite::types::ValueRef::Blob(bytes) = row.get_ref(6)? else {
            return Ok(None);
        };
        let Ok(body) = std::str::from_utf8(bytes) else {
            return Ok(None);
        };
        if usize::try_from(row.get::<_, i64>(5)?).ok() != Some(bytes.len())
            || sha256_hex(bytes) != digest
            || crate::message::task_assistant_text(
                conn,
                &row.get::<_, String>(2)?,
                &task_id,
                &row.get::<_, String>(1)?,
                &row.get::<_, String>(7)?,
                &row.get::<_, String>(8)?,
            )? != body
        {
            return Ok(None);
        }
        let text = render_task_result_receipt(
            &task_id,
            version,
            "complete",
            &digest,
            &TaskResultReceiptRecord::summary(body),
            None,
        );
        let existing: Option<String> = row.get(9)?;
        if let Some(saved) = &existing
            && !matches!(
                serde_json::from_str::<Vec<StoredBlock>>(saved).as_deref(),
                Ok([StoredBlock::Text { text: content }]) if content == &text
            )
        {
            return Ok(None);
        }
        planned.push(Receipt {
            task_id,
            text,
            version,
            digest,
            consumed: existing.is_some(),
        });
    }
    Ok((usize::try_from(children).ok() == Some(planned.len())
        && usize::try_from(receipts).ok() == Some(planned.iter().filter(|r| r.consumed).count()))
    .then_some(planned))
}

/// The caller owns the entire attempt transaction. The old Run is still the
/// current owner until these insertions and the final task CAS all succeed.
pub(crate) fn consume(
    tx: &Transaction<'_>,
    parent_task: &str,
    new_run: &str,
    receipts: &[Receipt],
) -> Result<(), DbError> {
    let sql = format!(
        "SELECT handoff.session_id FROM ({RECOVERY_SUCCESSORS}) handoff
         JOIN tasks parent ON parent.id=handoff.task_id AND parent.current_run_id=handoff.previous_id
         WHERE parent.id=?1 AND parent.status='needsAttention' AND handoff.next_id=?2
           AND handoff.status='queued' AND handoff.family"
    );
    let session: String = tx
        .query_row(&sql, params![parent_task, new_run], |row| row.get(0))
        .optional()?
        .ok_or_else(|| DbError::Invalid("FAMILY_TAKEOVER_NOT_OWNED".into()))?;
    for receipt in receipts.iter().filter(|r| !r.consumed) {
        append_result_receipt(
            tx,
            &session,
            parent_task,
            new_run,
            &receipt.task_id,
            receipt.version,
            &receipt.digest,
            &receipt.text,
        )?;
    }
    Ok(())
}

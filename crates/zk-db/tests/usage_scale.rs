//! File-backed synthetic history benchmark, deliberately separate from normal CI.
//! `cargo test --release --locked -p zk-db --test usage_scale -- --ignored --nocapture`

use std::time::Instant;
use zk_db::Db;

#[tokio::test]
#[ignore = "release-mode SQLite restore and page traversal benchmark"]
async fn reopen_and_page_synthetic_history() {
    let dir = std::env::temp_dir().join(format!("zk-history-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("history.db");
    for size in [100_i64, 1_000, 4_379, 10_000] {
        let db = Db::open(&path).unwrap();
        let sid = db.create_session("synthetic", "/tmp").await.unwrap().id;
        let session = sid.clone();
        db.with_writer(move |conn| {
            conn.execute(
                "WITH RECURSIVE ids(seq) AS (
                    VALUES(1) UNION ALL SELECT seq+1 FROM ids WHERE seq < ?2
                ) INSERT INTO messages(id,session_id,role,content_json,created_at,seq_num)
                  SELECT ?1||'-'||seq, ?1, CASE seq%2 WHEN 1 THEN 'user' ELSE 'assistant' END,
                         json_array(json_object('type','text','text',printf('%0512d',seq))),
                         '2026-01-01T00:00:00.000Z',seq FROM ids",
                rusqlite::params![session, size],
            )?;
            Ok(())
        })
        .await
        .unwrap();
        drop(db);
        for reopen in 1..=3 {
            let db = Db::open(&path).unwrap();
            let start = Instant::now();
            let mut cursor = None;
            let mut count = 0;
            let mut first = None;
            loop {
                let page = db
                    .list_messages_for_display(&sid, cursor.as_deref(), 100)
                    .await
                    .unwrap()
                    .unwrap();
                first.get_or_insert_with(|| start.elapsed());
                for message in page.messages {
                    count += 1;
                    assert_eq!(message.seq_num, count);
                    assert_eq!(message.id, format!("{sid}-{count}"));
                    assert_eq!(message.content.len(), 1);
                }
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            assert_eq!(size, count);
            let pages = start.elapsed();
            let start = Instant::now();
            let restore = db.get_session_runtime_restore(&sid).await.unwrap().unwrap();
            let elapsed = start.elapsed();
            assert_eq!(
                restore.detail.messages.len(),
                usize::try_from(size).unwrap()
            );
            for (seq, message) in (1..=size).zip(restore.detail.messages) {
                assert_eq!(message.seq_num, seq);
                assert_eq!(message.id, format!("{sid}-{seq}"));
            }
            println!(
                "size={size} reopen={reopen} page100={:?} all_pages={pages:?} restore={elapsed:?}",
                first.unwrap()
            );
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use bantou_duck::db::Db;
use bantou_duck::schema::Kind;
use serde_json::{Value, json};

const KEY: &str = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="; // 32 bytes, base64

fn message(i: i64, conversation: &str, day: &str) -> Value {
    json!({
        "seq": i,
        "message_id": format!("m{i}"),
        "kind": "text",
        "source_kind": "feishu",
        "conversation_id": conversation,
        "conversation_type": "group",
        "sender_id": "ou_secret",
        "sender_name": "Ann",
        "trust": "member",
        "text": format!("secret note {i}"),
        "mentions": [],
        "attachments": [],
        "ts": format!("{day} 10:00:00+00"),
        "received_at": "2026-01-01 00:00:00+00",
        "raw": { "event": i },
    })
}

fn contains(path: &Path, needle: &str) -> bool {
    let mut found = false;
    let mut stack = vec![path.to_path_buf()];
    while let Some(p) = stack.pop() {
        if p.is_dir() {
            stack.extend(std::fs::read_dir(&p).unwrap().flatten().map(|e| e.path()));
        } else if let Ok(bytes) = std::fs::read(&p) {
            found |= bytes.windows(needle.len()).any(|w| w == needle.as_bytes());
        }
    }
    found
}

fn count(conn: &duckdb::Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

#[test]
fn append_flush_compact_query_round_trip() {
    let tmp = tempdir();
    let (db, conn) = Db::open(Kind::Archive, &tmp, KEY).unwrap();
    let rows: Vec<Value> = (0..100).map(|i| message(i, "oc_a", "2026-12-14")).collect();
    assert_eq!(db.append(&conn, "messages", &rows).unwrap(), 100);
    conn.execute_batch("CHECKPOINT;").unwrap();
    assert!(
        !contains(&tmp, "secret note"),
        "plaintext in the database file"
    );

    let r = Db::query(
        &conn,
        "SELECT count(*) AS n FROM agent_messages WHERE conversation_id = $1",
        &[json!("oc_a")],
        10,
    )
    .unwrap();
    assert_eq!(r["rows"][0]["n"], 100);

    // Two flushes for the same day, with an overlapping message, then compaction.
    assert_eq!(db.flush(&conn, 0).unwrap()["flushed"], 100);
    db.append(
        &conn,
        "messages",
        &[
            message(5, "oc_a", "2026-12-14"),
            message(200, "oc_a", "2026-12-14"),
        ],
    )
    .unwrap();
    assert_eq!(db.flush(&conn, 0).unwrap()["flushed"], 2);
    assert_eq!(count(&conn, "SELECT count(*) FROM messages"), 0);
    assert!(
        !contains(&tmp.join("parquet"), "secret note"),
        "plaintext in Parquet"
    );
    assert_eq!(count(&conn, "SELECT count(*) FROM agent_messages"), 101);

    assert_eq!(db.compact(&conn, "2026-12-14").unwrap()["compacted"], 1);
    let files = std::fs::read_dir(tmp.join("parquet/conversation_id=oc_a/dt=2026-12-14"))
        .unwrap()
        .count();
    assert_eq!(files, 1);
    assert_eq!(count(&conn, "SELECT count(*) FROM all_messages"), 101);

    let r = Db::query_untrusted(
        &conn,
        "WITH x AS (SELECT * FROM agent_messages) SELECT count(*) AS n FROM x",
        10,
    )
    .unwrap();
    assert_eq!(r["rows"][0]["n"], 101);
    let r = Db::query(
        &conn,
        "SELECT message_id FROM agent_messages ORDER BY message_id",
        &[],
        3,
    )
    .unwrap();
    assert_eq!(r["truncated"], true);
    assert_eq!(r["rows"].as_array().unwrap().len(), 3);
}

#[test]
fn agent_sql_is_confined() {
    let tmp = tempdir();
    let (db, conn) = Db::open(Kind::Archive, &tmp, KEY).unwrap();
    db.append(&conn, "messages", &[message(1, "oc_a", "2026-12-14")])
        .unwrap();
    db.flush(&conn, 0).unwrap();
    let glob = format!("{}/parquet/**/*.parquet", tmp.display());
    for sql in [
        "SELECT * FROM messages".to_string(),
        "SELECT raw FROM all_messages".to_string(),
        "SELECT * FROM arch.main.agent_messages".to_string(),
        "SELECT * FROM read_csv('/etc/passwd')".to_string(),
        format!("SELECT * FROM read_parquet('{glob}')"),
        "DELETE FROM messages".to_string(),
        "SELECT 1; SELECT 2".to_string(),
        "SELECT * FROM agent_messages, messages".to_string(),
    ] {
        let e = Db::query_untrusted(&conn, &sql, 10).expect_err(&sql);
        assert_eq!(e.code, "forbidden", "{sql}: {}", e.message);
    }
    // agent_messages hides raw and platform sender IDs.
    let r = Db::query_untrusted(&conn, "SELECT * FROM agent_messages", 10).unwrap();
    let row = r["rows"][0].as_object().unwrap();
    assert!(!row.contains_key("raw") && !row.contains_key("sender_id"));
}

#[test]
fn sandbox_blocks_files_and_network_and_is_locked() {
    let tmp = tempdir();
    let (_db, conn) = Db::open(Kind::Archive, &tmp, KEY).unwrap();
    for sql in [
        "SELECT * FROM read_csv('/etc/passwd')",
        "SELECT * FROM read_csv('https://example.com/x.csv')",
        "SET enable_external_access = true",
        "INSTALL spatial",
    ] {
        assert!(
            Db::query(&conn, sql, &[], 1).is_err() && conn.execute_batch(sql).is_err(),
            "{sql} was allowed"
        );
    }
}

#[test]
fn wrong_or_missing_key_cannot_open() {
    let tmp = tempdir();
    drop(Db::open(Kind::Archive, &tmp, KEY).unwrap());
    let other = "ZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmY=";
    assert!(Db::open(Kind::Archive, &tmp, other).is_err());
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let path = tmp.join("archive.duckdb");
    assert!(
        conn.execute_batch(&format!("ATTACH '{}' AS a", path.display()))
            .is_err()
    );
}

#[test]
fn protocol_over_stdio() {
    let tmp = tempdir();
    let audit_dir = tempdir();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bantou-duck"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut call = |req: Value| -> Value {
        writeln!(stdin, "{req}").unwrap();
        serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap()
    };
    assert_eq!(call(json!({"id": 1, "op": "hello"}))["protocol"], 1);
    let r = call(json!({"id": 2, "op": "open", "db": "c1", "dir": tmp, "key": KEY}));
    assert_eq!(r["ok"], true, "{r}");
    let r = call(
        json!({"id": 3, "op": "open", "db": "audit", "kind": "audit", "dir": audit_dir, "key": KEY}),
    );
    assert_eq!(r["ok"], true, "{r}");
    let r = call(
        json!({"id": 4, "op": "append", "db": "c1", "table": "messages", "rows": [message(1, "oc_a", "2026-12-14")]}),
    );
    assert_eq!(r["appended"], 1, "{r}");
    let ctx = json!({"task_id": "t1", "agent_id": "a1", "purpose": "messages_history"});
    let r = call(
        json!({"id": 5, "op": "query", "db": "c1", "sql": "SELECT text FROM agent_messages WHERE conversation_id = $1", "params": ["oc_a"], "ctx": ctx}),
    );
    assert_eq!(r["rows"][0]["text"], "secret note 1", "{r}");
    let r = call(
        json!({"id": 6, "op": "query_untrusted", "db": "c1", "sql": "SELECT * FROM messages", "ctx": ctx}),
    );
    assert_eq!(r["code"], "forbidden", "{r}");
    // Audit rows are written asynchronously by the audit writer.
    let mut r = Value::Null;
    for _ in 0..50 {
        r = call(
            json!({"id": 7, "op": "query", "db": "audit", "sql": "SELECT op, verdict, rows FROM audit ORDER BY op"}),
        );
        if r["rows"].as_array().is_some_and(|a| a.len() == 2) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let audit = r["rows"].as_array().unwrap();
    assert_eq!(audit.len(), 2, "{r}");
    assert_eq!(audit[0]["verdict"], "allow");
    assert!(audit[1]["verdict"].as_str().unwrap().starts_with("reject"));
    let r = call(json!({"id": 8, "op": "shutdown"}));
    assert_eq!(r["ok"], true);
    assert!(child.wait().unwrap().success());
}

fn tempdir() -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!("bantou-duck-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

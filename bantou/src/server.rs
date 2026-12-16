//! The request loop. Writes to a database are queued on its writer thread, in
//! order; queries run concurrently on their own connections (at most
//! `QUERY_SLOTS` at a time). Responses carry the request `id` and may come back
//! out of order.

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use duckdb::Connection;
use serde_json::{Map, Value, json};

use crate::db::{self, DEFAULT_MAX_ROWS, Db, Error};
use crate::schema::Kind;

pub const VERSION: &str = match option_env!("BANTOU_DUCK_VERSION") {
    Some(v) => v,
    None => concat!("dev-", env!("CARGO_PKG_VERSION")),
};
/// 2: layered archive tables; `query_untrusted` takes `raw`.
pub const PROTOCOL: u32 = 2;
const QUERY_SLOTS: usize = 4;
/// The database name reserved for the audit log.
const AUDIT_DB: &str = "audit";

type Out = Arc<Mutex<Box<dyn Write + Send>>>;

enum Job {
    Append {
        id: Value,
        table: String,
        rows: Vec<Value>,
    },
    Flush {
        id: Value,
        older_than_secs: u64,
    },
    Compact {
        id: Value,
        day: String,
    },
    Export {
        id: Value,
    },
    /// Fire-and-forget audit row from a query.
    Audit(Value),
    Checkpoint(Sender<()>),
}

struct Handle {
    dir: PathBuf,
    writer: Sender<Job>,
    /// Cloned for each query; never used to run statements itself.
    template: Mutex<Connection>,
}

struct State {
    out: Out,
    dbs: Mutex<HashMap<String, Arc<Handle>>>,
    slots: (Mutex<usize>, Condvar),
}

fn reply(out: &Out, id: &Value, result: Result<Value, Error>) {
    let line = match result {
        Ok(Value::Object(mut body)) => {
            body.insert("id".into(), id.clone());
            body.insert("ok".into(), Value::Bool(true));
            Value::Object(body)
        }
        Ok(_) => json!({ "id": id, "ok": true }),
        Err(e) => json!({ "id": id, "ok": false, "error": e.message, "code": e.code }),
    };
    let mut out = out.lock().unwrap();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

fn bad(message: impl Into<String>) -> Error {
    Error::new("bad_request", message)
}

fn str_field<'a>(req: &'a Map<String, Value>, key: &str) -> Result<&'a str, Error> {
    req.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| bad(format!("{key} is required")))
}

fn valid_db_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

pub fn run(input: impl BufRead, output: impl Write + Send + 'static) {
    let state = Arc::new(State {
        out: Arc::new(Mutex::new(Box::new(output))),
        dbs: Mutex::new(HashMap::new()),
        slots: (Mutex::new(0), Condvar::new()),
    });
    for line in input.lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let req: Map<String, Value> = match serde_json::from_str(&line) {
            Ok(Value::Object(m)) => m,
            _ => {
                reply(
                    &state.out,
                    &Value::Null,
                    Err(bad("each line must be a JSON object")),
                );
                continue;
            }
        };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let op = req
            .get("op")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if op == "shutdown" {
            checkpoint_all(&state);
            reply(&state.out, &id, Ok(json!({})));
            return;
        }
        if let Err(e) = dispatch(&state, &id, &op, req) {
            reply(&state.out, &id, Err(e));
        }
    }
    // stdin closed: the daemon went away.
    checkpoint_all(&state);
}

/// Handles one request; an `Err` is replied to by the caller, `Ok` means the
/// reply was (or will be) sent elsewhere.
fn dispatch(
    state: &Arc<State>,
    id: &Value,
    op: &str,
    req: Map<String, Value>,
) -> Result<(), Error> {
    match op {
        "hello" => {
            reply(
                &state.out,
                id,
                Ok(json!({ "version": VERSION, "protocol": PROTOCOL, "duckdb": duckdb_version() })),
            );
        }
        "ping" => reply(&state.out, id, Ok(json!({}))),
        "open" => {
            let result = open(state, &req);
            reply(&state.out, id, result.map(|()| json!({})));
        }
        "close" => {
            let name = str_field(&req, "db")?;
            let handle = state.dbs.lock().unwrap().remove(name);
            if let Some(h) = handle {
                let (tx, rx) = mpsc::channel();
                let _ = h.writer.send(Job::Checkpoint(tx));
                let _ = rx.recv();
            }
            reply(&state.out, id, Ok(json!({})));
        }
        "append" | "flush" | "compact" | "export" => {
            let handle = handle(state, &req)?;
            let job = match op {
                "append" => Job::Append {
                    id: id.clone(),
                    table: str_field(&req, "table")?.to_owned(),
                    rows: req
                        .get("rows")
                        .and_then(Value::as_array)
                        .cloned()
                        .ok_or_else(|| bad("rows is required"))?,
                },
                "flush" => Job::Flush {
                    id: id.clone(),
                    older_than_secs: req
                        .get("older_than_secs")
                        .and_then(Value::as_u64)
                        .unwrap_or(3600),
                },
                "export" => Job::Export { id: id.clone() },
                _ => Job::Compact {
                    id: id.clone(),
                    day: str_field(&req, "day")?.to_owned(),
                },
            };
            handle
                .writer
                .send(job)
                .map_err(|_| Error::new("failed", "database is closing"))?;
        }
        "query" | "query_untrusted" => {
            let name = str_field(&req, "db")?.to_owned();
            let handle = handle(state, &req)?;
            let conn = handle.template.lock().unwrap().try_clone()?;
            conn.execute_batch("USE arch;")?;
            let state = Arc::clone(state);
            let id = id.clone();
            let untrusted = op == "query_untrusted";
            acquire(&state);
            thread::spawn(move || {
                let result = run_query(&conn, &req, untrusted);
                audit(&state, &req, &name, untrusted, &result);
                reply(&state.out, &id, result);
                release(&state);
            });
        }
        other => return Err(bad(format!("unknown op {other:?}"))),
    }
    Ok(())
}

fn duckdb_version() -> String {
    Connection::open_in_memory()
        .and_then(|c| c.query_row("SELECT version()", [], |r| r.get::<_, String>(0)))
        .unwrap_or_default()
}

fn handle(state: &State, req: &Map<String, Value>) -> Result<Arc<Handle>, Error> {
    let name = str_field(req, "db")?;
    state
        .dbs
        .lock()
        .unwrap()
        .get(name)
        .cloned()
        .ok_or_else(|| Error::new("not_open", format!("database {name:?} is not open")))
}

fn open(state: &Arc<State>, req: &Map<String, Value>) -> Result<(), Error> {
    let name = str_field(req, "db")?;
    if !valid_db_name(name) {
        return Err(bad("db must be 1-64 letters, digits, - or _"));
    }
    let kind = Kind::parse(req.get("kind").and_then(Value::as_str).unwrap_or("archive"))
        .ok_or_else(|| bad("kind must be archive or audit"))?;
    if (name == AUDIT_DB) != (kind == Kind::Audit) {
        return Err(bad("the audit database is named \"audit\" and only it"));
    }
    let dir = PathBuf::from(str_field(req, "dir")?);
    let key = str_field(req, "key")?;
    if let Some(open) = state.dbs.lock().unwrap().get(name) {
        return if open.dir == dir {
            Ok(())
        } else {
            Err(bad("database is open with another dir"))
        };
    }
    let (db, conn) = Db::open(kind, &dir, key)?;
    let template = conn.try_clone()?;
    let (tx, rx) = mpsc::channel::<Job>();
    let out = Arc::clone(&state.out);
    thread::spawn(move || writer(db, conn, rx, out));
    state.dbs.lock().unwrap().insert(
        name.to_owned(),
        Arc::new(Handle {
            dir,
            writer: tx,
            template: Mutex::new(template),
        }),
    );
    Ok(())
}

fn writer(db: Db, conn: Connection, jobs: mpsc::Receiver<Job>, out: Out) {
    for job in jobs {
        match job {
            Job::Append { id, table, rows } => {
                let r = db
                    .append(&conn, &table, &rows)
                    .map(|n| json!({ "appended": n }));
                reply(&out, &id, r);
            }
            Job::Flush {
                id,
                older_than_secs,
            } => reply(&out, &id, db.flush(&conn, older_than_secs)),
            Job::Compact { id, day } => reply(&out, &id, db.compact(&conn, &day)),
            Job::Export { id } => reply(&out, &id, db.export(&conn)),
            Job::Audit(row) => {
                if let Err(e) = db.append(&conn, "audit", &[row]) {
                    eprintln!("audit write failed: {}", e.message);
                }
            }
            Job::Checkpoint(done) => {
                if let Err(e) = conn.execute_batch("CHECKPOINT;") {
                    eprintln!("checkpoint failed: {e}");
                }
                let _ = done.send(());
                return;
            }
        }
    }
}

fn run_query(conn: &Connection, req: &Map<String, Value>, untrusted: bool) -> Result<Value, Error> {
    let sql = str_field(req, "sql")?;
    let max_rows = req
        .get("max_rows")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_MAX_ROWS, |n| n as usize);
    if untrusted {
        if req.get("params").is_some_and(|p| !p.is_null()) {
            return Err(bad("query_untrusted takes no params"));
        }
        let raw = req.get("raw").and_then(Value::as_bool).unwrap_or(false);
        Db::query_untrusted(conn, sql, max_rows, raw)
    } else {
        let params = req
            .get("params")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Db::query(conn, sql, &params, max_rows)
    }
}

/// Records an agent's query in the audit database, when one is open. The
/// daemon's own queries (`purpose: "daemon"`) are not recorded.
fn audit(
    state: &State,
    req: &Map<String, Value>,
    db_name: &str,
    untrusted: bool,
    result: &Result<Value, Error>,
) {
    let Some(ctx) = req.get("ctx").and_then(Value::as_object) else {
        return;
    };
    if ctx.get("purpose").and_then(Value::as_str) == Some("daemon") {
        return;
    }
    let Some(audit) = state.dbs.lock().unwrap().get(AUDIT_DB).cloned() else {
        return;
    };
    let (rows, verdict) = match result {
        Ok(v) => (
            v["rows"].as_array().map_or(0, Vec::len) as i64,
            "allow".to_owned(),
        ),
        Err(e) if e.code == "forbidden" => (0, format!("reject: {}", e.message)),
        Err(e) => (0, format!("error: {}", e.message)),
    };
    let op = if untrusted {
        "query_untrusted"
    } else {
        "query"
    };
    let detail = json!({ "sql": req.get("sql"), "params": req.get("params") });
    let row = db::audit_row(ctx, op, db_name, detail, rows, &verdict);
    let _ = audit.writer.send(Job::Audit(row));
}

fn checkpoint_all(state: &State) {
    let handles: Vec<Arc<Handle>> = state.dbs.lock().unwrap().drain().map(|(_, h)| h).collect();
    for h in handles {
        let (tx, rx) = mpsc::channel();
        if h.writer.send(Job::Checkpoint(tx)).is_ok() {
            let _ = rx.recv();
        }
    }
}

fn acquire(state: &State) {
    let (lock, cv) = &state.slots;
    let mut used = cv
        .wait_while(lock.lock().unwrap(), |n| *n >= QUERY_SLOTS)
        .unwrap();
    *used += 1;
}

fn release(state: &State) {
    let (lock, cv) = &state.slots;
    *lock.lock().unwrap() -= 1;
    cv.notify_one();
}

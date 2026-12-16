//! One encrypted database per `open`: an in-memory DuckDB instance with the
//! database file attached as `arch`, locked down before anything else runs.
//! Writes go through a single writer connection; queries use clones of it.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use base64::Engine as _;
use duckdb::types::Value as DValue;
use duckdb::{Connection, ToSql, params_from_iter};
use serde_json::{Map, Value, json};

use crate::schema::{self, Kind, Table};
use crate::untrusted;

/// Rows a query may return, and the cap a caller cannot raise.
pub const DEFAULT_MAX_ROWS: usize = 500;
pub const MAX_ROWS: usize = 5000;
/// Total JSON size of one query result.
pub const MAX_RESULT_BYTES: usize = 8 * 1024 * 1024;
pub const QUERY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub struct Error {
    pub code: &'static str,
    pub message: String,
}

impl Error {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl From<duckdb::Error> for Error {
    fn from(e: duckdb::Error) -> Self {
        let message = e.to_string();
        if message.contains("INTERRUPT") || message.contains("Interrupted") {
            return Self::new("timeout", "query took too long");
        }
        Self::new("failed", message)
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::new("failed", e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub struct Db {
    pub kind: Kind,
    pub dir: PathBuf,
}

/// A SQL string literal.
pub fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn valid_key(key: &str) -> Result<()> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(key)
        .map_err(|_| Error::new("bad_request", "key must be base64"))?;
    if raw.len() != 32 {
        return Err(Error::new("bad_request", "key must be 32 bytes"));
    }
    Ok(())
}

impl Db {
    /// Opens (creating if needed) the database in `dir` and returns the writer
    /// connection. The sandbox is applied and locked before returning.
    pub fn open(kind: Kind, dir: &Path, key: &str) -> Result<(Self, Connection)> {
        valid_key(key)?;
        if !dir.is_absolute() {
            return Err(Error::new("bad_request", "dir must be absolute"));
        }
        let dir_str = dir
            .to_str()
            .ok_or_else(|| Error::new("bad_request", "dir must be UTF-8"))?;
        if dir_str.contains('\'') {
            return Err(Error::new("bad_request", "dir must not contain quotes"));
        }
        for t in kind.tables() {
            fs::create_dir_all(dir.join(t.dir))?;
        }
        fs::create_dir_all(dir.join("tmp"))?;
        let file = match kind {
            Kind::Archive => "archive.duckdb",
            Kind::Audit => "audit.duckdb",
        };

        let conn = Connection::open_in_memory()?;
        let key_lit = quote(key);
        conn.execute_batch(&format!(
            "ATTACH {} AS arch (ENCRYPTION_KEY {key_lit}); USE arch; PRAGMA add_parquet_key('k', {key_lit});",
            quote(&dir.join(file).to_string_lossy()),
        ))?;
        let db = Self {
            kind,
            dir: dir.to_path_buf(),
        };
        db.migrate(&conn)?;
        conn.execute_batch(&format!(
            "SET allowed_directories = [{}];
             SET enable_external_access = false;
             SET autoinstall_known_extensions = false;
             SET autoload_known_extensions = false;
             SET memory_limit = '512MB';
             SET threads = 2;
             SET lock_configuration = true;",
            quote(dir_str)
        ))?;
        Ok((db, conn))
    }

    fn migrate(&self, conn: &Connection) -> Result<()> {
        let mut ddl = String::from("CREATE TABLE IF NOT EXISTS schema_version (version BIGINT);");
        for t in self.kind.tables() {
            ddl.push_str(&schema::create_table(t));
        }
        conn.execute_batch(&ddl)?;
        for t in self.kind.tables() {
            for (col, ty) in t.columns {
                conn.execute_batch(&format!(
                    "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {col} {ty};",
                    t.name
                ))?;
            }
        }
        conn.execute_batch(&format!(
            "DELETE FROM schema_version; INSERT INTO schema_version VALUES ({});",
            schema::VERSION
        ))?;
        self.refresh_views(conn)
    }

    fn has_parquet(&self, t: &Table) -> bool {
        fn any(dir: &Path) -> bool {
            fs::read_dir(dir).into_iter().flatten().flatten().any(|e| {
                let p = e.path();
                if p.is_dir() {
                    any(&p)
                } else {
                    p.extension().is_some_and(|x| x == "parquet")
                }
            })
        }
        any(&self.dir.join(t.dir))
    }

    fn parquet_glob(&self, t: &Table) -> String {
        quote(&self.dir.join(t.dir).join("**/*.parquet").to_string_lossy())
    }

    pub fn refresh_views(&self, conn: &Connection) -> Result<()> {
        for t in self.kind.tables() {
            let glob = self.has_parquet(t).then(|| self.parquet_glob(t));
            conn.execute_batch(&schema::all_view(t, glob.as_deref()))?;
        }
        if self.kind == Kind::Archive {
            conn.execute_batch(&schema::agent_views())?;
        }
        Ok(())
    }

    /// Appends rows with DuckDB's appender; the rows are committed when this
    /// returns. Every key must be a known column.
    pub fn append(&self, conn: &Connection, table: &str, rows: &[Value]) -> Result<usize> {
        let columns = self
            .kind
            .table(table)
            .map(|t| t.columns)
            .ok_or_else(|| Error::new("bad_request", format!("unknown table {table:?}")))?;
        let mut app = conn.appender_to_catalog_and_db(table, "arch", "main")?;
        for row in rows {
            let obj = row
                .as_object()
                .ok_or_else(|| Error::new("bad_request", "each row must be an object"))?;
            if let Some(extra) = obj.keys().find(|k| !columns.iter().any(|(c, _)| c == k)) {
                return Err(Error::new(
                    "bad_request",
                    format!("unknown column {extra:?}"),
                ));
            }
            let values: Vec<DValue> = columns
                .iter()
                .map(|(col, ty)| to_duck(obj.get(*col), ty))
                .collect();
            let refs: Vec<&dyn ToSql> = values.iter().map(|v| v as &dyn ToSql).collect();
            app.append_row(refs.as_slice())?;
        }
        app.flush()?;
        Ok(rows.len())
    }

    /// Runs a trusted (daemon-written) query with bound parameters.
    pub fn query(conn: &Connection, sql: &str, params: &[Value], max_rows: usize) -> Result<Value> {
        let values: Vec<DValue> = params.iter().map(|p| to_duck(Some(p), "")).collect();
        run_query(conn, sql, &values, max_rows)
    }

    /// Runs agent-written SQL after the AST check in [`untrusted::check`];
    /// `raw` lets it read `agent_raw_events` too.
    pub fn query_untrusted(
        conn: &Connection,
        sql: &str,
        max_rows: usize,
        raw: bool,
    ) -> Result<Value> {
        let sql = strip(sql);
        let ast: String =
            conn.query_row("SELECT json_serialize_sql(?)::VARCHAR", [sql], |r| r.get(0))?;
        let ast: Value =
            serde_json::from_str(&ast).map_err(|e| Error::new("failed", e.to_string()))?;
        untrusted::check(&ast, raw).map_err(|m| Error::new("forbidden", m))?;
        run_query(conn, sql, &[], max_rows)
    }

    /// Moves staging rows older than `older_than_secs` into encrypted
    /// Parquet, table by table, partitioned as each table says. A crash
    /// between the copy and the delete leaves duplicates, which the views and
    /// compaction drop. Returns the rows moved per table.
    pub fn flush(&self, conn: &Connection, older_than_secs: u64) -> Result<Value> {
        let cutoff: String = conn.query_row(
            "SELECT (CAST(now() AS TIMESTAMP) - to_seconds(?::BIGINT))::VARCHAR",
            [older_than_secs as i64],
            |r| r.get(0),
        )?;
        let cutoff = format!("{}::TIMESTAMPTZ", quote(&cutoff));
        let mut moved = Map::new();
        let mut total = 0;
        for t in self.kind.tables() {
            let old = format!("{} < {cutoff}", t.time);
            let n: i64 = conn.query_row(
                &format!("SELECT count(*) FROM {} WHERE {old}", t.name),
                [],
                |r| r.get(0),
            )?;
            if n == 0 {
                continue;
            }
            let tmp = self
                .dir
                .join("tmp")
                .join(format!("flush-{}", uuid::Uuid::new_v4()));
            conn.execute_batch(&format!(
                "COPY (SELECT *, {} AS dt FROM {} WHERE {old}) TO {} \
                 (FORMAT parquet, PARTITION_BY ({}), COMPRESSION zstd, \
                 FILENAME_PATTERN 'part-{{uuid}}', ENCRYPTION_CONFIG {{footer_key: 'k'}});",
                t.day(),
                t.name,
                quote(&tmp.to_string_lossy()),
                t.partition.join(", "),
            ))?;
            move_tree(&tmp, &self.dir.join(t.dir))?;
            let _ = fs::remove_dir_all(&tmp);
            conn.execute_batch(&format!("DELETE FROM {} WHERE {old};", t.name))?;
            moved.insert(t.name.into(), n.into());
            total += n;
        }
        if total > 0 {
            self.refresh_views(conn)?;
        }
        Ok(json!({ "flushed": total, "tables": moved }))
    }

    /// Rewrites every partition for `day` (YYYY-MM-DD) that holds more than
    /// one file as a single file, dropping duplicate rows by each table's key.
    pub fn compact(&self, conn: &Connection, day: &str) -> Result<Value> {
        let valid = day.len() == 10
            && day.char_indices().all(|(i, c)| {
                if i == 4 || i == 7 {
                    c == '-'
                } else {
                    c.is_ascii_digit()
                }
            });
        if !valid {
            return Err(Error::new("bad_request", "day must be YYYY-MM-DD"));
        }
        let mut merged = 0;
        for t in self.kind.tables() {
            let mut parts = Vec::new();
            day_dirs(&self.dir.join(t.dir), &format!("dt={day}"), &mut parts);
            for part in parts {
                let files: Vec<PathBuf> = fs::read_dir(&part)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
                    .collect();
                if files.len() < 2 {
                    continue;
                }
                let list: Vec<String> = files.iter().map(|f| quote(&f.to_string_lossy())).collect();
                let dedupe = if t.key.is_empty() {
                    String::new()
                } else {
                    format!(
                        " QUALIFY row_number() OVER (PARTITION BY {} ORDER BY {}) = 1",
                        t.key, t.newest
                    )
                };
                let tmp = self
                    .dir
                    .join("tmp")
                    .join(format!("part-{}.parquet", uuid::Uuid::new_v4()));
                conn.execute_batch(&format!(
                    "COPY (SELECT * FROM read_parquet([{}], encryption_config = {{footer_key: 'k'}}){dedupe}) \
                     TO {} (FORMAT parquet, COMPRESSION zstd, ENCRYPTION_CONFIG {{footer_key: 'k'}});",
                    list.join(", "),
                    quote(&tmp.to_string_lossy()),
                ))?;
                fs::rename(&tmp, part.join(tmp.file_name().unwrap()))?;
                for f in &files {
                    fs::remove_file(f)?;
                }
                merged += 1;
            }
        }
        Ok(json!({ "compacted": merged }))
    }
}

impl Db {
    /// Writes every table, deduplicated as its `all_*` view shows it, as one
    /// plain (unencrypted) Parquet file into a new `export/<id>/` under the
    /// database's directory, the only place the sandbox lets it write. The
    /// caller moves the directory where the user wants it.
    pub fn export(&self, conn: &Connection) -> Result<Value> {
        let out = self
            .dir
            .join("export")
            .join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&out)?;
        let mut tables = Map::new();
        for t in self.kind.tables() {
            let n: i64 =
                conn.query_row(&format!("SELECT count(*) FROM all_{}", t.name), [], |r| {
                    r.get(0)
                })?;
            let file = out.join(format!("{}.parquet", t.name));
            conn.execute_batch(&format!(
                "COPY (SELECT * FROM all_{}) TO {} (FORMAT parquet, COMPRESSION zstd);",
                t.name,
                quote(&file.to_string_lossy()),
            ))?;
            tables.insert(t.name.into(), n.into());
        }
        Ok(json!({ "dir": out, "tables": tables }))
    }
}

/// Directories named `name` anywhere under `dir`.
fn day_dirs(dir: &Path, name: &str, out: &mut Vec<PathBuf>) {
    for e in fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() {
            if e.file_name() == name {
                out.push(p);
            } else {
                day_dirs(&p, name, out);
            }
        }
    }
}

fn strip(sql: &str) -> &str {
    sql.trim().trim_end_matches(';').trim_end()
}

fn run_query(conn: &Connection, sql: &str, params: &[DValue], max_rows: usize) -> Result<Value> {
    let max_rows = max_rows.clamp(1, MAX_ROWS);
    let wrapped = format!(
        "SELECT to_json(_q)::VARCHAR FROM ({}) _q LIMIT {}",
        strip(sql),
        max_rows + 1
    );
    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let handle = conn.interrupt_handle();
    let watchdog = std::thread::spawn(move || {
        if stop_rx.recv_timeout(QUERY_TIMEOUT) == Err(mpsc::RecvTimeoutError::Timeout) {
            handle.interrupt();
        }
    });
    let result = (|| -> Result<Value> {
        let mut stmt = conn.prepare(&wrapped)?;
        let mut rows = stmt.query(params_from_iter(params.iter()))?;
        let mut out = Vec::new();
        let mut bytes = 0;
        let mut truncated = false;
        while let Some(row) = rows.next()? {
            if out.len() == max_rows {
                truncated = true;
                break;
            }
            let text: String = row.get(0)?;
            bytes += text.len();
            if bytes > MAX_RESULT_BYTES {
                truncated = true;
                break;
            }
            out.push(serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text)));
        }
        Ok(json!({ "rows": out, "truncated": truncated }))
    })();
    let _ = stop_tx.send(());
    let _ = watchdog.join();
    result
}

/// JSON → DuckDB value for a column of type `ty` ("" for query parameters).
fn to_duck(v: Option<&Value>, ty: &str) -> DValue {
    match v {
        None | Some(Value::Null) => DValue::Null,
        Some(Value::Bool(b)) => DValue::Boolean(*b),
        Some(Value::Number(n)) if ty == "JSON" || ty == "VARCHAR" => DValue::Text(n.to_string()),
        Some(Value::Number(n)) => n
            .as_i64()
            .map(DValue::BigInt)
            .unwrap_or_else(|| DValue::Double(n.as_f64().unwrap_or_default())),
        Some(Value::String(s)) => DValue::Text(s.clone()),
        Some(other) => DValue::Text(other.to_string()),
    }
}

/// Moves every file under `from` to the same relative path under `to`.
fn move_tree(from: &Path, to: &Path) -> Result<()> {
    for entry in fs::read_dir(from)?.flatten() {
        let src = entry.path();
        let dst = to.join(entry.file_name());
        if src.is_dir() {
            fs::create_dir_all(&dst)?;
            move_tree(&src, &dst)?;
        } else {
            fs::rename(&src, &dst)?;
        }
    }
    Ok(())
}

/// The audit row the helper writes for an agent's query.
pub fn audit_row(
    ctx: &Map<String, Value>,
    op: &str,
    db: &str,
    detail: Value,
    rows: i64,
    verdict: &str,
) -> Value {
    json!({
        "logged_at": now_rfc3339(),
        "task_id": ctx.get("task_id"),
        "agent_id": ctx.get("agent_id"),
        "purpose": ctx.get("purpose"),
        "op": op,
        "db": db,
        "detail": detail,
        "rows": rows,
        "verdict": verdict,
    })
}

/// The current UTC time as RFC 3339, without pulling in a date crate.
pub fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default();
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil-from-days (Howard Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

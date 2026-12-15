//! bantou-duck: a resident DuckDB process the bantou daemon drives over
//! stdin/stdout, one JSON object per line. See `bantou/README.md`.

pub mod db;
pub mod schema;
pub mod server;
pub mod untrusted;

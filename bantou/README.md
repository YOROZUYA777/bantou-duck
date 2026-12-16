# bantou-duck

A small resident program the [bantou](https://bantou.studio) daemon starts to
keep an encrypted local archive of channel messages (IM bots now; email, RSS
and webhooks later). It links DuckDB statically and
speaks JSON lines over stdin/stdout. Everything outside `bantou/` and
`.github/workflows/bantou-build.yml` on this branch is upstream DuckDB.

- `main` mirrors upstream DuckDB and is not built.
- `bantou` = a DuckDB release tag (now **v2.0.1**) + this directory. Upgrading
  DuckDB means rebasing onto the new tag and bumping the `duckdb` crate
  (`1.MMmmpp.x` ↔ DuckDB `vMM.mm.pp`).

Code in `bantou/` is MIT licensed (`bantou/LICENSE`); DuckDB keeps its own MIT
license (`/LICENSE`).

## Build

Needs cmake, ninja, a C++17 compiler, python3, Rust and
[vcpkg](https://github.com/microsoft/vcpkg) (for OpenSSL and curl).

```sh
export VCPKG_ROOT=~/vcpkg
bantou/scripts/build-duckdb.sh     # DuckDB + parquet, json, httpfs → bantou/dist/
cd bantou && cargo test --release
```

`httpfs` is linked only for its OpenSSL crypto: DuckDB's built-in mbedtls can
read encrypted files but refuses to write them securely. Network access stays
off at runtime.

After rebuilding `dist/`, run `cargo clean`: libduckdb-sys copies the static
library into its own rlib and will not notice the change.

Releases: push a tag `duck-<duckdb version>-<n>` (e.g. `duck-2.0.1-1`) on this
branch. CI builds Linux x86_64 (musl, fully static) and macOS arm64 and attaches
the tarballs with `SHA256SUMS`.

## Protocol

One JSON object per line each way. Every request has an `id`; the response
echoes it with `"ok": true` or `"ok": false, "error", "code"`. Responses can
arrive out of order. Writes to one database run in order on its writer thread;
queries run concurrently (4 at a time).

| op | fields | result |
|---|---|---|
| `hello` | | `version`, `protocol`, `duckdb` |
| `open` | `db`, `dir`, `key`, `kind` (`archive`\|`audit`) | creates or opens `<dir>/archive.duckdb` |
| `append` | `db`, `table`, `rows` | `appended` |
| `query` | `db`, `sql`, `params`, `max_rows`, `ctx` | `rows`, `truncated` |
| `query_untrusted` | `db`, `sql`, `max_rows`, `ctx`, `raw` | same; SQL is checked first |
| `flush` | `db`, `older_than_secs` (3600) | `flushed`, `tables` (rows per table) |
| `compact` | `db`, `day` (`YYYY-MM-DD`) | `compacted` |
| `export` | `db` | `dir` (a new `<dir>/export/<id>/` with one plain Parquet file per table, deduplicated), `tables` (rows per table); the caller moves it out |
| `close` | `db` | |
| `ping` / `shutdown` | | |

- `key`: base64 of 32 random bytes. It encrypts the database file and every
  Parquet file. It only ever travels over stdin.
- `ctx`: `{task_id, agent_id, purpose}`. When the database named `audit` is
  open, each query with a `ctx` (except `purpose: "daemon"`) is recorded there.
- Results are capped at 5000 rows and 8 MB (`truncated: true`); queries are
  interrupted after 30 s (`code: "timeout"`).

Error codes: `bad_request`, `not_open`, `forbidden`, `timeout`, `failed`.

## Storage

An archive keeps layers (protocol 2), each a staging table in the database
file that `flush` moves into its own encrypted, zstd Parquet directory:

| table | Parquet | one row per | what |
|---|---|---|---|
| `raw_events` | `raw/dt=…/` | `event_type, event_id` | the platform's event, `body` byte for byte; never changed |
| `messages` | `messages/conversation_id=…/dt=…/` | `event_type, event_id` (newest `parser_version`) | parsed from the raw layer; rebuilt when the parser changes |
| `annotations` | `annotations/dt=…/` | `id` | keep / drop, tags, score, summary, reason, who |
| `directory` | `directory/dt=…/` | `kind, external_id, name` | user and chat name snapshots |
| `assets` | `assets_index/dt=…/` | `event_id, source` (newest) | index of stored resources and their fetch status |

An audit database has one table, `audit` (`audit/dt=…/`). `compact` merges a
day's files per partition and drops duplicates by the table's key. Views:

- `all_<table>`: staging + Parquet, one row per key (the newest).
- `agent_messages`: one row per message and kind, without `sender_id`, with
  the latest judgement (`decision`, `tags`, `summary`).
- `agent_raw_events`: the raw layer, readable by `query_untrusted` only with
  `raw: true`, which the daemon grants per query.

## Sandbox

Each database runs in its own in-memory DuckDB instance, locked before any
request SQL runs:

- `allowed_directories` = the database's own `dir`, `enable_external_access = false`
- no extension install or autoload; `memory_limit = 512MB`, `threads = 2`
- `lock_configuration = true`, so SQL cannot undo any of it

`query_untrusted` (agent-written SQL) also has to parse as exactly one
`SELECT` that reads only `agent_*` views or its own CTEs, with no table
functions; `agent_raw_events` additionally needs `raw: true`.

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
| `query_untrusted` | `db`, `sql`, `max_rows`, `ctx` | same; SQL is checked first |
| `flush` | `db`, `older_than_secs` (3600) | `flushed` |
| `compact` | `db`, `day` (`YYYY-MM-DD`) | `compacted` |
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

```
<dir>/archive.duckdb                         encrypted; table messages = recent rows
<dir>/parquet/conversation_id=…/dt=…/part-*.parquet  encrypted, zstd, one partition per conversation and day
```

`flush` moves staging rows into Parquet; `compact` merges a day's files and
drops duplicates. Views:

- `all_messages`: staging + Parquet.
- `agent_messages`: the latest copy of each message, without `raw` and
  `sender_id`.

## Sandbox

Each database runs in its own in-memory DuckDB instance, locked before any
request SQL runs:

- `allowed_directories` = the database's own `dir`, `enable_external_access = false`
- no extension install or autoload; `memory_limit = 512MB`, `threads = 2`
- `lock_configuration = true`, so SQL cannot undo any of it

`query_untrusted` (agent-written SQL) also has to parse as exactly one
`SELECT` that reads only `agent_*` views or its own CTEs, with no table
functions.

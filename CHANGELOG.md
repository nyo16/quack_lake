# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.1] - 2026-12-24

### Fixed

- **`QuackLake.Extension.loaded?/2` alias handling**: Match both `extension_name` and DuckDB's `aliases` column (`list_contains(aliases, $1)`, case-insensitive) so aliased extension names such as `:sqlite` (`sqlite_scanner`), `:postgres` (`postgres_scanner`), `:mysql` (`mysql_scanner`), and `:s3` (`httpfs`) accurately report `true` once loaded.
- **`QuackLake.Extension.list/1`**: Include the `aliases` column from `duckdb_extensions()`.

## [0.3.0] - 2026-12-24

### Breaking Changes

- **Dropped Ecto adapters (`Ecto.Adapters.DuckDB`, `Ecto.Adapters.DuckLake`, `RawQuery`) and `:ecto_sql` dependency**: QuackLake is now laser-focused on easy DuckLake setup, shared-DB OTP pooling, querying, and lakehouse management.
- **Dropped optional `:jason` dependency; bumped minimum runtime to Elixir `~> 1.18` / Erlang/OTP 27+**: Uses native Elixir `JSON` from stdlib.
- **Upgraded to `duckdbex ~> 0.7.2` (DuckDB 2.0.x / DuckLake 1.1)**, `db_connection ~> 2.10`, `decimal ~> 2.0 or ~> 3.0`, `telemetry ~> 1.0`.
- **Replaced broken `QuackLake.Snapshot.query_at/3` with `table_at/4` and `with_snapshot/4`**: Uses valid DuckLake `AT (VERSION => ...)` / `AT (TIMESTAMP => ...)` and read-only snapshot attachments instead of invalid appended SQL.

### Added

- **Supervised OTP Lake (`use QuackLake.Lake, otp_app: :my_app`)**:
  - `QuackLake.Database` GenServer owning a single shared DuckDB `DatabaseInstance` paired with a `DBConnection` pool (`QuackLake.Pool.Protocol`) under a `:rest_for_one` supervisor.
  - Lake-bound facade (`query/2`, `query_one/2`, `execute/2`, `stream/2`, `transaction/2`, `with_appender/3`, `snapshots/0`, `current_snapshot/0`, `table_at/2`, `changes/4`, `checkpoint/0`, `health/1`, `tables/1`, `schemas/0`, `checkout/1`).
  - Automatic `USE <lake_name>`, automatic extension inference (`postgres`/`sqlite`/`mysql`/`httpfs`/`azure`), top-level `:metadata_schema` (`METADATA_SCHEMA`), and automatic PostgreSQL `META_SECRET` creation for `{:postgres, ...}` catalogs.
- **Full DuckLake 1.0 / 1.1 management modules**:
  - `QuackLake.Maintenance`: plain, composable `checkpoint/2`, `flush_inlined_data/3`, `merge_adjacent_files/3`, `rewrite_data_files/3`, `expire_snapshots/3`, `cleanup_old_files/3`, `delete_orphaned_files/3` (with `dry_run: true` previews).
  - `QuackLake.Options`: `list/2`, `set/4`, `apply/3` (global/schema/table scopes) and `apply_retry/2`.
  - `QuackLake.Inspect` & `QuackLake.Health`: `settings/2`, `table_info/2`, `files/3`, and aggregated `health/3` diagnostics.
  - `QuackLake.Transaction`: native NIF transactions, DuckLake commit attribution (`set_commit_message` with `author:`, `message:`, JSON-encoded `extra_info:`), and optimistic-concurrency conflict retry.
  - `QuackLake.IO`: zero-copy `add_data_files/4` (`ducklake_add_data_files`), `import_parquet/3`, `export_parquet/4`.
  - `QuackLake.Table`: `set_partitioned_by/3`, `reset_partitioned_by/2`, `set_sorted_by/3`, `reset_sorted_by/2`, `comment/3`, `comment_column/4`.
  - `QuackLake.Snapshot`: `current/2`, `last_committed/2`, `table_at/4`, `with_snapshot/4`, `insertions/6`, `deletions/6`, `changes_stream/6`.
  - `QuackLake.Appender.with_appender/4`: resource-safe bulk loading with `schema.table` support via `Duckdbex.appender/3` and lossless `Codec` encoding.
  - `QuackLake.Secret`: added `:r2`, `:postgres`, `:huggingface`, `provider: :credential_chain`, `session_token:`, `scope:`, `or_replace:`, `persistent:`, and automatic MinIO defaults for `http://` S3 endpoints.
  - `QuackLake.SQL` & `QuackLake.Codec`: centralized SQL quoting/escaping and `Duckdbex.column_types/1`-driven lossless decoding with zero-copy fast path.
  - `:telemetry` spans for `[:quack_lake, :query]` and `[:quack_lake, :maintenance]`.

### Fixed

- **NIF resource leaks & normal-scheduler GC stalls**: Explicitly calls `Duckdbex.release/1` on `close/1`, `disconnect/2`, after every query/stream/statement, and on appender/open error paths so native resources and DuckDB file locks are freed immediately on dirty I/O schedulers.
- **Silent 16-byte string/BLOB corruption**: Removed `<<_::128>>` UUID-guessing heuristics that silently corrupted 16-byte strings (e.g. `"alice@domain.com"`) and blobs on read and write.
- **DBConnection pool poisoning**: Fixed `handle_begin/2`, `handle_commit/2`, and `handle_rollback/2` to follow `DBConnection` 2.x return contracts using native `Duckdbex` transaction calls.
- **Global `System.put_env("HOME", ...)` race condition**: Replaced with native `Duckdbex.create_config/0` + `set_config_option(cfg, "home_directory", dir)` and writability checks.
- **SQL injection & secret log leaks**: All SQL builders now delegate to `QuackLake.SQL`; `QuackLake.Config` and `QuackLake.Config.Secret` redact sensitive fields in `Inspect`.
- **Statically linked baseline extensions**: Skips redundant `INSTALL`/`LOAD` for `core_functions`, `parquet`, `json`, and `icu` (statically linked in `duckdbex >= 0.7`), and tries `LOAD` before `INSTALL` for airgapped environments.
- **`QuackLake.Query.one/3` & `stream/3`**: `one/3` now uses `fetch_chunk/1` instead of materializing all rows; `stream/3` supports parameters, propagates errors, and releases cursors on early halt.
- **`QuackLake.Error`**: Implements `Exception.message/1` (surfacing DuckDB reasons) and structured `:type` classification (`:conflict`, `:not_found`, `:syntax`, etc.).

## [0.2.8] - 2026-02-18

### Added

- **Container support**: Automatic DuckDB home directory detection and fix for Docker/Kubernetes environments where `HOME=/nonexistent`
- **`home_directory` config option**: Configurable fallback directory for DuckDB extension caching and catalog operations
- `QuackLake.Connection.ensure_home_env/1` — fixes `HOME` env var before connection open
- `QuackLake.Connection.set_home_directory/2` — runs `SET home_directory` on connection after open

### Fixed

- **Pool size enforcement**: `Ecto.Adapters.DuckDB` now actually forces `pool_size: 1` (in `Ecto.Adapters.DuckDB.Connection.child_spec/1`). The previous `default_opts/2` was never called by Ecto, so repos booted with Ecto's default pool of 10 — each connection opening its own DuckDB instance of the same file, with writes invisible across connections. `Ecto.Adapters.DuckLake` now applies its documented default of `pool_size: 5` the same way
- **Iodata statements**: `QuackLake.DBConnection.Protocol` now converts iodata statements to binaries before calling duckdbex. Ecto builds DDL (e.g. the `schema_migrations` table) as iodata, which crashed `mix ecto.migrate` on the `is_binary` guard
- **Duplicate PRIMARY KEY in DDL**: `Ecto.Adapters.DuckDB.Connection` no longer emits both a column-level and a table-level `PRIMARY KEY` for `create table` (e.g. `schema_migrations`), which DuckDB rejects with "table has more than one primary key"
- **`insert/8` callback**: Implemented the 8-arity `insert` required by `Ecto.Adapters.SQL.Connection` (ecto_sql 3.14+), fixing `insert_all` raising `UndefinedFunctionError` while keeping the 7-arity schema `insert` path working
- **`exec!/2` error raising**: Raises `QuackLake.Error` instead of `Ecto.QueryError` without the required `:query` key, which masked the real error behind a `KeyError`

### Documentation

- Added "Container Deployment" section to README
- Added `docs/duckdb-home-directory-fix.md` reference guide

## [0.2.7] - 2026-02-14

### Added

- **Test App**: Full demo application (`test_app/`) showcasing connections, Ecto adapters, appender bulk inserts, extensions, lake management, time travel, secrets, and PostgreSQL scanner usage
- **UUID support**: Loaders/dumpers for `:binary_id`, `Ecto.UUID`, and `:uuid` types in DuckDB and DuckLake Ecto adapters, including appender bulk inserts
- **NaiveDatetime & DateTime encoding**: Proper type encoding for `NaiveDateTime` and `DateTime` in query parameters for both adapters
- **Value decoding**: `decode_value` for Decimal tuples and HUGEINT in raw SQL results; `encode_param` for Decimal, DateTime, UUID in query parameters
- **S3 secret options**: `url_style` option (`"vhost"` or `"path"`) for S3-compatible services like MinIO

### Fixed

- **ATTACH SQL generation**: Fixed `TYPE DUCKLAKE` being added when path starts with `ducklake:`, which caused DuckDB to double-parse the connection string and silently drop options like `DATA_PATH`
- **S3 endpoint normalization**: Strip `http://` or `https://` scheme from endpoint URLs since DuckDB expects `host:port` only
- **`prepare_execute` pattern match**: Handle `DBConnection.execute/4` return correctly in both Protocol and LakeProtocol
- **`lake_exists?`**: Assume remote paths (S3/Azure/GCS) exist instead of failing on file checks
- **Test cleanup**: Fix race condition with `try/catch` on `GenServer.stop`

### Changed

- Bumped dependencies (duckdbex)
- Improved ATTACH SQL builder to conditionally include TYPE and DATA_PATH options

## [0.2.5] - 2025-01-31

### Added

- **Docker Compose Infrastructure**: PostgreSQL 16 and MinIO services for local development and testing
  - PostgreSQL as DuckLake metadata catalog backend
  - MinIO as S3-compatible object storage for lake data
  - Auto-initialization of test bucket on startup

- **Configuration Files**: Environment-specific configs (`config/config.exs`, `dev.exs`, `test.exs`, `runtime.exs`)

- **Comprehensive Test Suite**:
  - 95 unit tests for Config, Extension, Secret, Attach, and Error modules
  - Integration tests for PostgreSQL catalog operations
  - Integration tests for MinIO/S3 storage (Parquet read/write, secrets)
  - Integration tests for DuckLake lifecycle (create, write, query, time travel, transactions)
  - Ecto adapter integration tests for both DuckDB and DuckLake adapters

- **Test Support Modules**:
  - `QuackLake.Test.DockerHelper` - Service health checks and connection string builders
  - `QuackLake.Test.MinioHelper` - S3 secret setup and unique path generation
  - `QuackLake.DataCase` - ExUnit case template for tests requiring Docker services

- **New Config Options**:
  - `lake_name` - Custom alias for attached DuckLake (overrides auto-generated name from path)
  - `data_path` - Now properly captured and used for DuckLake S3/local data storage

- **Mix Aliases**:
  - `mix test.unit` - Run unit tests only
  - `mix test.integration` - Run integration tests (requires Docker)
  - `mix test.all` - Run all tests including integration

### Fixed

- **`data_path` config option**: Was not being captured in the Config struct or passed to `maybe_attach_lake/2`
- **`handle_execute/4` return value**: Now correctly returns 4-tuple `{:ok, query, result, state}` as DBConnection expects
- **`RawQuery.exec/2`**: Now correctly extracts result from DBConnection's 3-tuple `{:ok, query, result}` response

### Changed

- Updated `mix.exs` with `elixirc_paths/1` for test support modules
- Updated `test/test_helper.exs` to exclude integration tests by default (run with `INTEGRATION=true`)

### Documentation

- Added Development section to README with Docker setup instructions
- Documented all DuckLake adapter options in a table
- Added test directory structure overview

## [0.2.0] - 2025-01-30

### Added

- Ecto adapters: `Ecto.Adapters.DuckDB` and `Ecto.Adapters.DuckLake`
- PostgreSQL/RDS as DuckLake metadata catalog support
- Supervised connection example
- Cloud storage credentials (S3, Azure, GCS, R2, HuggingFace)
- High-performance Appender API for bulk inserts
- Time travel queries

### Changed

- Initial public release with full API

[0.2.8]: https://github.com/nyo16/quack_lake/compare/v0.2.7...v0.2.8
[0.2.7]: https://github.com/nyo16/quack_lake/compare/v0.2.5...v0.2.7
[0.2.5]: https://github.com/nyo16/quack_lake/compare/v0.2.0...v0.2.5
[0.2.0]: https://github.com/nyo16/quack_lake/releases/tag/v0.2.0

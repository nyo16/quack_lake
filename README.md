# QuackLake

[![CI](https://github.com/nyo16/quack_lake/actions/workflows/ci.yml/badge.svg)](https://github.com/nyo16/quack_lake/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/quack_lake.svg)](https://hex.pm/packages/quack_lake)
[![Docs](https://img.shields.io/badge/hex-docs-blue.svg)](https://hexdocs.pm/quack_lake)

An Elixir library for easy [DuckLake](https://ducklake.select/) setup, shared-DB OTP pooling, querying, and lakehouse management — powered by **DuckDB 2.0** and **DuckLake 1.1** (`duckdbex ~> 0.7.2`).

DuckLake is DuckDB's open data lakehouse format that brings ACID transactions, time travel, change data capture (CDC), schema/partition evolution, and Parquet lifecycle management to your data lake using any SQL database (DuckDB, SQLite, PostgreSQL, MySQL) as the metadata catalog.

## Requirements

- **Elixir** `~> 1.18` / **Erlang/OTP** `27+` (uses native Elixir `JSON`)

## Installation

Add `quack_lake` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:quack_lake, "~> 0.3.0"}
  ]
end
```

---

## Quick Start

QuackLake supports two complementary styles that share the exact same configuration, codec, and SQL engine:

1. **Supervised OTP Lake (`use QuackLake.Lake`)** — Recommended for Phoenix/OTP applications. Owns **one shared DuckDB `DatabaseInstance`** and a `DBConnection` pool of lightweight connections (`strategy: :rest_for_one`).
2. **Functional Connection API (`QuackLake.open/1`)** — Zero-process direct API for scripts, Livebooks, Mix tasks, or custom supervision.

### 1. Supervised OTP Lake (`use QuackLake.Lake`)

Define your lake module:

```elixir
defmodule MyApp.Lake do
  use QuackLake.Lake, otp_app: :my_app
end
```

Add it to your supervision tree in `lib/my_app/application.ex`:

```elixir
children = [
  MyApp.Lake
]
```

Configure it per environment:

```elixir
# config/dev.exs — Local DuckDB catalog + local Parquet files
config :my_app, MyApp.Lake,
  catalog: "priv/analytics.ducklake",
  lake_name: "lake",
  pool_size: 4,
  options: [
    parquet_compression: "zstd",
    data_inlining_row_limit: 50
  ]
```

```elixir
# config/runtime.exs — Production PostgreSQL catalog + S3 (AWS IAM credential chain)
config :my_app, MyApp.Lake,
  catalog: {:postgres,
    host: System.fetch_env!("POSTGRES_HOST"),
    port: String.to_integer(System.get_env("POSTGRES_PORT", "5432")),
    database: System.fetch_env!("POSTGRES_DB"),
    user: System.fetch_env!("POSTGRES_USER"),
    password: System.fetch_env!("POSTGRES_PASSWORD"),
    sslmode: "require"
  },
  lake_name: "lake",
  metadata_schema: "ducklake",
  data_path: "s3://#{System.fetch_env!("DUCKLAKE_S3_BUCKET")}/lake/",
  secrets: [
    {:s3_iam, [type: :s3, provider: :credential_chain, region: System.get_env("AWS_REGION", "us-east-1")]}
  ],
  attach_opts: [encrypted: true],
  options: [
    parquet_compression: "zstd",
    data_inlining_row_limit: 100,
    target_file_size: "512MB",
    expire_older_than: "30 days",
    delete_older_than: "7 days"
  ],
  retry: [max_retry_count: 10, retry_wait_ms: 100, retry_backoff: 1.5],
  duckdb: [threads: 4, memory_limit: "2GB"],
  pool_size: 4
```

> When `catalog: {:postgres, ...}` is used, QuackLake automatically ensures the `postgres` extension, creates a DuckDB `POSTGRES` secret, and attaches with `META_SECRET` — so credentials are never embedded in `ATTACH` SQL strings or leaked in logs.

Query, transact, bulk-load, and manage your lake directly through `MyApp.Lake`:

```elixir
# DDL & DML (USE <lake_name> is applied automatically on every pooled connection)
MyApp.Lake.execute!("""
  CREATE TABLE IF NOT EXISTS events (
    id INTEGER,
    kind VARCHAR,
    amount DECIMAL(18, 2),
    payload JSON,
    occurred_at TIMESTAMPTZ
  )
""")

# Transactions with DuckLake commit attribution & optimistic-concurrency conflict retry
{:ok, :inserted} =
  MyApp.Lake.transaction(
    [
      author: "ingest-worker",
      message: "Load batch 42",
      extra_info: %{batch_id: 42},
      retry: [max_attempts: 5, base_delay_ms: 50]
    ],
    fn conn ->
      QuackLake.execute!(
        conn,
        "INSERT INTO events VALUES ($1, $2, $3, $4, $5)",
        [1, "purchase", Decimal.new("49.99"), ~s({"sku":"abc"}), ~U[2026-12-24 10:00:00Z]]
      )

      :inserted
    end
  )

# Positional or named parameters; lossless type-aware decoding
rows = MyApp.Lake.query!("SELECT * FROM events WHERE id = $1", [1])
row  = MyApp.Lake.query_one!("SELECT * FROM events WHERE id = $id", %{"id" => 1})
# => %{"id" => 1, "kind" => "purchase", "amount" => Decimal.new("49.99"), "payload" => %{"sku" => "abc"}, "occurred_at" => ~U[2026-12-24 10:00:00Z]}

# Lazy, pull-based chunked streaming (automatically releases cursor & connection even on Enum.take)
MyApp.Lake.stream("SELECT * FROM events ORDER BY id")
|> Stream.take(1_000)
|> Enum.to_list()

# Safe bulk loading inside an exclusively checked-out pool connection
{:ok, :loaded} =
  MyApp.Lake.with_appender("events", fn appender ->
    :ok =
      QuackLake.Appender.append_rows(appender, [
        [2, "click", Decimal.new("0.00"), ~s({"page":"/"}), ~U[2026-12-24 10:01:00Z]],
        [3, "refund", Decimal.new("-10.00"), ~s({"reason":"dup"}), ~U[2026-12-24 10:02:00Z]]
      ])

    :loaded
  end)

# Time travel, CDC, maintenance & health diagnostics
{:ok, snaps}   = MyApp.Lake.snapshots()
{:ok, snap}    = MyApp.Lake.current_snapshot()
{:ok, old}     = MyApp.Lake.table_at("events", version: snap)
{:ok, changes} = MyApp.Lake.changes("main", "events", 1, snap)
:ok            = MyApp.Lake.checkpoint()
{:ok, health}  = MyApp.Lake.health(check_orphans: true)
```

### 2. Functional Connection API (`QuackLake.open/1`)

All declarative options work identically with standalone connections:

```elixir
{:ok, conn} =
  QuackLake.open(
    catalog: "my_lake.ducklake",
    lake_name: "my_lake",
    options: [parquet_compression: "zstd"]
  )

:ok = QuackLake.execute(conn, "CREATE TABLE users (id INT, name VARCHAR)")
:ok = QuackLake.execute(conn, "INSERT INTO users VALUES ($1, $2)", [1, "Alice"])
{:ok, rows} = QuackLake.query(conn, "SELECT * FROM users")
{:ok, snaps} = QuackLake.snapshots(conn, "my_lake")

# Explicitly release native NIF resources & file locks on a dirty I/O scheduler
:ok = QuackLake.close(conn)
```

---

## Configuration Reference

All options work in both `config :my_app, MyApp.Lake, ...` and `QuackLake.open/1` (or `QuackLake.Config.new/1`):

| Option | Type | Default | Description |
|---|---|---|---|
| `:catalog` | `String.t()` or tuple | `nil` | Primary DuckLake catalog: `"file.ducklake"`, `{:local, path}`, `{:sqlite, path}`, `{:postgres, opts}`, or `{:mysql, opts}` |
| `:lake_name` | `String.t()` / `atom()` | `"lake"` (when `:catalog` set) | Alias used for `ATTACH ... AS` and `USE` |
| `:data_path` | `String.t()` | `nil` | Parquet storage path (local dir, `s3://`, `r2://`, `gs://`, `az://`) |
| `:metadata_schema` | `String.t()` | `nil` | Catalog DB schema for DuckLake metadata tables (`METADATA_SCHEMA`, e.g. non-`public` Postgres schema) |
| `:attach_opts` | `keyword()` | `[]` | Extra DuckLake `ATTACH` options (`:encrypted`, `:read_only`, `:override_data_path`, `:metadata_catalog`, `:meta_secret`, `:snapshot_version`, `:snapshot_time`, `:automatic_migration`, `:ducklake_version`, `:data_inlining_row_limit`, `:write_deletion_vectors`) |
| `:use_lake` | `boolean()` | `true` (when `:catalog` set) | Run `USE <lake_name>` on each connection |
| `:secrets` | `[{name, opts}]` | `[]` | DuckDB storage/catalog secrets (redacted in `Inspect`) |
| `:extensions` | `[atom() \| {atom(), opts}]` | `[]` | Extra DuckDB extensions (`httpfs`, `postgres`, `sqlite`, `mysql`, `azure` are inferred automatically when needed) |
| `:attach` | `[{path, opts}]` | `[]` | Additional databases/lakes to attach |
| `:options` | `keyword()` / `map()` | `[]` | DuckLake catalog options applied on startup via `QuackLake.Options.apply/3` |
| `:retry` | `keyword()` | `[]` | Session optimistic-concurrency settings (`:max_retry_count`, `:retry_wait_ms`, `:retry_backoff`) |
| `:duckdb` | `keyword()` / `map()` | `[]` | Native DuckDB `DBConfig` options (`threads`, `memory_limit`, `temp_directory`, `access_mode`, etc.) |
| `:home_directory` | `String.t()` | auto-detected | Override DuckDB home directory (writable dir check; falls back to `System.tmp_dir!()`) |
| `:pool_size` | `pos_integer()` | `4` | `DBConnection` pool size for `use QuackLake.Lake` (all workers share 1 DuckDB `DatabaseInstance`) |
| `:path` | `String.t()` | `nil` (`:memory:`) | Optional host DuckDB file path |

---

## Managing Your DuckLake

### Maintenance (`QuackLake.Maintenance`)

Plain, composable functions designed to run on demand or inside your existing scheduler (Oban, Quantum, cron, or Mix tasks):

```elixir
alias QuackLake.Maintenance

# Full 6-step DuckLake CHECKPOINT (flush -> expire -> merge -> rewrite -> cleanup -> orphans)
:ok = Maintenance.checkpoint(conn, "lake")

# Granular steps
{:ok, flushed} = Maintenance.flush_inlined_data(conn, "lake", table: "events")
{:ok, merged}  = Maintenance.merge_adjacent_files(conn, "lake", table: "events", max_compacted_files: 50)
{:ok, rewrote} = Maintenance.rewrite_data_files(conn, "lake", table: "events", delete_threshold: 0.5)

# Always preview destructive operations with dry_run: true first
{:ok, preview} = Maintenance.expire_snapshots(conn, "lake", older_than: ~U[2026-01-01 00:00:00Z], dry_run: true)
{:ok, old}     = Maintenance.cleanup_old_files(conn, "lake", cleanup_all: true, dry_run: true)
{:ok, orphans} = Maintenance.delete_orphaned_files(conn, "lake", cleanup_all: true, dry_run: true)
```

Example wiring into an **Oban** scheduled worker:

```elixir
defmodule MyApp.Workers.LakeMaintenanceWorker do
  use Oban.Worker, queue: :maintenance, max_attempts: 3

  @impl Oban.Worker
  def perform(_job) do
    MyApp.Lake.checkpoint()
  end
end
```

### Options & Policies (`QuackLake.Options`)

Configure global, schema, or per-table policies:

```elixir
QuackLake.Options.set(conn, "lake", :parquet_compression, "zstd")
QuackLake.Options.set(conn, "lake", :data_inlining_row_limit, 100, schema: "main", table_name: "events")
QuackLake.Options.set(conn, "lake", :auto_compact, false, schema: "raw")
{:ok, active} = QuackLake.Options.list(conn, "lake")
```

### Inspection & Health Diagnostics (`QuackLake.Inspect`, `QuackLake.Health`)

```elixir
{:ok, settings} = QuackLake.Inspect.settings(conn, "lake")
{:ok, tables}   = QuackLake.Inspect.table_info(conn, "lake")
{:ok, files}    = QuackLake.Inspect.files(conn, "lake", "events", schema: "main")
{:ok, health}   = QuackLake.Inspect.health(conn, "lake", check_orphans: true)
# => %QuackLake.Health{
#      lake: "lake",
#      table_count: 3,
#      snapshot_count: 14,
#      data_file_count: 42,
#      delete_file_count: 2,
#      total_data_bytes: 18_432_000,
#      small_file_count: 5,
#      orphan_file_count: 0,
#      tables: [...]
#    }
```

### Time Travel & Change Data Capture (`QuackLake.Snapshot`)

```elixir
alias QuackLake.Snapshot

{:ok, snap} = Snapshot.current(conn, "lake")
{:ok, last} = Snapshot.last_committed(conn, "lake")

# Single-table time travel using DuckLake's AT (VERSION => ...) / AT (TIMESTAMP => ...)
{:ok, rows} =
  Snapshot.table_at(conn, "lake", "events",
    version: snap,
    columns: [:id, :kind, :amount],
    where: "amount > $1",
    params: [Decimal.new("10.00")],
    order_by: "id ASC",
    limit: 50
  )

{:ok, rows} = Snapshot.table_at(conn, "lake", "events", timestamp: ~U[2026-06-01 00:00:00Z])

# Arbitrary multi-table SQL at a snapshot (PostgreSQL/SQLite/MySQL or unattached local catalogs)
{:ok, report} =
  Snapshot.with_snapshot(conn, "lake", [version: snap], fn snap_lake ->
    QuackLake.query(conn, "SELECT count(*) AS total FROM #{snap_lake}.events")
  end)

# Change Data Capture between snapshot IDs or timestamps (supports DuckLake 1.1 nested schemas)
{:ok, changes}    = Snapshot.changes(conn, "lake", "main", "events", 1, 5)
{:ok, insertions} = Snapshot.insertions(conn, "lake", "main", "events", 1, 5)
{:ok, deletions}  = Snapshot.deletions(conn, "lake", "main", "events", 1, 5)

# Lazy streaming CDC for large windows
Snapshot.changes_stream(conn, "lake", "main", "events", 1, 5) |> Enum.to_list()
```

### Cloud & Catalog Secrets (`QuackLake.Secret`)

Supports S3, MinIO/LocalStack, Cloudflare R2, GCS, Azure, PostgreSQL (`META_SECRET`), HuggingFace, `provider: :credential_chain`, `session_token:`, `scope:`, `or_replace:`, and `persistent:`:

```elixir
# AWS IAM / ECS / EKS credential chain
:ok = QuackLake.Secret.create_s3(conn, "aws", provider: :credential_chain, region: "us-east-1")

# MinIO (http:// scheme stripped; use_ssl: false and url_style: "path" inferred automatically)
:ok = QuackLake.Secret.create_s3(conn, "minio",
  key_id: "minioadmin",
  secret: "minioadmin123",
  endpoint: "http://localhost:9000"
)

# Cloudflare R2
:ok = QuackLake.Secret.create_r2(conn, "r2", key_id: "...", secret: "...", account_id: "...")

# PostgreSQL metadata secret (for ATTACH ... META_SECRET)
:ok = QuackLake.Secret.create_postgres(conn, "pg_meta",
  host: "db.internal",
  database: "ducklake",
  user: "app",
  password: "secret"
)
```

### Zero-Copy Onboarding, Parquet I/O & Table Layout (`QuackLake.IO`, `QuackLake.Table`)

```elixir
# Zero-copy register existing Parquet files into DuckLake (DuckLake takes ownership of registered files)
:ok = QuackLake.IO.add_data_files(conn, "lake", "events", "s3://bucket/incoming/*.parquet")

# Export / Import Parquet
:ok = QuackLake.IO.export_parquet(conn, "lake.events", "/tmp/events.parquet", compression: :zstd)
:ok = QuackLake.IO.import_parquet(conn, "lake.events", "/tmp/events.parquet")

# DuckLake 1.1 partitioning, sorting & transactional comments
:ok = QuackLake.Table.set_partitioned_by(conn, "lake.events", [:tenant_id, {:year, :ts}, {:bucket, 16, :user_id}])
:ok = QuackLake.Table.set_sorted_by(conn, "lake.events", [{:ts, :desc, :nulls_last}])
:ok = QuackLake.Table.comment(conn, "lake.events", "Application events")
:ok = QuackLake.Table.comment_column(conn, "lake.events", :payload, "Raw JSON payload")
```

### Catalog Migration (DuckLake 1.0 → 1.1)

DuckLake 1.1 reads and writes 1.0 catalogs as-is. When you're ready to opt into a catalog schema upgrade:

```elixir
:ok = QuackLake.Lake.migrate(conn, "lake", catalog, data_path: "s3://my-bucket/lake/")
```

---

## Type Mapping (`QuackLake.Codec`)

Result decoding uses `Duckdbex.column_types/1` (taking a zero-copy fast path when no column requires conversion):

| DuckDB Type | Elixir Decoded Type | Elixir Parameter Input |
|---|---|---|
| `INTEGER`, `BIGINT`, `SMALLINT`, `TINYINT`, unsigned | `integer()` | `integer()` |
| `HUGEINT`, `UHUGEINT` | `integer()` | `integer()` (auto-encoded via `integer_to_hugeint/1` when > 64-bit) |
| `FLOAT`, `DOUBLE` | `float()` \| `:infinity` \| `:"-infinity"` \| `:nan` | `float()` \| sentinel atom |
| `DECIMAL(p, s)` (narrow & wide) | `%Decimal{}` | `%Decimal{}` (lossless string binding) |
| `VARCHAR`, `UUID`, `BLOB` | `binary()` (16-byte values never mangled) | `binary()` |
| `BOOLEAN` | `boolean()` | `boolean()` |
| `DATE` | `%Date{}` \| `:infinity` \| `:"-infinity"` | `%Date{}` |
| `TIME` | `%Time{}` | `%Time{}` |
| `TIMESTAMP`, `TIMESTAMP_S/MS/NS` | `%NaiveDateTime{}` \| sentinel | `%NaiveDateTime{}` |
| `TIMESTAMPTZ`, `TIMESTAMPTZ_NS` | `%DateTime{}` (`Etc/UTC`) \| sentinel | `%DateTime{}` (shifted to UTC) |
| `JSON` | Decoded via native Elixir `JSON` (`map()` / `list()` / scalar) | JSON `binary()` |
| `LIST`, `ARRAY`, `STRUCT`, `MAP`, `TUPLE` | Recursively decoded Elixir collections | Elixir `list()` / `map()` |

---

## Error Handling, Telemetry & Containers

- **Structured Errors (`QuackLake.Error`):** Every error carries `:type` (`:conflict`, `:not_found`, `:syntax`, `:extension`, `:connection`, `:io`, `:constraint`, `:invalid_argument`, `:transaction`, `:unknown`), `:reason`, and `:sql`. Detect DuckLake optimistic-concurrency conflicts with `QuackLake.Error.conflict?/1`.
- **Telemetry:** Emits standard `:telemetry.span/3` events:
  - `[:quack_lake, :query, :start | :stop | :exception]` (metadata: `%{sql: binary()}`)
  - `[:quack_lake, :maintenance, :start | :stop | :exception]` (metadata: `%{operation: atom(), lake: binary()}`)
- **Containers (Docker / Kubernetes):** QuackLake checks directory writability (`:home_directory` → `DUCKDB_HOME` → `HOME` → `System.tmp_dir!()`) and passes `home_directory` natively via `Duckdbex.create_config/0` + `set_config_option/3` — never mutating global `System.put_env("HOME", ...)`.

---

## Upgrading from v0.2.x to v0.3.0

1. **Elixir / OTP:** Bump to Elixir `~> 1.18` / OTP `27+`; remove `:jason` if it was only added for QuackLake.
2. **Ecto Adapters Removed:** Replace `Ecto.Adapters.DuckLake` / `Ecto.Adapters.DuckDB` repos with `use QuackLake.Lake, otp_app: :my_app` (see Quick Start above).
3. **Time Travel:** Replace `QuackLake.query_at(conn, sql, opts)` with `QuackLake.table_at(conn, lake, table, opts)` (single table) or `QuackLake.with_snapshot(conn, lake, opts, fn snap_lake -> ... end)` (arbitrary SQL).
4. **Explicit Cleanup:** Call `QuackLake.close(conn)` on standalone connections when done (supervised `use QuackLake.Lake` handles lifecycle automatically).

---

## Testing & Local Quality Checks

```bash
# Unit + local DuckDB 2.0 / DuckLake 1.1 tests (no Docker required)
mix test

# Full suite including PostgreSQL + MinIO Docker integration tests
docker compose up -d
mix test.all

# Local CI checks
mix compile --warnings-as-errors
mix format --check-formatted
mix credo --strict
mix dialyzer
mix test --cover
mix docs --warnings-as-errors
```

## License

Apache-2.0 — see [LICENSE](LICENSE).

# QuackLake

An Elixir library for easy [DuckLake](https://ducklake.select/) setup, pooling, access, and management — powered by DuckDB 2.0 and DuckLake 1.1 (`duckdbex ~> 0.7.2`).

DuckLake is DuckDB's open data lakehouse format that brings ACID transactions, time travel, change data capture (CDC), schema/partition evolution, and Parquet data management to your data lake using any SQL database (DuckDB, SQLite, PostgreSQL, MySQL) as the metadata catalog.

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

## Two Ways to Use QuackLake

### 1. Supervised OTP Lake (`use QuackLake.Lake`) — Recommended for Applications

Owns **one shared DuckDB `DatabaseInstance`** and a `DBConnection` pool of lightweight connections (`strategy: :rest_for_one`):
- One native DuckDB thread pool and buffer pool (no per-worker memory/thread multiplication)
- Zero local `.ducklake` file-lock contention across pool workers
- Clean shutdown releasing all native NIF resources via `Duckdbex.release/1` on dirty I/O schedulers

```elixir
defmodule MyApp.Lake do
  use QuackLake.Lake, otp_app: :my_app
end
```

Add to your supervision tree:

```elixir
children = [
  MyApp.Lake
]
```

Configure in `config/runtime.exs`:

```elixir
# Local dev (DuckDB file catalog + local Parquet files)
config :my_app, MyApp.Lake,
  catalog: "priv/analytics.ducklake",
  lake_name: "lake",
  pool_size: 4

# Production (PostgreSQL catalog via META_SECRET + S3 with AWS IAM credential chain)
config :my_app, MyApp.Lake,
  catalog: {:postgres,
    host: System.fetch_env!("POSTGRES_HOST"),
    database: System.fetch_env!("POSTGRES_DB"),
    user: System.fetch_env!("POSTGRES_USER"),
    password: System.fetch_env!("POSTGRES_PASSWORD")
  },
  lake_name: "lake",
  data_path: "s3://my-bucket/lake/",
  secrets: [
    {:s3_iam, [type: :s3, provider: :credential_chain, region: "us-east-1"]}
  ],
  attach_opts: [encrypted: true],
  options: [
    parquet_compression: "zstd",
    data_inlining_row_limit: 100,
    expire_older_than: "30 days",
    delete_older_than: "7 days"
  ],
  duckdb: [threads: 4, memory_limit: "2GB"],
  pool_size: 4
```

Use your lake directly:

```elixir
MyApp.Lake.execute!("CREATE TABLE IF NOT EXISTS events (id INT, kind VARCHAR, amount DECIMAL(18, 2))")

# Transactions with DuckLake commit attribution & conflict retry
{:ok, :ok} =
  MyApp.Lake.transaction([author: "ingest-worker", message: "load batch", retry: true], fn conn ->
    QuackLake.execute!(conn, "INSERT INTO events VALUES ($1, $2, $3)", [1, "purchase", Decimal.new("49.99")])
    :ok
  end)

# Lossless, type-aware queries (DECIMAL -> %Decimal{}, DATE -> %Date{}, TIMESTAMPTZ -> %DateTime{}, JSON -> map/list)
rows = MyApp.Lake.query!("SELECT * FROM events WHERE id = $1", [1])
row  = MyApp.Lake.query_one!("SELECT * FROM events WHERE id = $id", %{"id" => 1})

# Lazy chunked streaming with automatic cursor & connection cleanup
MyApp.Lake.stream("SELECT * FROM events")
|> Stream.take(1_000)
|> Enum.to_list()

# Safe bulk loading inside a checked-out connection
{:ok, :done} =
  MyApp.Lake.with_appender("events", fn appender ->
    :ok = QuackLake.Appender.append_rows(appender, [[2, "click", Decimal.new("0.00")]])
    :done
  end)

# Time travel, CDC, maintenance & health diagnostics
{:ok, snaps}   = MyApp.Lake.snapshots()
{:ok, old}     = MyApp.Lake.table_at("events", version: 2)
{:ok, changes} = MyApp.Lake.changes("main", "events", 1, 3)
:ok            = MyApp.Lake.checkpoint()
{:ok, health}  = MyApp.Lake.health(check_orphans: true)
```

### 2. Functional Connection API (`QuackLake.open/1`)

For scripts, Livebooks, Mix tasks, or custom supervision:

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

# Explicitly release native NIF resources & file locks on a dirty I/O scheduler
:ok = QuackLake.close(conn)
```

## Features

### DuckLake 1.0 / 1.1 Maintenance (`QuackLake.Maintenance`)

Plain, composable functions designed to be called directly or wired into Oban, Quantum, or cron:

```elixir
alias QuackLake.Maintenance

# Full 6-step DuckLake CHECKPOINT
:ok = Maintenance.checkpoint(conn, "lake")

# Granular steps
{:ok, _} = Maintenance.flush_inlined_data(conn, "lake", table: "events")
{:ok, _} = Maintenance.merge_adjacent_files(conn, "lake", table: "events", max_compacted_files: 50)
{:ok, _} = Maintenance.rewrite_data_files(conn, "lake", table: "events", delete_threshold: 0.5)

# Safe dry-run previews before destructive expiration / cleanup
{:ok, preview} = Maintenance.expire_snapshots(conn, "lake", older_than: ~U[2026-01-01 00:00:00Z], dry_run: true)
{:ok, old}     = Maintenance.cleanup_old_files(conn, "lake", cleanup_all: true, dry_run: true)
{:ok, orphans} = Maintenance.delete_orphaned_files(conn, "lake", cleanup_all: true, dry_run: true)
```

### Options & Policies (`QuackLake.Options`)

```elixir
QuackLake.Options.set(conn, "lake", :parquet_compression, "zstd")
QuackLake.Options.set(conn, "lake", :data_inlining_row_limit, 100, schema: "main", table_name: "events")
{:ok, active_options} = QuackLake.Options.list(conn, "lake")
```

### Inspection & Health Diagnostics (`QuackLake.Inspect`)

```elixir
{:ok, settings} = QuackLake.Inspect.settings(conn, "lake")
{:ok, tables}   = QuackLake.Inspect.table_info(conn, "lake")
{:ok, files}    = QuackLake.Inspect.files(conn, "lake", "events", schema: "main")
{:ok, health}   = QuackLake.Inspect.health(conn, "lake", check_orphans: true)
# => %QuackLake.Health{table_count: ..., snapshot_count: ..., data_file_count: ..., small_file_count: ..., ...}
```

### Time Travel & Change Data Capture (`QuackLake.Snapshot`)

```elixir
alias QuackLake.Snapshot

{:ok, snap} = Snapshot.current(conn, "lake")
{:ok, rows} = Snapshot.table_at(conn, "lake", "events", version: snap, where: "id > $1", params: [10])
{:ok, rows} = Snapshot.table_at(conn, "lake", "events", timestamp: ~U[2026-06-01 00:00:00Z])

# Arbitrary multi-table SQL at a snapshot (PostgreSQL/SQLite/MySQL or unattached local catalogs)
{:ok, report} =
  Snapshot.with_snapshot(conn, "lake", [version: snap], fn snap_lake ->
    QuackLake.query(conn, "SELECT count(*) AS total FROM #{snap_lake}.events")
  end)

# CDC between snapshots or timestamps
{:ok, changes}    = Snapshot.changes(conn, "lake", "main", "events", 1, 5)
{:ok, insertions} = Snapshot.insertions(conn, "lake", "main", "events", 1, 5)
{:ok, deletions}  = Snapshot.deletions(conn, "lake", "main", "events", 1, 5)
Snapshot.changes_stream(conn, "lake", "main", "events", 1, 5) |> Enum.to_list()
```

### Cloud & Catalog Secrets (`QuackLake.Secret`)

Supports S3, MinIO (auto-strips `http://` and defaults `use_ssl: false, url_style: "path"`), Cloudflare R2, GCS, Azure, PostgreSQL (`META_SECRET`), HuggingFace, `provider: :credential_chain`, `session_token`, `scope`, `or_replace`, and `persistent`:

```elixir
# AWS IAM / ECS / EKS credential chain
:ok = QuackLake.Secret.create_s3(conn, "aws", provider: :credential_chain, region: "us-east-1")

# MinIO (http:// scheme stripped; use_ssl: false and url_style: "path" inferred automatically)
:ok = QuackLake.Secret.create_s3(conn, "minio",
  key_id: "minioadmin",
  secret: "minioadmin123",
  endpoint: "http://localhost:9000"
)

# PostgreSQL metadata catalog secret (no password in ATTACH SQL)
:ok = QuackLake.Secret.create_postgres(conn, "pg_meta",
  host: "db.internal",
  database: "ducklake",
  user: "app",
  password: "secret"
)
```

### Zero-Copy File Onboarding, Parquet I/O & Table Layout (`QuackLake.IO`, `QuackLake.Table`)

```elixir
# Register existing Parquet files without copying (DuckLake takes ownership of registered files)
:ok = QuackLake.IO.add_data_files(conn, "lake", "events", "s3://bucket/incoming/*.parquet")

# Export / Import Parquet
:ok = QuackLake.IO.export_parquet(conn, "lake.events", "/tmp/events.parquet", compression: :zstd)
:ok = QuackLake.IO.import_parquet(conn, "lake.events", "/tmp/events.parquet")

# DuckLake 1.1 partitioning, sorting & transactional comments
:ok = QuackLake.Table.set_partitioned_by(conn, "lake.events", [:tenant_id, {:year, :ts}, {:bucket, 16, :user_id}])
:ok = QuackLake.Table.set_sorted_by(conn, "lake.events", [{:ts, :desc, :nulls_last}])
:ok = QuackLake.Table.comment(conn, "lake.events", "Application events")
```

### Container Deployment & Telemetry

- **Containers (Docker / Kubernetes):** QuackLake detects writable home directories (`:home_directory` → `DUCKDB_HOME` → `HOME` → `System.tmp_dir!()`) and passes `home_directory` natively through `Duckdbex.create_config/0` + `set_config_option/3` — never mutating global `System.put_env("HOME", ...)`.
- **Telemetry:** Emits standard `:telemetry.span/3` events for `[:quack_lake, :query]` and `[:quack_lake, :maintenance]`.

## Testing

```bash
# Unit + local DuckDB 2.0 / DuckLake 1.1 tests (no Docker required)
mix test

# Full suite including PostgreSQL + MinIO Docker integration tests
docker compose up -d
mix test.all
```

## License

Apache-2.0 — see [LICENSE](LICENSE).

defmodule QuackLake do
  @moduledoc """
  Elixir library for easy [DuckLake](https://ducklake.select/) setup, pooling,
  access, and management (DuckDB 2.0 / DuckLake 1.1).

  QuackLake offers two complementary ways to work with DuckLake:

  1. **Supervised OTP Lake (`use QuackLake.Lake`)** — Recommended for applications.
     Owns a single shared DuckDB `DatabaseInstance` and a `DBConnection` pool of
     lightweight connections (`strategy: :rest_for_one`).
  2. **Functional Connection API (`QuackLake.open/1`)** — Zero-process direct API
     for scripts, Livebooks, Mix tasks, or custom process architectures.

  ## Supervised Lake Quick Start

      defmodule MyApp.Lake do
        use QuackLake.Lake, otp_app: :my_app
      end

      # config/runtime.exs
      config :my_app, MyApp.Lake,
        catalog: {:postgres, host: "db.internal", database: "ducklake", user: "app", password: "..."},
        lake_name: "lake",
        data_path: "s3://my-bucket/lake/",
        secrets: [
          {:s3_iam, [type: :s3, provider: :credential_chain, region: "us-east-1"]}
        ],
        options: [parquet_compression: "zstd", data_inlining_row_limit: 100],
        pool_size: 4

      # In your application:
      MyApp.Lake.execute!("CREATE TABLE IF NOT EXISTS events (id INT, kind VARCHAR)")
      MyApp.Lake.query!("SELECT * FROM events WHERE id = $1", [1])
      MyApp.Lake.checkpoint()
      {:ok, health} = MyApp.Lake.health()

  ## Functional API Quick Start

      {:ok, conn} = QuackLake.open(catalog: "my_lake.ducklake", lake_name: "my_lake")
      :ok = QuackLake.execute(conn, "CREATE TABLE users (id INT, name VARCHAR)")
      :ok = QuackLake.execute(conn, "INSERT INTO users VALUES ($1, $2)", [1, "Alice"])
      {:ok, rows} = QuackLake.query(conn, "SELECT * FROM users")
      {:ok, snaps} = QuackLake.snapshots(conn, "my_lake")
      :ok = QuackLake.close(conn)

  """

  alias QuackLake.{Connection, Inspect, Lake, Maintenance, Query, Snapshot, Transaction}

  # ---------------------------------------------------------------------------
  # Connection Lifecycle
  # ---------------------------------------------------------------------------

  @doc """
  Opens a standalone DuckDB connection configured for DuckLake.

  Accepts keyword options or a `%QuackLake.Config{}` struct.
  See `QuackLake.Config` for all supported declarative options.
  """
  @spec open(keyword() | QuackLake.Config.t()) ::
          {:ok, Duckdbex.connection()} | {:error, QuackLake.Error.t()}
  defdelegate open(opts \\ []), to: Connection

  @doc """
  Opens a standalone DuckDB connection, raising `QuackLake.Error` on failure.
  """
  @spec open!(keyword() | QuackLake.Config.t()) :: Duckdbex.connection()
  defdelegate open!(opts \\ []), to: Connection

  @doc """
  Closes a DuckDB connection and releases its native resource on a dirty scheduler.
  """
  @spec close(Duckdbex.connection()) :: :ok
  defdelegate close(conn), to: Connection

  # ---------------------------------------------------------------------------
  # Lake Management
  # ---------------------------------------------------------------------------

  @doc "Attaches a DuckLake catalog to an open connection. See `QuackLake.Lake.attach/4`."
  @spec attach(Duckdbex.connection(), String.t() | atom(), Lake.catalog_spec(), keyword()) ::
          :ok | {:error, QuackLake.Error.t()}
  defdelegate attach(conn, name, catalog, opts \\ []), to: Lake

  @doc "Detaches a DuckLake or attached database from the connection."
  @spec detach(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, QuackLake.Error.t()}
  defdelegate detach(conn, name, opts \\ []), to: Lake

  @doc "Sets the active default lake for the connection (`USE <name>`)."
  @spec use_lake(Duckdbex.connection(), String.t() | atom()) ::
          :ok | {:error, QuackLake.Error.t()}
  defdelegate use_lake(conn, name), to: Lake

  @doc "Lists attached databases/lakes."
  @spec lakes(Duckdbex.connection(), keyword()) :: {:ok, [map()]} | {:error, QuackLake.Error.t()}
  defdelegate lakes(conn, opts \\ []), to: Lake, as: :list

  # ---------------------------------------------------------------------------
  # Queries & Transactions
  # ---------------------------------------------------------------------------

  @doc "Executes a query and returns all rows as a list of maps."
  @spec query(Duckdbex.connection(), iodata(), Query.params()) ::
          {:ok, [map()]} | {:error, QuackLake.Error.t()}
  defdelegate query(conn, sql, params \\ []), to: Query, as: :all

  @doc "Executes a query and returns all rows as maps, raising on error."
  @spec query!(Duckdbex.connection(), iodata(), Query.params()) :: [map()]
  defdelegate query!(conn, sql, params \\ []), to: Query, as: :all!

  @doc "Executes a query and returns the first row as a map, or `nil`."
  @spec query_one(Duckdbex.connection(), iodata(), Query.params()) ::
          {:ok, map() | nil} | {:error, QuackLake.Error.t()}
  defdelegate query_one(conn, sql, params \\ []), to: Query, as: :one

  @doc "Executes a query and returns the first row as a map (or `nil`), raising on error."
  @spec query_one!(Duckdbex.connection(), iodata(), Query.params()) :: map() | nil
  defdelegate query_one!(conn, sql, params \\ []), to: Query, as: :one!

  @doc "Executes a SQL statement without returning rows."
  @spec execute(Duckdbex.connection(), iodata(), Query.params()) ::
          :ok | {:error, QuackLake.Error.t()}
  defdelegate execute(conn, sql, params \\ []), to: Query

  @doc "Executes a SQL statement without returning rows, raising on error."
  @spec execute!(Duckdbex.connection(), iodata(), Query.params()) :: :ok
  defdelegate execute!(conn, sql, params \\ []), to: Query

  @doc "Returns a lazy chunked `Stream` of result maps."
  @spec stream(Duckdbex.connection(), iodata(), Query.params()) :: Enumerable.t()
  defdelegate stream(conn, sql, params \\ []), to: Query

  @doc "Runs `fun` inside a DuckDB/DuckLake transaction with optional commit metadata and conflict retry."
  @spec transaction(Duckdbex.connection(), keyword(), (Duckdbex.connection() -> term())) ::
          {:ok, term()} | {:error, term()}
  defdelegate transaction(conn, opts \\ [], fun), to: Transaction, as: :run

  # ---------------------------------------------------------------------------
  # Snapshots, Time Travel, Maintenance & Health
  # ---------------------------------------------------------------------------

  @doc "Lists all snapshots for a DuckLake."
  @spec snapshots(Duckdbex.connection(), String.t() | atom()) ::
          {:ok, [map()]} | {:error, QuackLake.Error.t()}
  defdelegate snapshots(conn, lake_name), to: Snapshot, as: :list

  @doc "Queries a single table at a specific `:version` or `:timestamp`."
  @spec table_at(Duckdbex.connection(), String.t() | atom(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, QuackLake.Error.t()}
  defdelegate table_at(conn, lake_name, table_name, opts), to: Snapshot

  @doc "Runs arbitrary SQL against a temporary read-only snapshot attachment."
  @spec with_snapshot(
          Duckdbex.connection(),
          String.t() | atom(),
          keyword(),
          (String.t() -> result)
        ) :: result | {:error, QuackLake.Error.t()}
        when result: var
  defdelegate with_snapshot(conn, lake_name, opts, fun), to: Snapshot

  @doc "Gets row-level changes between two snapshots or timestamps."
  @spec changes(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t(),
          String.t(),
          Snapshot.snapshot_bound(),
          Snapshot.snapshot_bound()
        ) :: {:ok, [map()]} | {:error, QuackLake.Error.t()}
  defdelegate changes(conn, lake_name, schema_name, table_name, from_bound, to_bound),
    to: Snapshot

  @doc "Runs full 6-step DuckLake `CHECKPOINT` maintenance on a lake."
  @spec checkpoint(Duckdbex.connection(), String.t() | atom()) ::
          :ok | {:error, QuackLake.Error.t()}
  defdelegate checkpoint(conn, lake_name), to: Maintenance

  @doc "Returns a `%QuackLake.Health{}` diagnostic summary for a lake."
  @spec health(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, QuackLake.Health.t()} | {:error, QuackLake.Error.t()}
  defdelegate health(conn, lake_name, opts \\ []), to: Inspect
end

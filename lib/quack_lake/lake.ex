defmodule QuackLake.Lake do
  @moduledoc """
  DuckLake catalog attachment, navigation, and declarative OTP Lake supervision.

  ## Functional API

      :ok = QuackLake.Lake.attach(conn, "my_lake", "my_lake.ducklake")
      :ok = QuackLake.Lake.attach(conn, "prod", {:postgres, host: "db.internal", database: "meta", user: "app", password: "..."},
              data_path: "s3://my-bucket/lake/",
              encrypted: true)
      :ok = QuackLake.Lake.use(conn, "my_lake")
      {:ok, tables} = QuackLake.Lake.tables(conn, "my_lake")

  ## Supervised OTP Lake (`use QuackLake.Lake`)

      defmodule MyApp.Analytics do
        use QuackLake.Lake, otp_app: :my_app
      end

  Then configure it in `config/runtime.exs` and add `MyApp.Analytics` to your
  supervision tree. It owns **one** shared DuckDB `DatabaseInstance` and a
  `DBConnection` pool of lightweight connections (`rest_for_one`), exposing
  lake-bound functions (`query/2`, `execute/2`, `stream/2`, `transaction/2`,
  `with_appender/3`, `snapshots/0`, `checkpoint/1`, `health/1`, etc.).
  """

  alias QuackLake.{Error, Query, SQL}

  @type catalog_spec ::
          String.t()
          | {:local, String.t()}
          | {:sqlite, String.t()}
          | {:postgres, keyword()}
          | {:mysql, keyword()}

  defmacro __using__(opts) do
    otp_app = Keyword.fetch!(opts, :otp_app)

    quote bind_quoted: [otp_app: otp_app] do
      @otp_app otp_app

      @doc false
      def child_spec(opts \\ []) do
        %{
          id: __MODULE__,
          start: {__MODULE__, :start_link, [opts]},
          type: :supervisor
        }
      end

      @doc """
      Starts the supervised DuckLake (shared `QuackLake.Database` + `DBConnection` pool).
      """
      def start_link(opts \\ []) do
        env_opts = Application.get_env(@otp_app, __MODULE__, [])
        merged = Keyword.merge(env_opts, opts)
        QuackLake.Lake.Supervisor.start_link(__MODULE__, merged)
      end

      @doc """
      Returns the configured default lake name alias for this Lake module.
      """
      def lake_name do
        QuackLake.Database.lake_name(database_name())
      end

      @doc """
      Executes a query and returns all rows as a list of maps.
      """
      def query(sql, params \\ [], opts \\ []) do
        QuackLake.Pool.query(pool_name(), sql, params, opts)
      end

      @doc """
      Executes a query and returns all rows as maps, raising `QuackLake.Error` on failure.
      """
      def query!(sql, params \\ [], opts \\ []) do
        case query(sql, params, opts) do
          {:ok, rows} -> rows
          {:error, error} -> raise error
        end
      end

      @doc """
      Executes a query and returns the first row as a map, or `nil` if empty.
      """
      def query_one(sql, params \\ [], opts \\ []) do
        QuackLake.Pool.query_one(pool_name(), sql, params, opts)
      end

      @doc """
      Executes a query and returns the first row as a map, raising on failure.
      """
      def query_one!(sql, params \\ [], opts \\ []) do
        case query_one(sql, params, opts) do
          {:ok, row} -> row
          {:error, error} -> raise error
        end
      end

      @doc """
      Executes a SQL statement (DDL/DML) without returning rows.
      """
      def execute(sql, params \\ [], opts \\ []) do
        QuackLake.Pool.execute(pool_name(), sql, params, opts)
      end

      @doc """
      Executes a SQL statement, raising `QuackLake.Error` on failure.
      """
      def execute!(sql, params \\ [], opts \\ []) do
        case execute(sql, params, opts) do
          :ok -> :ok
          {:error, error} -> raise error
        end
      end

      @doc """
      Returns a lazy `Stream` of result maps fetched in chunks via `DBConnection`.

      Must be consumed inside `transaction/2` or `checkout/2` when called outside
      auto-managed checkout, or use `stream/3` directly (which manages its own
      connection lifecycle via `Stream.resource/3`).
      """
      def stream(sql, params \\ [], opts \\ []) do
        QuackLake.Pool.stream(pool_name(), sql, params, opts)
      end

      @doc """
      Runs `fun` inside a DuckDB/DuckLake transaction on a checked-out connection.

      Supports commit attribution (`author:`, `message:`, `extra_info:`) and
      optimistic concurrency conflict retries (`retry: [max_attempts: 5]`).
      """
      def transaction(opts \\ [], fun) when is_function(fun, 1) do
        QuackLake.Pool.transaction(pool_name(), lake_name(), opts, fun)
      end

      @doc """
      Checks out a raw DuckDB connection from the pool for the duration of `fun`.

      The connection is automatically returned to the pool when `fun` completes.
      """
      def checkout(opts \\ [], fun) when is_function(fun, 1) do
        QuackLake.Pool.checkout(pool_name(), opts, fun)
      end

      @doc """
      Opens a `QuackLake.Appender` inside a checked-out pool connection and ensures
      it is flushed and closed before the connection returns to the pool.
      """
      def with_appender(table, opts \\ [], fun) when is_function(fun, 1) do
        checkout(opts, fn conn ->
          QuackLake.Appender.with_appender(conn, table, opts, fun)
        end)
      end

      # Lake-bound management & inspection delegates

      @doc "Lists all snapshots for this lake."
      def snapshots(opts \\ []) do
        checkout(opts, &QuackLake.Snapshot.list(&1, lake_name()))
      end

      @doc "Returns the current snapshot ID visible to the connection."
      def current_snapshot(opts \\ []) do
        checkout(opts, &QuackLake.Snapshot.current(&1, lake_name()))
      end

      @doc "Queries a table at a specific snapshot `:version` or `:timestamp`."
      def table_at(table, opts) do
        checkout([], &QuackLake.Snapshot.table_at(&1, lake_name(), table, opts))
      end

      @doc "Returns row-level changes between two snapshots or timestamps."
      def changes(schema, table, from, to, opts \\ []) do
        checkout(opts, &QuackLake.Snapshot.changes(&1, lake_name(), schema, table, from, to))
      end

      @doc "Runs full 6-step DuckLake `CHECKPOINT` maintenance on this lake."
      def checkpoint(opts \\ []) do
        checkout(opts, &QuackLake.Maintenance.checkpoint(&1, lake_name()))
      end

      @doc "Returns a `%QuackLake.Health{}` diagnostic report for this lake."
      def health(opts \\ []) do
        checkout(opts, &QuackLake.Inspect.health(&1, lake_name(), opts))
      end

      @doc "Lists tables in this lake."
      def tables(opts \\ []) do
        checkout(opts, &QuackLake.Lake.tables(&1, lake_name(), opts))
      end

      @doc "Lists schemas in this lake."
      def schemas(opts \\ []) do
        checkout(opts, &QuackLake.Lake.schemas(&1, lake_name()))
      end

      @doc false
      def pool_name, do: Module.concat(__MODULE__, Pool)

      @doc false
      def database_name, do: Module.concat(__MODULE__, Database)
    end
  end

  # ---------------------------------------------------------------------------
  # Functional Lake Management API
  # ---------------------------------------------------------------------------

  @doc """
  Attaches a DuckLake catalog to an open DuckDB connection.

  `catalog` may be a DuckLake path/URI string (`"my_lake.ducklake"`,
  `"ducklake:my_lake.ducklake"`, `"ducklake:postgres:..."`) or a structured tuple:

    * `{:local, "my_lake.ducklake"}`
    * `{:sqlite, "meta.sqlite"}`
    * `{:postgres, host: "...", database: "...", user: "...", password: "..."}`
    * `{:mysql, host: "...", database: "...", user: "...", password: "..."}`

  ## Options

    * `:data_path` - Path for Parquet data files (local, `s3://`, `gs://`, `az://`, `r2://`).
    * `:override_data_path` - Boolean; temporarily override `DATA_PATH` for this session.
    * `:metadata_schema` - Schema in the catalog database for DuckLake metadata tables (e.g., a PostgreSQL schema other than `public`).
    * `:meta_secret` - DuckDB secret name for authenticating to the metadata catalog.
    * `:metadata_catalog` - Expose the underlying metadata catalog under this alias.
    * `:metadata_parameters` - Map of extra metadata catalog parameters.
    * `:read_only` - Attach in read-only mode (default `false`).
    * `:create_if_not_exists` - Boolean controlling auto-creation on attach.
    * `:snapshot_version` - Attach pinned to a historical snapshot ID.
    * `:snapshot_time` - Attach pinned to a historical timestamp.
    * `:encrypted` - Enable Parquet encryption (`true` / `false`).
    * `:automatic_migration` - Opt-in boolean to migrate a 1.0 catalog to 1.1 on attach.
    * `:ducklake_version` - Catalog format version on creation (`"1.0"` or `"1.1"`).
    * `:data_inlining_row_limit` - Non-negative integer row limit for data inlining.
    * `:write_deletion_vectors` - Boolean to write Iceberg V3 Puffin deletion vectors.
    * `:use` - Immediately run `USE <name>` after attaching (default `false`).

  """
  @spec attach(Duckdbex.connection(), String.t() | atom(), catalog_spec(), keyword()) ::
          :ok | {:error, Error.t()}
  def attach(conn, name, catalog, opts \\ []) do
    sql = attach_sql(name, catalog, opts)

    with :ok <- exec_sql(conn, sql) do
      if Keyword.get(opts, :use, false) do
        use_lake(conn, name)
      else
        :ok
      end
    end
  end

  @doc """
  Builds the `ATTACH` SQL statement for a DuckLake catalog.
  """
  @spec attach_sql(String.t() | atom(), catalog_spec(), keyword()) :: String.t()
  def attach_sql(name, catalog, opts \\ []) do
    alias_ident = SQL.quote_ident(name)
    uri = format_catalog_uri(catalog)
    attach_opts = build_attach_options(uri, opts)

    case attach_opts do
      [] -> "ATTACH #{SQL.quote_string(uri)} AS #{alias_ident}"
      list -> "ATTACH #{SQL.quote_string(uri)} AS #{alias_ident} (#{Enum.join(list, ", ")})"
    end
  end

  @doc """
  Formats a catalog path or structured tuple into a `ducklake:...` URI string.
  """
  @spec format_catalog_uri(catalog_spec()) :: String.t()
  def format_catalog_uri("ducklake:" <> _ = uri), do: uri
  def format_catalog_uri(path) when is_binary(path), do: "ducklake:" <> path
  def format_catalog_uri({:local, path}) when is_binary(path), do: "ducklake:" <> path
  def format_catalog_uri({:sqlite, path}) when is_binary(path), do: "ducklake:sqlite:" <> path

  def format_catalog_uri({:postgres, opts}) when is_list(opts) do
    params =
      [
        {:host, "host"},
        {:port, "port"},
        {:database, "dbname"},
        {:user, "user"},
        {:password, "password"},
        {:sslmode, "sslmode"}
      ]
      |> Enum.flat_map(fn {key, pg_key} ->
        case Keyword.get(opts, key) do
          nil -> []
          val -> ["#{pg_key}=#{val}"]
        end
      end)
      |> Enum.join(" ")

    "ducklake:postgres:" <> params
  end

  def format_catalog_uri({:mysql, opts}) when is_list(opts) do
    params =
      [
        {:host, "host"},
        {:port, "port"},
        {:database, "database"},
        {:user, "user"},
        {:password, "password"}
      ]
      |> Enum.flat_map(fn {key, my_key} ->
        case Keyword.get(opts, key) do
          nil -> []
          val -> ["#{my_key}=#{val}"]
        end
      end)
      |> Enum.join(" ")

    "ducklake:mysql:" <> params
  end

  def format_catalog_uri(other) do
    raise ArgumentError, "invalid DuckLake catalog specification: #{inspect(other)}"
  end

  @doc """
  Detaches a DuckLake (or any attached database) from the connection.

  If the database being detached is currently the active default database
  (`USE <name>`), automatically switches to `memory` before detaching.
  """
  @spec detach(Duckdbex.connection(), String.t() | atom(), keyword()) :: :ok | {:error, Error.t()}
  def detach(conn, name, opts \\ []) do
    if_exists = if Keyword.get(opts, :if_exists, false), do: "IF EXISTS ", else: ""
    sql = "DETACH #{if_exists}#{SQL.quote_ident(name)}"

    case exec_sql(conn, sql) do
      :ok ->
        :ok

      {:error, %Error{reason: reason}} = err when is_binary(reason) ->
        if String.contains?(reason, "because it is the default database") do
          with :ok <- exec_sql(conn, "USE memory") do
            exec_sql(conn, sql)
          end
        else
          err
        end

      {:error, _} = err ->
        err
    end
  end

  @doc """
  Sets the active default catalog/lake for the connection (`USE <name>`).
  """
  @spec use_lake(Duckdbex.connection(), String.t() | atom()) :: :ok | {:error, Error.t()}
  def use_lake(conn, name) do
    sql = "USE #{SQL.quote_ident(name)}"
    exec_sql(conn, sql)
  end

  @doc """
  Lists all attached databases/lakes (`duckdb_databases()`).

  Pass `only_ducklake: true` to return only DuckLake catalogs.
  """
  @spec list(Duckdbex.connection(), keyword()) :: {:ok, [map()]} | {:error, Error.t()}
  def list(conn, opts \\ []) do
    sql =
      if Keyword.get(opts, :only_ducklake, false) do
        "SELECT database_name, path, type, readonly FROM duckdb_databases() WHERE type = 'ducklake' AND NOT internal"
      else
        "SELECT database_name, path, type, readonly FROM duckdb_databases() WHERE NOT internal"
      end

    Query.all(conn, sql)
  end

  @doc """
  Lists all schemas inside the given attached lake.
  """
  @spec schemas(Duckdbex.connection(), String.t() | atom()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def schemas(conn, lake_name) do
    name = if is_atom(lake_name), do: Atom.to_string(lake_name), else: lake_name

    Query.all(
      conn,
      "SELECT schema_name FROM duckdb_schemas() WHERE database_name = $1 AND NOT internal ORDER BY schema_name",
      [name]
    )
  end

  @doc """
  Lists tables inside the given attached lake.

  ## Options

    * `:schema` - Filter to a specific schema name.

  """
  @spec tables(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def tables(conn, lake_name, opts \\ []) do
    name = if is_atom(lake_name), do: Atom.to_string(lake_name), else: lake_name

    case Keyword.get(opts, :schema) do
      nil ->
        Query.all(
          conn,
          "SELECT schema_name, table_name, column_count, comment FROM duckdb_tables() WHERE database_name = $1 AND NOT internal ORDER BY schema_name, table_name",
          [name]
        )

      schema ->
        Query.all(
          conn,
          "SELECT schema_name, table_name, column_count, comment FROM duckdb_tables() WHERE database_name = $1 AND schema_name = $2 AND NOT internal ORDER BY table_name",
          [name, schema]
        )
    end
  end

  @doc """
  Explicitly attaches a DuckLake catalog with `AUTOMATIC_MIGRATION true` to
  upgrade a DuckLake 1.0 catalog to 1.1.
  """
  @spec migrate(Duckdbex.connection(), String.t() | atom(), catalog_spec(), keyword()) ::
          :ok | {:error, Error.t()}
  def migrate(conn, name, catalog, opts \\ []) do
    attach(conn, name, catalog, Keyword.put(opts, :automatic_migration, true))
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp build_attach_options(uri, opts) do
    # Never emit TYPE DUCKLAKE when the URI already starts with "ducklake:",
    # otherwise DuckDB double-parses the path and silently drops DATA_PATH.
    base =
      if String.starts_with?(uri, "ducklake:") do
        []
      else
        ["TYPE DUCKLAKE"]
      end

    base
    |> maybe_opt(opts, :data_path, fn v -> "DATA_PATH #{SQL.quote_string(v)}" end)
    |> maybe_opt(opts, :override_data_path, fn v ->
      "OVERRIDE_DATA_PATH #{SQL.format_boolean(v)}"
    end)
    |> maybe_opt(opts, :metadata_schema, fn v -> "METADATA_SCHEMA #{SQL.quote_string(v)}" end)
    |> maybe_opt(opts, :meta_secret, fn v -> "META_SECRET #{SQL.quote_ident(v)}" end)
    |> maybe_opt(opts, :metadata_catalog, fn v -> "METADATA_CATALOG #{SQL.quote_string(v)}" end)
    |> maybe_opt(opts, :metadata_parameters, &format_metadata_params/1)
    |> maybe_opt(opts, :read_only, fn
      true -> "READ_ONLY"
      false -> nil
    end)
    |> maybe_opt(opts, :create_if_not_exists, fn v ->
      "CREATE_IF_NOT_EXISTS #{SQL.format_boolean(v)}"
    end)
    |> maybe_opt(opts, :snapshot_version, fn v -> "SNAPSHOT_VERSION #{SQL.format_integer(v)}" end)
    |> maybe_opt(opts, :snapshot_time, fn v -> "SNAPSHOT_TIME #{SQL.format_timestamp(v)}" end)
    |> maybe_opt(opts, :encrypted, fn v -> "ENCRYPTED #{SQL.format_boolean(v)}" end)
    |> maybe_opt(opts, :automatic_migration, fn v ->
      "AUTOMATIC_MIGRATION #{SQL.format_boolean(v)}"
    end)
    |> maybe_opt(opts, :ducklake_version, fn v -> "DUCKLAKE_VERSION #{SQL.quote_string(v)}" end)
    |> maybe_opt(opts, :data_inlining_row_limit, fn v ->
      "DATA_INLINING_ROW_LIMIT #{SQL.format_integer(v)}"
    end)
    |> maybe_opt(opts, :write_deletion_vectors, fn v ->
      "WRITE_DELETION_VECTORS #{SQL.format_boolean(v)}"
    end)
  end

  defp format_metadata_params(map) when is_map(map) do
    entries =
      Enum.map_join(map, ", ", fn {k, v} ->
        "#{SQL.quote_string(k)}: #{SQL.format_value(v)}"
      end)

    "METADATA_PARAMETERS MAP {#{entries}}"
  end

  defp maybe_opt(acc, opts, key, formatter) do
    case Keyword.get(opts, key) do
      nil ->
        acc

      val ->
        case formatter.(val) do
          nil -> acc
          clause -> acc ++ [clause]
        end
    end
  end

  defp exec_sql(conn, sql) do
    case Duckdbex.query(conn, sql) do
      {:ok, ref} ->
        Duckdbex.release(ref)
        :ok

      {:error, reason} ->
        {:error, Error.wrap(reason, sql: sql)}
    end
  end
end

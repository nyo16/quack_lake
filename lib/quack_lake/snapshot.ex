defmodule QuackLake.Snapshot do
  @moduledoc """
  DuckLake snapshot inspection, time-travel queries, and Change Data Capture (CDC).

  ## Time Travel

  Single-table time travel (`AT (VERSION => ...)` / `AT (TIMESTAMP => ...)`):

      {:ok, rows} = QuackLake.Snapshot.table_at(conn, "my_lake", "users", version: 5)
      {:ok, rows} = QuackLake.Snapshot.table_at(conn, "my_lake", "users",
        schema: "analytics",
        timestamp: ~U[2026-06-01 00:00:00Z],
        where: "active = $1",
        params: [true],
        limit: 100
      )

  Multi-table / arbitrary SQL time travel via a temporary read-only snapshot attachment:

      {:ok, rows} = QuackLake.Snapshot.with_snapshot(conn, "my_lake", [version: 5], fn snap_lake ->
        QuackLake.query(conn, "SELECT u.name, count(o.id) FROM \#{snap_lake}.users u JOIN \#{snap_lake}.orders o ON o.user_id = u.id GROUP BY 1")
      end)

  ## Change Data Capture (CDC)

      {:ok, changes} = QuackLake.Snapshot.changes(conn, "my_lake", "main", "users", 1, 5)
      {:ok, inserts} = QuackLake.Snapshot.insertions(conn, "my_lake", "main", "users", 1, 5)
      {:ok, deletes} = QuackLake.Snapshot.deletions(conn, "my_lake", "main", "users", 1, 5)

  """

  alias QuackLake.{Error, Lake, Maintenance, Query, SQL}

  @type snapshot_bound :: integer() | DateTime.t() | NaiveDateTime.t() | Date.t() | String.t()

  @doc """
  Lists all snapshots for a DuckLake (`ducklake_snapshots/1`).
  """
  @spec list(Duckdbex.connection(), String.t() | atom()) :: {:ok, [map()]} | {:error, Error.t()}
  def list(conn, lake_name) do
    Query.all(conn, "SELECT * FROM ducklake_snapshots(#{SQL.quote_string(lake_name)})")
  end

  @doc """
  Returns the latest snapshot ID visible to the current transaction.
  """
  @spec current(Duckdbex.connection(), String.t() | atom()) ::
          {:ok, integer() | nil} | {:error, Error.t()}
  def current(conn, lake_name) do
    case Query.one(conn, "SELECT * FROM #{SQL.quote_ident(lake_name)}.current_snapshot()") do
      {:ok, nil} -> {:ok, nil}
      {:ok, row} -> {:ok, row |> Map.values() |> List.first()}
      {:error, _} = err -> err
    end
  end

  @doc """
  Returns the latest snapshot ID committed through this DuckDB instance.
  """
  @spec last_committed(Duckdbex.connection(), String.t() | atom()) ::
          {:ok, integer() | nil} | {:error, Error.t()}
  def last_committed(conn, lake_name) do
    case Query.one(conn, "SELECT * FROM #{SQL.quote_ident(lake_name)}.last_committed_snapshot()") do
      {:ok, nil} -> {:ok, nil}
      {:ok, row} -> {:ok, row |> Map.values() |> List.first()}
      {:error, _} = err -> err
    end
  end

  @doc """
  Queries a single table at a historical `:version` or `:timestamp` using
  DuckLake's native `AT (VERSION => ...)` / `AT (TIMESTAMP => ...)` syntax.

  ## Options

    * `:version` - Snapshot version integer (mutually exclusive with `:timestamp`).
    * `:timestamp` - `%DateTime{}`, `%NaiveDateTime{}`, `%Date{}`, or ISO string.
    * `:schema` - Optional schema name (supports 1.1 nested schemas like `"sales.europe"`).
    * `:columns` - List of column names to select (default: all columns `*`).
    * `:where` - Optional raw `WHERE` condition SQL (bind values via `:params`).
    * `:order_by` - Optional raw `ORDER BY` clause.
    * `:limit` - Optional positive integer `LIMIT`.
    * `:params` - Positional list or named map of query parameters.

  """
  @spec table_at(Duckdbex.connection(), String.t() | atom(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def table_at(conn, lake_name, table_name, opts) do
    sql = table_at_sql(lake_name, table_name, opts)
    params = Keyword.get(opts, :params, [])
    Query.all(conn, sql, params)
  end

  @doc false
  @spec table_at_sql(String.t() | atom(), String.t() | atom(), keyword()) :: String.t()
  def table_at_sql(lake_name, table_name, opts) do
    at_clause = build_at_clause!(opts)

    cols =
      case Keyword.get(opts, :columns) do
        nil -> "*"
        list when is_list(list) and list != [] -> Enum.map_join(list, ", ", &SQL.quote_ident/1)
      end

    table_ref =
      case Keyword.get(opts, :schema) do
        nil -> SQL.quote_qualified([lake_name, table_name])
        schema -> SQL.quote_qualified([lake_name, schema, table_name])
      end

    parts = ["SELECT #{cols} FROM #{table_ref} #{at_clause}"]

    parts =
      case Keyword.get(opts, :where) do
        nil -> parts
        where when is_binary(where) -> parts ++ ["WHERE #{where}"]
      end

    parts =
      case Keyword.get(opts, :order_by) do
        nil -> parts
        order when is_binary(order) -> parts ++ ["ORDER BY #{order}"]
      end

    parts =
      case Keyword.get(opts, :limit) do
        nil -> parts
        limit -> parts ++ ["LIMIT #{SQL.format_integer(limit)}"]
      end

    Enum.join(parts, " ")
  end

  @doc """
  Attaches a temporary `READ_ONLY` DuckLake alias pinned to `:version` or `:timestamp`,
  executes `fun.(snapshot_alias)` (allowing arbitrary multi-table SQL, joins, CTEs,
  and aggregations), and deterministically detaches the temporary alias in `after`.

  > **Local DuckDB catalog note:** DuckDB forbids attaching the same local `.ducklake`
  > file twice in the same process when one handle is read-write. For an already-attached
  > local `.ducklake` file, use `table_at/4` or `AT (VERSION => ...)` on the open
  > connection, or run `with_snapshot/4` on a separate read-only connection after
  > detaching/closing the writer. For PostgreSQL, SQLite, and MySQL catalogs,
  > `with_snapshot/4` works directly alongside an active read-write attachment.

  ## Options

    * `:version` - Snapshot version integer.
    * `:timestamp` - `%DateTime{}`, `%NaiveDateTime{}`, `%Date{}`, or ISO string.
    * `:catalog` - Explicit catalog URI/spec (auto-detected from `lake_name` if omitted).
    * `:attach_opts` - Extra `Lake.attach/4` options (e.g., `meta_secret:`, `data_path:`).

  """
  @spec with_snapshot(
          Duckdbex.connection(),
          String.t() | atom() | nil,
          keyword(),
          (String.t() -> result)
        ) :: result | {:error, Error.t()}
        when result: var
  def with_snapshot(conn, lake_name, opts, fun) when is_function(fun, 1) do
    snap_opts = build_snapshot_attach_opts!(opts)
    extra_attach = Keyword.get(opts, :attach_opts, [])

    with {:ok, catalog} <- resolve_catalog(conn, lake_name, opts) do
      temp_alias = "__quack_snap_#{System.unique_integer([:positive, :monotonic])}"
      attach_opts = Keyword.merge(extra_attach, [{:read_only, true} | snap_opts])

      case Lake.attach(conn, temp_alias, catalog, attach_opts) do
        :ok ->
          try do
            fun.(temp_alias)
          after
            Lake.detach(conn, temp_alias, if_exists: true)
          end

        {:error, _} = err ->
          err
      end
    end
  end

  @doc """
  Returns all row-level changes (`insert`, `delete`, `update_preimage`, `update_postimage`)
  between `from_bound` and `to_bound` (inclusive snapshot IDs or timestamps).
  """
  @spec changes(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t(),
          String.t(),
          snapshot_bound(),
          snapshot_bound()
        ) :: {:ok, [map()]} | {:error, Error.t()}
  def changes(conn, lake_name, schema_name, table_name, from_bound, to_bound) do
    sql =
      cdc_sql("ducklake_table_changes", lake_name, schema_name, table_name, from_bound, to_bound)

    Query.all(conn, sql)
  end

  @doc """
  Returns rows inserted between `from_bound` and `to_bound` (inclusive).
  """
  @spec insertions(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t(),
          String.t(),
          snapshot_bound(),
          snapshot_bound()
        ) :: {:ok, [map()]} | {:error, Error.t()}
  def insertions(conn, lake_name, schema_name, table_name, from_bound, to_bound) do
    sql =
      cdc_sql(
        "ducklake_table_insertions",
        lake_name,
        schema_name,
        table_name,
        from_bound,
        to_bound
      )

    Query.all(conn, sql)
  end

  @doc """
  Returns rows deleted between `from_bound` and `to_bound` (inclusive).
  """
  @spec deletions(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t(),
          String.t(),
          snapshot_bound(),
          snapshot_bound()
        ) :: {:ok, [map()]} | {:error, Error.t()}
  def deletions(conn, lake_name, schema_name, table_name, from_bound, to_bound) do
    sql =
      cdc_sql(
        "ducklake_table_deletions",
        lake_name,
        schema_name,
        table_name,
        from_bound,
        to_bound
      )

    Query.all(conn, sql)
  end

  @doc """
  Returns a lazy `Stream` of row-level changes between `from_bound` and `to_bound`.

  Useful for consuming large CDC windows chunk-by-chunk without loading every
  changed row into memory at once.
  """
  @spec changes_stream(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t(),
          String.t(),
          snapshot_bound(),
          snapshot_bound()
        ) :: Enumerable.t()
  def changes_stream(conn, lake_name, schema_name, table_name, from_bound, to_bound) do
    sql =
      cdc_sql("ducklake_table_changes", lake_name, schema_name, table_name, from_bound, to_bound)

    Query.stream(conn, sql)
  end

  @doc """
  Expires historical snapshots. Convenience delegate to `QuackLake.Maintenance.expire_snapshots/3`.
  """
  @spec expire(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  defdelegate expire(conn, lake_name, opts \\ []), to: Maintenance, as: :expire_snapshots

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  @doc false
  def cdc_sql(fn_name, lake_name, schema_name, table_name, from_bound, to_bound) do
    args = [
      SQL.quote_string(lake_name),
      SQL.quote_string(schema_name),
      SQL.quote_string(table_name),
      format_bound(from_bound),
      format_bound(to_bound)
    ]

    "SELECT * FROM #{fn_name}(#{Enum.join(args, ", ")})"
  end

  defp format_bound(version) when is_integer(version), do: SQL.format_integer(version)
  defp format_bound(ts), do: SQL.format_timestamp(ts)

  defp build_at_clause!(opts) do
    case {Keyword.get(opts, :version), Keyword.get(opts, :timestamp)} do
      {version, nil} when is_integer(version) ->
        "AT (VERSION => #{version})"

      {nil, ts} when not is_nil(ts) ->
        "AT (TIMESTAMP => #{SQL.format_timestamp(ts)})"

      {nil, nil} ->
        raise ArgumentError, "must specify either :version or :timestamp"

      {v, nil} ->
        raise ArgumentError, "expected integer :version, got: #{inspect(v)}"

      {_v, _ts} ->
        raise ArgumentError, "specify only one of :version or :timestamp, not both"
    end
  end

  defp build_snapshot_attach_opts!(opts) do
    case {Keyword.get(opts, :version), Keyword.get(opts, :timestamp)} do
      {version, nil} when is_integer(version) ->
        [snapshot_version: version]

      {nil, ts} when not is_nil(ts) ->
        [snapshot_time: ts]

      {nil, nil} ->
        raise ArgumentError, "must specify either :version or :timestamp"

      {v, nil} ->
        raise ArgumentError, "expected integer :version, got: #{inspect(v)}"

      {_v, _ts} ->
        raise ArgumentError, "specify only one of :version or :timestamp, not both"
    end
  end

  defp resolve_catalog(conn, lake_name, opts) do
    case Keyword.get(opts, :catalog) do
      nil ->
        name = to_string(lake_name)

        case Query.one(
               conn,
               "SELECT path FROM duckdb_databases() WHERE database_name = $1",
               [name]
             ) do
          {:ok, %{"path" => path}} when is_binary(path) and path != "" ->
            {:ok, path}

          {:ok, _} ->
            {:error,
             Error.exception(
               message: "Could not resolve catalog path for lake #{inspect(name)}",
               type: :not_found
             )}

          {:error, _} = err ->
            err
        end

      catalog ->
        {:ok, catalog}
    end
  end
end

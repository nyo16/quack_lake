defmodule QuackLake.Maintenance do
  @moduledoc """
  Plain, composable DuckLake 1.0 / 1.1 maintenance functions.

  Designed to be called directly or wired into your own scheduler (Oban,
  Quantum, `Process.send_after`, or cron/Mix tasks). Every operation emits
  `:telemetry` spans under `[:quack_lake, :maintenance]`.

  Destructive operations (`expire_snapshots/3`, `cleanup_old_files/3`, and
  `delete_orphaned_files/3`) support `dry_run: true` so you can preview impact
  before deleting snapshots or Parquet files.
  """

  alias QuackLake.{Error, Query, SQL}

  @doc """
  Runs the full 6-step DuckLake `CHECKPOINT` maintenance pipeline on a lake:

    1. `flush_inlined_data`
    2. `expire_snapshots`
    3. `merge_adjacent_files`
    4. `rewrite_data_files`
    5. `cleanup_old_files`
    6. `delete_orphaned_files`

  """
  @spec checkpoint(Duckdbex.connection(), String.t() | atom()) :: :ok | {:error, Error.t()}
  def checkpoint(conn, lake_name) do
    sql = "CHECKPOINT #{SQL.quote_ident(lake_name)}"

    with_telemetry(:checkpoint, lake_name, fn ->
      Query.execute(conn, sql)
    end)
  end

  @doc """
  Flushes inlined data/delete rows from the metadata catalog into Parquet files.

  Returns `{:ok, rows}` with `%{"schema_name" => ..., "table_name" => ..., "rows_flushed" => ...}`.

  ## Options

    * `:schema` - Limit flush to a specific schema (`schema_name => ...`).
    * `:table` - Limit flush to a specific table (`table_name => ...`).

  """
  @spec flush_inlined_data(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def flush_inlined_data(conn, lake_name, opts \\ []) do
    sql = flush_inlined_data_sql(lake_name, opts)

    with_telemetry(:flush_inlined_data, lake_name, fn ->
      Query.all(conn, sql)
    end)
  end

  @doc """
  Merges small adjacent Parquet files into larger files while preserving time travel.

  ## Options

    * `:table` - Limit compaction to a specific table name.
    * `:schema` - Limit compaction to a specific schema name.
    * `:max_compacted_files` - Maximum number of files to compact per call (memory guard).
    * `:min_file_size` - Minimum file size threshold.

  """
  @spec merge_adjacent_files(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def merge_adjacent_files(conn, lake_name, opts \\ []) do
    sql = merge_adjacent_files_sql(lake_name, opts)

    with_telemetry(:merge_adjacent_files, lake_name, fn ->
      Query.all(conn, sql)
    end)
  end

  @doc """
  Rewrites data files whose deleted-row ratio meets or exceeds `:delete_threshold`
  (reclaiming space from positional delete files).

  ## Options

    * `:table` - Limit rewrite to a specific table name.
    * `:schema` - Limit rewrite to a specific schema name.
    * `:delete_threshold` - Float ratio in `0.0..1.0` (DuckLake default: `0.95`).

  """
  @spec rewrite_data_files(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def rewrite_data_files(conn, lake_name, opts \\ []) do
    sql = rewrite_data_files_sql(lake_name, opts)

    with_telemetry(:rewrite_data_files, lake_name, fn ->
      Query.all(conn, sql)
    end)
  end

  @doc """
  Expires historical snapshots from the lake metadata catalog.

  ## Options

    * `:older_than` - Expire snapshots older than a `%DateTime{}`, `%NaiveDateTime{}`,
      `%Date{}`, or timestamp string.
    * `:versions` - List of specific integer snapshot IDs to expire (e.g. `[1, 2, 3]`).
    * `:dry_run` - When `true`, returns snapshots that *would* be expired without
      modifying the catalog. Defaults to `false`.

  """
  @spec expire_snapshots(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def expire_snapshots(conn, lake_name, opts \\ []) do
    sql = expire_snapshots_sql(lake_name, opts)

    with_telemetry(:expire_snapshots, lake_name, fn ->
      Query.all(conn, sql)
    end)
  end

  @doc """
  Physically deletes files previously scheduled for deletion after snapshot expiration.

  ## Options

    * `:older_than` - Delete scheduled files older than a timestamp.
    * `:cleanup_all` - Boolean; delete all scheduled files regardless of age.
    * `:dry_run` - When `true`, returns files that *would* be deleted without removing them.

  """
  @spec cleanup_old_files(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def cleanup_old_files(conn, lake_name, opts \\ []) do
    sql = cleanup_old_files_sql(lake_name, opts)

    with_telemetry(:cleanup_old_files, lake_name, fn ->
      Query.all(conn, sql)
    end)
  end

  @doc """
  Scans `DATA_PATH` for untracked `.parquet` and `.puffin` files and removes them.

  ## Options

    * `:older_than` - Delete orphaned files older than a timestamp.
    * `:cleanup_all` - Boolean; delete all orphaned files regardless of age.
    * `:dry_run` - When `true`, returns orphaned files without deleting them.

  """
  @spec delete_orphaned_files(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def delete_orphaned_files(conn, lake_name, opts \\ []) do
    sql = delete_orphaned_files_sql(lake_name, opts)

    with_telemetry(:delete_orphaned_files, lake_name, fn ->
      Query.all(conn, sql)
    end)
  end

  # ---------------------------------------------------------------------------
  # SQL Builders (pure & directly unit-testable)
  # ---------------------------------------------------------------------------

  @doc false
  def flush_inlined_data_sql(lake_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name)]
      |> maybe_arg(opts, :schema, "schema_name", &SQL.quote_string/1)
      |> maybe_arg(opts, :table, "table_name", &SQL.quote_string/1)

    "CALL ducklake_flush_inlined_data(#{Enum.join(args, ", ")})"
  end

  @doc false
  def merge_adjacent_files_sql(lake_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name)]
      |> maybe_positional_table(opts)
      |> maybe_arg(opts, :schema, "schema", &SQL.quote_string/1)
      |> maybe_arg(opts, :max_compacted_files, "max_compacted_files", &SQL.format_integer/1)
      |> maybe_arg(opts, :min_file_size, "min_file_size", &SQL.format_value/1)

    "CALL ducklake_merge_adjacent_files(#{Enum.join(args, ", ")})"
  end

  @doc false
  def rewrite_data_files_sql(lake_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name)]
      |> maybe_positional_table(opts)
      |> maybe_arg(opts, :schema, "schema", &SQL.quote_string/1)
      |> maybe_arg(opts, :delete_threshold, "delete_threshold", &format_ratio/1)

    "CALL ducklake_rewrite_data_files(#{Enum.join(args, ", ")})"
  end

  @doc false
  def expire_snapshots_sql(lake_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name)]
      |> maybe_arg(opts, :older_than, "older_than", &SQL.format_timestamp/1)
      |> maybe_arg(opts, :versions, "versions", &format_versions/1)
      |> maybe_arg(opts, :dry_run, "dry_run", &SQL.format_boolean/1)

    "CALL ducklake_expire_snapshots(#{Enum.join(args, ", ")})"
  end

  @doc false
  def cleanup_old_files_sql(lake_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name)]
      |> maybe_arg(opts, :older_than, "older_than", &SQL.format_timestamp/1)
      |> maybe_arg(opts, :cleanup_all, "cleanup_all", &SQL.format_boolean/1)
      |> maybe_arg(opts, :dry_run, "dry_run", &SQL.format_boolean/1)

    "CALL ducklake_cleanup_old_files(#{Enum.join(args, ", ")})"
  end

  @doc false
  def delete_orphaned_files_sql(lake_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name)]
      |> maybe_arg(opts, :older_than, "older_than", &SQL.format_timestamp/1)
      |> maybe_arg(opts, :cleanup_all, "cleanup_all", &SQL.format_boolean/1)
      |> maybe_arg(opts, :dry_run, "dry_run", &SQL.format_boolean/1)

    "CALL ducklake_delete_orphaned_files(#{Enum.join(args, ", ")})"
  end

  defp maybe_positional_table(args, opts) do
    case Keyword.get(opts, :table) do
      nil -> args
      table -> args ++ [SQL.quote_string(table)]
    end
  end

  defp maybe_arg(args, opts, key, sql_name, formatter) do
    case Keyword.get(opts, key) do
      nil -> args
      val -> args ++ ["#{sql_name} => #{formatter.(val)}"]
    end
  end

  defp format_versions(versions) when is_list(versions) do
    "[" <> Enum.map_join(versions, ", ", &SQL.format_integer/1) <> "]"
  end

  defp format_versions(other) do
    raise ArgumentError, "expected list of integer snapshot versions, got: #{inspect(other)}"
  end

  defp format_ratio(val) when is_number(val) and val >= 0 and val <= 1 do
    to_string(val)
  end

  defp format_ratio(other) do
    raise ArgumentError, "expected delete_threshold between 0 and 1, got: #{inspect(other)}"
  end

  defp with_telemetry(operation, lake_name, fun) do
    metadata = %{operation: operation, lake: to_string(lake_name)}

    :telemetry.span([:quack_lake, :maintenance], metadata, fn ->
      result = fun.()
      {result, metadata}
    end)
  end
end

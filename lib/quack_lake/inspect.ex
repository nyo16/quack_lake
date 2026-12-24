defmodule QuackLake.Inspect do
  @moduledoc """
  Inspection and health diagnostics for DuckLake catalogs.

  Surfaces catalog settings, table metadata, per-table Parquet data & delete
  file inventories, and an aggregated `%QuackLake.Health{}` summary suitable
  for operational monitoring and dashboards.
  """

  alias QuackLake.{Error, Health, Lake, Maintenance, Query, Snapshot, SQL}

  @default_small_file_bytes 1_048_576

  @doc """
  Returns catalog settings (`catalog_type`, `extension_version`, `data_path`, etc.)
  via `ducklake_settings/1`.
  """
  @spec settings(Duckdbex.connection(), String.t() | atom()) ::
          {:ok, map() | nil} | {:error, Error.t()}
  def settings(conn, lake_name) do
    Query.one(conn, "SELECT * FROM #{SQL.quote_ident(lake_name)}.settings()")
  end

  @doc """
  Returns table metadata via `ducklake_table_info/1`.
  """
  @spec table_info(Duckdbex.connection(), String.t() | atom()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def table_info(conn, lake_name) do
    Query.all(conn, "SELECT * FROM ducklake_table_info(#{SQL.quote_string(lake_name)})")
  end

  @doc """
  Lists data and delete files belonging to a table via `ducklake_list_files`.

  ## Options

    * `:schema` - Schema name (defaults to `"main"` in DuckLake).
    * `:snapshot_version` - Inspect files at a specific snapshot ID.
    * `:snapshot_time` - Inspect files at a specific timestamp.

  """
  @spec files(Duckdbex.connection(), String.t() | atom(), String.t(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def files(conn, lake_name, table_name, opts \\ []) do
    args =
      [SQL.quote_string(lake_name), SQL.quote_string(table_name)]
      |> maybe_arg(opts, :schema, "schema", &SQL.quote_string/1)
      |> maybe_arg(opts, :snapshot_version, "snapshot_version", &SQL.format_integer/1)
      |> maybe_arg(opts, :snapshot_time, "snapshot_time", &SQL.format_timestamp/1)

    Query.all(conn, "SELECT * FROM ducklake_list_files(#{Enum.join(args, ", ")})")
  end

  @doc """
  Computes an aggregated `%QuackLake.Health{}` diagnostic summary for a lake.

  ## Options

    * `:small_file_threshold_bytes` - Files strictly smaller than this threshold
      count toward `:small_file_count`. Defaults to `1_048_576` (1 MiB).
    * `:check_orphans` - When `true`, runs `delete_orphaned_files(..., dry_run: true)`
      and populates `:orphan_file_count`. Defaults to `false`.

  """
  @spec health(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          {:ok, Health.t()} | {:error, Error.t()}
  def health(conn, lake_name, opts \\ []) do
    threshold = Keyword.get(opts, :small_file_threshold_bytes, @default_small_file_bytes)
    check_orphans? = Keyword.get(opts, :check_orphans, false)
    lake_str = to_string(lake_name)

    with {:ok, lake_settings} <- settings(conn, lake_name),
         {:ok, snaps} <- Snapshot.list(conn, lake_name),
         {:ok, tbls} <- Lake.tables(conn, lake_name),
         {:ok, table_stats} <- collect_table_stats(conn, lake_name, tbls, threshold),
         {:ok, orphan_count} <- maybe_count_orphans(conn, lake_name, check_orphans?) do
      totals =
        Enum.reduce(
          table_stats,
          %{data_files: 0, delete_files: 0, data_bytes: 0, delete_bytes: 0, small_files: 0},
          fn stats, acc ->
            %{
              data_files: acc.data_files + stats.data_file_count,
              delete_files: acc.delete_files + stats.delete_file_count,
              data_bytes: acc.data_bytes + stats.total_data_bytes,
              delete_bytes: acc.delete_bytes + stats.total_delete_bytes,
              small_files: acc.small_files + stats.small_file_count
            }
          end
        )

      {:ok,
       %Health{
         lake: lake_str,
         settings: lake_settings,
         table_count: length(tbls),
         snapshot_count: length(snaps),
         data_file_count: totals.data_files,
         delete_file_count: totals.delete_files,
         total_data_bytes: totals.data_bytes,
         total_delete_bytes: totals.delete_bytes,
         small_file_count: totals.small_files,
         small_file_threshold_bytes: threshold,
         orphan_file_count: orphan_count,
         tables: Enum.map(table_stats, &Map.delete(&1, :total_delete_bytes))
       }}
    end
  end

  defp collect_table_stats(conn, lake_name, tables, threshold) do
    Enum.reduce_while(tables, {:ok, []}, fn tbl, {:ok, acc} ->
      schema = tbl["schema_name"] || "main"
      table = tbl["table_name"]

      case files(conn, lake_name, table, schema: schema) do
        {:ok, file_rows} ->
          stats = summarize_files(schema, table, file_rows, threshold)
          {:cont, {:ok, [stats | acc]}}

        {:error, _} = err ->
          {:halt, err}
      end
    end)
    |> case do
      {:ok, list} -> {:ok, Enum.reverse(list)}
      err -> err
    end
  end

  defp summarize_files(schema, table, file_rows, threshold) do
    Enum.reduce(
      file_rows,
      %{
        schema: schema,
        table: table,
        data_file_count: 0,
        delete_file_count: 0,
        total_data_bytes: 0,
        total_delete_bytes: 0,
        small_file_count: 0
      },
      fn row, acc ->
        data_size = row["data_file_size_bytes"] || 0
        delete_file = row["delete_file"]
        delete_size = row["delete_file_size_bytes"] || 0

        acc
        |> Map.update!(:data_file_count, &(&1 + 1))
        |> Map.update!(:total_data_bytes, &(&1 + data_size))
        |> Map.update!(:small_file_count, fn c -> if data_size < threshold, do: c + 1, else: c end)
        |> Map.update!(:delete_file_count, fn c -> if delete_file, do: c + 1, else: c end)
        |> Map.update!(:total_delete_bytes, &(&1 + delete_size))
      end
    )
  end

  defp maybe_count_orphans(_conn, _lake_name, false), do: {:ok, nil}

  defp maybe_count_orphans(conn, lake_name, true) do
    case Maintenance.delete_orphaned_files(conn, lake_name, cleanup_all: true, dry_run: true) do
      {:ok, rows} -> {:ok, length(rows)}
      {:error, _} = err -> err
    end
  end

  defp maybe_arg(args, opts, key, sql_name, formatter) do
    case Keyword.get(opts, key) do
      nil -> args
      val -> args ++ ["#{sql_name} => #{formatter.(val)}"]
    end
  end
end

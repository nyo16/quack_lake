defmodule QuackLake.IO do
  @moduledoc """
  Parquet, CSV, and zero-copy file onboarding utilities for DuckLake.

  ## Zero-Copy File Onboarding

  Register existing Parquet files into a DuckLake table without copying data:

      :ok = QuackLake.IO.add_data_files(conn, "my_lake", "events", "s3://bucket/incoming/*.parquet")

  > **Ownership note:** Once registered with `ducklake_add_data_files`, DuckLake
  > takes ownership of those files — future compaction (`merge_adjacent_files`) or
  > cleanup (`cleanup_old_files`) may rewrite or delete them.

  ## Import / Export via `COPY`

      :ok = QuackLake.IO.import_parquet(conn, "my_lake.events", "/data/events.parquet")
      :ok = QuackLake.IO.export_parquet(conn, "my_lake.events", "/tmp/export.parquet", compression: :zstd)

  """

  alias QuackLake.{Error, Query, SQL}

  @doc """
  Registers one or more existing Parquet files into a DuckLake table without
  copying the underlying data (`CALL ducklake_add_data_files(...)`).

  `files` may be a single path/glob string or a list of file paths.

  ## Options

    * `:schema` - Target schema name (defaults to `"main"` in DuckLake).
    * `:allow_missing` - Boolean; allow files missing columns present in the table.
    * `:ignore_extra_columns` - Boolean; ignore extra columns in Parquet files.
    * `:create` - Boolean; create table if it does not exist (if supported).

  """
  @spec add_data_files(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t() | atom(),
          String.t() | [String.t()],
          keyword()
        ) :: :ok | {:error, Error.t()}
  def add_data_files(conn, lake_name, table_name, files, opts \\ []) do
    sql = add_data_files_sql(lake_name, table_name, files, opts)
    Query.execute(conn, sql)
  end

  @doc false
  def add_data_files_sql(lake_name, table_name, files, opts \\ []) do
    file_arg =
      case files do
        path when is_binary(path) -> SQL.quote_string(path)
        list when is_list(list) -> SQL.format_value(list)
      end

    args =
      [SQL.quote_string(lake_name), SQL.quote_string(table_name), file_arg]
      |> maybe_arg(opts, :schema, "schema_name", &SQL.quote_string/1)
      |> maybe_arg(opts, :allow_missing, "allow_missing", &SQL.format_boolean/1)
      |> maybe_arg(opts, :ignore_extra_columns, "ignore_extra_columns", &SQL.format_boolean/1)
      |> maybe_arg(opts, :create, "create", &SQL.format_boolean/1)

    "CALL ducklake_add_data_files(#{Enum.join(args, ", ")})"
  end

  @doc """
  Imports rows from a Parquet file (or glob / S3 URI) into a table via `COPY ... FROM`.
  """
  @spec import_parquet(Duckdbex.connection(), String.t() | [String.t()], String.t()) ::
          :ok | {:error, Error.t()}
  def import_parquet(conn, table, source_path) when is_binary(source_path) do
    sql =
      "COPY #{SQL.quote_qualified(table)} FROM #{SQL.quote_string(source_path)} (FORMAT PARQUET)"

    Query.execute(conn, sql)
  end

  @doc """
  Exports a table (or query string when `query: true`) to Parquet via `COPY ... TO`.

  ## Options

    * `:query` - When `true`, treats `source` as a raw `SELECT` query instead of a table name.
    * `:compression` - Compression codec (`:zstd`, `:snappy`, `:gzip`, `:uncompressed`).
    * `:row_group_size` - Row group size integer.
    * `:partition_by` - Column name or list of column names for Hive-partitioned output.
    * `:overwrite` - Boolean (`OVERWRITE_OR_IGNORE`).

  """
  @spec export_parquet(Duckdbex.connection(), String.t() | [String.t()], String.t(), keyword()) ::
          :ok | {:error, Error.t()}
  def export_parquet(conn, source, dest_path, opts \\ []) when is_binary(dest_path) do
    sql = export_parquet_sql(source, dest_path, opts)
    Query.execute(conn, sql)
  end

  @doc false
  def export_parquet_sql(source, dest_path, opts \\ []) do
    source_sql =
      if Keyword.get(opts, :query, false) do
        "(#{source})"
      else
        SQL.quote_qualified(source)
      end

    copy_opts =
      ["FORMAT PARQUET"]
      |> maybe_copy_opt(opts, :compression, fn v -> "COMPRESSION #{SQL.quote_string(v)}" end)
      |> maybe_copy_opt(opts, :row_group_size, fn v ->
        "ROW_GROUP_SIZE #{SQL.format_integer(v)}"
      end)
      |> maybe_copy_opt(opts, :partition_by, &format_partition_by/1)
      |> maybe_copy_opt(opts, :overwrite, fn
        true -> "OVERWRITE_OR_IGNORE true"
        false -> nil
      end)

    "COPY #{source_sql} TO #{SQL.quote_string(dest_path)} (#{Enum.join(copy_opts, ", ")})"
  end

  defp format_partition_by(col) when is_binary(col) or is_atom(col) do
    "PARTITION_BY (#{SQL.quote_ident(col)})"
  end

  defp format_partition_by(cols) when is_list(cols) and cols != [] do
    "PARTITION_BY (#{Enum.map_join(cols, ", ", &SQL.quote_ident/1)})"
  end

  defp maybe_arg(args, opts, key, sql_name, formatter) do
    case Keyword.get(opts, key) do
      nil -> args
      val -> args ++ ["#{sql_name} => #{formatter.(val)}"]
    end
  end

  defp maybe_copy_opt(acc, opts, key, formatter) do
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
end

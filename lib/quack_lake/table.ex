defmodule QuackLake.Table do
  @moduledoc """
  DuckLake 1.0 / 1.1 table layout and metadata helpers: partitioning, sorting,
  and transactional table/column comments (`COMMENT ON`).

  ## Partition Transforms

  `set_partitioned_by/3` accepts column names or structured transform tuples:

    * `"col"` or `:col` — identity partition
    * `{:year, :created_at}` — `year("created_at")`
    * `{:month, :created_at}` — `month("created_at")`
    * `{:day, :created_at}` — `day("created_at")`
    * `{:hour, :created_at}` — `hour("created_at")`
    * `{:epoch_day, :created_at}` — `epoch_day("created_at")`
    * `{:bucket, 16, :user_id}` — `bucket(16, "user_id")`

  ## Sort Order

  `set_sorted_by/3` accepts column names or `{col, direction}` / `{col, direction, nulls}` tuples:

    * `:ts` → `"ts"`
    * `{:ts, :desc}` → `"ts" DESC`
    * `{:ts, :desc, :nulls_last}` → `"ts" DESC NULLS LAST`

  """

  alias QuackLake.{Error, Query, SQL}

  @type partition_expr ::
          String.t()
          | atom()
          | {:year | :month | :day | :hour | :epoch_day, String.t() | atom()}
          | {:bucket, pos_integer(), String.t() | atom()}

  @type sort_expr ::
          String.t()
          | atom()
          | {String.t() | atom(), :asc | :desc}
          | {String.t() | atom(), :asc | :desc, :nulls_first | :nulls_last}

  @doc """
  Configures partition evolution on a DuckLake table (`ALTER TABLE ... SET PARTITIONED BY (...)`).
  """
  @spec set_partitioned_by(Duckdbex.connection(), String.t() | [String.t()], [partition_expr()]) ::
          :ok | {:error, Error.t()}
  def set_partitioned_by(conn, table, partitions) when is_list(partitions) and partitions != [] do
    Query.execute(conn, set_partitioned_by_sql(table, partitions))
  end

  @doc false
  def set_partitioned_by_sql(table, partitions) when is_list(partitions) and partitions != [] do
    exprs = Enum.map_join(partitions, ", ", &format_partition_expr/1)
    "ALTER TABLE #{SQL.quote_qualified(table)} SET PARTITIONED BY (#{exprs})"
  end

  @doc """
  Resets partitioning on a DuckLake table (`ALTER TABLE ... RESET PARTITIONED BY`).
  """
  @spec reset_partitioned_by(Duckdbex.connection(), String.t() | [String.t()]) ::
          :ok | {:error, Error.t()}
  def reset_partitioned_by(conn, table) do
    Query.execute(conn, "ALTER TABLE #{SQL.quote_qualified(table)} RESET PARTITIONED BY")
  end

  @doc """
  Configures sort order on a DuckLake table (`ALTER TABLE ... SET SORTED BY (...)`).
  """
  @spec set_sorted_by(Duckdbex.connection(), String.t() | [String.t()], [sort_expr()]) ::
          :ok | {:error, Error.t()}
  def set_sorted_by(conn, table, sort_exprs) when is_list(sort_exprs) and sort_exprs != [] do
    Query.execute(conn, set_sorted_by_sql(table, sort_exprs))
  end

  @doc false
  def set_sorted_by_sql(table, sort_exprs) when is_list(sort_exprs) and sort_exprs != [] do
    exprs = Enum.map_join(sort_exprs, ", ", &format_sort_expr/1)
    "ALTER TABLE #{SQL.quote_qualified(table)} SET SORTED BY (#{exprs})"
  end

  @doc """
  Resets sort order on a DuckLake table (`ALTER TABLE ... RESET SORTED BY`).
  """
  @spec reset_sorted_by(Duckdbex.connection(), String.t() | [String.t()]) ::
          :ok | {:error, Error.t()}
  def reset_sorted_by(conn, table) do
    Query.execute(conn, "ALTER TABLE #{SQL.quote_qualified(table)} RESET SORTED BY")
  end

  @doc """
  Sets a transactional comment on a table (`COMMENT ON TABLE ... IS '...'`).
  """
  @spec comment(Duckdbex.connection(), String.t() | [String.t()], String.t() | nil) ::
          :ok | {:error, Error.t()}
  def comment(conn, table, text) do
    val = if is_nil(text), do: "NULL", else: SQL.quote_string(text)
    Query.execute(conn, "COMMENT ON TABLE #{SQL.quote_qualified(table)} IS #{val}")
  end

  @doc """
  Sets a transactional comment on a column (`COMMENT ON COLUMN ... IS '...'`).
  """
  @spec comment_column(
          Duckdbex.connection(),
          String.t() | [String.t()],
          String.t() | atom(),
          String.t() | nil
        ) :: :ok | {:error, Error.t()}
  def comment_column(conn, table, column, text) do
    val = if is_nil(text), do: "NULL", else: SQL.quote_string(text)
    col_ref = "#{SQL.quote_qualified(table)}.#{SQL.quote_ident(column)}"
    Query.execute(conn, "COMMENT ON COLUMN #{col_ref} IS #{val}")
  end

  defp format_partition_expr({transform, col})
       when transform in [:year, :month, :day, :hour, :epoch_day] do
    "#{transform}(#{SQL.quote_ident(col)})"
  end

  defp format_partition_expr({:bucket, count, col}) when is_integer(count) and count > 0 do
    "bucket(#{count}, #{SQL.quote_ident(col)})"
  end

  defp format_partition_expr(col) when is_binary(col) or is_atom(col) do
    SQL.quote_ident(col)
  end

  defp format_partition_expr(other) do
    raise ArgumentError, "invalid partition expression: #{inspect(other)}"
  end

  defp format_sort_expr({col, dir, nulls})
       when dir in [:asc, :desc] and nulls in [:nulls_first, :nulls_last] do
    dir_sql = if dir == :asc, do: "ASC", else: "DESC"
    nulls_sql = if nulls == :nulls_first, do: "NULLS FIRST", else: "NULLS LAST"
    "#{SQL.quote_ident(col)} #{dir_sql} #{nulls_sql}"
  end

  defp format_sort_expr({col, dir}) when dir in [:asc, :desc] do
    dir_sql = if dir == :asc, do: "ASC", else: "DESC"
    "#{SQL.quote_ident(col)} #{dir_sql}"
  end

  defp format_sort_expr(col) when is_binary(col) or is_atom(col) do
    SQL.quote_ident(col)
  end

  defp format_sort_expr(other) do
    raise ArgumentError, "invalid sort expression: #{inspect(other)}"
  end
end

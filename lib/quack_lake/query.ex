defmodule QuackLake.Query do
  @moduledoc """
  Ergonomic, type-aware query execution over DuckDB / DuckLake connections.

  Features:
  - Uses `Duckdbex.column_types/1` for lossless decoding (`%Decimal{}`, `%Date{}`,
    `%Time{}`, `%NaiveDateTime{}`, `%DateTime{}`, hugeints, JSON, nested types)
    with a zero-copy fast path when no column requires conversion.
  - Supports both positional (`[1, "a"]`) and named (`%{"id" => 1}`) parameters.
  - Always releases native `QueryResult` resources via `Duckdbex.release/1` in
    `try ... after` (including early stream halts and errors).
  - Emits `:telemetry` spans under `[:quack_lake, :query]`.
  """

  alias QuackLake.{Codec, Error}

  @type params :: list() | map()

  @doc """
  Executes a query and returns all rows as a list of maps keyed by column name.
  """
  @spec all(Duckdbex.connection(), iodata(), params()) :: {:ok, [map()]} | {:error, Error.t()}
  def all(conn, sql, params \\ []) do
    sql_bin = IO.iodata_to_binary(sql)

    with_telemetry(sql_bin, fn ->
      with {:ok, ref} <- run_query(conn, sql_bin, params) do
        try do
          with {:ok, columns} <- fetch_columns(ref, sql_bin),
               {:ok, types} <- fetch_column_types(ref, sql_bin),
               {:ok, rows} <- fetch_all_rows(ref, sql_bin) do
            {:ok, Codec.rows_to_maps(rows, columns, types)}
          end
        after
          Duckdbex.release(ref)
        end
      end
    end)
  end

  @doc """
  Executes a query and returns all rows as maps, raising `QuackLake.Error` on failure.
  """
  @spec all!(Duckdbex.connection(), iodata(), params()) :: [map()]
  def all!(conn, sql, params \\ []) do
    case all(conn, sql, params) do
      {:ok, rows} -> rows
      {:error, error} -> raise error
    end
  end

  @doc """
  Executes a query and returns the first row as a map, or `nil` if empty.

  Uses `Duckdbex.fetch_chunk/1` so only the first chunk is fetched from DuckDB
  and the result handle is released immediately.
  """
  @spec one(Duckdbex.connection(), iodata(), params()) ::
          {:ok, map() | nil} | {:error, Error.t()}
  def one(conn, sql, params \\ []) do
    sql_bin = IO.iodata_to_binary(sql)

    with_telemetry(sql_bin, fn ->
      with {:ok, ref} <- run_query(conn, sql_bin, params) do
        try do
          with {:ok, columns} <- fetch_columns(ref, sql_bin),
               {:ok, types} <- fetch_column_types(ref, sql_bin),
               {:ok, chunk} <- fetch_chunk_rows(ref, sql_bin) do
            case chunk do
              [first | _] -> {:ok, hd(Codec.rows_to_maps([first], columns, types))}
              [] -> {:ok, nil}
            end
          end
        after
          Duckdbex.release(ref)
        end
      end
    end)
  end

  @doc """
  Executes a query and returns the first row as a map (or `nil`), raising on failure.
  """
  @spec one!(Duckdbex.connection(), iodata(), params()) :: map() | nil
  def one!(conn, sql, params \\ []) do
    case one(conn, sql, params) do
      {:ok, row} -> row
      {:error, error} -> raise error
    end
  end

  @doc """
  Executes a SQL statement (DDL, INSERT, UPDATE, DELETE, CALL) without returning rows.
  """
  @spec execute(Duckdbex.connection(), iodata(), params()) :: :ok | {:error, Error.t()}
  def execute(conn, sql, params \\ []) do
    sql_bin = IO.iodata_to_binary(sql)

    with_telemetry(sql_bin, fn ->
      with {:ok, ref} <- run_query(conn, sql_bin, params) do
        Duckdbex.release(ref)
        :ok
      end
    end)
  end

  @doc """
  Executes a SQL statement without returning rows, raising `QuackLake.Error` on failure.
  """
  @spec execute!(Duckdbex.connection(), iodata(), params()) :: :ok
  def execute!(conn, sql, params \\ []) do
    case execute(conn, sql, params) do
      :ok -> :ok
      {:error, error} -> raise error
    end
  end

  @doc """
  Returns a lazy `Stream` of result maps fetched chunk-by-chunk from DuckDB.

  Raises `QuackLake.Error` if the query or chunk fetch fails, and always releases
  the native result handle when enumeration completes, halts early (e.g., via
  `Enum.take/2`), or raises.
  """
  @spec stream(Duckdbex.connection(), iodata(), params()) :: Enumerable.t()
  def stream(conn, sql, params \\ []) do
    sql_bin = IO.iodata_to_binary(sql)

    Stream.resource(
      fn ->
        case run_query(conn, sql_bin, params) do
          {:ok, ref} ->
            case {fetch_columns(ref, sql_bin), fetch_column_types(ref, sql_bin)} do
              {{:ok, cols}, {:ok, types}} ->
                {ref, cols, types}

              {{:error, error}, _} ->
                Duckdbex.release(ref)
                raise error

              {_, {:error, error}} ->
                Duckdbex.release(ref)
                raise error
            end

          {:error, error} ->
            raise error
        end
      end,
      fn {ref, cols, types} = state ->
        case fetch_chunk_rows(ref, sql_bin) do
          {:ok, []} -> {:halt, state}
          {:ok, rows} -> {Codec.rows_to_maps(rows, cols, types), state}
          {:error, error} -> raise error
        end
      end,
      fn {ref, _cols, _types} ->
        Duckdbex.release(ref)
      end
    )
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp run_query(conn, sql, []) do
    case Duckdbex.query(conn, sql) do
      {:ok, ref} -> {:ok, ref}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp run_query(conn, sql, params) when is_list(params) or is_map(params) do
    encoded = Codec.encode_params(params)

    case Duckdbex.query(conn, sql, encoded) do
      {:ok, ref} -> {:ok, ref}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp fetch_columns(ref, sql) do
    case Duckdbex.columns(ref) do
      cols when is_list(cols) -> {:ok, cols}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp fetch_column_types(ref, sql) do
    case Duckdbex.column_types(ref) do
      types when is_list(types) -> {:ok, types}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp fetch_all_rows(ref, sql) do
    case Duckdbex.fetch_all(ref) do
      rows when is_list(rows) -> {:ok, rows}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp fetch_chunk_rows(ref, sql) do
    case Duckdbex.fetch_chunk(ref) do
      rows when is_list(rows) -> {:ok, rows}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp with_telemetry(sql, fun) do
    metadata = %{sql: sql}

    :telemetry.span([:quack_lake, :query], metadata, fn ->
      result = fun.()
      {result, metadata}
    end)
  end
end

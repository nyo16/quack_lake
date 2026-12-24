defmodule QuackLake.Appender do
  @moduledoc """
  High-performance bulk data loading using DuckDB's native Appender API.

  Uses `QuackLake.Codec.encode_param/1` for lossless Elixir value encoding
  (`%Decimal{}`, `%Date{}`, `%Time{}`, `%NaiveDateTime{}`, `%DateTime{}`, hugeints)
  and guarantees proper `appender_close/1` + `Duckdbex.release/1` cleanup on
  errors via `with_appender/4`.

  ## Recommended Usage (`with_appender/4`)

      {:ok, :done} =
        QuackLake.Appender.with_appender(conn, "events", [], fn appender ->
          :ok = QuackLake.Appender.append_rows(appender, [
            [1, "click", ~U[2026-12-24 10:00:00Z]],
            [2, "view", ~U[2026-12-24 10:01:00Z]]
          ])
          :done
        end)

  ## Schema-Qualified Tables

      QuackLake.Appender.new(conn, "analytics.events")
      QuackLake.Appender.new(conn, "analytics", "events")

  """

  alias QuackLake.{Codec, Error}

  defstruct [:ref, :conn, :schema, :table]

  @type t :: %__MODULE__{
          ref: Duckdbex.appender(),
          conn: Duckdbex.connection(),
          schema: String.t() | nil,
          table: String.t()
        }

  @doc """
  Creates a new Appender for `table` (supports `"table"` or `"schema.table"`).

  Keep `conn` alive until `close/1` succeeds. Prefer `with_appender/4` for
  automatic cleanup.
  """
  @spec new(Duckdbex.connection(), String.t()) :: {:ok, t()} | {:error, Error.t()}
  def new(conn, table) when is_reference(conn) and is_binary(table) do
    case String.split(table, ".", parts: 2) do
      [schema, tbl] -> new(conn, schema, tbl)
      [tbl] -> open_appender(conn, nil, tbl)
    end
  end

  @doc """
  Creates a new Appender for `table` inside `schema` using 3-arity `Duckdbex.appender/3`.
  """
  @spec new(Duckdbex.connection(), String.t(), String.t()) :: {:ok, t()} | {:error, Error.t()}
  def new(conn, schema, table)
      when is_reference(conn) and is_binary(schema) and is_binary(table) do
    open_appender(conn, schema, table)
  end

  @doc """
  Creates a new Appender, raising `QuackLake.Error` on failure.
  """
  @spec new!(Duckdbex.connection(), String.t()) :: t()
  def new!(conn, table) do
    case new(conn, table) do
      {:ok, appender} -> appender
      {:error, error} -> raise error
    end
  end

  @doc """
  Creates a new schema-qualified Appender, raising `QuackLake.Error` on failure.
  """
  @spec new!(Duckdbex.connection(), String.t(), String.t()) :: t()
  def new!(conn, schema, table) do
    case new(conn, schema, table) do
      {:ok, appender} -> appender
      {:error, error} -> raise error
    end
  end

  @doc """
  Opens an Appender, executes `fun.(appender)`, and guarantees flush + close
  (and `Duckdbex.release/1` on error or exception).

  ## Options

    * `:schema` - Optional schema name (alternative to passing `"schema.table"`).

  """
  @spec with_appender(Duckdbex.connection(), String.t(), keyword(), (t() -> result)) ::
          {:ok, result} | {:error, Error.t()}
        when result: var
  def with_appender(conn, table, opts \\ [], fun)
      when is_reference(conn) and is_binary(table) and is_function(fun, 1) do
    opened =
      case Keyword.get(opts, :schema) do
        nil -> new(conn, table)
        schema -> new(conn, schema, table)
      end

    with {:ok, appender} <- opened do
      try do
        result = fun.(appender)

        case close(appender) do
          :ok -> {:ok, result}
          {:error, _} = err -> err
        end
      rescue
        e ->
          Duckdbex.release(appender.ref)
          reraise e, __STACKTRACE__
      catch
        kind, reason ->
          Duckdbex.release(appender.ref)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    end
  end

  @doc """
  Appends a single row (list of column values in table order).

  For bulk loading, prefer `append_rows/2` to batch NIF calls.
  """
  @spec append(t(), list()) :: :ok | {:error, Error.t()}
  def append(%__MODULE__{ref: ref}, row) when is_list(row) do
    encoded = Enum.map(row, &Codec.encode_param/1)

    case Duckdbex.appender_add_row(ref, encoded) do
      :ok -> :ok
      {:error, reason} -> {:error, Error.wrap(reason)}
    end
  end

  @doc """
  Appends multiple rows in a single NIF batch call.
  """
  @spec append_rows(t(), [list()]) :: :ok | {:error, Error.t()}
  def append_rows(%__MODULE__{ref: ref}, rows) when is_list(rows) do
    encoded = Enum.map(rows, fn row -> Enum.map(row, &Codec.encode_param/1) end)

    case Duckdbex.appender_add_rows(ref, encoded) do
      :ok -> :ok
      {:error, reason} -> {:error, Error.wrap(reason)}
    end
  end

  @doc """
  Flushes buffered rows to DuckDB without closing the appender.
  """
  @spec flush(t()) :: :ok | {:error, Error.t()}
  def flush(%__MODULE__{ref: ref}) do
    case Duckdbex.appender_flush(ref) do
      :ok -> :ok
      {:error, reason} -> {:error, Error.wrap(reason)}
    end
  end

  @doc """
  Flushes buffered rows and closes the appender.

  If closing fails, explicitly calls `Duckdbex.release/1` on the appender resource
  so it is cleaned up on a dirty scheduler rather than leaking to GC.
  """
  @spec close(t()) :: :ok | {:error, Error.t()}
  def close(%__MODULE__{ref: ref}) do
    case Duckdbex.appender_close(ref) do
      :ok ->
        :ok

      {:error, reason} ->
        Duckdbex.release(ref)
        {:error, Error.wrap(reason)}
    end
  end

  defp open_appender(conn, nil, table) do
    case Duckdbex.appender(conn, table) do
      {:ok, ref} -> {:ok, %__MODULE__{ref: ref, conn: conn, schema: nil, table: table}}
      {:error, reason} -> {:error, Error.wrap(reason)}
    end
  end

  defp open_appender(conn, schema, table) do
    case Duckdbex.appender(conn, schema, table) do
      {:ok, ref} -> {:ok, %__MODULE__{ref: ref, conn: conn, schema: schema, table: table}}
      {:error, reason} -> {:error, Error.wrap(reason)}
    end
  end
end

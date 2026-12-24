defmodule QuackLake.Pool.Exec do
  @moduledoc false

  defstruct [:fun]

  defimpl DBConnection.Query do
    def parse(query, _opts), do: query
    def describe(query, _opts), do: query
    def encode(_query, params, _opts), do: params
    def decode(_query, result, _opts), do: result
  end
end

defmodule QuackLake.Pool.Protocol do
  @moduledoc """
  `DBConnection` protocol implementation for DuckDB / DuckLake.

  Connects to a shared `QuackLake.Database` (recommended, via `use QuackLake.Lake`)
  or opens a standalone DuckDB database when used directly with `DBConnection`.

  Implements:
  - Explicit `Duckdbex.release/1` on `disconnect/2`, `handle_close/3`,
    `handle_deallocate/4`, and after every query execution.
  - Native `Duckdbex.begin_transaction/1`, `commit/1`, `rollback/1`, and
    `has_active_transaction/1` with strict `DBConnection` 2.x return contracts.
  - Type-aware decoding via `Duckdbex.column_types/1` with zero-copy fast path.
  - Chunked cursors (`handle_declare`/`handle_fetch`/`handle_deallocate`).
  - Exclusive raw-connection checkout execution.
  """

  use DBConnection

  alias QuackLake.{Codec, Config, Connection, Database, Error}
  alias QuackLake.DBConnection.{Query, Result}
  alias QuackLake.Pool.Exec

  defstruct [
    :db,
    :conn,
    :config,
    owns_db: false,
    transaction_status: :idle
  ]

  @type t :: %__MODULE__{
          db: Duckdbex.db(),
          conn: Duckdbex.connection(),
          config: Config.t(),
          owns_db: boolean(),
          transaction_status: :idle | :transaction | :error
        }

  @impl true
  def connect(opts) do
    case Keyword.get(opts, :database) do
      db_server when is_atom(db_server) and not is_nil(db_server) ->
        connect_shared(db_server)

      db_server when is_pid(db_server) ->
        connect_shared(db_server)

      _ ->
        connect_standalone(opts)
    end
  end

  defp connect_shared(db_server) do
    {db, config} = Database.get_db(db_server)

    case Connection.connect_to_database(db, config) do
      {:ok, conn} ->
        {:ok, %__MODULE__{db: db, conn: conn, config: config, owns_db: false}}

      {:error, error} ->
        {:error, error}
    end
  end

  defp connect_standalone(opts) do
    config = Config.new(opts)

    with {:ok, db} <- Connection.open_database(config) do
      case Connection.connect_to_database(db, config) do
        {:ok, conn} ->
          {:ok, %__MODULE__{db: db, conn: conn, config: config, owns_db: true}}

        {:error, error} ->
          Duckdbex.release(db)
          {:error, error}
      end
    end
  end

  @impl true
  def disconnect(_err, %__MODULE__{conn: conn, db: db, owns_db: owns_db}) do
    if is_reference(conn), do: Duckdbex.release(conn)
    if owns_db and is_reference(db), do: Duckdbex.release(db)
    :ok
  end

  @impl true
  def checkout(state), do: {:ok, state}

  @impl true
  def ping(%__MODULE__{conn: conn} = state) do
    case Duckdbex.query(conn, "SELECT 1") do
      {:ok, ref} ->
        Duckdbex.release(ref)
        {:ok, state}

      {:error, reason} ->
        {:disconnect, Error.wrap(reason, type: :connection), state}
    end
  end

  @impl true
  def handle_status(_opts, %__MODULE__{transaction_status: status} = state) do
    {status, state}
  end

  @impl true
  def handle_prepare(%Query{statement: statement} = query, opts, %__MODULE__{conn: conn} = state) do
    if Keyword.get(opts, :prepare, false) do
      case Duckdbex.prepare_statement(conn, statement) do
        {:ok, stmt} ->
          {:ok, %{query | stmt: stmt}, state}

        {:error, reason} ->
          {:error, Error.wrap(reason, sql: statement), state}
      end
    else
      {:ok, query, state}
    end
  end

  @impl true
  def handle_execute(%Exec{fun: fun} = query, _params, _opts, %__MODULE__{conn: conn} = state) do
    result = fun.(conn)
    {:ok, query, result, sync_tx_status(state)}
  end

  def handle_execute(
        %Query{statement: statement, stmt: stmt} = query,
        params,
        _opts,
        %__MODULE__{conn: conn} = state
      ) do
    metadata = %{sql: statement}

    :telemetry.span([:quack_lake, :query], metadata, fn ->
      outcome = execute_statement(conn, statement, stmt, params)

      response =
        case outcome do
          {:ok, result} ->
            {:ok, query, result, state}

          {:error, error} ->
            new_state =
              if state.transaction_status == :transaction do
                %{state | transaction_status: :error}
              else
                state
              end

            {:error, error, new_state}
        end

      {response, metadata}
    end)
  end

  @impl true
  def handle_close(%Query{stmt: stmt}, _opts, state) when is_reference(stmt) do
    Duckdbex.release(stmt)
    {:ok, %Result{command: :close}, state}
  end

  def handle_close(_query, _opts, state) do
    {:ok, %Result{command: :close}, state}
  end

  @impl true
  def handle_begin(_opts, %__MODULE__{transaction_status: :idle, conn: conn} = state) do
    case Duckdbex.begin_transaction(conn) do
      :ok ->
        {:ok, %Result{command: :begin}, %{state | transaction_status: :transaction}}

      {:error, reason} ->
        {:disconnect, Error.wrap(reason, type: :transaction), state}
    end
  end

  def handle_begin(_opts, %__MODULE__{transaction_status: status} = state) do
    {status, state}
  end

  @impl true
  def handle_commit(_opts, %__MODULE__{transaction_status: :transaction, conn: conn} = state) do
    case Duckdbex.commit(conn) do
      :ok ->
        {:ok, %Result{command: :commit}, %{state | transaction_status: :idle}}

      {:error, reason} ->
        {:disconnect, Error.wrap(reason, type: :transaction),
         %{state | transaction_status: :idle}}
    end
  end

  def handle_commit(_opts, %__MODULE__{transaction_status: status} = state) do
    {status, state}
  end

  @impl true
  def handle_rollback(_opts, %__MODULE__{transaction_status: status, conn: conn} = state)
      when status in [:transaction, :error] do
    case Duckdbex.rollback(conn) do
      :ok ->
        {:ok, %Result{command: :rollback}, %{state | transaction_status: :idle}}

      {:error, reason} ->
        # DuckDB may have already auto-aborted the transaction on error
        case Duckdbex.has_active_transaction(conn) do
          {:ok, false} ->
            {:ok, %Result{command: :rollback}, %{state | transaction_status: :idle}}

          _ ->
            {:disconnect, Error.wrap(reason, type: :transaction), state}
        end
    end
  end

  def handle_rollback(_opts, %__MODULE__{transaction_status: status} = state) do
    {status, state}
  end

  @impl true
  def handle_declare(
        %Query{statement: statement, stmt: stmt} = query,
        params,
        _opts,
        %__MODULE__{conn: conn} = state
      ) do
    case run_raw(conn, statement, stmt, params) do
      {:ok, ref} ->
        with cols when is_list(cols) <- Duckdbex.columns(ref),
             types when is_list(types) <- Duckdbex.column_types(ref) do
          cursor = %{ref: ref, columns: cols, types: types, sql: statement}
          {:ok, query, cursor, state}
        else
          {:error, reason} ->
            Duckdbex.release(ref)
            {:error, Error.wrap(reason, sql: statement), state}
        end

      {:error, error} ->
        {:error, error, state}
    end
  end

  @impl true
  def handle_fetch(_query, %{ref: ref, columns: cols, types: types, sql: sql}, _opts, state) do
    case Duckdbex.fetch_chunk(ref) do
      [] ->
        {:halt, %Result{columns: cols, rows: [], num_rows: 0}, state}

      rows when is_list(rows) ->
        decoded = Codec.decode_rows(rows, types)
        {:cont, %Result{columns: cols, rows: decoded, num_rows: length(decoded)}, state}

      {:error, reason} ->
        {:error, Error.wrap(reason, sql: sql), state}
    end
  end

  @impl true
  def handle_deallocate(_query, %{ref: ref}, _opts, state) do
    Duckdbex.release(ref)
    {:ok, %Result{command: :deallocate}, state}
  end

  def handle_deallocate(_query, _cursor, _opts, state) do
    {:ok, %Result{command: :deallocate}, state}
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp execute_statement(conn, statement, stmt, params) do
    with {:ok, ref} <- run_raw(conn, statement, stmt, params) do
      try do
        with cols when is_list(cols) <- Duckdbex.columns(ref),
             types when is_list(types) <- Duckdbex.column_types(ref),
             rows when is_list(rows) <- Duckdbex.fetch_all(ref) do
          decoded = Codec.decode_rows(rows, types)

          {:ok,
           %Result{
             columns: cols,
             rows: decoded,
             num_rows: length(decoded)
           }}
        else
          {:error, reason} ->
            {:error, Error.wrap(reason, sql: statement)}
        end
      after
        Duckdbex.release(ref)
      end
    end
  end

  defp run_raw(conn, statement, nil, []) do
    case Duckdbex.query(conn, statement) do
      {:ok, ref} -> {:ok, ref}
      {:error, reason} -> {:error, Error.wrap(reason, sql: statement)}
    end
  end

  defp run_raw(conn, statement, nil, params) when is_list(params) or is_map(params) do
    case Duckdbex.query(conn, statement, Codec.encode_params(params)) do
      {:ok, ref} -> {:ok, ref}
      {:error, reason} -> {:error, Error.wrap(reason, sql: statement)}
    end
  end

  defp run_raw(_conn, statement, stmt, []) when is_reference(stmt) do
    case Duckdbex.execute_statement(stmt) do
      {:ok, ref} -> {:ok, ref}
      {:error, reason} -> {:error, Error.wrap(reason, sql: statement)}
    end
  end

  defp run_raw(_conn, statement, stmt, params)
       when is_reference(stmt) and (is_list(params) or is_map(params)) do
    case Duckdbex.execute_statement(stmt, Codec.encode_params(params)) do
      {:ok, ref} -> {:ok, ref}
      {:error, reason} -> {:error, Error.wrap(reason, sql: statement)}
    end
  end

  defp sync_tx_status(%__MODULE__{conn: conn, transaction_status: current} = state) do
    case Duckdbex.has_active_transaction(conn) do
      {:ok, true} when current == :idle -> %{state | transaction_status: :transaction}
      {:ok, false} when current != :idle -> %{state | transaction_status: :idle}
      _ -> state
    end
  end
end

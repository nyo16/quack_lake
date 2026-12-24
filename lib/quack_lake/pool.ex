defmodule QuackLake.Pool do
  @moduledoc """
  Pooled execution helpers backing `use QuackLake.Lake` modules and standalone
  `DBConnection` pools started with `QuackLake.Pool.Protocol`.
  """

  alias QuackLake.{Error, Query, Transaction}
  alias QuackLake.DBConnection.Query, as: DBQuery
  alias QuackLake.DBConnection.Result
  alias QuackLake.Pool.Exec

  @doc """
  Executes a query on the pool and returns all rows as a list of maps.
  """
  @spec query(DBConnection.conn(), iodata(), list() | map(), keyword()) ::
          {:ok, [map()]} | {:error, Error.t()}
  def query(pool, sql, params \\ [], opts \\ []) do
    sql_bin = IO.iodata_to_binary(sql)
    query = DBQuery.new(sql_bin)

    case DBConnection.prepare_execute(pool, query, params, opts) do
      {:ok, _query, %Result{} = result} -> {:ok, Result.to_maps(result)}
      {:error, %Error{} = err} -> {:error, err}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql_bin)}
    end
  end

  @doc """
  Executes a query on the pool and returns the first row as a map, or `nil`.
  """
  @spec query_one(DBConnection.conn(), iodata(), list() | map(), keyword()) ::
          {:ok, map() | nil} | {:error, Error.t()}
  def query_one(pool, sql, params \\ [], opts \\ []) do
    checkout(pool, opts, fn conn ->
      Query.one(conn, sql, params)
    end)
  end

  @doc """
  Executes a SQL statement on the pool without returning rows.
  """
  @spec execute(DBConnection.conn(), iodata(), list() | map(), keyword()) ::
          :ok | {:error, Error.t()}
  def execute(pool, sql, params \\ [], opts \\ []) do
    sql_bin = IO.iodata_to_binary(sql)
    query = DBQuery.new(sql_bin)

    case DBConnection.prepare_execute(pool, query, params, opts) do
      {:ok, _query, %Result{}} -> :ok
      {:error, %Error{} = err} -> {:error, err}
      {:error, reason} -> {:error, Error.wrap(reason, sql: sql_bin)}
    end
  end

  @doc """
  Returns a lazy, pull-based `Stream` of result maps fetched chunk-by-chunk
  from a pooled connection via `DBConnection.prepare_stream/4`.

  Always releases the native cursor (`handle_deallocate` → `Duckdbex.release/1`)
  and returns the connection to the pool when enumeration completes, halts early
  (e.g., `Enum.take/2`), or raises.
  """
  @spec stream(DBConnection.conn(), iodata(), list() | map(), keyword()) :: Enumerable.t()
  def stream(pool, sql, params \\ [], opts \\ []) do
    sql_bin = IO.iodata_to_binary(sql)
    query = DBQuery.new(sql_bin)

    Stream.resource(
      fn ->
        parent = self()
        ref = make_ref()

        worker =
          spawn_link(fn ->
            try do
              DBConnection.run(
                pool,
                fn conn ->
                  stream = DBConnection.prepare_stream(conn, query, params, opts)

                  result =
                    Enum.reduce_while(stream, :ok, fn %Result{} = chunk, :ok ->
                      case pull_next(ref) do
                        :next ->
                          send(parent, {ref, {:rows, Result.to_maps(chunk)}})
                          {:cont, :ok}

                        :stop ->
                          {:halt, :stopped}
                      end
                    end)

                  case result do
                    :ok ->
                      # Wait for consumer's final :next or :stop so we respond cleanly
                      case pull_next(ref) do
                        :next -> send(parent, {ref, :halt})
                        :stop -> send(parent, {ref, :stopped})
                      end

                    :stopped ->
                      send(parent, {ref, :stopped})
                  end
                end,
                opts
              )
            rescue
              e ->
                case pull_next(ref) do
                  :next -> send(parent, {ref, {:error, e}})
                  :stop -> send(parent, {ref, :stopped})
                end
            end
          end)

        {worker, ref}
      end,
      fn {worker, ref} = state ->
        send(worker, {ref, :next})

        receive do
          {^ref, {:rows, rows}} -> {rows, state}
          {^ref, :halt} -> {:halt, state}
          {^ref, {:error, err}} -> raise Error.wrap(err, sql: sql_bin)
        end
      end,
      fn {worker, ref} ->
        if Process.alive?(worker) do
          send(worker, {ref, :stop})

          receive do
            {^ref, :stopped} -> :ok
          after
            5_000 -> :ok
          end
        end
      end
    )
  end

  @doc """
  Checks out an exclusive raw `Duckdbex.connection()` from the pool for the duration of `fun`.

  `fun` executes in the calling process while the `DBConnection` pool exclusively holds
  the connection, ensuring concurrent callers never share a connection and the connection
  is always returned to the pool even on exception.
  """
  @spec checkout(DBConnection.conn(), keyword(), (Duckdbex.connection() -> result)) :: result
        when result: var
  def checkout(pool, opts \\ [], fun) when is_function(fun, 1) do
    exec = %Exec{fun: fun}

    case DBConnection.execute(pool, exec, nil, opts) do
      {:ok, _query, result} -> result
      {:error, %Error{} = err} -> {:error, err}
      {:error, reason} -> {:error, Error.wrap(reason)}
    end
  end

  @doc """
  Runs `fun` inside a transaction on a checked-out connection from the pool.

  Supports commit metadata (`author:`, `message:`, `extra_info:`) and optimistic
  concurrency conflict retries (`retry: [max_attempts: 5, ...]`) via
  `QuackLake.Transaction.run/3`.
  """
  @spec transaction(
          DBConnection.conn(),
          String.t() | nil,
          keyword(),
          (Duckdbex.connection() -> term())
        ) :: {:ok, term()} | {:error, term()}
  def transaction(pool, lake_name, opts \\ [], fun) when is_function(fun, 1) do
    {tx_opts, pool_opts} =
      Keyword.split(opts, [:author, :message, :extra_info, :retry, :lake])

    tx_opts =
      if lake_name && not Keyword.has_key?(tx_opts, :lake) do
        Keyword.put(tx_opts, :lake, lake_name)
      else
        tx_opts
      end

    checkout(pool, pool_opts, fn conn ->
      Transaction.run(conn, tx_opts, fun)
    end)
  end

  defp pull_next(ref) do
    receive do
      {^ref, :next} -> :next
      {^ref, :stop} -> :stop
    end
  end
end

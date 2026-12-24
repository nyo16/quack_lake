defmodule QuackLake.Transaction do
  @moduledoc """
  Transaction helpers with DuckLake commit attribution (`set_commit_message`)
  and optional optimistic-concurrency conflict retry.

  ## Examples

      {:ok, :inserted} =
        QuackLake.Transaction.run(conn, [
          lake: "my_lake",
          author: "ingest-worker",
          message: "Load daily events",
          extra_info: %{batch_id: "2026-12-24"},
          retry: [max_attempts: 5, base_delay_ms: 50]
        ], fn conn ->
          QuackLake.execute!(conn, "INSERT INTO my_lake.events VALUES ($1, $2)", [1, "click"])
          :inserted
        end)

  """

  alias QuackLake.{Error, Query, SQL}

  @default_base_delay_ms 50
  @default_backoff 2.0

  @doc """
  Runs `fun` inside a DuckDB/DuckLake transaction using native NIF transaction calls.

  If `fun` raises, throws, exits, or returns `{:error, reason}` (when `:rollback_on_error`
  is `true`, the default), the transaction is rolled back.

  ## Options

    * `:lake` - Lake alias (required when setting commit attribution).
    * `:author` - Commit author string (requires `:lake` and `:message`).
    * `:message` - Commit message string (requires `:lake` and `:author`).
    * `:extra_info` - Optional commit extra info (string, or map/list automatically JSON-encoded).
    * `:rollback_on_error` - Roll back when `fun` returns `{:error, _}`. Defaults to `true`.
    * `:retry` - Retry configuration on `:conflict` errors:
      * `false` (default) — no retries
      * `true` — retry up to 3 times with exponential backoff
      * `[max_attempts: 5, base_delay_ms: 50, backoff: 2.0]`

  """
  @spec run(Duckdbex.connection(), keyword(), (Duckdbex.connection() -> term())) ::
          {:ok, term()} | {:error, term()}
  def run(conn, opts \\ [], fun) when is_reference(conn) and is_function(fun, 1) do
    {max_attempts, base_delay, backoff} = parse_retry(Keyword.get(opts, :retry, false))
    do_run(conn, opts, fun, 1, max_attempts, base_delay, backoff)
  end

  @doc """
  Sets DuckLake commit attribution metadata inside an active transaction
  (`CALL <lake>.set_commit_message(...)`).
  """
  @spec set_commit_message(
          Duckdbex.connection(),
          String.t() | atom(),
          String.t(),
          String.t(),
          keyword()
        ) :: :ok | {:error, Error.t()}
  def set_commit_message(conn, lake_name, author, message, opts \\ []) do
    sql = commit_message_sql(lake_name, author, message, opts)
    Query.execute(conn, sql)
  end

  @doc false
  def commit_message_sql(lake_name, author, message, opts \\ []) do
    args = [SQL.quote_string(author), SQL.quote_string(message)]

    args =
      case Keyword.get(opts, :extra_info) do
        nil ->
          args

        info when is_binary(info) ->
          args ++ ["extra_info => #{SQL.quote_string(info)}"]

        info when is_map(info) or is_list(info) ->
          encoded = JSON.encode!(info)
          args ++ ["extra_info => #{SQL.quote_string(encoded)}"]
      end

    "CALL #{SQL.quote_ident(lake_name)}.set_commit_message(#{Enum.join(args, ", ")})"
  end

  # ---------------------------------------------------------------------------
  # Private Helpers
  # ---------------------------------------------------------------------------

  defp do_run(conn, opts, fun, attempt, max_attempts, base_delay, backoff) do
    case execute_once(conn, opts, fun) do
      {:ok, result} ->
        {:ok, result}

      {:error, %Error{type: :conflict}} when attempt < max_attempts ->
        sleep_ms = trunc(base_delay * :math.pow(backoff, attempt - 1))
        Process.sleep(sleep_ms)
        do_run(conn, opts, fun, attempt + 1, max_attempts, base_delay, backoff)

      {:error, _} = err ->
        err
    end
  end

  defp execute_once(conn, opts, fun) do
    rollback_on_error? = Keyword.get(opts, :rollback_on_error, true)

    case Duckdbex.begin_transaction(conn) do
      :ok ->
        try do
          with :ok <- maybe_set_commit_message(conn, opts) do
            result = fun.(conn)

            case result do
              {:error, reason} when rollback_on_error? ->
                safe_rollback(conn)
                {:error, reason}

              {:ok, value} ->
                commit_and_return(conn, value)

              other ->
                commit_and_return(conn, other)
            end
          else
            {:error, err} ->
              safe_rollback(conn)
              {:error, err}
          end
        rescue
          e ->
            safe_rollback(conn)
            reraise e, __STACKTRACE__
        catch
          kind, reason ->
            safe_rollback(conn)
            :erlang.raise(kind, reason, __STACKTRACE__)
        end

      {:error, reason} ->
        {:error, Error.wrap(reason, type: :transaction)}
    end
  end

  defp commit_and_return(conn, value) do
    case Duckdbex.commit(conn) do
      :ok ->
        {:ok, value}

      {:error, reason} ->
        safe_rollback(conn)
        {:error, Error.wrap(reason)}
    end
  end

  defp safe_rollback(conn) do
    case Duckdbex.has_active_transaction(conn) do
      {:ok, true} -> Duckdbex.rollback(conn)
      _ -> :ok
    end
  end

  defp maybe_set_commit_message(conn, opts) do
    case {Keyword.get(opts, :lake), Keyword.get(opts, :author), Keyword.get(opts, :message)} do
      {_lake, nil, nil} ->
        :ok

      {lake, author, message}
      when not is_nil(lake) and is_binary(author) and is_binary(message) ->
        set_commit_message(conn, lake, author, message,
          extra_info: Keyword.get(opts, :extra_info)
        )

      {nil, _, _} ->
        {:error,
         Error.exception(
           message: ":lake option is required when setting :author/:message commit attribution",
           type: :invalid_argument
         )}

      _ ->
        {:error,
         Error.exception(
           message: "both :author and :message strings are required for commit attribution",
           type: :invalid_argument
         )}
    end
  end

  defp parse_retry(false), do: {1, 0, 1.0}
  defp parse_retry(nil), do: {1, 0, 1.0}
  defp parse_retry(true), do: {3, @default_base_delay_ms, @default_backoff}

  defp parse_retry(opts) when is_list(opts) do
    {
      Keyword.get(opts, :max_attempts, 3),
      Keyword.get(opts, :base_delay_ms, @default_base_delay_ms),
      Keyword.get(opts, :backoff, @default_backoff)
    }
  end
end

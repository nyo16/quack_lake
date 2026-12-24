defmodule QuackLake.Options do
  @moduledoc """
  DuckLake catalog, schema, and table option management (`ducklake_options`,
  `ducklake_set_option`) plus DuckLake session retry tuning.

  ## Scopes

  Options can be set at global (lake), schema, or table scope:

      QuackLake.Options.set(conn, "my_lake", :parquet_compression, "zstd")
      QuackLake.Options.set(conn, "my_lake", :data_inlining_row_limit, 100, table_name: "events")
      QuackLake.Options.set(conn, "my_lake", :auto_compact, false, schema: "raw")

  ## Bulk Policy Application

      QuackLake.Options.apply(conn, "my_lake",
        parquet_compression: "zstd",
        target_file_size: "512MB",
        expire_older_than: "30 days",
        delete_older_than: "7 days"
      )

  """

  alias QuackLake.{Error, Query, SQL}

  @retry_settings %{
    max_retry_count: "ducklake_max_retry_count",
    retry_wait_ms: "ducklake_retry_wait_ms",
    retry_backoff: "ducklake_retry_backoff"
  }

  @doc """
  Lists active persisted DuckLake options (`CALL <lake>.options()`).
  """
  @spec list(Duckdbex.connection(), String.t() | atom()) :: {:ok, [map()]} | {:error, Error.t()}
  def list(conn, lake_name) do
    Query.all(conn, "SELECT * FROM #{SQL.quote_ident(lake_name)}.options()")
  end

  @doc """
  Sets a DuckLake option at global, schema, or table scope.

  ## Options

    * `:schema` - Restrict option to a specific schema name.
    * `:table_name` - Restrict option to a specific table name.

  """
  @spec set(Duckdbex.connection(), String.t() | atom(), atom() | String.t(), term(), keyword()) ::
          :ok | {:error, Error.t()}
  def set(conn, lake_name, key, value, opts \\ []) do
    sql = set_sql(lake_name, key, value, opts)
    Query.execute(conn, sql)
  end

  @doc """
  Builds the SQL statement for `CALL <lake>.set_option(...)`.
  """
  @spec set_sql(String.t() | atom(), atom() | String.t(), term(), keyword()) :: String.t()
  def set_sql(lake_name, key, value, opts \\ []) do
    args =
      [SQL.quote_string(key), SQL.format_value(value)]
      |> maybe_named_arg(opts, :schema, "schema", &SQL.quote_string/1)
      |> maybe_named_arg(opts, :table_name, "table_name", &SQL.quote_string/1)

    "CALL #{SQL.quote_ident(lake_name)}.set_option(#{Enum.join(args, ", ")})"
  end

  @doc """
  Applies a keyword list or map of DuckLake options to a lake (optionally scoped
  by `:schema` and/or `:table_name`).
  """
  @spec apply(Duckdbex.connection(), String.t() | atom(), keyword() | map(), keyword()) ::
          :ok | {:error, Error.t()}
  def apply(conn, lake_name, options, scope_opts \\ [])

  def apply(_conn, _lake_name, [], _scope_opts), do: :ok
  def apply(_conn, _lake_name, options, _scope_opts) when options == %{}, do: :ok

  def apply(conn, lake_name, options, scope_opts) when is_list(options) or is_map(options) do
    Enum.reduce_while(options, :ok, fn {key, value}, :ok ->
      case set(conn, lake_name, key, value, scope_opts) do
        :ok -> {:cont, :ok}
        {:error, _} = err -> {:halt, err}
      end
    end)
  end

  @doc """
  Applies DuckLake optimistic-concurrency retry settings on the current session.

  ## Supported Keys

    * `:max_retry_count` - integer (DuckDB default: `10`)
    * `:retry_wait_ms` - integer milliseconds (DuckDB default: `100`)
    * `:retry_backoff` - float backoff multiplier (DuckDB default: `1.5`)

  """
  @spec apply_retry(Duckdbex.connection(), keyword() | map()) :: :ok | {:error, Error.t()}
  def apply_retry(_conn, []), do: :ok
  def apply_retry(_conn, opts) when opts == %{}, do: :ok

  def apply_retry(conn, opts) when is_list(opts) or is_map(opts) do
    Enum.reduce_while(opts, :ok, fn {key, value}, :ok ->
      case Map.fetch(@retry_settings, key) do
        {:ok, setting_name} ->
          sql = "SET #{setting_name} = #{SQL.format_value(value)}"

          case Query.execute(conn, sql) do
            :ok -> {:cont, :ok}
            {:error, _} = err -> {:halt, err}
          end

        :error ->
          {:halt,
           {:error,
            Error.exception(
              message: "Unknown DuckLake retry option: #{inspect(key)}",
              type: :invalid_argument
            )}}
      end
    end)
  end

  defp maybe_named_arg(args, opts, key, sql_name, formatter) do
    case Keyword.get(opts, key) do
      nil -> args
      val -> args ++ ["#{sql_name} => #{formatter.(val)}"]
    end
  end
end

defmodule QuackLake.Extension do
  @moduledoc """
  DuckDB extension management.

  In `duckdbex >= 0.7`, the baseline extensions (`core_functions`, `parquet`,
  `json`, and `icu`) are statically linked into the DuckDB NIF binary and are
  already installed and loaded automatically.

  `ensure/3` checks for statically linked extensions first, then tries `LOAD`
  before falling back to `INSTALL` + `LOAD` so airgapped/offline environments
  work without unnecessary network requests.
  """

  alias QuackLake.{Error, Query, SQL}

  @statically_linked MapSet.new(["core_functions", "parquet", "json", "icu"])

  @type source :: :core | :community | String.t() | nil

  @doc """
  Returns `true` if the extension is statically linked into `duckdbex`.
  """
  @spec statically_linked?(String.t() | atom()) :: boolean()
  def statically_linked?(name) when is_atom(name), do: statically_linked?(Atom.to_string(name))

  def statically_linked?(name) when is_binary(name) do
    MapSet.member?(@statically_linked, String.downcase(name))
  end

  @doc """
  Builds the SQL statement to install an extension.

  ## Options

    * `:source` - Extension source: `nil` or `:core` (default), `:community`,
      or a custom repository URL string.
    * `:force` - Whether to pass `FORCE INSTALL`. Defaults to `false`.

  """
  @spec install_sql(String.t() | atom(), keyword()) :: String.t()
  def install_sql(name, opts \\ []) do
    ident = SQL.quote_ident(name)
    prefix = if Keyword.get(opts, :force, false), do: "FORCE INSTALL ", else: "INSTALL "

    case Keyword.get(opts, :source) do
      nil -> "#{prefix}#{ident}"
      :core -> "#{prefix}#{ident} FROM core"
      :community -> "#{prefix}#{ident} FROM community"
      url when is_binary(url) -> "#{prefix}#{ident} FROM #{SQL.quote_string(url)}"
      other -> raise ArgumentError, "invalid extension source: #{inspect(other)}"
    end
  end

  @doc """
  Builds the SQL statement to load an extension.
  """
  @spec load_sql(String.t() | atom()) :: String.t()
  def load_sql(name) do
    "LOAD #{SQL.quote_ident(name)}"
  end

  @doc """
  Installs a DuckDB extension.

  Returns `:ok` immediately for statically linked extensions unless `force: true`.
  """
  @spec install(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def install(conn, name, opts \\ []) do
    if statically_linked?(name) and not Keyword.get(opts, :force, false) do
      :ok
    else
      sql = install_sql(name, opts)
      exec_sql(conn, sql, :extension)
    end
  end

  @doc """
  Loads a DuckDB extension.

  Returns `:ok` immediately for statically linked extensions.
  """
  @spec load(Duckdbex.connection(), String.t() | atom()) :: :ok | {:error, Error.t()}
  def load(conn, name) do
    if statically_linked?(name) do
      :ok
    else
      sql = load_sql(name)
      exec_sql(conn, sql, :extension)
    end
  end

  @doc """
  Ensures an extension is installed and loaded.

  Skips statically linked extensions, attempts `LOAD` first (avoiding network
  access when already cached), and falls back to `INSTALL` + `LOAD`.
  """
  @spec ensure(Duckdbex.connection(), String.t() | atom(), keyword()) :: :ok | {:error, Error.t()}
  def ensure(conn, name, opts \\ []) do
    if statically_linked?(name) do
      :ok
    else
      case load(conn, name) do
        :ok ->
          :ok

        {:error, _} ->
          with :ok <- install(conn, name, opts) do
            load(conn, name)
          end
      end
    end
  end

  @doc """
  Ensures the `ducklake` extension is installed and loaded.
  """
  @spec ensure_ducklake(Duckdbex.connection()) :: :ok | {:error, Error.t()}
  def ensure_ducklake(conn) do
    ensure(conn, "ducklake")
  end

  @doc """
  Lists extensions reported by DuckDB (`duckdb_extensions()`).
  """
  @spec list(Duckdbex.connection()) :: {:ok, [map()]} | {:error, Error.t()}
  def list(conn) do
    Query.all(
      conn,
      "SELECT extension_name, loaded, installed, install_mode, extension_version, aliases, description FROM duckdb_extensions() ORDER BY extension_name"
    )
  end

  @doc """
  Returns `true` if the extension (or any of its DuckDB aliases, such as
  `:sqlite` → `sqlite_scanner`, `:postgres` → `postgres_scanner`, or `:s3` → `httpfs`)
  is currently loaded on the connection.
  """
  @spec loaded?(Duckdbex.connection(), String.t() | atom()) :: boolean()
  def loaded?(conn, name) do
    ext_name = name |> to_string() |> String.downcase()

    case Query.one(
           conn,
           "SELECT loaded FROM duckdb_extensions() WHERE extension_name = $1 OR list_contains(aliases, $1)",
           [ext_name]
         ) do
      {:ok, %{"loaded" => true}} -> true
      _ -> false
    end
  end

  defp exec_sql(conn, sql, type) do
    case Duckdbex.query(conn, sql) do
      {:ok, ref} ->
        Duckdbex.release(ref)
        :ok

      {:error, reason} ->
        {:error, Error.wrap(reason, sql: sql, type: type)}
    end
  end
end

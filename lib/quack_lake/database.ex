defmodule QuackLake.Database do
  @moduledoc """
  Supervised GenServer owning a single shared DuckDB `DatabaseInstance`.

  Started under the lake supervisor with `strategy: :rest_for_one`
  ahead of the `DBConnection` pool so:

    1. All pooled connections share one DuckDB thread pool, buffer pool,
       loaded extensions, secrets, and attached DuckLake catalogs.
    2. Local `.ducklake` files never hit exclusive file-lock contention across
       pool workers.
    3. On shutdown, pool workers release their connections before this process
       releases the underlying `DatabaseInstance` via `Duckdbex.release/1` on a
       dirty I/O scheduler.

  """

  use GenServer

  alias QuackLake.{Config, Connection}

  @doc """
  Starts a `QuackLake.Database` process.

  ## Options

    * `:name` - Registered process name (optional).
    * `:config` - `%QuackLake.Config{}` or keyword options for `QuackLake.Config.new/1`.

  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_opts, init_opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, init_opts, gen_opts)
  end

  @doc """
  Returns `{db_ref, config}` for the running `QuackLake.Database`.
  """
  @spec get_db(GenServer.server()) :: {Duckdbex.db(), Config.t()}
  def get_db(server) do
    GenServer.call(server, :get_db)
  end

  @doc """
  Returns the configured default lake name alias.
  """
  @spec lake_name(GenServer.server()) :: String.t() | nil
  def lake_name(server) do
    GenServer.call(server, :lake_name)
  end

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)
    config = opts |> Keyword.get(:config, opts) |> Config.new()

    case Connection.open_database(config) do
      {:ok, db} ->
        {:ok, %{db: db, config: config}}

      {:error, error} ->
        {:stop, error}
    end
  end

  @impl true
  def handle_call(:get_db, _from, %{db: db, config: config} = state) do
    {:reply, {db, config}, state}
  end

  def handle_call(:lake_name, _from, %{config: config} = state) do
    {:reply, config.lake_name, state}
  end

  @impl true
  def terminate(_reason, %{db: db}) when is_reference(db) do
    Duckdbex.release(db)
    :ok
  end

  def terminate(_reason, _state), do: :ok
end

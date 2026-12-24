defmodule QuackLake.Lake.Supervisor do
  @moduledoc false

  use Supervisor

  alias QuackLake.{Config, Database}
  alias QuackLake.Pool.Protocol

  @spec start_link(module(), keyword()) :: Supervisor.on_start()
  def start_link(lake_mod, opts) do
    Supervisor.start_link(__MODULE__, {lake_mod, opts}, name: lake_mod)
  end

  @impl true
  def init({lake_mod, opts}) do
    config = Config.new(opts)

    db_child = {Database, name: lake_mod.database_name(), config: config}

    pool_opts = [
      name: lake_mod.pool_name(),
      database: lake_mod.database_name(),
      pool_size: config.pool_size
    ]

    pool_child = DBConnection.child_spec(Protocol, pool_opts)

    # rest_for_one ensures:
    # - if Database restarts, Pool restarts with fresh connections to the new db ref
    # - on shutdown, Pool terminates first (releasing all conns) before Database releases db
    Supervisor.init([db_child, pool_child], strategy: :rest_for_one)
  end
end

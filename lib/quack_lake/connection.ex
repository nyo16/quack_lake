defmodule QuackLake.Connection do
  @moduledoc """
  Connection and DuckDB `DatabaseInstance` lifecycle management.

  Uses `Duckdbex.create_config/0` + `set_config_option/3` for container-safe
  `home_directory` and native DuckDB configuration without mutating OS-wide
  environment variables (`System.put_env/2`).

  Releases all intermediate and closed NIF resources explicitly via
  `Duckdbex.release/1` on dirty I/O schedulers so closing connections frees file
  locks immediately without stalling normal BEAM schedulers during GC.
  """

  alias QuackLake.{Config, Error, Extension, Lake, Options, Secret}
  alias QuackLake.Config.Attach
  alias QuackLake.Config.Extension, as: ConfigExtension
  alias QuackLake.Config.Secret, as: ConfigSecret

  @doc """
  Opens a standalone DuckDB connection configured for DuckLake.

  Accepts keyword options or a `%QuackLake.Config{}` struct. Honors all
  declarative options (`:path`, `:catalog`, `:lake_name`, `:data_path`,
  `:attach_opts`, `:extensions`, `:secrets`, `:attach`, `:options`, `:retry`,
  `:duckdb`, `:home_directory`).
  """
  @spec open(keyword() | Config.t()) :: {:ok, Duckdbex.connection()} | {:error, Error.t()}
  def open(opts \\ []) do
    config = Config.new(opts)

    with {:ok, db} <- open_database(config) do
      case connect_to_database(db, config) do
        {:ok, conn} ->
          # The connection holds a shared_ptr to the underlying DatabaseInstance,
          # so releasing our local db handle ensures closing `conn` immediately
          # tears down the database on a dirty I/O scheduler.
          Duckdbex.release(db)
          {:ok, conn}

        {:error, _} = err ->
          Duckdbex.release(db)
          err
      end
    end
  end

  @doc """
  Opens a standalone DuckDB connection, raising `QuackLake.Error` on failure.
  """
  @spec open!(keyword() | Config.t()) :: Duckdbex.connection()
  def open!(opts \\ []) do
    case open(opts) do
      {:ok, conn} -> conn
      {:error, error} -> raise error
    end
  end

  @doc """
  Closes a DuckDB connection and releases its native NIF resource immediately on
  a dirty I/O scheduler.
  """
  @spec close(Duckdbex.connection()) :: :ok
  def close(conn) when is_reference(conn) do
    Duckdbex.release(conn)
  end

  @doc """
  Opens and bootstraps a shared DuckDB `DatabaseInstance`.

  Performs one-time database-level initialization (extensions, secrets, primary
  DuckLake catalog attachment, additional attachments, and DuckLake options) on
  a temporary setup connection that is immediately released afterward.

  Used by `QuackLake.Database` so a `DBConnection` pool can open lightweight
  connections against one shared `DatabaseInstance`.
  """
  @spec open_database(Config.t()) :: {:ok, Duckdbex.db()} | {:error, Error.t()}
  def open_database(%Config{} = config) do
    with {:ok, db} <- open_raw_database(config) do
      case bootstrap_database(db, config) do
        :ok ->
          {:ok, db}

        {:error, _} = err ->
          Duckdbex.release(db)
          err
      end
    end
  end

  @doc """
  Opens a lightweight connection against an existing shared `Duckdbex.db()` and
  applies per-connection session settings (`USE <lake>` and retry parameters).
  """
  @spec connect_to_database(Duckdbex.db(), Config.t()) ::
          {:ok, Duckdbex.connection()} | {:error, Error.t()}
  def connect_to_database(db, %Config{} = config) when is_reference(db) do
    case Duckdbex.connection(db) do
      {:ok, conn} ->
        case configure_session(conn, config) do
          :ok ->
            {:ok, conn}

          {:error, _} = err ->
            Duckdbex.release(conn)
            err
        end

      {:error, reason} ->
        {:error, Error.wrap(reason, type: :connection)}
    end
  end

  @doc """
  Executes a raw SQL statement without returning results, releasing the result
  resource immediately.
  """
  @spec execute(Duckdbex.connection(), String.t()) :: :ok | {:error, Error.t()}
  def execute(conn, sql) when is_reference(conn) and is_binary(sql) do
    case Duckdbex.query(conn, sql) do
      {:ok, ref} ->
        Duckdbex.release(ref)
        :ok

      {:error, reason} ->
        {:error, Error.wrap(reason, sql: sql)}
    end
  end

  @doc """
  Ensures DuckDB's `core_functions` extension is available on the connection.

  In `duckdbex >= 0.7`, `core_functions` is statically linked into the NIF
  binary, so this returns `:ok` immediately without executing SQL.
  """
  @spec ensure_core_functions(Duckdbex.connection(), Config.t()) :: :ok
  def ensure_core_functions(_conn, %Config{}), do: :ok

  # ---------------------------------------------------------------------------
  # Private Setup Pipeline
  # ---------------------------------------------------------------------------

  defp open_raw_database(%Config{} = config) do
    with {:ok, db_cfg} <- build_db_config(config) do
      try do
        path =
          case Config.database_path(config) do
            nil -> ":memory:"
            p -> p
          end

        case Duckdbex.open(path, db_cfg) do
          {:ok, db} -> {:ok, db}
          {:error, reason} -> {:error, Error.wrap(reason, type: :connection)}
        end
      after
        Duckdbex.release(db_cfg)
      end
    end
  end

  defp build_db_config(%Config{} = config) do
    home_dir = Config.resolve_home_directory(config)

    case Duckdbex.create_config() do
      {:ok, db_cfg} ->
        opts =
          [{"home_directory", home_dir} | normalize_duckdb_opts(config.duckdb)]

        case apply_db_config_opts(db_cfg, opts) do
          :ok ->
            {:ok, db_cfg}

          {:error, _} = err ->
            Duckdbex.release(db_cfg)
            err
        end

      {:error, reason} ->
        {:error, Error.wrap(reason, type: :connection)}
    end
  end

  defp normalize_duckdb_opts(opts) when is_list(opts) or is_map(opts) do
    Enum.map(opts, fn {k, v} -> {to_string(k), v} end)
  end

  defp apply_db_config_opts(_db_cfg, []), do: :ok

  defp apply_db_config_opts(db_cfg, [{key, val} | rest]) do
    case Duckdbex.set_config_option(db_cfg, key, val) do
      :ok -> apply_db_config_opts(db_cfg, rest)
      {:error, reason} -> {:error, Error.wrap(reason, type: :invalid_argument)}
    end
  end

  defp bootstrap_database(db, %Config{} = config) do
    case Duckdbex.connection(db) do
      {:ok, setup_conn} ->
        try do
          with :ok <- setup_ducklake_extension(setup_conn, config),
               :ok <- setup_extensions(setup_conn, config),
               :ok <- setup_secrets(setup_conn, config),
               :ok <- setup_primary_lake(setup_conn, config),
               :ok <- setup_attachments(setup_conn, config) do
            setup_lake_options(setup_conn, config)
          end
        after
          Duckdbex.release(setup_conn)
        end

      {:error, reason} ->
        {:error, Error.wrap(reason, type: :connection)}
    end
  end

  defp setup_ducklake_extension(conn, %Config{
         auto_install_extensions: true,
         auto_load_extensions: true
       }) do
    Extension.ensure_ducklake(conn)
  end

  defp setup_ducklake_extension(conn, %Config{
         auto_install_extensions: true,
         auto_load_extensions: false
       }) do
    Extension.install(conn, "ducklake")
  end

  defp setup_ducklake_extension(conn, %Config{
         auto_install_extensions: false,
         auto_load_extensions: true
       }) do
    Extension.load(conn, "ducklake")
  end

  defp setup_ducklake_extension(_conn, %Config{
         auto_install_extensions: false,
         auto_load_extensions: false
       }) do
    :ok
  end

  defp setup_extensions(conn, %Config{} = config) do
    exts = Config.required_extensions(config)

    Enum.reduce_while(exts, :ok, fn ext, :ok ->
      case apply_extension_with_flags(conn, ext, config) do
        :ok -> {:cont, :ok}
        {:error, _} = err -> {:halt, err}
      end
    end)
  end

  defp apply_extension_with_flags(conn, %ConfigExtension{} = ext, %Config{} = config) do
    effective = %{
      ext
      | install: ext.install and config.auto_install_extensions,
        load: ext.load and config.auto_load_extensions
    }

    ConfigExtension.apply(conn, effective)
  end

  defp setup_secrets(conn, %Config{parsed_secrets: secrets}) do
    Enum.reduce_while(secrets, :ok, fn secret, :ok ->
      case ConfigSecret.apply(conn, secret) do
        :ok -> {:cont, :ok}
        {:error, _} = err -> {:halt, err}
      end
    end)
  end

  defp setup_primary_lake(_conn, %Config{catalog: nil}), do: :ok

  defp setup_primary_lake(conn, %Config{
         catalog: {:postgres, pg_opts},
         lake_name: lake_name,
         data_path: data_path,
         metadata_schema: metadata_schema,
         attach_opts: attach_opts
       }) do
    attach_opts =
      attach_opts
      |> maybe_put_opt(:data_path, data_path)
      |> maybe_put_opt(:metadata_schema, metadata_schema)

    if Keyword.has_key?(attach_opts, :meta_secret) do
      Lake.attach(conn, lake_name, "ducklake:postgres:", attach_opts)
    else
      secret_name = "__quack_lake_meta_#{lake_name}"

      with :ok <- Secret.create_postgres(conn, secret_name, pg_opts) do
        Lake.attach(
          conn,
          lake_name,
          "ducklake:postgres:",
          Keyword.put(attach_opts, :meta_secret, secret_name)
        )
      end
    end
  end

  defp setup_primary_lake(conn, %Config{
         catalog: catalog,
         lake_name: lake_name,
         data_path: data_path,
         metadata_schema: metadata_schema,
         attach_opts: attach_opts
       }) do
    attach_opts =
      attach_opts
      |> maybe_put_opt(:data_path, data_path)
      |> maybe_put_opt(:metadata_schema, metadata_schema)

    Lake.attach(conn, lake_name, catalog, attach_opts)
  end

  defp maybe_put_opt(opts, _key, nil), do: opts
  defp maybe_put_opt(opts, key, val), do: Keyword.put_new(opts, key, val)

  defp setup_attachments(conn, %Config{parsed_attach: attachments}) do
    Enum.reduce_while(attachments, :ok, fn attach, :ok ->
      case Attach.apply(conn, attach) do
        :ok -> {:cont, :ok}
        {:error, _} = err -> {:halt, err}
      end
    end)
  end

  defp setup_lake_options(_conn, %Config{catalog: nil}), do: :ok
  defp setup_lake_options(_conn, %Config{options: []}), do: :ok
  defp setup_lake_options(_conn, %Config{options: opts}) when map_size(opts) == 0, do: :ok

  defp setup_lake_options(conn, %Config{lake_name: lake_name, options: opts}) do
    Options.apply(conn, lake_name, opts)
  end

  defp configure_session(conn, %Config{} = config) do
    with :ok <- maybe_use_lake(conn, config) do
      Options.apply_retry(conn, config.retry)
    end
  end

  defp maybe_use_lake(conn, %Config{catalog: catalog, lake_name: lake_name, use_lake: true})
       when not is_nil(catalog) and is_binary(lake_name) do
    Lake.use_lake(conn, lake_name)
  end

  defp maybe_use_lake(_conn, _config), do: :ok
end

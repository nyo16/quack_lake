defmodule QuackLake.Config do
  @moduledoc """
  Unified declarative configuration for both standalone `QuackLake.open/1` connections
  and supervised `use QuackLake.Lake` modules.

  Redacts `:secrets` and `:parsed_secrets` in `Inspect` output so credentials
  never leak into logs or crash reports.

  ## Examples

      # Local file-backed DuckLake
      QuackLake.Config.new(
        catalog: "priv/analytics.ducklake",
        lake_name: "analytics"
      )

      # Production PostgreSQL metadata catalog + S3 storage (using AWS IAM credential chain)
      QuackLake.Config.new(
        catalog: {:postgres, host: "db.internal", database: "ducklake", user: "app", password: "secret"},
        lake_name: "lake",
        data_path: "s3://my-bucket/lake/",
        secrets: [
          {:s3_iam, [type: :s3, provider: :credential_chain, region: "us-east-1"]}
        ],
        attach_opts: [encrypted: true],
        options: [parquet_compression: "zstd", data_inlining_row_limit: 100],
        duckdb: [threads: 4, memory_limit: "2GB"],
        pool_size: 4
      )

  """

  alias QuackLake.Config.{Attach, Extension, Secret}
  alias QuackLake.Lake

  @derive {Inspect, except: [:secrets, :parsed_secrets, :catalog]}

  defstruct [
    # Host DuckDB file path (nil = :memory:, recommended for DuckLake)
    :path,
    # Primary DuckLake catalog spec (string or {:local | :sqlite | :postgres | :mysql, ...})
    :catalog,
    # Alias for the primary DuckLake (defaults to "lake" when :catalog is set)
    :lake_name,
    # Data storage path for the primary DuckLake (local, s3://, gs://, az://, r2://)
    :data_path,
    # Schema in the catalog database for DuckLake metadata tables (e.g. Postgres schema)
    :metadata_schema,
    # Override DuckDB home directory (for containers)
    :home_directory,
    # Extra DuckLake ATTACH options for the primary catalog
    attach_opts: [],
    # Whether to run USE <lake_name> on each connection when :catalog is set
    use_lake: true,
    # Native DuckDB DBConfig options (e.g. threads: 4, memory_limit: "2GB")
    duckdb: [],
    # Connection pool size for supervised QuackLake.Lake
    pool_size: 4,
    # Additional DuckDB extensions
    extensions: [],
    # DuckDB secrets
    secrets: [],
    # Additional attached databases/lakes
    attach: [],
    # DuckLake options to apply to the primary lake on startup
    options: [],
    # DuckLake optimistic concurrency retry settings (session-level)
    retry: [],
    # Extension auto-install / auto-load flags
    auto_install_extensions: true,
    auto_load_extensions: true,
    # Parsed structs
    parsed_extensions: [],
    parsed_secrets: [],
    parsed_attach: []
  ]

  @type t :: %__MODULE__{
          path: String.t() | nil,
          catalog: Lake.catalog_spec() | nil,
          lake_name: String.t() | nil,
          data_path: String.t() | nil,
          metadata_schema: String.t() | nil,
          attach_opts: keyword(),
          use_lake: boolean(),
          home_directory: String.t() | nil,
          duckdb: keyword() | map(),
          pool_size: pos_integer(),
          extensions: [Extension.t() | atom() | String.t() | {atom() | String.t(), keyword()}],
          secrets: [Secret.t() | {atom() | String.t(), keyword()}],
          attach: [Attach.t() | {Lake.catalog_spec(), keyword()}],
          options: keyword() | map(),
          retry: keyword(),
          auto_install_extensions: boolean(),
          auto_load_extensions: boolean(),
          parsed_extensions: [Extension.t()],
          parsed_secrets: [Secret.t()],
          parsed_attach: [Attach.t()]
        }

  @doc """
  Creates a `%QuackLake.Config{}` from keyword options or returns an existing `%QuackLake.Config{}`.
  """
  @spec new(keyword() | t()) :: t()
  def new(opts \\ [])
  def new(%__MODULE__{} = config), do: config

  def new(opts) when is_list(opts) do
    path = opts[:path] || opts[:database]
    catalog = opts[:catalog]
    lake_name = normalize_lake_name(opts[:lake_name], catalog)
    extensions = Keyword.get(opts, :extensions, [])
    secrets = Keyword.get(opts, :secrets, [])
    attach = Keyword.get(opts, :attach, [])

    %__MODULE__{
      path: path,
      catalog: catalog,
      lake_name: lake_name,
      data_path: opts[:data_path],
      metadata_schema: opts[:metadata_schema],
      attach_opts: Keyword.get(opts, :attach_opts, []),
      use_lake: Keyword.get(opts, :use_lake, catalog != nil),
      home_directory: opts[:home_directory],
      duckdb: Keyword.get(opts, :duckdb, []),
      pool_size: Keyword.get(opts, :pool_size, 4),
      extensions: extensions,
      secrets: secrets,
      attach: attach,
      options: Keyword.get(opts, :options, []),
      retry: Keyword.get(opts, :retry, []),
      auto_install_extensions: Keyword.get(opts, :auto_install_extensions, true),
      auto_load_extensions: Keyword.get(opts, :auto_load_extensions, true),
      parsed_extensions: Extension.parse_all(extensions),
      parsed_secrets: Secret.parse_all(secrets),
      parsed_attach: Attach.parse_all(attach)
    }
  end

  @doc """
  Returns the host DuckDB database path (`nil` means `:memory:`).
  """
  @spec database_path(t()) :: String.t() | nil
  def database_path(%__MODULE__{path: path}), do: path

  @doc """
  Returns `true` if the host DuckDB database is in-memory.
  """
  @spec in_memory?(t()) :: boolean()
  def in_memory?(%__MODULE__{path: nil}), do: true
  def in_memory?(%__MODULE__{path: ":memory:"}), do: true
  def in_memory?(%__MODULE__{}), do: false

  @doc """
  Checks if this configuration has extensions configured.
  """
  @spec has_extensions?(t()) :: boolean()
  def has_extensions?(%__MODULE__{extensions: [_ | _]}), do: true
  def has_extensions?(%__MODULE__{}), do: false

  @doc """
  Checks if this configuration has secrets configured.
  """
  @spec has_secrets?(t()) :: boolean()
  def has_secrets?(%__MODULE__{secrets: [_ | _]}), do: true
  def has_secrets?(%__MODULE__{}), do: false

  @doc """
  Checks if this configuration has additional attachments configured.
  """
  @spec has_attachments?(t()) :: boolean()
  def has_attachments?(%__MODULE__{attach: [_ | _]}), do: true
  def has_attachments?(%__MODULE__{}), do: false

  @doc """
  Infers required DuckDB extensions based on catalog backend and data_path/secrets.
  """
  @spec required_extensions(t()) :: [Extension.t()]
  def required_extensions(%__MODULE__{} = config) do
    inferred =
      []
      |> maybe_add_catalog_ext(config.catalog)
      |> maybe_add_storage_ext(config.data_path)
      |> maybe_add_secret_exts(config.parsed_secrets)
      |> Enum.uniq()
      |> Enum.map(&Extension.parse/1)

    existing_names =
      MapSet.new(config.parsed_extensions, fn ext -> to_string(ext.name) end)

    extra =
      Enum.reject(inferred, fn ext -> MapSet.member?(existing_names, to_string(ext.name)) end)

    extra ++ config.parsed_extensions
  end

  @doc """
  Resolves a writable home directory for DuckDB.

  Resolution order:

    1. Explicit `:home_directory` from config (if set)
    2. `DUCKDB_HOME` environment variable (if directory exists and is writable)
    3. `HOME` environment variable (if directory exists and is writable)
    4. `System.tmp_dir!()` as final fallback

  """
  @spec resolve_home_directory(t()) :: String.t()
  def resolve_home_directory(%__MODULE__{home_directory: dir}) when is_binary(dir), do: dir

  def resolve_home_directory(%__MODULE__{}) do
    with :error <- check_writable_env_dir("DUCKDB_HOME"),
         :error <- check_writable_env_dir("HOME") do
      System.tmp_dir!()
    else
      {:ok, dir} -> dir
    end
  end

  defp normalize_lake_name(nil, nil), do: nil
  defp normalize_lake_name(nil, _catalog), do: "lake"
  defp normalize_lake_name(name, _catalog) when is_atom(name), do: Atom.to_string(name)
  defp normalize_lake_name(name, _catalog) when is_binary(name), do: name

  defp check_writable_env_dir(var) do
    case System.get_env(var) do
      nil -> :error
      "" -> :error
      dir -> if writable_dir?(dir), do: {:ok, dir}, else: :error
    end
  end

  defp writable_dir?(dir) do
    case File.stat(dir) do
      {:ok, %File.Stat{type: :directory, access: access}} when access in [:read_write, :write] ->
        true

      _ ->
        false
    end
  end

  defp maybe_add_catalog_ext(exts, {:postgres, _}), do: exts ++ [:postgres]
  defp maybe_add_catalog_ext(exts, {:sqlite, _}), do: exts ++ [:sqlite]
  defp maybe_add_catalog_ext(exts, {:mysql, _}), do: exts ++ [:mysql]

  defp maybe_add_catalog_ext(exts, uri) when is_binary(uri) do
    cond do
      String.contains?(uri, "postgres:") -> exts ++ [:postgres]
      String.contains?(uri, "sqlite:") -> exts ++ [:sqlite]
      String.contains?(uri, "mysql:") -> exts ++ [:mysql]
      true -> exts
    end
  end

  defp maybe_add_catalog_ext(exts, _), do: exts

  defp maybe_add_storage_ext(exts, path) when is_binary(path) do
    cond do
      String.starts_with?(path, ["s3://", "r2://", "gs://", "gcs://", "http://", "https://"]) ->
        exts ++ [:httpfs]

      String.starts_with?(path, ["az://", "abfss://", "azure://"]) ->
        exts ++ [:azure]

      true ->
        exts
    end
  end

  defp maybe_add_storage_ext(exts, _), do: exts

  defp maybe_add_secret_exts(exts, secrets) do
    Enum.reduce(secrets, exts, fn %Secret{type: type}, acc ->
      case type do
        t when t in [:s3, :r2, :gcs, :huggingface] -> acc ++ [:httpfs]
        :azure -> acc ++ [:azure]
        :postgres -> acc ++ [:postgres]
        _ -> acc
      end
    end)
  end
end

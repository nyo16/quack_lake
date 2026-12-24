defmodule QuackLake.Secret do
  @moduledoc """
  Cloud storage and catalog secret management for DuckDB and DuckLake.

  Supports S3 (including MinIO and S3-compatible stores), Cloudflare R2,
  Google Cloud Storage (GCS), Azure Blob Storage, PostgreSQL (for DuckLake
  `META_SECRET` authentication), and HuggingFace, as well as `credential_chain`
  (IAM roles, ADC, Managed Identity), scoped secrets, `OR REPLACE`, and
  `PERSISTENT` secrets.
  """

  alias QuackLake.{Error, Query, SQL}

  @type secret_type :: :s3 | :r2 | :gcs | :azure | :postgres | :huggingface

  @doc """
  Creates a DuckDB secret of any supported type.

  ## Common Options

    * `:or_replace` - Use `CREATE OR REPLACE SECRET` (default `true`).
    * `:persistent` - Use `PERSISTENT` secret storage (default `false`).
    * `:scope` - Restrict secret to a URI prefix (e.g., `"s3://my-bucket/"`).
    * `:provider` - Secret provider (e.g., `:credential_chain` or `:config`).

  """
  @spec create(Duckdbex.connection(), String.t() | atom(), secret_type(), keyword()) ::
          :ok | {:error, Error.t()}
  def create(conn, name, type, opts) do
    sql = create_sql(name, type, opts)
    exec_sql(conn, sql)
  end

  @doc """
  Creates an S3 (or S3-compatible such as MinIO / LocalStack) secret.

  ## Options

    * `:provider` - `:credential_chain` to use AWS IAM/environment/profile chain,
      or omit for static keys.
    * `:chain` - Optional credential chain string (e.g. `"env;config;sts"`).
    * `:key_id` - AWS access key ID (required unless `provider: :credential_chain`).
    * `:secret` - AWS secret access key (required unless `provider: :credential_chain`).
    * `:session_token` - Optional AWS STS session token.
    * `:region` - AWS region (optional for `credential_chain`).
    * `:endpoint` - Custom S3 endpoint (e.g., `"http://localhost:9000"` or `"localhost:9000"`).
      Scheme (`http://` / `https://`) is stripped automatically. When an `http://`
      endpoint is given and `:use_ssl` is omitted, `:use_ssl` defaults to `false`.
      When a custom `:endpoint` is given and `:url_style` is omitted, `:url_style`
      defaults to `"path"`.
    * `:use_ssl` - Boolean (`true` / `false`).
    * `:url_style` - `"vhost"` or `"path"`.
    * `:scope`, `:or_replace`, `:persistent` - Common secret options.

  """
  @spec create_s3(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def create_s3(conn, name, opts), do: create(conn, name, :s3, opts)

  @doc """
  Creates a Cloudflare R2 secret.

  ## Options

    * `:key_id` - R2 access key ID (required).
    * `:secret` - R2 secret access key (required).
    * `:account_id` - Cloudflare account ID (required).
    * `:scope`, `:or_replace`, `:persistent` - Common secret options.

  """
  @spec create_r2(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def create_r2(conn, name, opts), do: create(conn, name, :r2, opts)

  @doc """
  Creates an Azure Blob Storage secret.

  ## Options

    * `:provider` - `:credential_chain` (Managed Identity / Azure CLI) or static config.
    * `:connection_string` - Azure connection string (alternative to `account_name` + `account_key`).
    * `:account_name` - Azure storage account name.
    * `:account_key` - Azure storage account key.
    * `:scope`, `:or_replace`, `:persistent` - Common secret options.

  """
  @spec create_azure(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def create_azure(conn, name, opts), do: create(conn, name, :azure, opts)

  @doc """
  Creates a Google Cloud Storage (GCS) secret.

  ## Options

    * `:provider` - `:credential_chain` (Application Default Credentials) or HMAC keys.
    * `:key_id` - GCS HMAC key ID (required unless `provider: :credential_chain`).
    * `:secret` - GCS HMAC secret (required unless `provider: :credential_chain`).
    * `:scope`, `:or_replace`, `:persistent` - Common secret options.

  """
  @spec create_gcs(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def create_gcs(conn, name, opts), do: create(conn, name, :gcs, opts)

  @doc """
  Creates a PostgreSQL secret, ideal for DuckLake `META_SECRET` catalog authentication
  without embedding credentials in `ATTACH` SQL strings.

  ## Options

    * `:host` - PostgreSQL hostname (required).
    * `:port` - PostgreSQL port (optional, defaults to 5432 in DuckDB).
    * `:database` - Database name (required).
    * `:user` - Username (required).
    * `:password` - Password (optional).
    * `:sslmode` - SSL mode (e.g., `"require"`).
    * `:scope`, `:or_replace`, `:persistent` - Common secret options.

  """
  @spec create_postgres(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def create_postgres(conn, name, opts), do: create(conn, name, :postgres, opts)

  @doc """
  Creates a HuggingFace Hub secret.

  ## Options

    * `:token` - HuggingFace access token (required unless `provider: :credential_chain`).
    * `:provider` - Optional `:credential_chain`.
    * `:scope`, `:or_replace`, `:persistent` - Common secret options.

  """
  @spec create_huggingface(Duckdbex.connection(), String.t() | atom(), keyword()) ::
          :ok | {:error, Error.t()}
  def create_huggingface(conn, name, opts), do: create(conn, name, :huggingface, opts)

  @doc """
  Drops a secret by name.

  ## Options

    * `:persistent` - Drop a persistent secret (`DROP PERSISTENT SECRET`). Defaults to `false`.
    * `:if_exists` - Include `IF EXISTS`. Defaults to `true`.

  """
  @spec drop(Duckdbex.connection(), String.t() | atom(), keyword()) :: :ok | {:error, Error.t()}
  def drop(conn, name, opts \\ []) do
    sql = drop_sql(name, opts)
    exec_sql(conn, sql)
  end

  @doc """
  Lists all configured secrets (`duckdb_secrets()`).
  """
  @spec list(Duckdbex.connection()) :: {:ok, [map()]} | {:error, Error.t()}
  def list(conn) do
    Query.all(
      conn,
      "SELECT name, type, provider, persistent, storage, scope FROM duckdb_secrets()"
    )
  end

  @doc """
  Builds the `CREATE [OR REPLACE] [PERSISTENT] SECRET ...` SQL statement.
  """
  @spec create_sql(String.t() | atom(), secret_type(), keyword()) :: String.t()
  def create_sql(name, type, opts) do
    ident = SQL.quote_ident(name)
    or_replace = if Keyword.get(opts, :or_replace, true), do: "OR REPLACE ", else: ""
    persistent = if Keyword.get(opts, :persistent, false), do: "PERSISTENT ", else: ""
    params = build_params(type, opts)

    "CREATE #{or_replace}#{persistent}SECRET #{ident} (#{Enum.join(params, ", ")})"
  end

  @doc """
  Builds the `DROP [PERSISTENT] SECRET [IF EXISTS] ...` SQL statement.
  """
  @spec drop_sql(String.t() | atom(), keyword()) :: String.t()
  def drop_sql(name, opts \\ []) do
    ident = SQL.quote_ident(name)
    persistent = if Keyword.get(opts, :persistent, false), do: "PERSISTENT ", else: ""
    if_exists = if Keyword.get(opts, :if_exists, true), do: "IF EXISTS ", else: ""
    "DROP #{persistent}SECRET #{if_exists}#{ident}"
  end

  # ---------------------------------------------------------------------------
  # Provider Parameter Builders
  # ---------------------------------------------------------------------------

  defp build_params(:s3, opts) do
    opts = normalize_s3_opts(opts)

    base =
      case Keyword.get(opts, :provider) do
        :credential_chain ->
          ["TYPE S3", "PROVIDER CREDENTIAL_CHAIN"]
          |> maybe_add_str(opts, :chain, "CHAIN")
          |> maybe_add_str(opts, :region, "REGION")

        _ ->
          key_id = fetch_required!(opts, :key_id, :s3)
          secret = fetch_required!(opts, :secret, :s3)

          [
            "TYPE S3",
            "KEY_ID #{SQL.quote_string(key_id)}",
            "SECRET #{SQL.quote_string(secret)}"
          ]
          |> maybe_add_str(opts, :session_token, "SESSION_TOKEN")
          |> maybe_add_str(opts, :region, "REGION")
      end

    base
    |> maybe_add_str(opts, :endpoint, "ENDPOINT")
    |> maybe_add_bool(opts, :use_ssl, "USE_SSL")
    |> maybe_add_str(opts, :url_style, "URL_STYLE")
    |> maybe_add_scope(opts)
  end

  defp build_params(:r2, opts) do
    key_id = fetch_required!(opts, :key_id, :r2)
    secret = fetch_required!(opts, :secret, :r2)
    account_id = fetch_required!(opts, :account_id, :r2)

    [
      "TYPE R2",
      "KEY_ID #{SQL.quote_string(key_id)}",
      "SECRET #{SQL.quote_string(secret)}",
      "ACCOUNT_ID #{SQL.quote_string(account_id)}"
    ]
    |> maybe_add_scope(opts)
  end

  defp build_params(:gcs, opts) do
    base =
      case Keyword.get(opts, :provider) do
        :credential_chain ->
          ["TYPE GCS", "PROVIDER CREDENTIAL_CHAIN"]

        _ ->
          key_id = fetch_required!(opts, :key_id, :gcs)
          secret = fetch_required!(opts, :secret, :gcs)

          [
            "TYPE GCS",
            "KEY_ID #{SQL.quote_string(key_id)}",
            "SECRET #{SQL.quote_string(secret)}"
          ]
      end

    maybe_add_scope(base, opts)
  end

  defp build_params(:azure, opts) do
    base =
      cond do
        Keyword.get(opts, :provider) == :credential_chain ->
          ["TYPE AZURE", "PROVIDER CREDENTIAL_CHAIN"]
          |> maybe_add_str(opts, :account_name, "ACCOUNT_NAME")

        is_binary(opts[:connection_string]) ->
          ["TYPE AZURE", "CONNECTION_STRING #{SQL.quote_string(opts[:connection_string])}"]

        true ->
          account_name = fetch_required!(opts, :account_name, :azure)
          account_key = fetch_required!(opts, :account_key, :azure)

          [
            "TYPE AZURE",
            "ACCOUNT_NAME #{SQL.quote_string(account_name)}",
            "ACCOUNT_KEY #{SQL.quote_string(account_key)}"
          ]
      end

    maybe_add_scope(base, opts)
  end

  defp build_params(:postgres, opts) do
    host = fetch_required!(opts, :host, :postgres)
    database = fetch_required!(opts, :database, :postgres)
    user = fetch_required!(opts, :user, :postgres)

    [
      "TYPE POSTGRES",
      "HOST #{SQL.quote_string(host)}",
      "DATABASE #{SQL.quote_string(database)}",
      "USER #{SQL.quote_string(user)}"
    ]
    |> maybe_add_int(opts, :port, "PORT")
    |> maybe_add_str(opts, :password, "PASSWORD")
    |> maybe_add_str(opts, :sslmode, "SSLMODE")
    |> maybe_add_scope(opts)
  end

  defp build_params(:huggingface, opts) do
    base =
      case Keyword.get(opts, :provider) do
        :credential_chain ->
          ["TYPE HUGGINGFACE", "PROVIDER CREDENTIAL_CHAIN"]

        _ ->
          token = fetch_required!(opts, :token, :huggingface)
          ["TYPE HUGGINGFACE", "TOKEN #{SQL.quote_string(token)}"]
      end

    maybe_add_scope(base, opts)
  end

  defp build_params(type, _opts) do
    raise ArgumentError, "unsupported secret type: #{inspect(type)}"
  end

  # Auto-strip scheme from S3 endpoint and infer MinIO-friendly defaults when http:// is used
  defp normalize_s3_opts(opts) do
    case Keyword.get(opts, :endpoint) do
      endpoint when is_binary(endpoint) ->
        http? = String.starts_with?(endpoint, "http://")
        clean_endpoint = strip_scheme(endpoint)

        opts
        |> Keyword.put(:endpoint, clean_endpoint)
        |> then(fn o ->
          if http? and not Keyword.has_key?(o, :use_ssl) do
            Keyword.put(o, :use_ssl, false)
          else
            o
          end
        end)
        |> then(fn o ->
          if not Keyword.has_key?(o, :url_style) do
            Keyword.put(o, :url_style, "path")
          else
            o
          end
        end)

      _ ->
        opts
    end
  end

  defp strip_scheme("https://" <> rest), do: rest
  defp strip_scheme("http://" <> rest), do: rest
  defp strip_scheme(endpoint), do: endpoint

  defp fetch_required!(opts, key, type) do
    case Keyword.get(opts, key) do
      val when is_binary(val) and byte_size(val) > 0 ->
        val

      nil ->
        raise ArgumentError, "missing required option #{inspect(key)} for #{type} secret"

      other ->
        raise ArgumentError,
              "invalid option #{inspect(key)} for #{type} secret: expected non-empty string, got #{inspect(other)}"
    end
  end

  defp maybe_add_str(params, opts, key, sql_key) do
    case Keyword.get(opts, key) do
      nil -> params
      val -> params ++ ["#{sql_key} #{SQL.quote_string(val)}"]
    end
  end

  defp maybe_add_bool(params, opts, key, sql_key) do
    case Keyword.get(opts, key) do
      nil -> params
      val -> params ++ ["#{sql_key} #{SQL.format_boolean(val)}"]
    end
  end

  defp maybe_add_int(params, opts, key, sql_key) do
    case Keyword.get(opts, key) do
      nil -> params
      val when is_integer(val) -> params ++ ["#{sql_key} #{val}"]
      val when is_binary(val) -> params ++ ["#{sql_key} #{String.to_integer(val)}"]
    end
  end

  defp maybe_add_scope(params, opts) do
    case Keyword.get(opts, :scope) do
      nil -> params
      scope -> params ++ ["SCOPE #{SQL.quote_string(scope)}"]
    end
  end

  defp exec_sql(conn, sql) do
    case Duckdbex.query(conn, sql) do
      {:ok, ref} ->
        Duckdbex.release(ref)
        :ok

      {:error, reason} ->
        {:error, Error.wrap(reason, sql: sql)}
    end
  end
end

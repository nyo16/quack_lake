defmodule QuackLake.Config.Attach do
  @moduledoc """
  Declarative database/lake attachment specification for `QuackLake.Config`.

  Supports DuckLake catalogs (delegating to `QuackLake.Lake.attach_sql/3`),
  as well as DuckDB, PostgreSQL, SQLite, and MySQL attachments.
  """

  alias QuackLake.{Error, Lake, SQL}

  @type db_type :: :duckdb | :ducklake | :postgres | :sqlite | :mysql | nil

  defstruct [
    :path,
    :alias,
    type: nil,
    read_only: false,
    options: []
  ]

  @type t :: %__MODULE__{
          path: Lake.catalog_spec(),
          alias: atom() | String.t(),
          type: db_type(),
          read_only: boolean(),
          options: keyword()
        }

  @doc """
  Parses an attach specification `{path, opts}` into a `%QuackLake.Config.Attach{}` struct.
  """
  @spec parse(t() | {Lake.catalog_spec(), keyword()}) :: t()
  def parse(%__MODULE__{} = attach), do: attach

  def parse({path, opts}) when is_list(opts) do
    alias_name = Keyword.fetch!(opts, :as)
    type = Keyword.get(opts, :type) || infer_type(path)
    read_only = Keyword.get(opts, :read_only, false)

    extra_opts = Keyword.drop(opts, [:as, :type, :read_only])

    %__MODULE__{
      path: path,
      alias: alias_name,
      type: type,
      read_only: read_only,
      options: extra_opts
    }
  end

  @doc """
  Parses a list of attach specifications.
  """
  @spec parse_all([t() | {Lake.catalog_spec(), keyword()}]) :: [t()]
  def parse_all(attachments) when is_list(attachments) do
    Enum.map(attachments, &parse/1)
  end

  @doc """
  Generates the `ATTACH` SQL statement.
  """
  @spec attach_sql(t()) :: String.t()
  def attach_sql(%__MODULE__{type: :ducklake, path: path, alias: alias_name} = attach) do
    opts =
      attach.options
      |> then(fn o -> if attach.read_only, do: Keyword.put(o, :read_only, true), else: o end)

    Lake.attach_sql(alias_name, path, opts)
  end

  def attach_sql(%__MODULE__{path: path, alias: alias_name, type: type, read_only: read_only}) do
    opts =
      []
      |> maybe_add_type(type)
      |> maybe_add_read_only(read_only)

    base = "ATTACH #{SQL.quote_string(path)} AS #{SQL.quote_ident(alias_name)}"

    case opts do
      [] -> base
      list -> "#{base} (#{Enum.join(list, ", ")})"
    end
  end

  @doc """
  Generates the `DETACH` SQL statement.
  """
  @spec detach_sql(t()) :: String.t()
  def detach_sql(%__MODULE__{alias: alias_name}) do
    "DETACH #{SQL.quote_ident(alias_name)}"
  end

  @doc """
  Executes the attachment on an open DuckDB connection.
  """
  @spec apply(Duckdbex.connection(), t()) :: :ok | {:error, Error.t()}
  def apply(conn, %__MODULE__{} = attach) do
    sql = attach_sql(attach)

    case Duckdbex.query(conn, sql) do
      {:ok, ref} ->
        Duckdbex.release(ref)
        :ok

      {:error, reason} ->
        {:error, Error.wrap(reason, sql: sql)}
    end
  end

  defp infer_type("ducklake:" <> _), do: :ducklake
  defp infer_type({:local, _}), do: :ducklake
  defp infer_type({:sqlite, _}), do: :ducklake
  defp infer_type({:postgres, _}), do: :ducklake
  defp infer_type({:mysql, _}), do: :ducklake
  defp infer_type("postgres:" <> _), do: :postgres
  defp infer_type("postgresql://" <> _), do: :postgres
  defp infer_type("sqlite:" <> _), do: :sqlite
  defp infer_type("mysql:" <> _), do: :mysql

  defp infer_type(path) when is_binary(path) do
    cond do
      String.ends_with?(path, ".ducklake") -> :ducklake
      String.ends_with?(path, ".sqlite") or String.ends_with?(path, ".db") -> :sqlite
      true -> nil
    end
  end

  defp maybe_add_type(opts, nil), do: opts
  defp maybe_add_type(opts, :duckdb), do: opts
  defp maybe_add_type(opts, :postgres), do: opts ++ ["TYPE POSTGRES"]
  defp maybe_add_type(opts, :sqlite), do: opts ++ ["TYPE SQLITE"]
  defp maybe_add_type(opts, :mysql), do: opts ++ ["TYPE MYSQL"]

  defp maybe_add_read_only(opts, true), do: opts ++ ["READ_ONLY"]
  defp maybe_add_read_only(opts, false), do: opts
end

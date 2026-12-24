defmodule QuackLake.Config.Extension do
  @moduledoc """
  Declarative extension specification for `QuackLake.Config`.

  ## Formats

      :httpfs
      "httpfs"
      {:spatial, source: :core}
      {:ducklake, source: :core, load: true}
      {:h3, source: :community}
      {:custom, source: "https://extensions.example.com", install: true, load: true}

  """

  alias QuackLake.Extension

  @type source :: :core | :community | String.t() | nil

  defstruct [
    :name,
    source: nil,
    install: true,
    load: true
  ]

  @type t :: %__MODULE__{
          name: atom() | String.t(),
          source: source(),
          install: boolean(),
          load: boolean()
        }

  @doc """
  Parses an extension specification into a `%QuackLake.Config.Extension{}` struct.
  """
  @spec parse(t() | atom() | String.t() | {atom() | String.t(), keyword()}) :: t()
  def parse(%__MODULE__{} = ext), do: ext

  def parse(name) when is_atom(name) or is_binary(name) do
    %__MODULE__{name: name}
  end

  def parse({name, opts}) when (is_atom(name) or is_binary(name)) and is_list(opts) do
    %__MODULE__{
      name: name,
      source: Keyword.get(opts, :source),
      install: Keyword.get(opts, :install, true),
      load: Keyword.get(opts, :load, true)
    }
  end

  @doc """
  Parses a list of extension specifications.
  """
  @spec parse_all([t() | atom() | String.t() | {atom() | String.t(), keyword()}]) :: [t()]
  def parse_all(extensions) when is_list(extensions) do
    Enum.map(extensions, &parse/1)
  end

  @doc """
  Generates the SQL statement to install this extension.
  """
  @spec install_sql(t()) :: String.t()
  def install_sql(%__MODULE__{name: name, source: source}) do
    Extension.install_sql(name, source: source)
  end

  @doc """
  Generates the SQL statement to load this extension.
  """
  @spec load_sql(t()) :: String.t()
  def load_sql(%__MODULE__{name: name}) do
    Extension.load_sql(name)
  end

  @doc """
  Applies this extension configuration to an open DuckDB connection.
  """
  @spec apply(Duckdbex.connection(), t()) :: :ok | {:error, QuackLake.Error.t()}
  def apply(conn, %__MODULE__{name: name, source: source, install: true, load: true}) do
    Extension.ensure(conn, name, source: source)
  end

  def apply(conn, %__MODULE__{name: name, source: source, install: true, load: false}) do
    Extension.install(conn, name, source: source)
  end

  def apply(conn, %__MODULE__{name: name, install: false, load: true}) do
    Extension.load(conn, name)
  end

  def apply(_conn, %__MODULE__{install: false, load: false}), do: :ok
end

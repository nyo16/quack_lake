defmodule QuackLake.Config.Secret do
  @moduledoc """
  Declarative secret specification for `QuackLake.Config`.

  Redacts `:options` in `Inspect` output so credentials never leak into logs or
  crash reports. Delegates SQL generation and execution to `QuackLake.Secret`.
  """

  alias QuackLake.Secret

  @derive {Inspect, except: [:options]}

  defstruct [:name, :type, options: []]

  @type t :: %__MODULE__{
          name: atom() | String.t(),
          type: Secret.secret_type(),
          options: keyword()
        }

  @doc """
  Parses a secret specification `{name, opts}` into a `%QuackLake.Config.Secret{}` struct.
  """
  @spec parse(t() | {atom() | String.t(), keyword()}) :: t()
  def parse(%__MODULE__{} = secret), do: secret

  def parse({name, opts}) when (is_atom(name) or is_binary(name)) and is_list(opts) do
    {type, rest} = Keyword.pop!(opts, :type)

    %__MODULE__{
      name: name,
      type: type,
      options: rest
    }
  end

  @doc """
  Parses a list of secret specifications.
  """
  @spec parse_all([t() | {atom() | String.t(), keyword()}]) :: [t()]
  def parse_all(secrets) when is_list(secrets) do
    Enum.map(secrets, &parse/1)
  end

  @doc """
  Generates the `CREATE SECRET` SQL statement for this secret.
  """
  @spec create_sql(t()) :: String.t()
  def create_sql(%__MODULE__{name: name, type: type, options: opts}) do
    Secret.create_sql(name, type, opts)
  end

  @doc """
  Generates the `DROP SECRET` SQL statement for this secret.
  """
  @spec drop_sql(t()) :: String.t()
  def drop_sql(%__MODULE__{name: name, options: opts}) do
    Secret.drop_sql(name, persistent: Keyword.get(opts, :persistent, false))
  end

  @doc """
  Creates this secret on an open DuckDB connection.
  """
  @spec apply(Duckdbex.connection(), t()) :: :ok | {:error, QuackLake.Error.t()}
  def apply(conn, %__MODULE__{name: name, type: type, options: opts}) do
    Secret.create(conn, name, type, opts)
  end
end

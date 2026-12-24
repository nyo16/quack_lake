defmodule QuackLake.DBConnection.Query do
  @moduledoc """
  Query struct implementing the `DBConnection.Query` protocol for QuackLake.
  """

  defstruct [
    :name,
    :statement,
    :stmt,
    :columns
  ]

  @type t :: %__MODULE__{
          name: String.t() | nil,
          statement: String.t(),
          stmt: Duckdbex.statement() | nil,
          columns: [String.t()] | nil
        }

  @doc """
  Creates a new query struct, normalizing iodata statements to a binary once.
  """
  @spec new(iodata(), String.t() | nil) :: t()
  def new(statement, name \\ nil) do
    %__MODULE__{
      name: name,
      statement: IO.iodata_to_binary(statement)
    }
  end

  defimpl DBConnection.Query do
    def parse(%{statement: statement} = query, _opts) do
      %{query | statement: IO.iodata_to_binary(statement)}
    end

    def describe(query, _opts), do: query

    def encode(_query, params, _opts) when is_list(params) or is_map(params), do: params
    def encode(_query, nil, _opts), do: []

    def decode(_query, result, _opts), do: result
  end

  defimpl String.Chars do
    def to_string(%{statement: statement}), do: IO.iodata_to_binary(statement)
  end
end

defmodule QuackLake.DBConnection.Result do
  @moduledoc """
  Result struct returned by `DBConnection` queries in QuackLake.
  """

  alias QuackLake.Codec

  defstruct [
    :command,
    :columns,
    :rows,
    :num_rows
  ]

  @type t :: %__MODULE__{
          command: atom() | nil,
          columns: [String.t()] | nil,
          rows: [[term()]] | nil,
          num_rows: non_neg_integer() | nil
        }

  @doc """
  Creates a new result struct.
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    rows = Keyword.get(opts, :rows, [])

    %__MODULE__{
      command: Keyword.get(opts, :command),
      columns: Keyword.get(opts, :columns, []),
      rows: rows,
      num_rows: Keyword.get(opts, :num_rows, length(rows))
    }
  end

  @doc """
  Converts the result rows to a list of maps keyed by column name.
  """
  @spec to_maps(t()) :: [map()]
  def to_maps(%__MODULE__{columns: nil}), do: []
  def to_maps(%__MODULE__{rows: nil}), do: []
  def to_maps(%__MODULE__{rows: []}), do: []

  def to_maps(%__MODULE__{columns: columns, rows: rows}) do
    Codec.rows_to_maps(rows, columns)
  end
end

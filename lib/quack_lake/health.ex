defmodule QuackLake.Health do
  @moduledoc """
  Structured diagnostic health report returned by `QuackLake.Inspect.health/3`.
  """

  defstruct [
    :lake,
    :settings,
    table_count: 0,
    snapshot_count: 0,
    data_file_count: 0,
    delete_file_count: 0,
    total_data_bytes: 0,
    total_delete_bytes: 0,
    small_file_count: 0,
    small_file_threshold_bytes: 1_048_576,
    orphan_file_count: nil,
    tables: []
  ]

  @type table_stats :: %{
          schema: String.t(),
          table: String.t(),
          data_file_count: non_neg_integer(),
          delete_file_count: non_neg_integer(),
          total_data_bytes: non_neg_integer(),
          small_file_count: non_neg_integer()
        }

  @type t :: %__MODULE__{
          lake: String.t(),
          settings: map() | nil,
          table_count: non_neg_integer(),
          snapshot_count: non_neg_integer(),
          data_file_count: non_neg_integer(),
          delete_file_count: non_neg_integer(),
          total_data_bytes: non_neg_integer(),
          total_delete_bytes: non_neg_integer(),
          small_file_count: non_neg_integer(),
          small_file_threshold_bytes: pos_integer(),
          orphan_file_count: non_neg_integer() | nil,
          tables: [table_stats()]
        }
end

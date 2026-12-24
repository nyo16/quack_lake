defmodule QuackLake.Codec do
  @moduledoc """
  Unified parameter encoder and type-aware result decoder for DuckDB / DuckLake.

  Uses `Duckdbex.column_types/1` to decode result values unambiguously without
  shape-guessing heuristics, and takes a zero-copy fast path when no column in a
  result set requires Elixir-side conversion.
  """

  import Bitwise, only: [bsl: 2, bor: 2]

  @int64_min -9_223_372_036_854_775_808
  @int64_max 9_223_372_036_854_775_807

  # ---------------------------------------------------------------------------
  # Parameter Encoding
  # ---------------------------------------------------------------------------

  @doc """
  Encodes positional (`list`) or named (`map`) query parameters into NIF-native terms.
  """
  @spec encode_params(list() | map()) :: list() | map()
  def encode_params([]), do: []
  def encode_params(params) when is_list(params), do: Enum.map(params, &encode_param/1)

  def encode_params(params) when is_map(params) do
    Map.new(params, fn {k, v} -> {k, encode_param(v)} end)
  end

  @doc """
  Encodes a single Elixir value for DuckDB prepared statement / query / appender binding.

  Never guesses types from binary lengths — 16-byte strings and blobs pass through untouched.
  """
  @spec encode_param(term()) :: term()
  def encode_param(nil), do: nil
  def encode_param(%Decimal{} = d), do: Decimal.to_string(d)
  def encode_param(%Date{year: y, month: m, day: d}), do: {y, m, d}
  def encode_param(%Time{hour: h, minute: m, second: s, microsecond: {us, _}}), do: {h, m, s, us}

  def encode_param(%NaiveDateTime{
        year: y,
        month: m,
        day: d,
        hour: h,
        minute: mi,
        second: s,
        microsecond: {us, _}
      }) do
    {{y, m, d}, {h, mi, s, us}}
  end

  def encode_param(%DateTime{} = dt) do
    dt
    |> DateTime.shift_zone!("Etc/UTC")
    |> DateTime.to_iso8601()
  end

  def encode_param(int) when is_integer(int) and (int > @int64_max or int < @int64_min) do
    Duckdbex.integer_to_hugeint(int)
  end

  def encode_param(list) when is_list(list), do: Enum.map(list, &encode_param/1)

  def encode_param(map) when is_map(map) and not is_struct(map) do
    Map.new(map, fn {k, v} -> {k, encode_param(v)} end)
  end

  def encode_param(other), do: other

  # ---------------------------------------------------------------------------
  # Type-Aware Result Decoding
  # ---------------------------------------------------------------------------

  @doc """
  Returns `true` if any column in `column_types` requires Elixir-side decoding.

  When `false`, callers can take a zero-copy fast path and skip per-cell traversal.
  """
  @spec needs_decoding?([Duckdbex.column_type()]) :: boolean()
  def needs_decoding?(column_types) when is_list(column_types) do
    Enum.any?(column_types, &type_needs_decoding?/1)
  end

  @doc """
  Returns `true` if a single DuckDB logical column type requires Elixir-side decoding.
  """
  @spec type_needs_decoding?(Duckdbex.column_type()) :: boolean()
  def type_needs_decoding?(:date), do: true
  def type_needs_decoding?(:time), do: true
  def type_needs_decoding?(:timestamp), do: true
  def type_needs_decoding?(:timestamp_sec), do: true
  def type_needs_decoding?(:timestamp_ms), do: true
  def type_needs_decoding?(:timestamp_ns), do: true
  def type_needs_decoding?(:timestamp_tz), do: true
  def type_needs_decoding?(:timestamp_tz_ns), do: true
  def type_needs_decoding?({:decimal, _, _}), do: true
  def type_needs_decoding?(:hugeint), do: true
  def type_needs_decoding?(:uhugeint), do: true
  def type_needs_decoding?(:json), do: true
  def type_needs_decoding?({:list, inner}), do: type_needs_decoding?(inner)
  def type_needs_decoding?({:array, inner, _}), do: type_needs_decoding?(inner)
  def type_needs_decoding?({:tuple, types}), do: Enum.any?(types, &type_needs_decoding?/1)

  def type_needs_decoding?({:map, k_type, v_type}) do
    type_needs_decoding?(k_type) or type_needs_decoding?(v_type)
  end

  def type_needs_decoding?({:struct, fields}) do
    Enum.any?(fields, fn {_name, type} -> type_needs_decoding?(type) end)
  end

  def type_needs_decoding?({:union, fields}) do
    Enum.any?(fields, fn {_name, type} -> type_needs_decoding?(type) end)
  end

  def type_needs_decoding?(_), do: false

  @doc """
  Decodes a list of raw rows according to `column_types`.

  Takes a zero-copy fast path (returning `rows` unchanged) when `needs_decoding?/1` is `false`.
  """
  @spec decode_rows([[term()]], [Duckdbex.column_type()]) :: [[term()]]
  def decode_rows([], _column_types), do: []

  def decode_rows(rows, column_types) when is_list(rows) and is_list(column_types) do
    if needs_decoding?(column_types) do
      Enum.map(rows, &decode_row(&1, column_types))
    else
      rows
    end
  end

  @doc """
  Decodes a single row according to `column_types`.
  """
  @spec decode_row([term()], [Duckdbex.column_type()]) :: [term()]
  def decode_row(row, column_types) do
    decode_cells(row, column_types)
  end

  defp decode_cells([], []), do: []
  defp decode_cells([v | vs], [t | ts]), do: [decode_value(v, t) | decode_cells(vs, ts)]
  defp decode_cells(vs, _), do: vs

  @doc """
  Converts raw rows into a list of maps keyed by `columns`.

  When `column_types` is provided, fuses type-aware decoding and map creation
  into a single pass per row with zero intermediate tuple-list allocations.
  """
  @spec rows_to_maps([[term()]], [String.t()], [Duckdbex.column_type()] | nil) :: [map()]
  def rows_to_maps(rows, columns, column_types \\ nil)
  def rows_to_maps([], _columns, _column_types), do: []

  def rows_to_maps(rows, columns, nil) do
    Enum.map(rows, &zip_to_map(columns, &1, %{}))
  end

  def rows_to_maps(rows, columns, column_types) do
    if needs_decoding?(column_types) do
      Enum.map(rows, &zip_decode_to_map(columns, column_types, &1, %{}))
    else
      Enum.map(rows, &zip_to_map(columns, &1, %{}))
    end
  end

  defp zip_to_map([], [], acc), do: acc
  defp zip_to_map([c | cs], [v | vs], acc), do: zip_to_map(cs, vs, Map.put(acc, c, v))
  defp zip_to_map(_, _, acc), do: acc

  defp zip_decode_to_map([], [], [], acc), do: acc

  defp zip_decode_to_map([c | cs], [t | ts], [v | vs], acc) do
    zip_decode_to_map(cs, ts, vs, Map.put(acc, c, decode_value(v, t)))
  end

  defp zip_decode_to_map(_, _, _, acc), do: acc

  @doc """
  Decodes a single NIF cell value using its DuckDB logical column type.
  """
  @spec decode_value(term(), Duckdbex.column_type()) :: term()
  def decode_value(nil, _type), do: nil

  # Dates (including DuckDB 2.0 infinity sentinels)
  def decode_value(sentinel, :date) when sentinel in [:infinity, :"-infinity"], do: sentinel
  def decode_value({y, m, d}, :date), do: Date.new!(y, m, d)

  # Times
  def decode_value({h, m, s, 0}, :time), do: Time.new!(h, m, s)
  def decode_value({h, m, s, us}, :time), do: Time.new!(h, m, s, {us, 6})

  # Timestamps (naive)
  def decode_value(sentinel, type)
      when sentinel in [:infinity, :"-infinity"] and
             type in [
               :timestamp,
               :timestamp_sec,
               :timestamp_ms,
               :timestamp_ns,
               :timestamp_tz,
               :timestamp_tz_ns
             ] do
    sentinel
  end

  def decode_value({{y, m, d}, {h, mi, s, 0}}, :timestamp) do
    NaiveDateTime.new!(y, m, d, h, mi, s)
  end

  def decode_value({{y, m, d}, {h, mi, s, us}}, :timestamp) do
    NaiveDateTime.new!(y, m, d, h, mi, s, {us, 6})
  end

  def decode_value({{y, m, d}, {h, mi, s, _}}, :timestamp_sec) do
    NaiveDateTime.new!(y, m, d, h, mi, s)
  end

  def decode_value({{y, m, d}, {h, mi, s, 0}}, :timestamp_ms) do
    NaiveDateTime.new!(y, m, d, h, mi, s)
  end

  def decode_value({{y, m, d}, {h, mi, s, ms}}, :timestamp_ms) do
    NaiveDateTime.new!(y, m, d, h, mi, s, {ms * 1000, 3})
  end

  def decode_value({{y, m, d}, {h, mi, s, 0}}, :timestamp_ns) do
    NaiveDateTime.new!(y, m, d, h, mi, s)
  end

  def decode_value({{y, m, d}, {h, mi, s, ns}}, :timestamp_ns) do
    NaiveDateTime.new!(y, m, d, h, mi, s, {div(ns, 1000), 6})
  end

  # Timestamps with timezone (returned in UTC by duckdbex)
  def decode_value({{y, m, d}, {h, mi, s, 0}}, :timestamp_tz) do
    NaiveDateTime.new!(y, m, d, h, mi, s) |> DateTime.from_naive!("Etc/UTC")
  end

  def decode_value({{y, m, d}, {h, mi, s, us}}, :timestamp_tz) do
    NaiveDateTime.new!(y, m, d, h, mi, s, {us, 6}) |> DateTime.from_naive!("Etc/UTC")
  end

  def decode_value({{y, m, d}, {h, mi, s, 0}}, :timestamp_tz_ns) do
    NaiveDateTime.new!(y, m, d, h, mi, s) |> DateTime.from_naive!("Etc/UTC")
  end

  def decode_value({{y, m, d}, {h, mi, s, ns}}, :timestamp_tz_ns) do
    NaiveDateTime.new!(y, m, d, h, mi, s, {div(ns, 1000), 6}) |> DateTime.from_naive!("Etc/UTC")
  end

  # Decimals: narrow {int, width, scale} and wide {{uint64_low, int64_high}, width, scale}
  # Note: duckdbex emits wide decimal hugeint pairs as {lower, upper} (reversed from HUGEINT).
  def decode_value({value, _width, scale}, {:decimal, _, _})
      when is_integer(value) and is_integer(scale) do
    sign = if value < 0, do: -1, else: 1
    Decimal.new(sign, abs(value), -scale)
  end

  def decode_value({{lower, upper}, _width, scale}, {:decimal, _, _})
      when is_integer(lower) and is_integer(upper) and is_integer(scale) do
    value = upper |> bsl(64) |> bor(lower)
    sign = if value < 0, do: -1, else: 1
    Decimal.new(sign, abs(value), -scale)
  end

  # Huge integers: {upper, lower}
  def decode_value({upper, lower}, :hugeint)
      when is_integer(upper) and is_integer(lower) and lower >= 0 do
    Duckdbex.hugeint_to_integer({upper, lower})
  end

  def decode_value({upper, lower}, :uhugeint)
      when is_integer(upper) and is_integer(lower) and upper >= 0 and lower >= 0 do
    upper |> bsl(64) |> bor(lower)
  end

  # Native JSON (Elixir 1.18+ stdlib)
  def decode_value(value, :json) when is_binary(value) do
    case JSON.decode(value) do
      {:ok, decoded} -> decoded
      {:error, _} -> value
    end
  end

  # Nested types
  def decode_value(list, {:list, inner}) when is_list(list) do
    if type_needs_decoding?(inner), do: Enum.map(list, &decode_value(&1, inner)), else: list
  end

  def decode_value(list, {:array, inner, _}) when is_list(list) do
    if type_needs_decoding?(inner), do: Enum.map(list, &decode_value(&1, inner)), else: list
  end

  def decode_value(list, {:tuple, types}) when is_list(list) do
    decode_cells(list, types)
  end

  def decode_value(pairs, {:map, k_type, v_type}) when is_list(pairs) do
    Enum.map(pairs, fn {k, v} -> {decode_value(k, k_type), decode_value(v, v_type)} end)
  end

  def decode_value(map, {:struct, fields}) when is_map(map) do
    Enum.reduce(fields, map, fn {field_name, field_type}, acc ->
      if Map.has_key?(acc, field_name) and type_needs_decoding?(field_type) do
        Map.update!(acc, field_name, &decode_value(&1, field_type))
      else
        acc
      end
    end)
  end

  def decode_value(value, _type), do: value
end

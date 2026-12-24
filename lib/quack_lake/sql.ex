defmodule QuackLake.SQL do
  @moduledoc """
  Safe SQL identifier quoting, literal escaping, and formatting utilities.

  All SQL-building modules in QuackLake delegate identifier quoting and value
  escaping to this module to prevent SQL injection and quoting bugs.
  """

  @doc """
  Escapes single quotes inside a SQL string literal (without adding outer quotes).

  Raises `ArgumentError` if given `nil`.

  ## Examples

      iex> QuackLake.SQL.escape_string("it's")
      "it''s"

  """
  @spec escape_string(String.t() | atom() | number()) :: String.t()
  def escape_string(nil) do
    raise ArgumentError, "cannot escape nil as a SQL string"
  end

  def escape_string(value) when is_binary(value) do
    String.replace(value, "'", "''")
  end

  def escape_string(value) when is_atom(value) do
    value |> Atom.to_string() |> escape_string()
  end

  def escape_string(value) when is_number(value) do
    to_string(value)
  end

  @doc """
  Wraps a value as a single-quoted, properly escaped SQL string literal.

  ## Examples

      iex> QuackLake.SQL.quote_string("hello 'world'")
      "'hello ''world'''"

  """
  @spec quote_string(String.t() | atom() | number()) :: String.t()
  def quote_string(value) do
    "'" <> escape_string(value) <> "'"
  end

  @doc """
  Quotes a single SQL identifier with double quotes, escaping embedded double quotes.

  Rejects empty strings, `nil`, and identifiers containing null bytes.

  ## Examples

      iex> QuackLake.SQL.quote_ident("my_lake")
      "\"my_lake\""

      iex> QuackLake.SQL.quote_ident(:my_lake)
      "\"my_lake\""

      iex> QuackLake.SQL.quote_ident("weird\"name")
      "\"weird\"\"name\""

  """
  @spec quote_ident(String.t() | atom()) :: String.t()
  def quote_ident(ident) when is_atom(ident) and not is_nil(ident) do
    ident |> Atom.to_string() |> quote_ident()
  end

  def quote_ident(ident) when is_binary(ident) and byte_size(ident) > 0 do
    if String.contains?(ident, <<0>>) do
      raise ArgumentError, "SQL identifier cannot contain null bytes"
    end

    "\"" <> String.replace(ident, "\"", "\"\"") <> "\""
  end

  def quote_ident(other) do
    raise ArgumentError,
          "expected non-empty string or atom SQL identifier, got: #{inspect(other)}"
  end

  @doc """
  Quotes a qualified SQL identifier from a dot-separated string or a list of parts.

  ## Examples

      iex> QuackLake.SQL.quote_qualified("my_lake.main.users")
      "\"my_lake\".\"main\".\"users\""

      iex> QuackLake.SQL.quote_qualified(["my_lake", "sales.europe", "orders"])
      "\"my_lake\".\"sales.europe\".\"orders\""

  """
  @spec quote_qualified(String.t() | [String.t() | atom()]) :: String.t()
  def quote_qualified(parts) when is_list(parts) and parts != [] do
    Enum.map_join(parts, ".", &quote_ident/1)
  end

  def quote_qualified(name) when is_binary(name) and byte_size(name) > 0 do
    name
    |> String.split(".")
    |> quote_qualified()
  end

  def quote_qualified(other) do
    raise ArgumentError, "expected qualified SQL identifier, got: #{inspect(other)}"
  end

  @doc """
  Formats a timestamp value as a safe DuckDB `TIMESTAMP '...'` literal.

  Accepts `%DateTime{}` (shifted to UTC), `%NaiveDateTime{}`, `%Date{}`, or a string.
  """
  @spec format_timestamp(DateTime.t() | NaiveDateTime.t() | Date.t() | String.t()) :: String.t()
  def format_timestamp(%DateTime{} = dt) do
    utc = DateTime.shift_zone!(dt, "Etc/UTC")
    "TIMESTAMP " <> quote_string(DateTime.to_iso8601(utc))
  end

  def format_timestamp(%NaiveDateTime{} = ndt) do
    "TIMESTAMP " <> quote_string(NaiveDateTime.to_iso8601(ndt))
  end

  def format_timestamp(%Date{} = date) do
    "TIMESTAMP " <> quote_string(Date.to_iso8601(date))
  end

  def format_timestamp(ts) when is_binary(ts) and byte_size(ts) > 0 do
    "TIMESTAMP " <> quote_string(ts)
  end

  def format_timestamp(other) do
    raise ArgumentError, "invalid timestamp value: #{inspect(other)}"
  end

  @doc """
  Formats a SQL literal value for DuckDB options and function arguments.

  Supports booleans, integers, floats, strings, atoms (as strings), `nil` (`NULL`),
  and lists (as DuckDB list literals `[...]`).
  """
  @spec format_value(term()) :: String.t()
  def format_value(nil), do: "NULL"
  def format_value(true), do: "true"
  def format_value(false), do: "false"
  def format_value(int) when is_integer(int), do: Integer.to_string(int)
  def format_value(float) when is_float(float), do: Float.to_string(float)
  def format_value(str) when is_binary(str), do: quote_string(str)
  def format_value(atom) when is_atom(atom), do: quote_string(Atom.to_string(atom))

  def format_value(list) when is_list(list) do
    "[" <> Enum.map_join(list, ", ", &format_value/1) <> "]"
  end

  def format_value(other) do
    raise ArgumentError, "unsupported SQL literal value: #{inspect(other)}"
  end

  @doc """
  Validates and formats an integer value for SQL interpolation.
  """
  @spec format_integer(integer()) :: String.t()
  def format_integer(int) when is_integer(int), do: Integer.to_string(int)

  def format_integer(other) do
    raise ArgumentError, "expected integer, got: #{inspect(other)}"
  end

  @doc """
  Validates and formats a boolean value for SQL interpolation.
  """
  @spec format_boolean(boolean()) :: String.t()
  def format_boolean(true), do: "true"
  def format_boolean(false), do: "false"

  def format_boolean(other) do
    raise ArgumentError, "expected boolean, got: #{inspect(other)}"
  end
end

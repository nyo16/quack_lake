defmodule QuackLake.SQLTest do
  use ExUnit.Case, async: true

  alias QuackLake.SQL

  describe "escape_string/1 & quote_string/1" do
    test "escapes single quotes" do
      assert SQL.escape_string("it's a test") == "it''s a test"
      assert SQL.quote_string("it's") == "'it''s'"
    end

    test "converts atoms and numbers" do
      assert SQL.quote_string(:zstd) == "'zstd'"
      assert SQL.quote_string(42) == "'42'"
    end

    test "rejects nil" do
      nil_val = Function.identity(nil)
      assert_raise ArgumentError, fn -> SQL.escape_string(nil_val) end
    end
  end

  describe "quote_ident/1 & quote_qualified/1" do
    test "quotes identifiers and escapes double quotes" do
      assert SQL.quote_ident("my_lake") == "\"my_lake\""
      assert SQL.quote_ident(:analytics) == "\"analytics\""
      assert SQL.quote_ident("weird\"name") == "\"weird\"\"name\""
      assert SQL.quote_ident("2026-lake") == "\"2026-lake\""
    end

    test "rejects empty string, nil, and null bytes" do
      nil_val = Function.identity(nil)
      assert_raise ArgumentError, fn -> SQL.quote_ident("") end
      assert_raise ArgumentError, fn -> SQL.quote_ident(nil_val) end
      assert_raise ArgumentError, fn -> SQL.quote_ident("bad\0name") end
    end

    test "quotes qualified names from strings and lists" do
      assert SQL.quote_qualified("lake.main.users") == "\"lake\".\"main\".\"users\""

      assert SQL.quote_qualified(["lake", "sales.europe", "orders"]) ==
               "\"lake\".\"sales.europe\".\"orders\""
    end
  end

  describe "format_timestamp/1" do
    test "formats DateTime shifted to UTC" do
      {:ok, dt, _} = DateTime.from_iso8601("2026-06-01T12:00:00+02:00")
      assert SQL.format_timestamp(dt) == "TIMESTAMP '2026-06-01T10:00:00Z'"
    end

    test "formats NaiveDateTime and Date" do
      assert SQL.format_timestamp(~N[2026-06-01 10:00:00]) == "TIMESTAMP '2026-06-01T10:00:00'"
      assert SQL.format_timestamp(~D[2026-06-01]) == "TIMESTAMP '2026-06-01'"
    end

    test "escapes string timestamps against SQL injection" do
      assert SQL.format_timestamp("2026-01-01'; DROP TABLE x;--") ==
               "TIMESTAMP '2026-01-01''; DROP TABLE x;--'"
    end
  end

  describe "format_value/1" do
    test "formats supported literal types" do
      assert SQL.format_value(nil) == "NULL"
      assert SQL.format_value(true) == "true"
      assert SQL.format_value(false) == "false"
      assert SQL.format_value(100) == "100"
      assert SQL.format_value(0.95) == "0.95"
      assert SQL.format_value("zstd") == "'zstd'"
      assert SQL.format_value(:snappy) == "'snappy'"
      assert SQL.format_value(["a", "b'c"]) == "['a', 'b''c']"
    end
  end
end

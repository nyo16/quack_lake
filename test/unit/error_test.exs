defmodule QuackLake.ErrorTest do
  use ExUnit.Case, async: true

  alias QuackLake.Error

  describe "exception/1 and message/1" do
    test "creates error with message and reason and surfaces both in Exception.message/1" do
      error = Error.exception(message: "Connection failed", reason: :timeout)

      assert %Error{} = error
      assert error.reason == :timeout
      assert Exception.message(error) == "Connection failed: :timeout"
    end

    test "uses formatted reason when message is omitted" do
      error = Error.exception(reason: "Catalog Error: Table does not exist")

      assert error.type == :not_found
      assert Exception.message(error) == "Catalog Error: Table does not exist"
    end

    test "creates error from binary" do
      error = Error.exception("Parser Error: syntax error near FROM")

      assert error.message == "Parser Error: syntax error near FROM"
      assert error.type == :syntax
    end

    test "can be raised as an exception" do
      assert_raise Error, "Query failed: table missing", fn ->
        raise Error, message: "Query failed", reason: "table missing"
      end
    end
  end

  describe "wrap/2 and classification" do
    test "classifies conflict errors and detects them via conflict?/1" do
      err =
        Error.wrap({:error, "TransactionContext Error: Failed to commit: write-write conflict"})

      assert err.type == :conflict
      assert Error.conflict?(err)
      assert Error.conflict?({:error, err})
      refute Error.conflict?(Error.wrap("Parser Error: bad sql"))
    end

    test "classifies common DuckDB error categories" do
      assert Error.classify("Catalog Error: Table with name foo does not exist!") == :not_found
      assert Error.classify("Parser Error: syntax error") == :syntax
      assert Error.classify("Extension 'foo' not found") == :extension
      assert Error.classify("IO Error: Could not set lock on file") == :io
      assert Error.classify("Constraint Error: NOT NULL constraint failed") == :constraint
      assert Error.classify("Binder Error: Referenced column not found") == :invalid_argument
      assert Error.classify("cannot start a transaction within a transaction") == :transaction
      assert Error.classify("some unexpected thing") == :unknown
    end

    test "preserves sql metadata when wrapping" do
      err = Error.wrap({:error, "Catalog Error: nope"}, sql: "SELECT * FROM nope")
      assert err.sql == "SELECT * FROM nope"
      assert err.type == :not_found
    end
  end
end

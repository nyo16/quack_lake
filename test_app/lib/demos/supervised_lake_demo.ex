defmodule TestApp.Demos.SupervisedLakeDemo do
  @moduledoc """
  Demonstrates the supervised `use QuackLake.Lake` API, DuckLake 1.1 maintenance,
  health diagnostics, time travel, CDC, and transactions with commit attribution.
  """

  alias QuackLake.Appender
  alias TestApp.Lake

  def run do
    IO.puts("\n" <> String.duplicate("=", 60))
    IO.puts("SUPERVISED DUCKLAKE DEMO")
    IO.puts(String.duplicate("=", 60))

    :ok = Lake.execute!("DROP TABLE IF EXISTS demo_events")
    :ok = Lake.execute!("CREATE TABLE demo_events (id INT, kind VARCHAR, amount DECIMAL(10, 2))")

    # Transaction with commit attribution
    {:ok, :seeded} =
      Lake.transaction([author: "demo", message: "initial seed"], fn conn ->
        QuackLake.execute!(
          conn,
          "INSERT INTO demo_events VALUES ($1, $2, $3), ($4, $5, $6)",
          [1, "signup", Decimal.new("0.00"), 2, "purchase", Decimal.new("49.99")]
        )

        :seeded
      end)

    {:ok, snap1} = Lake.current_snapshot()

    # Bulk insert via safe checked-out appender
    {:ok, :loaded} =
      Lake.with_appender("demo_events", fn app ->
        :ok =
          Appender.append_rows(app, [
            [3, "purchase", Decimal.new("19.95")],
            [4, "refund", Decimal.new("-10.00")]
          ])

        :loaded
      end)

    {:ok, snap2} = Lake.current_snapshot()

    IO.puts("  Rows now: #{inspect(Lake.query!("SELECT * FROM demo_events ORDER BY id"))}")
    IO.puts("  Rows at snap #{snap1}: #{inspect(Lake.table_at("demo_events", version: snap1))}")

    IO.puts(
      "  Changes #{snap1}..#{snap2}: #{inspect(Lake.changes("main", "demo_events", snap1, snap2))}"
    )

    :ok = Lake.checkpoint()
    {:ok, health} = Lake.health()
    IO.puts("  Lake health: #{inspect(health)}")
    IO.puts("\n✓ Supervised DuckLake demo complete!\n")
  end
end

defmodule QuackLake.SupervisedLakeTest do
  use ExUnit.Case, async: false

  alias QuackLake.{Appender, Health}

  defmodule TestLake do
    use QuackLake.Lake, otp_app: :quack_lake
  end

  setup do
    dir = Path.join(System.tmp_dir!(), "quack_lake_sup_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    lake_path = Path.join(dir, "supervised.ducklake")

    start_supervised!({TestLake, catalog: lake_path, lake_name: "sup_lake", pool_size: 4})

    on_exit(fn -> File.rm_rf!(dir) end)
    %{lake_path: lake_path, dir: dir}
  end

  test "shares one DuckDB instance across 4 pool workers on a local .ducklake file" do
    assert TestLake.lake_name() == "sup_lake"

    :ok = TestLake.execute!("CREATE TABLE items (id INT, label VARCHAR)")
    :ok = TestLake.execute!("INSERT INTO items VALUES ($1, $2)", [1, "alice@domain.com"])

    # Run 20 concurrent queries across the 4-worker pool
    results =
      1..20
      |> Task.async_stream(
        fn _ -> TestLake.query_one!("SELECT * FROM items WHERE id = $1", [1]) end,
        max_concurrency: 8
      )
      |> Enum.map(fn {:ok, row} -> row end)

    assert length(results) == 20
    assert Enum.all?(results, &(&1 == %{"id" => 1, "label" => "alice@domain.com"}))
  end

  test "stream/3 fetches lazily from pool and cleans up cursor on early halt" do
    :ok = TestLake.execute!("CREATE TABLE nums (n INT)")
    :ok = TestLake.execute!("INSERT INTO nums SELECT i FROM range(1, 201) t(i)")

    first_five =
      TestLake.stream("SELECT n FROM nums ORDER BY n")
      |> Enum.take(5)

    assert Enum.map(first_five, & &1["n"]) == [1, 2, 3, 4, 5]

    # Pool remains completely healthy after early stream halt
    assert %{"c" => 200} = TestLake.query_one!("SELECT count(*) AS c FROM nums")
  end

  test "transaction/2 commits, rolls back, and never poisons pool workers after errors" do
    :ok = TestLake.execute!("CREATE TABLE accounts (id INT, balance DECIMAL(10, 2))")

    # Successful transaction with DuckLake commit attribution
    assert {:ok, :ok} =
             TestLake.transaction([author: "pool-test", message: "init accounts"], fn conn ->
               QuackLake.execute!(conn, "INSERT INTO accounts VALUES (1, 100.00)")
               :ok
             end)

    # Failed query inside transaction — must roll back cleanly without poisoning pool
    for _ <- 1..6 do
      assert {:error, %QuackLake.Error{}} =
               TestLake.transaction(fn conn ->
                 QuackLake.execute!(conn, "INSERT INTO accounts VALUES (999, 1.00)")
                 QuackLake.query(conn, "SELECT * FROM definitely_missing_table")
               end)
    end

    # Every single pool worker must still work cleanly
    assert [%{"id" => 1, "balance" => balance}] = TestLake.query!("SELECT * FROM accounts")
    assert balance == Decimal.new("100.00")

    {:ok, snaps} = TestLake.snapshots()
    assert Enum.any?(snaps, &(&1["author"] == "pool-test"))
  end

  test "with_appender/3 runs safely inside checked-out pool connection" do
    :ok = TestLake.execute!("CREATE TABLE bulk_events (id INT, kind VARCHAR)")

    assert {:ok, :appended} =
             TestLake.with_appender("bulk_events", fn app ->
               :ok =
                 Appender.append_rows(app, [
                   [1, "click"],
                   [2, "view"],
                   [3, "purchase"]
                 ])

               :appended
             end)

    assert %{"c" => 3} = TestLake.query_one!("SELECT count(*) AS c FROM bulk_events")
  end

  test "lake-bound management delegates (snapshots, table_at, changes, checkpoint, health, tables, schemas)" do
    :ok = TestLake.execute!("CREATE TABLE widgets (id INT, name VARCHAR)")
    :ok = TestLake.execute!("INSERT INTO widgets VALUES (1, 'v1')")
    {:ok, snap1} = TestLake.current_snapshot()

    :ok = TestLake.execute!("UPDATE widgets SET name = 'v2' WHERE id = 1")
    {:ok, snap2} = TestLake.current_snapshot()

    assert {:ok, [%{"id" => 1, "name" => "v1"}]} = TestLake.table_at("widgets", version: snap1)
    assert {:ok, changes} = TestLake.changes("main", "widgets", snap1, snap2)
    assert changes != []

    assert {:ok, tables} = TestLake.tables()
    assert Enum.any?(tables, &(&1["table_name"] == "widgets"))

    assert {:ok, schemas} = TestLake.schemas()
    assert Enum.any?(schemas, &(&1["schema_name"] == "main"))

    assert :ok = TestLake.checkpoint()
    assert {:ok, %Health{lake: "sup_lake", table_count: 1}} = TestLake.health()
  end
end

defmodule QuackLakeTest do
  use ExUnit.Case, async: true

  alias QuackLake.{
    Appender,
    Extension,
    Health,
    Inspect,
    IO,
    Lake,
    Maintenance,
    Options,
    Snapshot,
    Table,
    Transaction
  }

  defp tmp_lake_path(prefix) do
    dir =
      Path.join(System.tmp_dir!(), "quack_lake_#{prefix}_#{System.unique_integer([:positive])}")

    File.mkdir_p!(dir)
    {dir, Path.join(dir, "meta.ducklake")}
  end

  describe "connection & resource lifecycle" do
    test "opens declarative local DuckLake with USE, options, and DBConfig" do
      {dir, lake_path} = tmp_lake_path("decl")

      try do
        {:ok, conn} =
          QuackLake.open(
            catalog: lake_path,
            lake_name: "demo",
            metadata_schema: "custom_meta",
            duckdb: [threads: 2],
            options: [parquet_compression: "zstd", data_inlining_row_limit: 5]
          )

        assert :ok = QuackLake.execute(conn, "CREATE TABLE items (id INT, name VARCHAR)")
        assert :ok = QuackLake.execute(conn, "INSERT INTO items VALUES ($1, $2)", [1, "alpha"])

        assert {:ok, [%{"id" => 1, "name" => "alpha"}]} =
                 QuackLake.query(conn, "SELECT * FROM items")

        {:ok, lakes} = QuackLake.lakes(conn, only_ducklake: true)
        assert Enum.any?(lakes, &(&1["database_name"] == "demo"))

        {:ok, tables} = Lake.tables(conn, "demo")
        assert Enum.any?(tables, &(&1["table_name"] == "items"))

        {:ok, schemas} = Lake.schemas(conn, "demo")
        assert Enum.any?(schemas, &(&1["schema_name"] == "main"))

        assert :ok = QuackLake.close(conn)
      after
        File.rm_rf!(dir)
      end
    end

    test "close/1 releases DuckDB file lock immediately without waiting for GC" do
      {dir, _} = tmp_lake_path("lock")
      db_path = Path.join(dir, "direct.duckdb")

      try do
        {:ok, conn1} =
          QuackLake.open(
            path: db_path,
            auto_install_extensions: false,
            auto_load_extensions: false
          )

        :ok = QuackLake.execute(conn1, "CREATE TABLE t (x INT)")
        :ok = QuackLake.close(conn1)

        # Immediately reopen the exact same file — would fail if close/1 did not release/1
        {:ok, conn2} =
          QuackLake.open(
            path: db_path,
            auto_install_extensions: false,
            auto_load_extensions: false
          )

        assert {:ok, []} = QuackLake.query(conn2, "SELECT * FROM t")
        :ok = QuackLake.close(conn2)
      after
        File.rm_rf!(dir)
      end
    end

    test "Extension.list/1 and loaded?/2 report statically linked and aliased extensions" do
      {:ok, conn} = QuackLake.open()

      try do
        assert Extension.loaded?(conn, "ducklake")
        assert Extension.loaded?(conn, "parquet")
        assert Extension.loaded?(conn, "json")

        :ok = Extension.ensure(conn, :httpfs)
        assert Extension.loaded?(conn, :httpfs)
        assert Extension.loaded?(conn, :s3)
        assert Extension.loaded?(conn, "HTTPS")

        {:ok, exts} = Extension.list(conn)
        assert is_list(exts) and exts != []
        assert Map.has_key?(hd(exts), "aliases")
      after
        QuackLake.close(conn)
      end
    end

    test "SQLite-backed DuckLake auto-loads sqlite alias and supports live with_snapshot" do
      {dir, _} = tmp_lake_path("sqlite_lake")
      sqlite_path = Path.join(dir, "catalog.sqlite")
      data_dir = Path.join(dir, "data")
      File.mkdir_p!(data_dir)

      try do
        {:ok, conn} =
          QuackLake.open(catalog: {:sqlite, sqlite_path}, lake_name: "sq", data_path: data_dir)

        assert Extension.loaded?(conn, :sqlite)
        assert Extension.loaded?(conn, :sqlite3)
        assert Extension.loaded?(conn, :sqlite_scanner)

        :ok = QuackLake.execute(conn, "CREATE TABLE items (id INT, name VARCHAR)")
        :ok = QuackLake.execute(conn, "INSERT INTO items VALUES (1, 'v1')")
        {:ok, snap1} = Snapshot.current(conn, "sq")
        :ok = QuackLake.execute(conn, "INSERT INTO items VALUES (2, 'v2')")

        assert {:ok, [%{"c" => 1}]} =
                 Snapshot.with_snapshot(conn, "sq", [version: snap1], fn snap_alias ->
                   QuackLake.query(conn, "SELECT count(*) AS c FROM #{snap_alias}.items")
                 end)

        :ok = QuackLake.close(conn)
      after
        File.rm_rf!(dir)
      end
    end
  end

  describe "Query: all, one, execute, stream & telemetry" do
    setup do
      {:ok, conn} = QuackLake.open(auto_install_extensions: false, auto_load_extensions: false)
      on_exit(fn -> QuackLake.close(conn) end)
      %{conn: conn}
    end

    test "one/3 returns first row or nil, and emits telemetry", %{conn: conn} do
      parent = self()
      handler_id = "test-query-telemetry-#{System.unique_integer([:positive])}"

      :telemetry.attach(
        handler_id,
        [:quack_lake, :query, :stop],
        fn event, measurements, metadata, _ ->
          send(parent, {:telemetry, event, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      assert {:ok, %{"n" => 1}} =
               QuackLake.query_one(conn, "SELECT i AS n FROM range(1, 50) t(i)")

      assert {:ok, nil} = QuackLake.query_one(conn, "SELECT 1 WHERE false")

      assert_receive {:telemetry, [:quack_lake, :query, :stop], %{duration: d}, %{sql: _}}
      assert is_integer(d)
    end

    test "stream/3 supports params, early halt, and raises on invalid SQL", %{conn: conn} do
      rows =
        QuackLake.stream(conn, "SELECT i AS n FROM range(1, $1::INTEGER) t(i)", [500])
        |> Enum.take(10)

      assert length(rows) == 10
      assert Enum.map(rows, & &1["n"]) == Enum.to_list(1..10)

      assert_raise QuackLake.Error, ~r/nonexistent_xyz/, fn ->
        QuackLake.stream(conn, "SELECT * FROM nonexistent_xyz") |> Enum.to_list()
      end
    end
  end

  describe "DuckLake 1.1: Time Travel, CDC, Commit Attribution, Maintenance, Options, Health, IO & Table" do
    setup do
      {dir, lake_path} = tmp_lake_path("full")
      {:ok, conn} = QuackLake.open(catalog: lake_path, lake_name: "lake")

      on_exit(fn ->
        QuackLake.close(conn)
        File.rm_rf!(dir)
      end)

      %{conn: conn, dir: dir, lake_path: lake_path}
    end

    test "transactions with commit attribution, rollback, time travel & CDC", %{
      conn: conn,
      lake_path: lake_path
    } do
      :ok =
        QuackLake.execute(
          conn,
          "CREATE TABLE users (id INT, name VARCHAR, balance DECIMAL(10, 2))"
        )

      # Commit with author/message/extra_info
      assert {:ok, :created} =
               Transaction.run(
                 conn,
                 [
                   lake: "lake",
                   author: "alice-bot",
                   message: "seed users",
                   extra_info: %{"env" => "test"}
                 ],
                 fn c ->
                   QuackLake.execute!(
                     c,
                     "INSERT INTO users VALUES ($1, $2, $3), ($4, $5, $6)",
                     [1, "Alice", Decimal.new("100.50"), 2, "Bob", Decimal.new("25.00")]
                   )

                   :created
                 end
               )

      {:ok, snap1} = Snapshot.current(conn, "lake")
      assert is_integer(snap1)

      {:ok, last_snap} = Snapshot.last_committed(conn, "lake")
      assert last_snap == snap1

      # Verify commit attribution recorded in snapshots
      {:ok, snaps} = Snapshot.list(conn, "lake")

      assert Enum.any?(
               snaps,
               &(&1["author"] == "alice-bot" and &1["commit_message"] == "seed users")
             )

      # Rollback on {:error, _}
      assert {:error, :nope} =
               Transaction.run(conn, [], fn c ->
                 QuackLake.execute!(c, "INSERT INTO users VALUES (99, 'Ghost', 0.00)")
                 {:error, :nope}
               end)

      assert {:ok, [%{"c" => 2}]} = QuackLake.query(conn, "SELECT count(*) AS c FROM users")

      # Update + Delete in a new snapshot
      :ok = QuackLake.execute(conn, "UPDATE users SET name = 'Alice Smith' WHERE id = 1")
      :ok = QuackLake.execute(conn, "DELETE FROM users WHERE id = 2")
      {:ok, snap2} = Snapshot.current(conn, "lake")
      assert snap2 > snap1

      # Single-table time travel via AT (VERSION => ...)
      {:ok, old_rows} =
        Snapshot.table_at(conn, "lake", "users", version: snap1, order_by: "id ASC")

      assert Enum.map(old_rows, & &1["name"]) == ["Alice", "Bob"]
      assert hd(old_rows)["balance"] == Decimal.new("100.50")

      # Arbitrary SQL time travel via with_snapshot/4 (using an unattached read-only handle)
      {:ok, ro_conn} = QuackLake.open()

      try do
        # Detach the local RW handle temporarily or test with_snapshot on a fresh RO connection
        :ok = Lake.detach(conn, "lake")

        {:ok, joined_old} =
          Snapshot.with_snapshot(
            ro_conn,
            nil,
            [catalog: lake_path, version: snap1],
            fn snap_alias ->
              QuackLake.query(ro_conn, "SELECT count(*) AS total FROM #{snap_alias}.users")
            end
          )

        assert joined_old == [%{"total" => 2}]

        # Confirm temporary snapshot alias was detached
        {:ok, attached} = Lake.list(ro_conn)
        refute Enum.any?(attached, &String.starts_with?(&1["database_name"], "__quack_snap_"))

        # Re-attach RW for the CDC assertions below
        :ok = Lake.attach(conn, "lake", lake_path, use: true)
      after
        QuackLake.close(ro_conn)
      end

      # CDC: changes, insertions, deletions, changes_stream
      {:ok, changes} = Snapshot.changes(conn, "lake", "main", "users", snap1, snap2)
      assert is_list(changes) and changes != []

      {:ok, inserts} = Snapshot.insertions(conn, "lake", "main", "users", snap1, snap1)
      assert length(inserts) == 2

      {:ok, deletes} = Snapshot.deletions(conn, "lake", "main", "users", snap1, snap2)
      assert length(deletes) >= 1

      streamed_changes =
        Snapshot.changes_stream(conn, "lake", "main", "users", snap1, snap2) |> Enum.to_list()

      assert length(streamed_changes) == length(changes)
    end

    test "options, maintenance functions, checkpoint & Inspect.health", %{conn: conn} do
      :ok = Options.apply(conn, "lake", parquet_compression: "zstd", data_inlining_row_limit: 0)
      {:ok, opts} = Options.list(conn, "lake")
      assert is_list(opts) and opts != []

      :ok = QuackLake.execute(conn, "CREATE TABLE metrics (id INT, val DOUBLE)")
      :ok = QuackLake.execute(conn, "INSERT INTO metrics VALUES (1, 1.5)")
      :ok = QuackLake.execute(conn, "INSERT INTO metrics VALUES (2, 2.5)")
      :ok = QuackLake.execute(conn, "INSERT INTO metrics VALUES (3, 3.5)")

      {:ok, files_before} = Inspect.files(conn, "lake", "metrics")
      assert length(files_before) == 3

      # Merge small adjacent files
      assert {:ok, _} = Maintenance.merge_adjacent_files(conn, "lake", table: "metrics")
      assert {:ok, _} = Maintenance.flush_inlined_data(conn, "lake")
      assert {:ok, _} = Maintenance.rewrite_data_files(conn, "lake", table: "metrics")
      assert {:ok, _} = Maintenance.expire_snapshots(conn, "lake", versions: [1], dry_run: true)

      assert {:ok, _} =
               Maintenance.cleanup_old_files(conn, "lake", cleanup_all: true, dry_run: true)

      assert {:ok, _} =
               Maintenance.delete_orphaned_files(conn, "lake", cleanup_all: true, dry_run: true)

      assert :ok = Maintenance.checkpoint(conn, "lake")

      {:ok, %Health{} = health} = Inspect.health(conn, "lake", check_orphans: true)
      assert health.lake == "lake"
      assert health.table_count == 1
      assert health.snapshot_count >= 1
      assert health.data_file_count >= 1
      assert is_integer(health.orphan_file_count)
      assert is_map(health.settings)

      {:ok, info} = Inspect.table_info(conn, "lake")
      assert Enum.any?(info, &(&1["table_name"] == "metrics"))
    end

    test "Table partitioning, sorting & comments", %{conn: conn} do
      :ok =
        QuackLake.execute(
          conn,
          "CREATE TABLE events (tenant_id INT, ts TIMESTAMP, payload VARCHAR)"
        )

      assert :ok = Table.set_partitioned_by(conn, "lake.events", [:tenant_id, {:year, :ts}])
      assert :ok = Table.set_sorted_by(conn, "lake.events", [{:ts, :desc, :nulls_last}])
      assert :ok = Table.comment(conn, "lake.events", "Application events table")
      assert :ok = Table.comment_column(conn, "lake.events", :payload, "JSON event payload")
      assert :ok = Table.reset_sorted_by(conn, "lake.events")
      assert :ok = Table.reset_partitioned_by(conn, "lake.events")
    end

    test "IO: export_parquet, import_parquet & add_data_files zero-copy onboarding", %{
      conn: conn,
      dir: dir
    } do
      parquet_file = Path.join(dir, "incoming.parquet")

      :ok = QuackLake.execute(conn, "CREATE TABLE src (id INT, label VARCHAR)")
      :ok = QuackLake.execute(conn, "INSERT INTO src VALUES (1, 'one'), (2, 'two')")
      assert :ok = IO.export_parquet(conn, "lake.src", parquet_file, compression: :zstd)
      assert File.exists?(parquet_file)

      :ok = QuackLake.execute(conn, "CREATE TABLE copied (id INT, label VARCHAR)")
      assert :ok = IO.import_parquet(conn, "lake.copied", parquet_file)
      assert {:ok, [%{"c" => 2}]} = QuackLake.query(conn, "SELECT count(*) AS c FROM copied")

      # Zero-copy register a copy of the parquet file (since add_data_files takes ownership)
      owned_parquet = Path.join(dir, "registered.parquet")
      File.cp!(parquet_file, owned_parquet)

      :ok = QuackLake.execute(conn, "CREATE TABLE onboarded (id INT, label VARCHAR)")
      assert :ok = IO.add_data_files(conn, "lake", "onboarded", owned_parquet)
      assert {:ok, [%{"c" => 2}]} = QuackLake.query(conn, "SELECT count(*) AS c FROM onboarded")
    end
  end

  describe "Appender" do
    test "with_appender/4 supports schema.table and lossless Decimal/Date/DateTime encoding" do
      {:ok, conn} = QuackLake.open(auto_install_extensions: false, auto_load_extensions: false)

      try do
        :ok = QuackLake.execute(conn, "CREATE SCHEMA analytics")

        :ok =
          QuackLake.execute(conn, """
          CREATE TABLE analytics.orders (
            id INT,
            email VARCHAR,
            amount DECIMAL(18, 4),
            ordered_on DATE,
            created_at TIMESTAMPTZ
          )
          """)

        amt = Decimal.new("123456789012.3456")
        dt = ~U[2026-12-24 08:30:00Z]

        assert {:ok, :loaded} =
                 Appender.with_appender(conn, "analytics.orders", [], fn app ->
                   :ok =
                     Appender.append_rows(app, [
                       [1, "alice@domain.com", amt, ~D[2026-12-24], dt],
                       [2, "bob@example.org", Decimal.new("-42.1000"), ~D[2026-12-25], dt]
                     ])

                   :loaded
                 end)

        {:ok, rows} = QuackLake.query(conn, "SELECT * FROM analytics.orders ORDER BY id")
        assert length(rows) == 2
        assert hd(rows)["email"] == "alice@domain.com"
        assert hd(rows)["amount"] == amt
        assert hd(rows)["ordered_on"] == ~D[2026-12-24]
        assert hd(rows)["created_at"] == dt
      after
        QuackLake.close(conn)
      end
    end
  end
end

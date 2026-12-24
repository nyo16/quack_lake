defmodule QuackLake.SQLBuildersTest do
  use ExUnit.Case, async: true

  alias QuackLake.{IO, Maintenance, Options, Snapshot, Table, Transaction}

  describe "Maintenance SQL builders" do
    test "flush_inlined_data_sql/2" do
      assert Maintenance.flush_inlined_data_sql("lake") ==
               "CALL ducklake_flush_inlined_data('lake')"

      assert Maintenance.flush_inlined_data_sql("lake", schema: "sales.eu", table: "orders") ==
               "CALL ducklake_flush_inlined_data('lake', schema_name => 'sales.eu', table_name => 'orders')"
    end

    test "merge_adjacent_files_sql/2" do
      assert Maintenance.merge_adjacent_files_sql("lake",
               table: "events",
               schema: "main",
               max_compacted_files: 50,
               min_file_size: "10MB"
             ) ==
               "CALL ducklake_merge_adjacent_files('lake', 'events', schema => 'main', max_compacted_files => 50, min_file_size => '10MB')"
    end

    test "rewrite_data_files_sql/2" do
      assert Maintenance.rewrite_data_files_sql("lake", table: "events", delete_threshold: 0.5) ==
               "CALL ducklake_rewrite_data_files('lake', 'events', delete_threshold => 0.5)"

      assert_raise ArgumentError, fn ->
        Maintenance.rewrite_data_files_sql("lake", delete_threshold: 1.5)
      end
    end

    test "expire_snapshots_sql/2, cleanup_old_files_sql/2, delete_orphaned_files_sql/2" do
      assert Maintenance.expire_snapshots_sql("lake", versions: [1, 2], dry_run: true) ==
               "CALL ducklake_expire_snapshots('lake', versions => [1, 2], dry_run => true)"

      assert Maintenance.expire_snapshots_sql("lake", older_than: ~U[2026-01-01 00:00:00Z]) ==
               "CALL ducklake_expire_snapshots('lake', older_than => TIMESTAMP '2026-01-01T00:00:00Z')"

      assert Maintenance.cleanup_old_files_sql("lake", cleanup_all: true, dry_run: true) ==
               "CALL ducklake_cleanup_old_files('lake', cleanup_all => true, dry_run => true)"

      assert Maintenance.delete_orphaned_files_sql("lake", cleanup_all: true, dry_run: true) ==
               "CALL ducklake_delete_orphaned_files('lake', cleanup_all => true, dry_run => true)"
    end
  end

  describe "Options SQL builders" do
    test "set_sql/4 supports global, schema, and table scopes" do
      assert Options.set_sql("lake", :parquet_compression, "zstd") ==
               ~s|CALL "lake".set_option('parquet_compression', 'zstd')|

      assert Options.set_sql("lake", :data_inlining_row_limit, 100,
               schema: "main",
               table_name: "events"
             ) ==
               ~s|CALL "lake".set_option('data_inlining_row_limit', 100, schema => 'main', table_name => 'events')|
    end
  end

  describe "Snapshot SQL builders" do
    test "table_at_sql/3 generates valid DuckLake AT (VERSION => ...) / AT (TIMESTAMP => ...) syntax" do
      assert Snapshot.table_at_sql("lake", "users", version: 5) ==
               ~s|SELECT * FROM "lake"."users" AT (VERSION => 5)|

      assert Snapshot.table_at_sql("lake", "users",
               schema: "sales.eu",
               columns: [:id, :name],
               timestamp: ~U[2026-06-01 00:00:00Z],
               where: "active = $1",
               order_by: "id ASC",
               limit: 10
             ) ==
               ~s|SELECT "id", "name" FROM "lake"."sales.eu"."users" AT (TIMESTAMP => TIMESTAMP '2026-06-01T00:00:00Z') WHERE active = $1 ORDER BY id ASC LIMIT 10|
    end

    test "cdc_sql/6 escapes strings and formats integer or timestamp bounds" do
      assert Snapshot.cdc_sql("ducklake_table_changes", "lake", "main", "users", 1, 5) ==
               "SELECT * FROM ducklake_table_changes('lake', 'main', 'users', 1, 5)"

      assert Snapshot.cdc_sql(
               "ducklake_table_insertions",
               "lake",
               "main",
               "users",
               ~U[2026-01-01 00:00:00Z],
               ~U[2026-02-01 00:00:00Z]
             ) ==
               "SELECT * FROM ducklake_table_insertions('lake', 'main', 'users', TIMESTAMP '2026-01-01T00:00:00Z', TIMESTAMP '2026-02-01T00:00:00Z')"
    end
  end

  describe "Transaction, IO, and Table SQL builders" do
    test "commit_message_sql/4 encodes extra_info maps via native JSON" do
      sql =
        Transaction.commit_message_sql("lake", "worker", "nightly load",
          extra_info: %{"batch" => 7}
        )

      assert sql ==
               ~s|CALL "lake".set_commit_message('worker', 'nightly load', extra_info => '{"batch":7}')|
    end

    test "IO.add_data_files_sql/4 and export_parquet_sql/3" do
      assert IO.add_data_files_sql("lake", "events", "/tmp/a.parquet",
               schema: "main",
               allow_missing: true
             ) ==
               "CALL ducklake_add_data_files('lake', 'events', '/tmp/a.parquet', schema_name => 'main', allow_missing => true)"

      assert IO.export_parquet_sql("lake.events", "/tmp/out.parquet",
               compression: :zstd,
               partition_by: [:dt],
               overwrite: true
             ) ==
               ~s|COPY "lake"."events" TO '/tmp/out.parquet' (FORMAT PARQUET, COMPRESSION 'zstd', PARTITION_BY ("dt"), OVERWRITE_OR_IGNORE true)|
    end

    test "Table partition and sort builders" do
      assert Table.set_partitioned_by_sql("lake.events", [
               :tenant_id,
               {:year, :ts},
               {:bucket, 16, :user_id}
             ]) ==
               ~s|ALTER TABLE "lake"."events" SET PARTITIONED BY ("tenant_id", year("ts"), bucket(16, "user_id"))|

      assert Table.set_sorted_by_sql("lake.events", [:tenant_id, {:ts, :desc, :nulls_last}]) ==
               ~s|ALTER TABLE "lake"."events" SET SORTED BY ("tenant_id", "ts" DESC NULLS LAST)|
    end
  end
end

defmodule QuackLake.Config.AttachTest do
  use ExUnit.Case, async: true

  alias QuackLake.Config.Attach
  alias QuackLake.Lake

  describe "parse/1 & attach_sql/1" do
    test "generates quoted ATTACH SQL for DuckDB, Postgres, and read-only" do
      assert Attach.parse({"data.duckdb", as: :analytics}) |> Attach.attach_sql() ==
               ~s(ATTACH 'data.duckdb' AS "analytics")

      assert Attach.parse({"data.duckdb", as: :analytics, read_only: true}) |> Attach.attach_sql() ==
               ~s|ATTACH 'data.duckdb' AS "analytics" (READ_ONLY)|

      assert Attach.parse({"postgres://host/db", as: :pg, type: :postgres}) |> Attach.attach_sql() ==
               ~s|ATTACH 'postgres://host/db' AS "pg" (TYPE POSTGRES)|
    end

    test "delegates DuckLake paths without duplicate TYPE DUCKLAKE" do
      sql =
        Attach.parse({"ducklake:my_lake.ducklake", as: :lake, data_path: "s3://bucket/data/"})
        |> Attach.attach_sql()

      assert sql ==
               ~s|ATTACH 'ducklake:my_lake.ducklake' AS "lake" (DATA_PATH 's3://bucket/data/')|

      refute sql =~ "TYPE DUCKLAKE"
    end

    test "supports all DuckLake 1.0/1.1 attach options via Lake.attach_sql/3" do
      sql =
        Lake.attach_sql("prod", {:postgres, host: "db", database: "meta", user: "app"},
          data_path: "s3://bucket/lake/",
          metadata_schema: "lake_meta",
          meta_secret: :pg_secret,
          encrypted: true,
          automatic_migration: true,
          ducklake_version: "1.1",
          data_inlining_row_limit: 50,
          read_only: true,
          snapshot_version: 7
        )

      assert sql =~ ~s(ATTACH 'ducklake:postgres:host=db dbname=meta user=app' AS "prod")
      assert sql =~ "DATA_PATH 's3://bucket/lake/'"
      assert sql =~ "METADATA_SCHEMA 'lake_meta'"
      assert sql =~ ~s(META_SECRET "pg_secret")
      assert sql =~ "ENCRYPTED true"
      assert sql =~ "AUTOMATIC_MIGRATION true"
      assert sql =~ "DUCKLAKE_VERSION '1.1'"
      assert sql =~ "DATA_INLINING_ROW_LIMIT 50"
      assert sql =~ "READ_ONLY"
      assert sql =~ "SNAPSHOT_VERSION 7"
    end
  end

  describe "detach_sql/1" do
    test "generates quoted DETACH SQL" do
      assert Attach.parse({"data.duckdb", as: :analytics}) |> Attach.detach_sql() ==
               ~s(DETACH "analytics")
    end
  end
end

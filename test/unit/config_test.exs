defmodule QuackLake.ConfigTest do
  use ExUnit.Case, async: true

  alias QuackLake.Config

  describe "new/1" do
    test "creates default config with no options" do
      config = Config.new()

      assert config.path == nil
      assert config.catalog == nil
      assert config.lake_name == nil
      assert config.pool_size == 4
      assert config.extensions == []
      assert config.secrets == []
      assert config.attach == []
      assert config.auto_install_extensions == true
      assert config.auto_load_extensions == true
    end

    test "is idempotent when given an existing Config struct" do
      config = Config.new(catalog: "test.ducklake", lake_name: "my_lake")
      assert Config.new(config) == config
    end

    test "defaults lake_name to \"lake\" and use_lake to true when catalog is given" do
      config = Config.new(catalog: "analytics.ducklake", metadata_schema: "ducklake")
      assert config.lake_name == "lake"
      assert config.use_lake == true
      assert config.metadata_schema == "ducklake"
    end

    test "parses extensions, secrets, and attachments automatically" do
      config =
        Config.new(
          extensions: [:httpfs, {:spatial, source: :core}],
          secrets: [{:my_s3, [type: :s3, key_id: "AK", secret: "SK", region: "us-east-1"]}],
          attach: [{"data.duckdb", as: :analytics}]
        )

      assert length(config.parsed_extensions) == 2
      assert length(config.parsed_secrets) == 1
      assert length(config.parsed_attach) == 1
    end

    test "redacts secrets and catalog credentials in Inspect output" do
      config =
        Config.new(
          catalog:
            {:postgres, host: "db", database: "meta", user: "u", password: "SUPER_SECRET_PG"},
          secrets: [{:s3, [type: :s3, key_id: "AK", secret: "SUPER_SECRET_S3"]}]
        )

      inspected = inspect(config)
      refute inspected =~ "SUPER_SECRET_PG"
      refute inspected =~ "SUPER_SECRET_S3"
    end
  end

  describe "required_extensions/1" do
    test "infers postgres and httpfs extensions from catalog and data_path" do
      config =
        Config.new(
          catalog: {:postgres, host: "localhost", database: "meta", user: "u"},
          data_path: "s3://bucket/data/"
        )

      names = Enum.map(Config.required_extensions(config), & &1.name)
      assert :postgres in names
      assert :httpfs in names
    end

    test "infers azure extension from az:// data_path" do
      config = Config.new(catalog: "meta.ducklake", data_path: "az://container/data/")
      names = Enum.map(Config.required_extensions(config), & &1.name)
      assert :azure in names
    end

    test "deduplicates user-specified extensions" do
      config =
        Config.new(
          catalog: "meta.ducklake",
          data_path: "s3://bucket/data/",
          extensions: [{:httpfs, source: :core}]
        )

      exts = Config.required_extensions(config)
      assert length(exts) == 1
      assert hd(exts).source == :core
    end
  end

  describe "predicates & helpers" do
    test "in_memory?/1 and database_path/1" do
      assert Config.in_memory?(Config.new())
      assert Config.in_memory?(Config.new(path: ":memory:"))
      refute Config.in_memory?(Config.new(path: "data.duckdb"))
      assert Config.database_path(Config.new(path: "data.duckdb")) == "data.duckdb"
    end

    test "has_extensions?/1, has_secrets?/1, has_attachments?/1" do
      empty = Config.new()
      refute Config.has_extensions?(empty)
      refute Config.has_secrets?(empty)
      refute Config.has_attachments?(empty)

      full =
        Config.new(
          extensions: [:httpfs],
          secrets: [{:s, [type: :s3, provider: :credential_chain]}],
          attach: [{"other.duckdb", as: :other}]
        )

      assert Config.has_extensions?(full)
      assert Config.has_secrets?(full)
      assert Config.has_attachments?(full)
    end

    test "resolve_home_directory/1 honors explicit override and falls back to writable dir" do
      assert Config.resolve_home_directory(Config.new(home_directory: "/custom/home")) ==
               "/custom/home"

      resolved = Config.resolve_home_directory(Config.new())
      assert File.dir?(resolved)
    end
  end
end

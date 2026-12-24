defmodule QuackLake.Config.ExtensionTest do
  use ExUnit.Case, async: true

  alias QuackLake.Config.Extension
  alias QuackLake.Extension, as: Ext

  describe "parse/1" do
    test "parses atom, string, and tuple specifications" do
      assert %Extension{name: :httpfs, source: nil, install: true, load: true} =
               Extension.parse(:httpfs)

      assert %Extension{name: "spatial", source: nil} = Extension.parse("spatial")

      assert %Extension{name: :h3, source: :community, install: true, load: false} =
               Extension.parse({:h3, source: :community, load: false})
    end
  end

  describe "install_sql/1 & load_sql/1" do
    test "quotes extension names safely and supports sources" do
      assert Extension.install_sql(Extension.parse(:httpfs)) == ~s(INSTALL "httpfs")

      assert Extension.install_sql(Extension.parse({:spatial, source: :core})) ==
               ~s(INSTALL "spatial" FROM core)

      assert Extension.install_sql(Extension.parse({:h3, source: :community})) ==
               ~s(INSTALL "h3" FROM community)

      assert Extension.install_sql(
               Extension.parse({:my_ext, source: "https://example.com/path's"})
             ) == ~s(INSTALL "my_ext" FROM 'https://example.com/path''s')

      assert Extension.load_sql(Extension.parse(:spatial)) == ~s(LOAD "spatial")
    end
  end

  describe "statically_linked?/1" do
    test "recognizes duckdbex 0.7 baseline extensions" do
      for ext <- [:core_functions, :parquet, :json, :icu, "PARQUET"] do
        assert Ext.statically_linked?(ext)
      end

      refute Ext.statically_linked?(:ducklake)
      refute Ext.statically_linked?(:httpfs)
    end
  end
end

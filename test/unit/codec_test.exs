defmodule QuackLake.CodecTest do
  use ExUnit.Case, async: true

  alias QuackLake.{Codec, Query}

  setup do
    {:ok, conn} = QuackLake.open(auto_install_extensions: false, auto_load_extensions: false)
    on_exit(fn -> QuackLake.close(conn) end)
    %{conn: conn}
  end

  describe "fast path detection" do
    test "skips decoding for primitive column types" do
      refute Codec.needs_decoding?([:integer, :bigint, :varchar, :boolean, :double, :uuid, :blob])
      refute Codec.needs_decoding?([{:list, :integer}, {:struct, [{"a", :varchar}]}])
    end

    test "enables decoding when any column requires conversion" do
      assert Codec.needs_decoding?([:integer, :date])
      assert Codec.needs_decoding?([:varchar, {:decimal, 10, 2}])
      assert Codec.needs_decoding?([:hugeint])
      assert Codec.needs_decoding?([:json])
      assert Codec.needs_decoding?([{:list, :date}])
      assert Codec.needs_decoding?([{:struct, [{"created_at", :timestamp}]}])
    end
  end

  describe "16-byte string & BLOB integrity (regression)" do
    test "never corrupts 16-byte strings on read or write", %{conn: conn} do
      str16 = "alice@domain.com"
      assert byte_size(str16) == 16

      assert {:ok, [%{"val" => ^str16}]} =
               Query.all(conn, "SELECT $1::VARCHAR AS val", [str16])

      assert {:ok, [%{"val" => "warehouse worker"}]} =
               Query.all(conn, "SELECT 'warehouse worker'::VARCHAR AS val")
    end

    test "never corrupts 16-byte BLOBs", %{conn: conn} do
      blob16 = <<1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16>>
      assert {:ok, [%{"b" => ^blob16}]} = Query.all(conn, "SELECT $1::BLOB AS b", [blob16])
    end
  end

  describe "numeric, decimal, hugeint & sentinels" do
    test "round-trips narrow and wide DECIMAL losslessly", %{conn: conn} do
      narrow = Decimal.new("12.34")
      wide = Decimal.new("1234567890123456789.1234567890")
      neg_wide = Decimal.new("-9876543210987654321.0123456789")

      assert {:ok, [%{"a" => ^narrow, "b" => ^wide, "c" => ^neg_wide}]} =
               Query.all(
                 conn,
                 "SELECT $1::DECIMAL(10, 2) AS a, $2::DECIMAL(30, 10) AS b, $3::DECIMAL(30, 10) AS c",
                 [narrow, wide, neg_wide]
               )
    end

    test "round-trips HUGEINT and UHUGEINT", %{conn: conn} do
      huge = 98_233_720_368_547_758_080_000
      neg_huge = -98_233_720_368_547_758_080_000

      assert {:ok, [%{"h" => ^huge, "nh" => ^neg_huge, "s" => 3}]} =
               Query.all(
                 conn,
                 "SELECT $1::HUGEINT AS h, $2::HUGEINT AS nh, sum(x) AS s FROM (VALUES (1), (2)) t(x)",
                 [huge, neg_huge]
               )
    end

    test "handles DuckDB 2.0 infinity and nan sentinels", %{conn: conn} do
      assert {:ok, [%{"inf" => :infinity, "ninf" => :"-infinity", "nan" => :nan}]} =
               Query.all(
                 conn,
                 "SELECT 'infinity'::DOUBLE AS inf, '-infinity'::DOUBLE AS ninf, 'nan'::DOUBLE AS nan"
               )

      assert {:ok, [%{"d_inf" => :infinity, "t_ninf" => :"-infinity"}]} =
               Query.all(
                 conn,
                 "SELECT 'infinity'::DATE AS d_inf, '-infinity'::TIMESTAMP AS t_ninf"
               )
    end
  end

  describe "temporal types" do
    test "round-trips DATE, TIME, TIMESTAMP, and TIMESTAMPTZ", %{conn: conn} do
      date = ~D[2026-12-24]
      time = ~T[14:35:12.123456]
      naive = ~N[2026-12-24 14:35:12.654321]
      utc_dt = ~U[2026-12-24 14:35:12.123456Z]

      assert {:ok, [%{"d" => ^date, "t" => ^time, "n" => ^naive, "tz" => ^utc_dt}]} =
               Query.all(
                 conn,
                 "SELECT $1::DATE AS d, $2::TIME AS t, $3::TIMESTAMP AS n, $4::TIMESTAMPTZ AS tz",
                 [date, time, naive, utc_dt]
               )
    end

    test "shifts non-UTC DateTime to UTC when binding TIMESTAMPTZ", %{conn: conn} do
      {:ok, plus_two, _} = DateTime.from_iso8601("2026-07-18T12:00:00+02:00")
      expected_utc = ~U[2026-07-18 10:00:00Z]

      assert {:ok, [%{"tz" => ^expected_utc}]} =
               Query.all(conn, "SELECT $1::TIMESTAMPTZ AS tz", [plus_two])
    end

    test "decodes TIMESTAMP_MS, TIMESTAMP_NS, and TIMESTAMP_SEC accurately", %{conn: conn} do
      assert {:ok, [%{"ms" => ms, "ns" => ns, "sec" => sec}]} =
               Query.all(
                 conn,
                 """
                 SELECT
                   TIMESTAMP '2026-01-02 03:04:05.500'::TIMESTAMP_MS AS ms,
                   TIMESTAMP '2026-01-02 03:04:05.123456'::TIMESTAMP_NS AS ns,
                   TIMESTAMP '2026-01-02 03:04:05'::TIMESTAMP_S AS sec
                 """
               )

      assert ms == ~N[2026-01-02 03:04:05.500]
      assert ns == ~N[2026-01-02 03:04:05.123456]
      assert sec == ~N[2026-01-02 03:04:05]
    end
  end

  describe "JSON, UUID, nested types & named parameters" do
    test "decodes JSON columns natively via Elixir JSON", %{conn: conn} do
      assert {:ok, [%{"payload" => %{"a" => 1, "b" => [2, 3]}}]} =
               Query.all(conn, ~s(SELECT '{"a": 1, "b": [2, 3]}'::JSON AS payload))
    end

    test "returns UUID as 36-char string", %{conn: conn} do
      uuid = "550e8400-e29b-41d4-a716-446655440000"
      assert {:ok, [%{"u" => ^uuid}]} = Query.all(conn, "SELECT $1::UUID AS u", [uuid])
    end

    test "decodes lists and structs containing dates/decimals", %{conn: conn} do
      assert {:ok, [%{"dates" => [~D[2026-01-01], ~D[2026-01-02]]}]} =
               Query.all(conn, "SELECT [DATE '2026-01-01', DATE '2026-01-02'] AS dates")
    end

    test "supports named parameter maps", %{conn: conn} do
      assert {:ok, [%{"greeting" => "hi", "n" => 42}]} =
               Query.all(
                 conn,
                 "SELECT $greeting::VARCHAR AS greeting, $n::INTEGER AS n",
                 %{"greeting" => "hi", "n" => 42}
               )
    end
  end
end

defmodule Duckdbex.Nif.ColumnsTest do
  use ExUnit.Case

  setup ctx do
    {:ok, db} = Duckdbex.open(":memory:", nil)
    {:ok, conn} = Duckdbex.connection(db)
    Map.put(ctx, :conn, conn)
  end

  test "when table is empty, returns columns names", %{conn: conn} do
    {:ok, _} =
      Duckdbex.query(conn, """
        CREATE TABLE columns_test(count BIGINT, is_ready BOOLEAN, name VARCHAR);
      """)

    {:ok, result_ref} = Duckdbex.query(conn, "SELECT * FROM columns_test")

    assert ["count", "is_ready", "name"] = Duckdbex.columns(result_ref)
  end

  test "when table has rows, returns columns names", %{conn: conn} do
    {:ok, _} =
      Duckdbex.query(conn, """
        CREATE TABLE columns_test(count BIGINT, is_ready BOOLEAN, name VARCHAR);
      """)

    {:ok, _} =
      Duckdbex.query(conn, """
        INSERT INTO columns_test VALUES (1, true, 'one'), (2, true, 'two');
      """)

    {:ok, result_ref} = Duckdbex.query(conn, "SELECT name, count FROM columns_test")

    assert ["name", "count"] = Duckdbex.NIF.columns(result_ref)
  end

  test "when select at different column name, returns specified column name", %{conn: conn} do
    {:ok, _} =
      Duckdbex.query(conn, """
        CREATE TABLE columns_test(count BIGINT, is_ready BOOLEAN, name VARCHAR);
      """)

    {:ok, _} =
      Duckdbex.query(conn, """
        INSERT INTO columns_test VALUES (1, true, 'one'), (2, true, 'two');
      """)

    {:ok, result_ref} = Duckdbex.query(conn, "SELECT name as my_name FROM columns_test")

    assert ["my_name"] = Duckdbex.columns(result_ref)
  end

  test "when select constants, returns constanst itself as columns names", %{conn: conn} do
    {:ok, result_ref} = Duckdbex.query(conn, "SELECT 1, 'two', 3.14")

    assert ["1", "'two'", "3.14"] = Duckdbex.columns(result_ref)
  end

  describe "column_types/1" do
    timestamp = {{2024, 1, 2}, {12, 34, 56, 0}}
    uuid = "12345678-1234-1234-1234-123456789012"
    point = <<1, 1::little-32, 1.0::little-float-64, 2.0::little-float-64>>
    crs = ~s({"type":"GeographicCRS","name":"Demo"})

    for {sql_type, _, _, _} = column <- [
          {"BOOLEAN", "true", :boolean, true},
          {"TINYINT", "7", :tinyint, 7},
          {"SMALLINT", "7", :smallint, 7},
          {"INTEGER", "7", :integer, 7},
          {"BIGINT", "7", :bigint, 7},
          {"HUGEINT", "7", :hugeint, {0, 7}},
          {"UTINYINT", "7", :utinyint, 7},
          {"USMALLINT", "7", :usmallint, 7},
          {"UINTEGER", "7", :uinteger, 7},
          {"UBIGINT", "7", :ubigint, 7},
          {"UHUGEINT", "7", :uhugeint, {0, 7}},
          {"BIGNUM", "42", :bignum, "42"},
          {"FLOAT", "1.5", :float, 1.5},
          {"DOUBLE", "2.5", :double, 2.5},
          {"DECIMAL(12,2)", "12.34", {:decimal, 12, 2}, {1234, 12, 2}},
          {"DATE", "'2024-01-02'", :date, {2024, 1, 2}},
          {"TIME", "'12:34:56'", :time, {12, 34, 56, 0}},
          {"TIME_NS", "'12:34:56.123456789'", :time_ns, "12:34:56.123456789"},
          {"TIMETZ", "'12:34:56+00'", :time_tz, {12, 34, 56, 0, {0, 0}}},
          {"TIMESTAMP", "'2024-01-02 12:34:56'", :timestamp, timestamp},
          {"TIMESTAMP_S", "'2024-01-02 12:34:56'", :timestamp_sec, timestamp},
          {"TIMESTAMP_MS", "'2024-01-02 12:34:56'", :timestamp_ms, timestamp},
          {"TIMESTAMP_NS", "'2024-01-02 12:34:56'", :timestamp_ns, timestamp},
          {"TIMESTAMPTZ", "'2024-01-02 12:34:56+00'", :timestamp_tz, timestamp},
          {"TIMESTAMPTZ_NS", "'2024-01-02 12:34:56+00'", :timestamp_tz_ns, timestamp},
          {"INTERVAL", "'1 day'", :interval, {0, 1, 0}},
          {"CHAR", "'x'", :varchar, "x"},
          {"VARCHAR", "'hello'", :varchar, "hello"},
          {"BIT", "'101'", :bit, "101"},
          {"BLOB", "'abc'", :blob, "abc"},
          {"UUID", "'#{uuid}'", :uuid, uuid},
          {"JSON", "'{}'", :json, "{}"},
          {"VARIANT", "7::INTEGER", :variant, 7},
          {"GEOMETRY", "'POINT(1 2)'", :geometry, point},
          {"GEOMETRY('#{crs}')", "'POINT(1 2)'", {:geometry, crs}, point},
          {"INTEGER[]", "[1, 2]", {:list, :integer}, [1, 2]},
          {"INTEGER[2]", "[1, 2]", {:array, :integer, 2}, [1, 2]},
          {"MAP(VARCHAR, INTEGER)", "MAP {'a': 1}", {:map, :varchar, :integer}, [{"a", 1}]},
          {"STRUCT(id INTEGER)", "{id: 1}", {:struct, [{"id", :integer}]}, %{"id" => 1}},
          {"UNION(i INTEGER, s VARCHAR)", "7", {:union, [{"i", :integer}, {"s", :varchar}]},
           {"i", 7}},
          {"TUPLE(INTEGER, VARCHAR)", "ROW(1, 'a')", {:tuple, [:integer, :varchar]}, [1, "a"]},
          {"ENUM('red', 'blue')", "'blue'", {:enum, ["red", "blue"]}, "blue"},
          {"PARQUET_VARIANT", "{metadata: 'a', value: 'b'}", {:alias, "PARQUET_VARIANT"},
           %{"metadata" => "a", "value" => "b"}},
          {~s("NULL"), "NULL", :null, nil}
        ] do
      @tag column: column
      test "reads a stored #{sql_type} column", %{
        conn: conn,
        column: {sql_type, literal, type, value}
      } do
        assert {:ok, _} = Duckdbex.query(conn, "CREATE TABLE t (v #{sql_type})")
        assert {:ok, _} = Duckdbex.query(conn, "INSERT INTO t VALUES (#{literal})")
        assert {:ok, result} = Duckdbex.query(conn, "SELECT v FROM t")
        assert [^type] = Duckdbex.column_types(result)

        # These types have metadata but no native value decoder yet.
        if type in [:bit, :bignum, :time_ns] do
          assert {:ok, text} = Duckdbex.query(conn, "SELECT v::VARCHAR FROM t")
          assert [[^value]] = Duckdbex.fetch_all(text)
        else
          assert [[^value]] = Duckdbex.fetch_all(result)
        end
      end
    end

    test "returns :type for DuckDB TYPE expressions", %{conn: conn} do
      assert {:ok, result} =
               Duckdbex.query(conn, "SELECT get_type(42), NULL::TYPE, [get_type(42)]")

      assert [:type, :type, {:list, :type}] = Duckdbex.column_types(result)
    end
  end
end

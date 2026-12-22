defmodule Duckdbex.StreamStatementTest do
  use ExUnit.Case, async: true

  @failing_sql """
  SELECT CASE WHEN i = 150000 THEN error('boom') ELSE i END FROM range(200000) t(i)
  """

  setup do
    {:ok, db} = Duckdbex.open(":memory:")
    {:ok, conn} = Duckdbex.connection(db)
    # Smaller than the rows before the failing one, so an error cannot overtake them all.
    {:ok, _} = Duckdbex.query(conn, "SET streaming_buffer_size = '100KB'")
    %{conn: conn}
  end

  test "fetch_chunk/1 returns rows, then the error that stops the query", %{conn: conn} do
    result = stream(conn, @failing_sql)

    assert length(Duckdbex.fetch_chunk(result)) == 2048
    assert {:error, message} = fetch_until_stop(result)
    assert message =~ "boom"
  end

  test "fetch_all/1 returns the error instead of partial rows", %{conn: conn} do
    result = stream(conn, @failing_sql)

    assert {:error, message} = Duckdbex.fetch_all(result)
    assert message =~ "boom"
  end

  test "reads columns and types before fetching", %{conn: conn} do
    result = stream(conn, "SELECT i AS id, i::VARCHAR AS name FROM range(200000) t(i)")

    assert ["id", "name"] = Duckdbex.columns(result)
    assert [:bigint, :varchar] = Duckdbex.column_types(result)
    assert [[0, "0"], [1, "1"] | _] = Duckdbex.fetch_chunk(result)
  end

  test "keeps the connection busy until the result is released", %{conn: conn} do
    result = stream(conn, "SELECT i FROM range(200000) t(i)")
    assert [[0] | _] = Duckdbex.fetch_chunk(result)

    assert {:error, message} = Duckdbex.query(conn, "SELECT 1")
    assert message =~ "open result"

    assert :ok = Duckdbex.release(result)
    assert {:ok, other} = Duckdbex.query(conn, "SELECT 1")
    assert [[1]] = Duckdbex.fetch_all(other)
  end

  test "binds positional and named parameters", %{conn: conn} do
    positional = stream(conn, "SELECT $1::INTEGER + $2::INTEGER", [1, 2])
    assert [[3]] = Duckdbex.fetch_all(positional)

    named = stream(conn, "SELECT $left::INTEGER - $right::INTEGER", %{"left" => 5, "right" => 2})
    assert [[3]] = Duckdbex.fetch_all(named)
  end

  test "commits a write whose result is never fetched", %{conn: conn} do
    {:ok, _} = Duckdbex.query(conn, "CREATE TABLE t (i INTEGER)")

    assert :ok = conn |> stream("INSERT INTO t VALUES (1)") |> Duckdbex.release()

    assert {:ok, result} = Duckdbex.query(conn, "SELECT i FROM t")
    assert [[1]] = Duckdbex.fetch_all(result)
  end

  defp stream(conn, sql, args \\ []) do
    {:ok, statement} = Duckdbex.prepare_statement(conn, sql)
    {:ok, result} = Duckdbex.stream_statement(statement, args)
    result
  end

  defp fetch_until_stop(result) do
    case Duckdbex.fetch_chunk(result) do
      [_ | _] -> fetch_until_stop(result)
      stop -> stop
    end
  end
end

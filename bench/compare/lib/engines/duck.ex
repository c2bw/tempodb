defmodule Compare.Duck do
  @behaviour Compare.Engine
  alias Compare.Engine

  def name, do: "DuckDB"

  def settings,
    do: "8 threads, which was faster here than all 24, no index. Batches through the appender"

  def open(dir) do
    File.mkdir_p!(dir)
    {:ok, db} = Duckdbex.open(Path.join(dir, "db.duckdb"))
    {:ok, conn} = Duckdbex.connection(db)

    for sql <- [
          "SET threads = 8",
          "CREATE TABLE IF NOT EXISTS cpu (ts BIGINT NOT NULL, host VARCHAR NOT NULL, usage DOUBLE)",
          "CREATE TABLE IF NOT EXISTS cpu_hourly (ts BIGINT, host VARCHAR, points BIGINT, total DOUBLE, low DOUBLE, high DOUBLE)"
        ],
        do: {:ok, _} = Duckdbex.query(conn, sql)

    connected(%{db: db, dir: dir}, conn)
  end

  defp connected(state, conn) do
    {:ok, insert} = Duckdbex.prepare_statement(conn, "INSERT INTO cpu VALUES (?, ?, ?)")
    Map.merge(state, %{conn: conn, insert: insert, statements: :ets.new(:statements, [:public])})
  end

  def close(state) do
    for {_, statement} <- :ets.tab2list(state.statements), do: Duckdbex.release(statement)
    Enum.each([state.insert, state.conn, state.db], &(:ok = Duckdbex.release(&1)))
  end

  def encode(_, rows), do: Enum.map(rows, &Tuple.to_list/1)

  def insert(state, [row]), do: {:ok, _} = Duckdbex.execute_statement(state.insert, row)

  def insert(state, rows) do
    :ok = Duckdbex.begin_transaction(state.conn)
    {:ok, appender} = Duckdbex.appender(state.conn, "cpu")
    :ok = Duckdbex.appender_add_rows(appender, rows)
    :ok = Duckdbex.appender_close(appender)
    :ok = Duckdbex.commit(state.conn)
  end

  # A connection for each process.
  def writers(state, count, fun) do
    states =
      for _ <- 1..count do
        {:ok, conn} = Duckdbex.connection(state.db)
        connected(state, conn)
      end
      |> List.to_tuple()

    Compare.at_once(count, &fun.(elem(states, &1 - 1), &1))
    for s <- Tuple.to_list(states), do: Enum.each([s.insert, s.conn], &Duckdbex.release/1)
  end

  def another(state) do
    {:ok, conn} = Duckdbex.connection(state.db)
    connected(state, conn)
  end

  def close_other(state) do
    for {_, statement} <- :ets.tab2list(state.statements), do: Duckdbex.release(statement)
    Enum.each([state.insert, state.conn], &Duckdbex.release/1)
  end

  def expire(state, time) do
    {:ok, _} = Duckdbex.query(state.conn, "DELETE FROM cpu WHERE ts < #{time}")
  end

  # Whole free blocks at the end of the file go. There is no more that DuckDB does in place.
  def shrink(state), do: settle(state)

  def settle(state) do
    {:ok, _} = Duckdbex.query(state.conn, "CHECKPOINT")
    state
  end

  def rollup(state) do
    {:ok, _} = Duckdbex.query(state.conn, Engine.rollup_sql())
    settle(state)
  end

  def bytes(state), do: Engine.du(state.dir)

  def query(state, {kind, _, _, _} = query) do
    statement =
      case :ets.lookup(state.statements, kind) do
        [{_, statement}] ->
          statement

        [] ->
          {:ok, statement} = Duckdbex.prepare_statement(state.conn, Engine.sql(kind, &"$#{&1}"))
          :ets.insert(state.statements, {kind, statement})
          statement
      end

    {:ok, result} = Duckdbex.execute_statement(statement, Engine.params(query))
    Duckdbex.fetch_all(result)
  end

  def rows(rows), do: Enum.map(rows, &List.to_tuple/1)
end

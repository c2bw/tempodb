defmodule Compare.Docker.Duck do
  @moduledoc false
  @behaviour Compare.Docker.Engine
  alias Compare.Docker.Engine

  def name, do: "DuckDB"
  def settings, do: "8 threads, one table with the tags as text, which it compresses, no index"

  def open(dir) do
    File.mkdir_p!(dir)
    {:ok, db} = Duckdbex.open(Path.join(dir, "db.duckdb"))
    state = connect(%{db: db, dir: dir})
    tags = Enum.map_join(Engine.tags(), ", ", &"#{&1} VARCHAR")

    for sql <- ["SET threads = 8", "CREATE TABLE samples (ts BIGINT, #{tags}, #{Engine.types()})"],
        do: {:ok, _} = Duckdbex.query(state.conn, sql)

    state
  end

  defp connect(state) do
    {:ok, conn} = Duckdbex.connection(state.db)
    Map.merge(state, %{conn: conn, statements: :ets.new(:statements, [:public])})
  end

  def another(state), do: connect(state)

  def close_other(state) do
    for {_, statement} <- :ets.tab2list(state.statements), do: :ok = Duckdbex.release(statement)
    :ok = Duckdbex.release(state.conn)
  end

  def close(state) do
    close_other(state)
    :ok = Duckdbex.release(state.db)
  end

  def encode(_, rows), do: rows

  def insert(state, rows) do
    :ok = Duckdbex.begin_transaction(state.conn)
    {:ok, appender} = Duckdbex.appender(state.conn, "samples")
    :ok = Duckdbex.appender_add_rows(appender, rows)
    :ok = Duckdbex.appender_close(appender)
    :ok = Duckdbex.commit(state.conn)
  end

  def settle(state), do: {:ok, _} = Duckdbex.query(state.conn, "CHECKPOINT")
  def bytes(state), do: Compare.Engine.du(state.dir)

  def query(state, {kind, _, _, _} = query) do
    statement =
      case :ets.lookup(state.statements, kind) do
        [{_, statement}] ->
          statement

        [] ->
          sql = Engine.sql(kind, :wide, &"$#{&1}")
          {:ok, statement} = Duckdbex.prepare_statement(state.conn, sql)
          :ets.insert(state.statements, {kind, statement})
          statement
      end

    {:ok, result} = Duckdbex.execute_statement(statement, Engine.params(query))
    Duckdbex.fetch_all(result)
  end
end

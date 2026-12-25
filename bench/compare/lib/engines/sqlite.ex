defmodule Compare.SQLite do
  @moduledoc false
  # Two layouts of the table, with everything else the same.
  alias Compare.Engine
  alias Exqlite.Sqlite3

  # Rows of one INSERT statement. Of 1, 50, 500 and 5,000 this was the fastest.
  @chunk 5_000

  def open(dir, table) do
    File.mkdir_p!(dir)
    {:ok, conn} = Sqlite3.open(Path.join(dir, "db.sqlite"))

    for sql <- [
          "PRAGMA busy_timeout = 60000",
          "PRAGMA journal_mode = WAL",
          "PRAGMA synchronous = FULL",
          "PRAGMA cache_size = -262144",
          "PRAGMA mmap_size = 1073741824",
          "PRAGMA temp_store = MEMORY",
          table,
          "CREATE TABLE IF NOT EXISTS cpu_hourly (ts INTEGER, host TEXT, points INTEGER, total REAL, low REAL, high REAL, PRIMARY KEY (ts, host)) WITHOUT ROWID"
        ],
        do: :ok = Sqlite3.execute(conn, sql)

    %{conn: conn, dir: dir, statements: :ets.new(:statements, [:public])}
  end

  def close(db) do
    for {_, statement} <- :ets.tab2list(db.statements), do: Sqlite3.release(db.conn, statement)
    :ok = Sqlite3.close(db.conn)
  end

  defp statement(db, sql) do
    case :ets.lookup(db.statements, sql) do
      [{_, statement}] ->
        statement

      [] ->
        {:ok, statement} = Sqlite3.prepare(db.conn, sql)
        :ets.insert(db.statements, {sql, statement})
        statement
    end
  end

  def encode(rows) do
    for chunk <- Enum.chunk_every(rows, @chunk),
        do: {length(chunk), Enum.flat_map(chunk, &Tuple.to_list/1)}
  end

  def insert(db, [{count, params}]), do: insert_chunk(db, count, params)

  def insert(db, chunks) do
    :ok = Sqlite3.execute(db.conn, "BEGIN IMMEDIATE")
    for {count, params} <- chunks, do: insert_chunk(db, count, params)
    :ok = Sqlite3.execute(db.conn, "COMMIT")
  end

  defp insert_chunk(db, count, params) do
    statement = statement(db, insert_sql(count))
    :ok = Sqlite3.bind(statement, params)
    :done = Sqlite3.step(db.conn, statement)
    :ok = Sqlite3.reset(statement)
  end

  defp insert_sql(count) do
    with nil <- Process.get({:insert, count}) do
      sql =
        "INSERT INTO cpu (ts, host, usage) VALUES " <>
          Enum.map_join(1..count, ",", fn _ -> "(?,?,?)" end)

      Process.put({:insert, count}, sql)
      sql
    end
  end

  # SQLite has one writer at a time, so one process owns the connection, as in a pool of one.
  def writers(db, count, fun) do
    {:ok, owner} = Agent.start_link(fn -> db end)
    Compare.at_once(count, &fun.({:owner, owner}, &1))
    Agent.stop(owner)
  end

  def settle(db) do
    for sql <- ["ANALYZE", "PRAGMA wal_checkpoint(TRUNCATE)"],
        do: :ok = Sqlite3.execute(db.conn, sql)

    db
  end

  def expire(db, time) do
    :ok = Sqlite3.execute(db.conn, "DELETE FROM cpu WHERE ts < #{time}")
  end

  def shrink(db) do
    for sql <- ["VACUUM", "PRAGMA wal_checkpoint(TRUNCATE)"],
        do: :ok = Sqlite3.execute(db.conn, sql)
  end

  def rollup(db) do
    :ok = Sqlite3.execute(db.conn, Engine.rollup_sql())
    settle(db)
  end

  def query(db, {kind, _, _, _} = query) do
    statement = statement(db, Engine.sql(kind, &"?#{&1}"))
    :ok = Sqlite3.bind(statement, Engine.params(query))
    {:ok, rows} = Sqlite3.fetch_all(db.conn, statement, 5_000)
    :ok = Sqlite3.reset(statement)
    rows
  end

  defmacro __using__(opts) do
    quote do
      @behaviour Compare.Engine
      alias Compare.SQLite

      def name, do: unquote(opts[:name])
      def settings, do: unquote(opts[:settings])
      def open(dir), do: SQLite.open(dir, unquote(opts[:table]))
      def close(db), do: SQLite.close(db)
      def another(db), do: open(db.dir)
      def close_other(db), do: SQLite.close(db)
      def expire(db, time), do: SQLite.expire(db, time)
      def shrink(db), do: SQLite.shrink(db)
      def encode(_, rows), do: SQLite.encode(rows)

      def insert({:owner, owner}, rows),
        do: Agent.get(owner, &SQLite.insert(&1, rows), :infinity)

      def insert(db, rows), do: SQLite.insert(db, rows)
      def writers(db, count, fun), do: SQLite.writers(db, count, fun)
      def settle(db), do: SQLite.settle(db)
      def rollup(db), do: SQLite.rollup(db)
      def bytes(db), do: Compare.Engine.du(db.dir)
      def query(db, query), do: SQLite.query(db, query)
      def rows(rows), do: Enum.map(rows, &List.to_tuple/1)
    end
  end
end

defmodule Compare.SQLite.Plain do
  use Compare.SQLite,
    name: "SQLite, index",
    settings: "WAL, `synchronous=FULL`, 256 MiB cache, index on `(host, ts)`",
    table:
      "CREATE TABLE IF NOT EXISTS cpu (ts INTEGER NOT NULL, host TEXT NOT NULL, usage REAL); CREATE INDEX IF NOT EXISTS cpu_host_ts ON cpu (host, ts)"
end

defmodule Compare.SQLite.Clustered do
  # Equal times would need one more column in the key. This data has none.
  use Compare.SQLite,
    name: "SQLite, clustered",
    settings: "the same, but `PRIMARY KEY (host, ts) WITHOUT ROWID`. Cannot hold two equal times",
    table:
      "CREATE TABLE IF NOT EXISTS cpu (ts INTEGER NOT NULL, host TEXT NOT NULL, usage REAL, PRIMARY KEY (host, ts)) WITHOUT ROWID"
end

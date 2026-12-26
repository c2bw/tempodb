defmodule Compare.Docker.SQLite do
  @moduledoc false
  @behaviour Compare.Docker.Engine
  alias Compare.Docker.{Engine, Series}
  alias Exqlite.Sqlite3

  # Rows of one INSERT. SQLite allows 32,766 values.
  @chunk 2_000

  def name, do: "SQLite"

  def settings,
    do:
      "WAL, `synchronous=FULL`, 256 MiB cache, tags in a table of their own, `PRIMARY KEY (series, ts) WITHOUT ROWID`"

  def open(dir) do
    File.mkdir_p!(dir)

    db = connect(%{dir: dir, series: Series.new()})

    for sql <- [
          "CREATE TABLE series (id INTEGER PRIMARY KEY, node TEXT, container TEXT, container_id TEXT)",
          "CREATE INDEX series_container ON series (container)",
          "CREATE TABLE samples (series INTEGER, ts INTEGER, #{Engine.types()}, PRIMARY KEY (series, ts)) WITHOUT ROWID"
        ],
        do: :ok = Sqlite3.execute(db.conn, sql)

    db
  end

  defp connect(db) do
    {:ok, conn} = Sqlite3.open(Path.join(db.dir, "db.sqlite"))

    for sql <- [
          "PRAGMA busy_timeout = 60000",
          "PRAGMA journal_mode = WAL",
          "PRAGMA synchronous = FULL",
          "PRAGMA cache_size = -262144",
          "PRAGMA mmap_size = 1073741824",
          "PRAGMA temp_store = MEMORY"
        ],
        do: :ok = Sqlite3.execute(conn, sql)

    Map.merge(db, %{conn: conn, statements: :ets.new(:statements, [:public])})
  end

  def another(db), do: connect(db)

  def close(db) do
    for {_, statement} <- :ets.tab2list(db.statements), do: Sqlite3.release(db.conn, statement)
    :ok = Sqlite3.close(db.conn)
  end

  def close_other(db), do: close(db)

  def encode(db, rows) do
    rows = Series.number(db.series, rows, &run(db, "INSERT INTO series VALUES (?,?,?,?)", &1))
    for chunk <- Enum.chunk_every(rows, @chunk), do: {length(chunk), Enum.concat(chunk)}
  end

  def insert(db, chunks) do
    :ok = Sqlite3.execute(db.conn, "BEGIN IMMEDIATE")

    for {count, values} <- chunks do
      statement = statement(db, {:insert, count}, fn -> insert_sql(count) end)
      :ok = Sqlite3.bind(statement, values)
      :done = Sqlite3.step(db.conn, statement)
      :ok = Sqlite3.reset(statement)
    end

    :ok = Sqlite3.execute(db.conn, "COMMIT")
  end

  defp insert_sql(count) do
    row = "(" <> Enum.map_join(1..(2 + length(Engine.fields())), ",", fn _ -> "?" end) <> ")"
    "INSERT INTO samples VALUES " <> Enum.map_join(1..count, ",", fn _ -> row end)
  end

  defp statement(db, key, sql) do
    case :ets.lookup(db.statements, key) do
      [{_, statement}] ->
        statement

      [] ->
        {:ok, statement} = Sqlite3.prepare(db.conn, sql.())
        :ets.insert(db.statements, {key, statement})
        statement
    end
  end

  defp run(db, sql, params) do
    statement = statement(db, sql, fn -> sql end)
    :ok = Sqlite3.bind(statement, params)
    {:ok, rows} = Sqlite3.fetch_all(db.conn, statement, 5_000)
    :ok = Sqlite3.reset(statement)
    rows
  end

  def settle(db) do
    for sql <- ["ANALYZE", "PRAGMA wal_checkpoint(TRUNCATE)"],
        do: :ok = Sqlite3.execute(db.conn, sql)
  end

  def bytes(db), do: Compare.Engine.du(db.dir)

  def query(db, {kind, _, _, _} = query),
    do: run(db, Engine.sql(kind, :series, &"?#{&1}"), Engine.params(query))
end

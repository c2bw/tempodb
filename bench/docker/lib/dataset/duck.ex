defmodule Dataset.Duck do
  @moduledoc false
  # What the scripts need of DuckDB.

  def open(path \\ nil) do
    {:ok, db} = if path, do: Duckdbex.open(path), else: Duckdbex.open()
    {:ok, conn} = Duckdbex.connection(db)
    %{db: db, conn: conn}
  end

  def close(duck) do
    :ok = Duckdbex.release(duck.conn)
    :ok = Duckdbex.release(duck.db)
  end

  def query!(duck, sql) do
    case Duckdbex.query(duck.conn, sql) do
      {:ok, result} -> Duckdbex.fetch_all(result)
      {:error, reason} -> raise "DuckDB: #{reason}\n#{sql}"
    end
  end

  @doc "Calls a function with each part of a large result."
  def each_chunk(duck, sql, fun) do
    {:ok, result} = Duckdbex.query(duck.conn, sql)
    chunks(result, fun)
  end

  defp chunks(result, fun) do
    case Duckdbex.fetch_chunk(result) do
      [] ->
        :ok

      rows ->
        fun.(rows)
        chunks(result, fun)
    end
  end

  def append!(duck, table, rows) do
    {:ok, appender} = Duckdbex.appender(duck.conn, table)
    :ok = Duckdbex.appender_add_rows(appender, rows)
    :ok = Duckdbex.appender_close(appender)
  end

  @doc "A path as an SQL string."
  def text(path), do: "'" <> String.replace(path, "'", "''") <> "'"
end

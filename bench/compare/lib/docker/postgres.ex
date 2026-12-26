defmodule Compare.Docker.Postgres do
  @moduledoc false
  @behaviour Compare.Docker.Engine
  alias Compare.Docker.{Engine, Series}
  alias Compare.Postgres

  def name, do: "Postgres 17"

  def settings,
    do:
      "in a container, 1 GB `shared_buffers`, `synchronous_commit=on`, tags in a table of their own, " <>
        "`PRIMARY KEY (series, ts)` and BRIN on `ts`. Large batches through `COPY`"

  def open(_dir) do
    db =
      Postgres.start(
        [
          "CREATE TABLE series (id integer PRIMARY KEY, node text, container text, container_id text)",
          "CREATE TABLE samples (series integer, ts bigint, #{Engine.types()}, PRIMARY KEY (series, ts))"
        ],
        [
          "CREATE INDEX series_container ON series (container)",
          "CREATE INDEX samples_ts ON samples USING brin (ts)"
        ]
      )

    Map.put(db, :series, Series.new())
  end

  defdelegate close(db), to: Postgres
  defdelegate another(db), to: Postgres
  defdelegate close_other(db), to: Postgres
  defdelegate settle(db), to: Postgres

  def encode(db, rows) do
    add = &Postgres.run(db, "INSERT INTO series VALUES ($1, $2, $3, $4)", &1)
    rows = Series.number(db.series, rows, add)

    if length(rows) >= 1_000,
      do: {:copy, IO.iodata_to_binary(Enum.map(rows, &line/1))},
      else: {:arrays, Enum.zip_with(rows, & &1)}
  end

  defp line(row),
    do: [
      row |> Enum.map(&if(&1 == nil, do: "\\N", else: to_string(&1))) |> Enum.intersperse("\t"),
      "\n"
    ]

  def insert(db, {:copy, text}) do
    {:ok, _} =
      Postgrex.transaction(
        db.pool,
        &Enum.into([text], Postgrex.stream(&1, "COPY samples FROM STDIN", [])),
        timeout: 300_000
      )
  end

  def insert(db, {:arrays, columns}), do: Postgres.run(db, unnest(), columns)

  defp unnest do
    types = [
      "integer",
      "bigint" | Enum.map(Engine.fields(), &if(&1 == "cpu_percent", do: "float8", else: "bigint"))
    ]

    "INSERT INTO samples SELECT * FROM unnest(" <>
      Enum.map_join(Enum.with_index(types, 1), ", ", fn {t, n} -> "$#{n}::#{t}[]" end) <> ")"
  end

  def bytes(db) do
    sql = "SELECT (pg_total_relation_size('samples') + pg_total_relation_size('series'))::bigint"
    %{rows: [[bytes]]} = Postgrex.query!(db.pool, sql, [])
    bytes
  end

  def query(db, {kind, _, _, _} = query),
    do: Postgres.run(db, Engine.sql(kind, :series, &"$#{&1}"), Engine.params(query)).rows
end

# Checks files between TempoDB and DuckDB, both ways, and measures them:
#   cd bench/compare; MIX_ENV=prod mix run duckdb_files.exs [points]
# DuckDB needs its extension once: INSTALL vortex.
count = String.to_integer(List.first(System.argv()) || "1000000")
dir = Path.expand("tmp/duckdb_files")
File.rm_rf!(dir)
File.mkdir_p!(dir)

timed = fn what, fun ->
  {us, result} = :timer.tc(fun)
  IO.puts("#{String.pad_trailing(what, 34)} #{Float.round(us / 1.0e6, 2)} s")
  result
end

{:ok, duck} = Duckdbex.open()
{:ok, conn} = Duckdbex.connection(duck)

sql = fn text ->
  case Duckdbex.query(conn, text) do
    {:ok, result} -> Duckdbex.fetch_all(result)
    error -> raise "#{text}: #{inspect(error)}"
  end
end

sql.("LOAD vortex")
out = Path.join(dir, "cpu.vortex")
back = Path.join(dir, "changed.vortex")
start = DateTime.to_unix(~U[2026-12-01 00:00:00Z], :microsecond)

{:ok, db} = TempoDB.open(Path.join(dir, "a"))

# Made by DuckDB from nothing, with types that TempoDB does not have itself.
sql.("""
COPY (SELECT make_timestamp(#{start} + (i // 10) * 5000000) AS time, 'h' || (i % 10) AS host,
        CASE WHEN i % 2 = 0 THEN 'a' END AS rack, (i % 1000) / 8.0::DOUBLE AS usage, i::INTEGER AS n,
        i % 3 = 0 AS ok, CASE WHEN i % 5 > 0 THEN 'é' || (i % 100) END AS note, (sum(i) OVER (ROWS 1 PRECEDING))::DECIMAL(18, 0) AS total
      FROM range(#{count}) t(i) ORDER BY i) TO '#{back}' (FORMAT vortex)
""")

{:ok, %{points: ^count}} =
  timed.("import of #{count} points", fn ->
    TempoDB.import(db, "cpu", back, tags: [:host, :rack])
  end)

{:ok, %{points: ^count, bytes: bytes}} =
  timed.("export", fn -> TempoDB.export(db, "cpu", out) end)

IO.puts("#{Float.round(bytes / count, 1)} bytes for each point")
IO.inspect(sql.("SELECT column_name, column_type FROM (DESCRIBE FROM '#{out}')"))

# Neither side has a row that the other one lacks.
columns = "time, host, rack, usage, n, ok, note, total"

differences =
  for {a, b} <- [{out, back}, {back, out}] do
    [[n]] =
      sql.(
        "SELECT count(*) FROM (SELECT #{columns} FROM read_vortex('#{a}') EXCEPT ALL SELECT #{columns} FROM read_vortex('#{b}'))"
      )

    n
  end

[0, 0] = differences

# The same means in both.
{:ok, windows} =
  TempoDB.query(db, "cpu",
    select: [:usage],
    aggregate: :mean,
    interval: {:hours, 1},
    group_by: [:host]
  )

rows =
  timed.("means by hour and host in DuckDB", fn ->
    sql.(
      "SELECT epoch_us(time_bucket(INTERVAL 1 HOUR, time)), host, avg(usage) FROM read_vortex('#{out}') GROUP BY ALL ORDER BY ALL"
    )
  end)

true = length(rows) == length(windows)

for {[time, host, mean], w} <-
      Enum.zip(rows, Enum.sort_by(windows, &{DateTime.to_unix(&1.timestamp), &1.tags["host"]})) do
  true = time == DateTime.to_unix(w.timestamp, :microsecond) and host == w.tags["host"]
  true = abs(mean - w.values["usage"]) < 1.0e-9
end

# Changed by DuckDB, and into a new database.
File.rm!(back)

sql.(
  "COPY (SELECT * REPLACE (usage * 2 AS usage) FROM read_vortex('#{out}') WHERE host <> 'h3' ORDER BY time) TO '#{back}' (FORMAT vortex)"
)

{:ok, new} = TempoDB.open(Path.join(dir, "b"))
{:ok, %{points: left}} = TempoDB.import(new, "cpu", back, tags: [:host, :rack])
^left = count - div(count, 10)

{:ok, [%{values: a}]} =
  TempoDB.query(db, "cpu", select: [:usage], aggregate: :sum, tags: %{host: "h4"})

{:ok, [%{values: b}]} =
  TempoDB.query(new, "cpu", select: [:usage], aggregate: :sum, tags: %{host: "h4"})

true = b["usage"] == 2 * a["usage"]
for d <- [db, new], do: TempoDB.close(d)

memory =
  File.read!("/proc/self/status") |> then(&Regex.run(~r/VmHWM:\s+(\d+)/, &1)) |> List.last()

IO.puts(
  "all the same; highest memory of the VM with DuckDB: #{div(String.to_integer(memory), 1024)} MiB"
)

File.rm_rf!(dir)

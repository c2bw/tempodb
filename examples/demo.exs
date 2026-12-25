# Write, flush, close, reopen, draw a chart from rollups, back up and restore, and read a file
# without TempoDB.
#
#     mix run examples/demo.exs [directory]
dir = List.first(System.argv()) || Path.join(System.tmp_dir!(), "tempodb-demo-#{System.pid()}")
IO.puts("Database: #{dir}")

{:ok, db} = TempoDB.open(dir)
noon = ~U[2026-12-24 12:00:00.000000Z]
at = &DateTime.add(noon, &1, :second)

write = fn host, seconds, usage ->
  :ok =
    TempoDB.write(db, "cpu", %{usage: usage}, tags: %{host: host}, timestamp: at.(seconds))
end

write.("server-01", 0, 10.0)
write.("server-02", 10, 90.0)
# Late, and twice at the same time: both stay.
write.("server-01", 5, 20.0)
write.("server-01", 5, 30.0)

{:ok, before} = TempoDB.query(db, "cpu")

show = fn title, points ->
  IO.puts("\n#{title}")

  for p <- points,
      do: IO.puts("  #{p.timestamp}  #{p.tags["host"]}  usage=#{p.fields["usage"]}")
end

show.("From memory:", before)

:ok = TempoDB.flush(db)
{:ok, %{segments: 1, buffered_points: 0}} = TempoDB.info(db)
:ok = TempoDB.close(db)

{:ok, db} = TempoDB.open(dir)
{:ok, reopened} = TempoDB.query(db, "cpu")
true = reopened == before
show.("After close and reopen, from disk (the same):", reopened)
{:ok, last} = TempoDB.latest(db, "cpu")
show.("Latest:", [last])
:ok = TempoDB.close(db)

# A month of one host, then a chart of it. The points expire, and the summaries stay.
clock = :atomics.new(1, [])
now = DateTime.to_unix(noon, :microsecond)
:atomics.put(clock, 1, now)

options = [
  clock: fn -> :atomics.get(clock, 1) end,
  measurement_retention: %{"load" => {:days, 31}},
  rollups: [{"load", {:hours, 1}}]
]

{:ok, db} = TempoDB.open(dir, options)

for day <- 30..1//-1 do
  batch =
    for minute <- 0..1439 do
      time = now - day * 86_400_000_000 + minute * 60_000_000
      load = 50 + 40 * :math.sin(minute / 229) + rem(day, 7)
      {"load", %{value: load}, tags: %{host: "server-01"}, timestamp: time}
    end

  :ok = TempoDB.write_batch(db, batch)
end

:ok = TempoDB.maintain(db)
chart = [aggregate: [:mean, :max], interval: {:days, 1}]

{raw_us, {:ok, from_points}} =
  :timer.tc(fn -> TempoDB.query(db, "load", [rollups: false] ++ chart) end)

{us, {:ok, windows}} = :timer.tc(fn -> TempoDB.query(db, "load", chart) end)
same? = fn a, b -> abs(a - b) < 1.0e-9 end

true =
  Enum.zip_with(from_points, windows, fn a, b ->
    a.timestamp == b.timestamp and same?.(a.values["value"].mean, b.values["value"].mean) and
      a.values["value"].max == b.values["value"].max
  end)
  |> Enum.all?()

IO.puts(
  "\n43,200 points as #{length(windows)} days: #{raw_us} us from points, #{us} us from the rollup"
)

for %{timestamp: t, values: %{"value" => v}} <- Enum.take(windows, 5),
    do:
      IO.puts(
        "  #{DateTime.to_date(t)}  #{String.duplicate("#", round(v.mean / 2))} #{Float.round(v.max, 1)}"
      )

:atomics.add(clock, 1, 40 * 86_400_000_000)
:ok = TempoDB.maintain(db)
{:ok, []} = TempoDB.query(db, "load")
{:ok, ^windows} = TempoDB.query(db, "load", chart)
IO.puts("  40 days later the points have expired, and the chart is the same.")

backup = dir <> "-backup"
restored = dir <> "-restored"
{:ok, made} = TempoDB.backup(db, backup)
:ok = TempoDB.close(db)
{:ok, _} = TempoDB.restore(backup, restored)
{:ok, db} = TempoDB.open(restored, options)
{:ok, ^before} = TempoDB.query(db, "cpu")
{:ok, ^windows} = TempoDB.query(db, "load", chart)
:ok = TempoDB.close(db)

IO.puts(
  "\nBackup of #{made.points} points and #{made.rollup_files} days of rollups, restored: the same."
)

[file | _] = Path.wildcard(Path.join(dir, "segments/m000001/**/*.vortex"))
IO.puts("\nThe segment, read with Vortex alone: #{Path.relative_to(file, dir)}")
file |> Vortex.read!() |> Vortex.Array.to_rows!() |> Enum.each(&IO.puts("  #{inspect(&1)}"))

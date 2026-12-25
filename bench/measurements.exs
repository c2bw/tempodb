# How flushes, merges and charts depend on the number of measurements.
#
#     MIX_ENV=prod mix run bench/measurements.exs [--count 100] [--year] [--dir bench/tmp] [--label now]
#
# Each run has its own VM, so that its peak of memory is its own. It prints one row of a table, or
# with `--header` the head of it. It uses only public functions, so it also runs with older versions.
# `--year` fills 365 days with one point a day for each measurement instead.
defmodule TempoDB.Bench.Measurements do
  @day 86_400_000_000
  @start 20_000 * @day
  @rows 60_000
  # A round is one flush.
  @open [maintenance: :manual, flush_interval: :infinity, flush_rows: 150_000]

  def main(argv) do
    strict = [count: :integer, dir: :string, label: :string, header: :boolean, year: :boolean]
    {opts, []} = OptionParser.parse!(argv, strict: strict)
    base = opts[:dir] || Path.join(__DIR__, "tmp")
    dir = Path.join(base, "measurements-#{System.pid()}")
    count = opts[:count] || 100

    try do
      cond do
        opts[:header] -> header()
        opts[:year] -> year(dir, count, opts[:label] || "now")
        true -> days(dir, count, opts[:label] || "now")
      end
    after
      File.rm_rf!(dir)
    end
  end

  defp header do
    names =
      [
        "Measurements",
        "Code",
        "Flush",
        "The same beside charts and writes",
        "Files",
        "Bytes per point"
      ] ++
        ["Chart, fresh", "Chart beside a flush, p50 / p99", "Longest write beside a flush"] ++
        ["Merge", "Rollups", "Chart, merged", "Peak MiB"]

    IO.puts("| " <> Enum.join(names, " | ") <> " |")
    IO.puts("|" <> String.duplicate(" --- |", length(names)))
  end

  defp days(dir, count, label) do
    {:ok, db} = TempoDB.open(dir, [compact_files: 4] ++ @open)

    flushes =
      for n <- 0..7 do
        fill(db, count, n)
        time(fn -> TempoDB.flush(db) end)
      end

    fresh = for _ <- 1..60, do: time(fn -> chart(db) end)
    {:ok, info} = TempoDB.info(db)
    files = length(Path.wildcard(Path.join(dir, "{segments,packs}/**/*.{vortex,pack}")))

    # A writer of single points and two readers of charts, until the flush is done.
    beside =
      for n <- 8..11 do
        fill(db, count, n)
        stop = :atomics.new(1, [])
        writer = Task.async(fn -> repeat(stop, fn -> write_one(db) end) end)
        readers = for _ <- 1..2, do: Task.async(fn -> repeat(stop, fn -> chart(db) end) end)
        flush = time(fn -> TempoDB.flush(db) end)
        :atomics.put(stop, 1, 1)
        {flush, Task.await(writer, 60_000), Enum.flat_map(readers, &Task.await(&1, 60_000))}
      end

    merge = time(fn -> TempoDB.maintain(db) end)
    :ok = TempoDB.close(db)
    rollups = for n <- 0..(count - 1), do: {"m#{n}", {:minutes, 5}}
    {:ok, db} = TempoDB.open(dir, [rollups: rollups] ++ @open)
    refresh = time(fn -> TempoDB.maintain(db) end)
    merged = for _ <- 1..60, do: time(fn -> chart(db) end)
    :ok = TempoDB.close(db)

    writes = Enum.flat_map(beside, &elem(&1, 1))
    charts = Enum.flat_map(beside, &elem(&1, 2))
    [_, peak] = Regex.run(~r/VmHWM:\s+(\d+)/, File.read!("/proc/self/status"))

    row([
      count,
      label,
      ms(median(tl(flushes))),
      beside |> Enum.map(&elem(&1, 0)) |> median() |> ms(),
      files,
      Float.round(info.segment_bytes / (8 * @rows), 1),
      ms(median(fresh)),
      "#{ms(median(charts))} / #{ms(at(charts, 0.99))}",
      ms(Enum.max(writes)),
      ms(merge),
      ms(refresh),
      ms(median(merged)),
      div(String.to_integer(peak), 1024)
    ])
  end

  defp year(dir, count, label) do
    {:ok, db} = TempoDB.open(dir, @open)

    for days <- Enum.chunk_every(0..364, 100) do
      for day <- days do
        entries =
          for n <- 1..count,
              do: {"m#{n}", %{"v" => n / 1}, tags: %{"host" => "h"}, timestamp: day * @day + n}

        :ok = TempoDB.write_batch(db, entries)
      end

      :ok = TempoDB.flush(db)
    end

    :ok = TempoDB.close(db)
    test = self()
    open = time(fn -> send(test, TempoDB.open(dir, @open)) && :ok end)
    db = receive(do: ({:ok, db} -> db))

    flushes =
      for n <- 1..9 do
        :ok =
          TempoDB.write(db, "m1", %{"v" => 1.0},
            tags: %{"host" => "h"},
            timestamp: 400 * @day + n
          )

        time(fn -> TempoDB.flush(db) end)
      end

    {:ok, info} = TempoDB.info(db)

    manifest =
      dir
      |> Path.join("manifests/*")
      |> Path.wildcard()
      |> Enum.map(&File.stat!(&1).size)
      |> Enum.max()

    :ok = TempoDB.close(db)

    IO.puts(
      "#{label}: #{info.segments} tables, manifest #{div(manifest, 1024)} KiB, " <>
        "open #{ms(open)}, flush of one point #{ms(median(flushes))}"
    )
  end

  # Eight times the same day, each a little later than the one before.
  defp fill(db, count, round) do
    for part <- Enum.chunk_every(0..(@rows - 1), 10_000) do
      entries =
        for n <- part do
          value = Float.round(50 + 30 * :math.sin(n / 700) + rem(n * 7919, 100) / 10, 2)
          tags = %{"host" => "h#{rem(div(n, count), 10)}"}

          {"m#{rem(n, count)}", %{"v" => value},
           tags: tags, timestamp: @start + n * 1_000_000 + round}
        end

      :ok = TempoDB.write_batch(db, entries)
    end
  end

  defp write_one(db),
    do: TempoDB.write(db, "m0", %{"v" => 1.0}, tags: %{"host" => "h1"}, timestamp: @start)

  defp chart(db) do
    options = [range: {@start, @start + @day}, aggregate: :mean, interval: {:hours, 1}]
    {:ok, [_ | _]} = TempoDB.query(db, "m0", [group_by: ["host"], rollups: false] ++ options)
    :ok
  end

  defp repeat(stop, fun, done \\ []) do
    if :atomics.get(stop, 1) == 1, do: done, else: repeat(stop, fun, [time(fun) | done])
  end

  defp time(fun) do
    {us, :ok} = :timer.tc(fun)
    us
  end

  defp median(times), do: at(times, 0.5)
  defp at(times, part), do: times |> Enum.sort() |> Enum.at(trunc((length(times) - 1) * part))
  defp ms(us) when us < 100_000, do: "#{Float.round(us / 1000, 1)} ms"
  defp ms(us), do: "#{Float.round(us / 1_000_000, 2)} s"
  defp row(cells), do: IO.puts("| " <> Enum.join(cells, " | ") <> " |")
end

TempoDB.Bench.Measurements.main(System.argv())

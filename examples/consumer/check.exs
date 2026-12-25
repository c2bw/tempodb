# What an application does with TempoDB. scripts/consumer.sh runs it in a new project.
#
#     mix run check.exs write DIR     two instances, points on both sides of a flush, then SIGKILL
#     mix run check.exs read DIR      opens both again and compares them with the log of the writer,
#                                     then makes a backup of one and writes digests of its queries
#     mix run check.exs restore DIR   restores the backup after the source is gone, and compares
[mode, dir] = System.argv()
names = if mode == "restore", do: [], else: [Sample.Metrics, Sample.Other]
children = for name <- names, do: {TempoDB, name: name, path: Path.join(dir, inspect(name))}
{:ok, _} = Supervisor.start_link(children, strategy: :one_for_one)

start = DateTime.to_unix(~U[2026-12-24 23:59:00Z], :microsecond)

# One tick of ten hosts, every five seconds, over midnight. Each third tick is late.
batch = fn tick ->
  time = start + tick * 5_000_000 - if(rem(tick, 3) == 0, do: 20_000_000, else: 0)

  for host <- 1..10,
      do:
        {"cpu", %{"tick" => tick, "usage" => tick * host / 7},
         tags: %{"host" => "server-#{host}"}, timestamp: time}
end

reference = Path.join(dir, "acknowledged.txt")
backup = Path.join(dir, "backup")
digests = Path.join(dir, "digests.txt")

digest = fn db ->
  for query <- [
        [],
        [tags: %{host: "server-3"}],
        [aggregate: [:count, :max], interval: {:minutes, 1}]
      ] do
    {:ok, rows} = TempoDB.query(db, "cpu", query)
    :crypto.hash(:sha256, :erlang.term_to_binary(rows, [:deterministic])) |> Base.encode16()
  end
  |> Enum.join("\n")
end

case mode do
  "write" ->
    log = File.open!(reference, [:write, :raw])

    for tick <- 1..60, name <- names do
      :ok = TempoDB.write_batch(name, batch.(tick))
      :ok = :file.write(log, "#{inspect(name)} #{tick}\n")
      if tick in [20, 45], do: :ok = TempoDB.flush(name)
    end

    IO.puts("Wrote #{60 * 10} points to each instance. Killing this VM.")
    System.cmd("sh", ["-c", "kill -KILL #{System.pid()}"])
    Process.sleep(:infinity)

  "read" ->
    lines = reference |> File.read!() |> String.split("\n", trim: true)

    for name <- names do
      ticks =
        for line <- lines,
            [found, tick] = String.split(line),
            found == inspect(name),
            do: String.to_integer(tick)

      expected =
        ticks
        |> Enum.flat_map(batch)
        |> Enum.map(fn {_, fields, opts} -> {opts[:timestamp], opts[:tags], fields} end)
        |> Enum.sort_by(&elem(&1, 0))

      {:ok, points} = TempoDB.query(name, "cpu")
      found = for p <- points, do: {DateTime.to_unix(p.timestamp, :microsecond), p.tags, p.fields}
      true = found == expected
      {:ok, info} = TempoDB.info(name)
      {:ok, checked} = TempoDB.verify(name)

      IO.puts(
        "#{inspect(name)}: #{length(found)} points as acknowledged, #{checked.points} of them in " <>
          "#{checked.segments} files, #{info.recovery.replayed_points} replayed from the log"
      )
    end

    [file | _] = Path.wildcard(Path.join(dir, "*/segments/**/*.vortex"))

    rows =
      file
      |> Vortex.read!(columns: ["ts_us", "tag:host", "field:usage"])
      |> Vortex.Array.to_rows!()

    IO.puts(
      "Vortex alone reads #{length(rows)} rows from #{Path.basename(file)}: #{inspect(hd(rows))}"
    )

    {:ok, made} = TempoDB.backup(Sample.Metrics, backup)
    File.write!(digests, digest.(Sample.Metrics))
    IO.puts("Backup of #{made.points} points in #{made.segments} files")

  "restore" ->
    for path <- Path.wildcard(Path.join(dir, "Sample.*")), do: File.rm_rf!(path)
    target = Path.join(dir, "restored")
    {:ok, made} = TempoDB.restore(backup, target)
    {:ok, db} = TempoDB.open(target)
    true = digest.(db) == File.read!(digests)
    :ok = TempoDB.close(db)
    IO.puts("Restored #{made.points} points after the source was deleted. All digests are equal.")
end

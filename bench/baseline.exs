# The local baseline. Prints Markdown, for docs/benchmarks.md.
#
#     MIX_ENV=prod mix run bench/baseline.exs [--hosts 10] [--days 30] [--dir bench/tmp]
#
# Points are made before the clock starts. Reads are warm: the page cache is not cleared.
Code.require_file("samples.exs", __DIR__)

defmodule TempoDB.Bench do
  alias TempoDB.Bench.Samples
  @seed 20_261_224

  def main(argv) do
    {opts, []} =
      OptionParser.parse!(argv, strict: [hosts: :integer, days: :integer, dir: :string])

    hosts = opts[:hosts] || 10
    days = opts[:days] || 30
    base = opts[:dir] || Path.join(__DIR__, "tmp")
    dir = Path.join(base, "bench-#{System.pid()}")
    File.mkdir_p!(base)
    environment(hosts, days)

    try do
      bulk(Path.join(dir, "bulk"), hosts, days)
      writes(Path.join(dir, "writes"))
      late(Path.join(dir, "late"))
      restart(Path.join(dir, "restart"))
    after
      File.rm_rf!(dir)
    end
  end

  defp environment(hosts, days) do
    cpu = run("sh", ["-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2"])
    {:ok, type} = TempoDB.Storage.Layout.filesystem(File.cwd!())

    IO.puts("""
    - #{DateTime.utc_now() |> DateTime.truncate(:second)}, seed #{@seed}, #{hosts} hosts, #{days} days
    - #{cpu}, #{System.schedulers_online()} threads, #{run("uname", ["-sr"])}, #{type}
    - Elixir #{System.version()}, OTP #{System.otp_release()}, Vortex #{Application.spec(:vortex, :vsn)}, default options
    """)
  end

  defp run(command, args), do: command |> System.cmd(args) |> elem(0) |> String.trim()

  defp bulk(dir, hosts, days) do
    ticks = days * 17_280
    per_batch = div(10_000, hosts)
    {:ok, db} = TempoDB.open(dir)
    sampler = sampler()

    {spent, busy} =
      0..(ticks - 1)
      |> Stream.chunk_every(per_batch)
      # Made ahead of time by other processes, in order.
      |> Task.async_stream(&Samples.cpu(hosts, List.first(&1)..List.last(&1), @seed),
        max_concurrency: 6,
        timeout: :infinity
      )
      |> Enum.reduce({0, 0}, fn {:ok, entries}, {spent, busy} ->
        {us, retries} = :timer.tc(fn -> write(db, entries, 0) end)
        {spent + us, busy + retries}
      end)

    {flush, :ok} = :timer.tc(fn -> TempoDB.flush(db) end)
    peak = stop_sampler(sampler)
    {:ok, info} = TempoDB.info(db)
    rows = hosts * ticks

    IO.puts("""
    ## #{number(rows)} points, in batches of #{number(per_batch * hosts)}

    | | |
    | --- | --- |
    | Rate with sync, including flushes | #{number(rows / ((spent + flush) / 1.0e6))} points/s |
    | Times that the buffer was full (`:busy`, tried again after 5 ms) | #{busy} |
    | Segments | #{info.segments} |
    | Segment bytes per point | #{Float.round(info.segment_bytes / rows, 2)} (#{mib(info.segment_bytes)}) |
    | Whole directory | #{mib(du(dir))} |
    | Peak RSS of the VM, with making the points | #{mib(peak.rss)} |
    | Peak memory of BEAM | #{mib(peak.beam)} |
    """)

    db = reads(db, dir, hosts, days)
    during_flush(db, hosts, ticks)
    :ok = TempoDB.close(db)
    {open, {:ok, db}} = :timer.tc(fn -> TempoDB.open(dir) end)
    IO.puts("Opening this database again: #{ms(open)}.\n")
    :ok = TempoDB.close(db)
  end

  defp write(db, entries, retries) do
    case TempoDB.write_batch(db, entries) do
      :ok ->
        retries

      {:error, :busy} ->
        Process.sleep(5)
        write(db, entries, retries + 1)
    end
  end

  defp reads(db, dir, hosts, days) do
    {:ok, before} = TempoDB.info(db)
    finish = Samples.start() + days * 86_400_000_000
    hour = 3_600_000_000

    IO.puts("""
    ## Reads, warm

    Rows are what a query returns: points, or windows of an aggregate.

    | Query | Rows | Files opened | p50 | p95 | p99 | Runs |
    | --- | --- | --- | --- | --- | --- | --- |\
    """)

    latency("latest", 300, fn -> TempoDB.Reader.latest(db, "cpu", []) end)

    latency("last hour", 100, fn ->
      TempoDB.Reader.all(db, "cpu", range: {finish - hour, finish})
    end)

    latency("one hour, in the middle", 100, fn ->
      from = finish - div(days, 2) * 24 * hour
      TempoDB.Reader.all(db, "cpu", range: {from, from + hour})
    end)

    # The longest window under the default cap of 100,000 points that divides a day.
    day = Enum.find([24, 12, 8, 6, 4, 3, 2, 1], &(&1 * hosts * 720 <= 100_000))

    latency("last #{day} hours", 15, fn ->
      TempoDB.Reader.all(db, "cpu", range: {finish - day * hour, finish})
    end)

    one = [tags: %{host: Samples.name(1)}]
    latency("latest of one host", 300, fn -> TempoDB.Reader.latest(db, "cpu", one) end)

    latency("last hour of one host", 100, fn ->
      TempoDB.Reader.all(db, "cpu", [range: {finish - hour, finish}] ++ one)
    end)

    mean = [aggregate: :mean, group_by: [:host]]

    latency("24 hours of one host, mean of 5 minutes", 100, fn ->
      options = [range: {finish - 24 * hour, finish}, interval: {:minutes, 5}] ++ one ++ mean
      TempoDB.Reader.all(db, "cpu", options)
    end)

    latency("24 hours of all hosts, mean of 5 minutes", 100, fn ->
      TempoDB.Reader.all(
        db,
        "cpu",
        [range: {finish - 24 * hour, finish}, interval: {:minutes, 5}] ++ mean
      )
    end)

    latency("#{days} days of all hosts, mean of 1 hour", 10, fn ->
      TempoDB.Reader.all(db, "cpu", [interval: {:hours, 1}] ++ mean)
    end)

    # The same from summaries.
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, rollups: [{"cpu", {:minutes, 5}}, {"cpu", {:hours, 1}}])
    {us, :ok} = :timer.tc(fn -> TempoDB.maintain(db) end)
    {:ok, info} = TempoDB.info(db)

    latency("the same, with rollups", 100, fn ->
      TempoDB.Reader.all(db, "cpu", [interval: {:hours, 1}] ++ mean)
    end)

    latency("24 hours of all hosts, mean of 5 minutes, with rollups", 100, fn ->
      TempoDB.Reader.all(
        db,
        "cpu",
        [range: {finish - 24 * hour, finish}, interval: {:minutes, 5}] ++ mean
      )
    end)

    IO.puts("""

    Making two rollups of everything, and merging #{before.segments} files into #{info.segments}: #{ms(us)}. The rollups take \
    #{mib(table_bytes(dir, &(&1.rollup_id > 0)))}, the points #{mib(table_bytes(dir, &(&1.rollup_id == 0)))}.
    """)

    query = TempoDB.Query.new("cpu")
    {first, [_]} = :timer.tc(fn -> query |> TempoDB.stream(db) |> Enum.take(1) end)

    {us, points} =
      :timer.tc(fn -> query |> TempoDB.stream(db) |> Enum.reduce(0, fn _, n -> n + 1 end) end)

    IO.puts("""

    A stream of all #{number(points)} points: the first after #{ms(first)}, all after #{ms(us)}.
    """)

    db
  end

  defp latency(name, runs, fun) do
    # The first run of a file compares its checksum.
    {:ok, _, stats} = fun.()
    times = for _ <- 1..runs, do: fun |> :timer.tc() |> elem(0)
    {p50, p95, p99} = percentiles(times)

    IO.puts(
      "| #{name} | #{number(stats.rows_returned)} | #{stats.segments_opened} of #{stats.segments_considered} | #{p50} | #{p95} | #{p99} | #{runs} |"
    )
  end

  # Readers of one hour while points arrive and flushes run.
  defp during_flush(db, hosts, ticks) do
    finish = Samples.start() + ticks * 5_000_000
    # Two flushes and some.
    count = div(120_000, hosts * 100)

    batches =
      for n <- 0..(count - 1),
          do: Samples.cpu(hosts, (ticks + n * 100)..(ticks + n * 100 + 99), @seed)

    writer = Task.async(fn -> Enum.each(batches, &write(db, &1, 0)) && TempoDB.flush(db) end)

    readers =
      for _ <- 1..4, do: Task.async(fn -> read_while(db, writer.pid, finish, []) end)

    :ok = Task.await(writer, :infinity)
    times = readers |> Task.await_many(:infinity) |> Enum.concat()

    if times != [] do
      {p50, p95, p99} = percentiles(times)

      IO.puts(
        "Four readers of the last hour, during #{number(count * hosts * 100)} new points with flushes: p50 #{p50}, p95 #{p95}, p99 #{p99} (#{length(times)} queries).\n"
      )
    end
  end

  defp read_while(db, writer, finish, times) do
    if Process.alive?(writer) do
      {us, {:ok, _}} =
        :timer.tc(fn -> TempoDB.query(db, "cpu", range: {finish - 3_600_000_000, finish}) end)

      read_while(db, writer, finish, [us | times])
    else
      times
    end
  end

  defp writes(dir) do
    {:ok, db} = TempoDB.open(dir)

    IO.puts("""
    ## Writes with sync

    | Request | p50 | p95 | p99 | Points/s | Runs |
    | --- | --- | --- | --- | --- | --- |\
    """)

    one = for tick <- 0..2_999, do: Samples.cpu(1, tick..tick, @seed)
    hundred = for tick <- 3_000..3_999, do: Samples.cpu(100, tick..tick, @seed)
    mixed = for tick <- 4_000..4_499, do: Samples.mixed(100, tick, @seed)
    write_latency(db, "one point", one)
    write_latency(db, "100 hosts, one batch", hundred)
    write_latency(db, "100 hosts, three measurements, one batch", mixed)

    # The aim: a burst of 100 single writes every five seconds.
    bursts =
      for tick <- 5_000..5_019 do
        entries = Samples.cpu(100, tick..tick, @seed)

        {us, _} =
          :timer.tc(fn ->
            entries
            |> Enum.map(&Task.async(fn -> :ok = TempoDB.write_batch(db, [&1]) end))
            |> Task.await_many()
          end)

        us
      end

    {p50, p95, p99} = percentiles(bursts)
    rate = number(100 / (Enum.sum(bursts) / length(bursts) / 1.0e6))

    IO.puts(
      "| 100 processes at once, one point each | #{p50} | #{p95} | #{p99} | #{rate} | 20 |\n"
    )

    :ok = TempoDB.close(db)
  end

  defp write_latency(db, name, batches) do
    times = for batch <- batches, do: elem(:timer.tc(fn -> 0 = write(db, batch, 0) end), 0)
    {p50, p95, p99} = percentiles(times)
    points = batches |> Enum.map(&length/1) |> Enum.sum()
    rate = number(points / (Enum.sum(times) / 1.0e6))
    IO.puts("| #{name} | #{p50} | #{p95} | #{p99} | #{rate} | #{length(times)} |")
  end

  defp late(dir) do
    # A day of ten hosts, where one point in twenty comes an hour late. Flushes every 20,000.
    {:ok, db} = TempoDB.open(dir, flush_rows: 20_000)

    for from <- 0..17_279//720 do
      0 = write(db, Samples.cpu(10, from..(from + 719), @seed, 0.05), 0)
      # Slower than flushes, as in real time.
      {:ok, _} = TempoDB.info(db)
    end

    :ok = TempoDB.flush(db)
    from = Samples.start() + 12 * 3_600_000_000

    IO.puts("""
    ## Late points

    One day of ten hosts, 5% of the points an hour late, flushes every 20,000 points.

    | Query | Points | Files opened | p50 | p95 | p99 | Runs |
    | --- | --- | --- | --- | --- | --- | --- |\
    """)

    latency("one hour", 100, fn ->
      TempoDB.Reader.all(db, "cpu", range: {from, from + 3_600_000_000})
    end)

    # Long enough to cross flushes, whose files overlap because of the late points.
    latency("eight hours", 30, fn ->
      TempoDB.Reader.all(db, "cpu", range: {from, from + 8 * 3_600_000_000})
    end)

    IO.puts("")
    :ok = TempoDB.close(db)
  end

  defp restart(dir) do
    # Just below the point where a flush would start.
    {:ok, db} = TempoDB.open(dir, flush_rows: 200_000)

    for n <- 0..18,
        do: :ok = TempoDB.write_batch(db, Samples.cpu(100, (n * 100)..(n * 100 + 99), @seed))

    log = du(Path.join(dir, "wal"))
    monitor = Process.monitor(db)
    Process.exit(db, :kill)
    receive do: ({:DOWN, ^monitor, _, _, _} -> :ok)
    # The report of the kill, and the lock, are not part of the measurement.
    Process.sleep(200)
    {us, {:ok, db}} = :timer.tc(fn -> TempoDB.open(dir, flush_rows: 200_000) end)
    {:ok, info} = TempoDB.info(db)

    IO.puts("""
    ## Restart with a nearly full log

    Recovery of #{number(info.recovery.replayed_points)} points from a log of #{mib(log)}: #{ms(us)}. \
    They then take #{mib(info.buffered_bytes)} by the estimate that limits memory.
    """)

    :ok = TempoDB.close(db)
  end

  ## Measuring

  defp sampler, do: spawn(fn -> sample(%{rss: 0, beam: 0}) end)

  defp sample(peak) do
    [_, kb] = Regex.run(~r/VmRSS:\s+(\d+)/, File.read!("/proc/self/status"))

    peak = %{
      rss: max(peak.rss, String.to_integer(kb) * 1024),
      beam: max(peak.beam, :erlang.memory(:total))
    }

    receive do
      {:stop, from} -> send(from, {:peak, peak})
    after
      50 -> sample(peak)
    end
  end

  defp stop_sampler(pid) do
    send(pid, {:stop, self()})
    receive do: ({:peak, peak} -> peak)
  end

  defp percentiles(times) do
    sorted = times |> Enum.sort() |> List.to_tuple()
    at = &ms(elem(sorted, min(trunc(tuple_size(sorted) * &1), tuple_size(sorted) - 1)))
    {at.(0.5), at.(0.95), at.(0.99)}
  end

  defp du(dir) do
    for path <- Path.wildcard(Path.join(dir, "**"), match_dot: true),
        File.regular?(path),
        reduce: 0,
        do: (sum -> sum + File.stat!(path).size)
  end

  defp ms(us) when us >= 10_000, do: "#{round(us / 1000)} ms"
  defp ms(us), do: "#{Float.round(us / 1000, 2)} ms"
  # Tables of both kinds can be in packs, so the size of directories does not tell.
  defp table_bytes(dir, wanted?) do
    {:ok, manifest} = TempoDB.Storage.Manifest.load(dir)
    manifest.segments |> Enum.filter(wanted?) |> Enum.map(& &1.bytes) |> Enum.sum()
  end

  defp mib(bytes), do: "#{Float.round(bytes / 1_048_576, 1)} MiB"

  defp number(n) do
    n
    |> round()
    |> Integer.to_string()
    |> String.reverse()
    |> String.replace(~r/(\d{3})(?=\d)/, "\\1,")
    |> String.reverse()
  end
end

TempoDB.Bench.main(System.argv())

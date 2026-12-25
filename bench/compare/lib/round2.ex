defmodule Compare.Round2 do
  @moduledoc """
  The second round: reads during writes, deleting old points, recovery and memory. Each database
  runs in an operating system process of its own, so that memory can be told apart.
  """
  alias Compare.Postgres
  alias TempoDB.Bench.Samples

  @hour 3_600_000_000
  @day 24 * @hour
  @tick 5_000_000
  @hosts 10
  # The writer: 100 points, a hundred times a second.
  @period_us 10_000
  @readers 4

  def engines,
    do: Map.put(Compare.engines(), "postgres-partitions", Compare.Postgres.Partitioned)

  ## One database

  def run(engine, dir, opts) do
    # What is not loaded yet exports nothing.
    Code.ensure_loaded!(engine)
    start = Samples.start()
    finish = start + opts.days * @day
    before = memory()

    db =
      if function_exported?(engine, :open_expiring, 3),
        do: engine.open_expiring(dir, start, opts.days),
        else: engine.open(dir)

    Compare.log("#{engine.name()}: load")
    server? = function_exported?(engine, :server_memory, 1)
    server = fn -> if server?, do: engine.server_memory(db) end

    {_, load_peak} =
      watched(fn ->
        for rows <- Compare.batches(:regular, @hosts, opts.days),
            do: engine.insert(db, engine.encode(db, rows))

        nil
      end)

    db = engine.settle(db)
    load_server = server.()

    Compare.log("#{engine.name()}: reads and writes")
    {mixed, mixed_peak} = watched(fn -> mixed(engine, db, finish, opts) end)
    mixed_server = server.()

    Compare.log("#{engine.name()}: delete a day")
    deleted = delete(engine, db, start, finish, opts)
    left = {{:chart, @hour}, nil, start, finish + 4 * @day}
    digest = Compare.digest(engine.rows(engine.query(db, left)))

    reopened =
      if server? do
        engine.close(db)
        nil
      else
        engine.close(db)

        again =
          if function_exported?(engine, :open_again, 1),
            do: &engine.open_again/1,
            else: &engine.open/1

        for(_ <- 1..5, do: open_and_ask(engine, again, dir)) |> Enum.sort() |> Enum.at(2)
      end

    %{
      name: engine.name(),
      mixed: mixed,
      deleted: deleted,
      digest: digest,
      reopened: reopened,
      memory: %{
        before: before,
        load: load_peak,
        mixed: mixed_peak,
        load_server: load_server,
        mixed_server: mixed_server
      }
    }
  end

  @doc "Makes the points of a load and throws them away, to see what that takes itself."
  def nothing(opts) do
    before = memory()

    {_, peak} =
      watched(fn -> Stream.run(Compare.batches(:regular, @hosts, opts.days)) end)

    %{before: before, load: peak}
  end

  defp open_and_ask(engine, open, dir) do
    {us, db} =
      :timer.tc(fn ->
        db = open.(dir)
        [_] = engine.query(db, {:latest, Samples.name(1), 0, 0})
        db
      end)

    engine.close(db)
    us
  end

  ## Reads during writes

  defp mixed(engine, db, finish, opts) do
    batches = trunc(opts.seconds * 1_000_000 / @period_us)
    confirmed = :atomics.new(1, signed: true)
    :atomics.put(confirmed, 1, finish - @tick)

    alone = reading(engine, db, confirmed, fn -> Process.sleep(opts.seconds * 1000) end)
    writes_alone = writing(engine, db, finish, 0, batches, confirmed)

    me = make_ref()

    both =
      reading(engine, db, confirmed, fn ->
        Process.put(me, writing(engine, db, finish, batches, batches, confirmed))
      end)

    # Every point is there, once.
    to = finish + 2 * batches * 10 * @tick
    found = engine.rows(engine.query(db, {{:chart, 300_000_000}, nil, finish, to}))

    %{
      reads_alone: summary(alone),
      reads: summary(both),
      writes_alone: writes_alone,
      writes: Process.get(me),
      digest: Compare.digest(found)
    }
  end

  # Writes at a fixed pace. The time of a batch that had to wait for the one before counts from when
  # it was due, so that a pause also shows in those behind it.
  defp writing(engine, db, finish, offset, count, confirmed) do
    db = engine.another(db)

    work =
      for n <- offset..(offset + count - 1) do
        rows =
          for k <- 0..9, host <- 1..@hosts do
            tick = n * 10 + k
            {finish + tick * @tick, Samples.name(host), rem(tick * 7 + host, 1000) / 8}
          end

        {finish + (n * 10 + 9) * @tick, engine.encode(db, rows)}
      end

    begin = System.monotonic_time(:microsecond)

    times =
      for {{last, encoded}, n} <- Enum.with_index(work) do
        due = begin + n * @period_us
        from = wait_until(due)
        engine.insert(db, encoded)
        :atomics.put(confirmed, 1, last)
        System.monotonic_time(:microsecond) - from
      end

    seconds = (System.monotonic_time(:microsecond) - begin) / 1.0e6
    engine.close_other(db)
    Map.put(stats(times), :rate, count * 100 / seconds)
  end

  defp wait_until(due) do
    left = due - System.monotonic_time(:microsecond)

    if left > 0 do
      # Sleeping takes a little too long, which is not the fault of the database.
      Process.sleep(div(left + 999, 1000))
      System.monotonic_time(:microsecond)
    else
      due
    end
  end

  # Several readers go on while a function runs. Returns `{kind, microseconds}` for each query.
  defp reading(engine, db, confirmed, fun) do
    stop = :atomics.new(1, [])

    readers =
      for n <- 1..@readers do
        ready = self()

        task =
          Task.async(fn ->
            db = engine.another(db)
            # Prepared and warm.
            for kind <- [:latest, :hour, :chart], do: read(engine, db, kind, n, confirmed)
            send(ready, :ready)
            times = read_on(engine, db, stop, confirmed, n, [])
            engine.close_other(db)
            times
          end)

        receive do: (:ready -> task)
      end

    # What was before the start does not count.
    fun.()
    :atomics.put(stop, 1, 1)
    readers |> Task.await_many(:infinity) |> Enum.concat()
  end

  defp read_on(engine, db, stop, confirmed, n, times) do
    if :atomics.get(stop, 1) == 1 do
      times
    else
      kind = Enum.at([:latest, :hour, :chart], rem(n, 3))
      us = read(engine, db, kind, n, confirmed)
      read_on(engine, db, stop, confirmed, n + 1, [{kind, us} | times])
    end
  end

  defp read(engine, db, kind, n, confirmed) do
    known = :atomics.get(confirmed, 1)
    host = Samples.name(rem(n, @hosts) + 1)
    to = known + @tick

    query =
      case kind do
        :latest -> {:latest, host, 0, 0}
        :hour -> {:points, host, to - @hour, to}
        :chart -> {{:chart, 300_000_000}, nil, to - @day, to}
      end

    {us, result} = :timer.tc(fn -> engine.query(db, query) end)

    # What was confirmed before the question must be in the answer.
    case {kind, engine.rows(result)} do
      {:latest, [{time, _, _}]} when time >= known -> :ok
      {:hour, rows} when length(rows) == 720 -> :ok
      {:chart, rows} when length(rows) in 2880..2890 -> :ok
      {_, rows} -> raise "#{engine.name()}: a #{kind} read missed points, #{length(rows)} rows"
    end

    us
  end

  defp summary(times) do
    times
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Map.new(fn {kind, t} -> {kind, stats(t)} end)
  end

  defp stats(times) do
    sorted = times |> Enum.sort() |> List.to_tuple()
    count = tuple_size(sorted)
    at = &elem(sorted, min(trunc(count * &1), count - 1))
    %{p50: at.(0.5), p99: at.(0.99), max: elem(sorted, count - 1), count: count}
  end

  ## Deleting

  defp delete(engine, db, start, finish, _opts) do
    # Statistics and checkpoints for what the last part wrote.
    db = engine.settle(db)
    full = engine.bytes(db)
    stop = :atomics.new(1, [])
    me = self()

    # Somebody else writes meanwhile, ten points every 20 ms, four days later.
    writer =
      Task.async(fn ->
        other = engine.another(db)
        send(me, :ready)
        times = write_on(engine, other, stop, finish + 5 * @day, 0, [])
        engine.close_other(other)
        times
      end)

    receive do: (:ready -> :ok)
    Process.sleep(300)
    {us, _} = :timer.tc(fn -> engine.expire(db, start + @day) end)
    Process.sleep(300)
    :atomics.put(stop, 1, 1)
    times = Task.await(writer, :infinity)
    after_delete = engine.bytes(db)
    {shrink_us, shrunk} = :timer.tc(fn -> engine.shrink(db) end)

    [] = engine.rows(engine.query(db, {:points, Samples.name(1), start, start + @day}))

    %{
      us: us,
      longest_write: Enum.max(times),
      full: full,
      after_delete: after_delete,
      shrink_us: if(shrunk != nil, do: shrink_us),
      shrunk: engine.bytes(db)
    }
  end

  defp write_on(engine, db, stop, from, n, times) do
    if :atomics.get(stop, 1) == 1 do
      times
    else
      rows = for host <- 1..@hosts, do: {from + n * @tick, Samples.name(host), n / 8}
      encoded = engine.encode(db, rows)
      {us, _} = :timer.tc(fn -> engine.insert(db, encoded) end)
      Process.sleep(20)
      write_on(engine, db, stop, from, n + 1, [us | times])
    end
  end

  ## Recovery

  @doc "Writes batches of 1,000 points and says so, until it is killed."
  def victim(engine, dir, count) do
    db = engine.open(dir)
    for n <- 0..(count - 1), do: engine.insert(db, engine.encode(db, small(n)))
    IO.puts("READY")
    Process.sleep(:infinity)
  end

  defp small(n) do
    for k <- 0..99, host <- 1..@hosts do
      tick = n * 100 + k
      {Samples.start() + tick * @tick, Samples.name(host), tick / 8}
    end
  end

  @doc "Returns the microseconds of each recovery, up to the first answer."
  def recovery(engine, name, root, opts) do
    Code.ensure_loaded!(engine)
    counts = Enum.take([60, 130, 190, 240, 310, 370, 430], opts.crashes)

    if engine == Postgres do
      db = engine.open(root)

      {times, {db, _}} =
        Enum.map_reduce(counts, {db, 0}, fn count, {db, from} ->
          for n <- from..(from + count - 1), do: engine.insert(db, engine.encode(db, small(n)))
          {ms, db} = engine.crash(db)
          all_there(engine, db, from + count)
          {ms * 1000, {db, from + count}}
        end)

      engine.close(db)
      times
    else
      for count <- counts do
        dir = Path.join(root, "crash-#{count}")
        kill_one(name, dir, count)

        again =
          if function_exported?(engine, :open_again, 1),
            do: &engine.open_again/1,
            else: &engine.open/1

        {us, db} =
          :timer.tc(fn ->
            db = again.(dir)
            [_] = engine.query(db, {:latest, Samples.name(1), 0, 0})
            db
          end)

        all_there(engine, db, count)
        engine.close(db)
        us
      end
    end
  end

  defp all_there(engine, db, count) do
    to = Samples.start() + count * 100 * @tick
    rows = engine.rows(engine.query(db, {:points, Samples.name(1), Samples.start(), to}))
    if length(rows) != count * 100, do: raise("#{engine.name()} lost points: #{length(rows)}")
  end

  defp kill_one(name, dir, count) do
    port =
      Port.open({:spawn_executable, System.find_executable("mix")}, [
        :binary,
        {:line, 1000},
        args: ["run", "round2.exs", "--victim", name, "--dir", dir, "--count", "#{count}"]
      ])

    receive do
      {^port, {:data, {:eol, "PID " <> pid}}} ->
        receive do: ({^port, {:data, {:eol, "READY"}}} -> :ok)
        {_, 0} = System.cmd("kill", ["-KILL", pid])
        # Until the kernel has let go of its files and locks.
        Process.sleep(300)
    after
      60_000 -> raise "#{name} did not start"
    end
  end

  ## Memory

  # Memory of this process that is not a mapped file, and the most of it while a function runs.
  defp memory do
    [_, kb] = Regex.run(~r/RssAnon:\s+(\d+) kB/, File.read!("/proc/self/status"))
    String.to_integer(kb) * 1024
  end

  defp watched(fun) do
    watcher = spawn_link(fn -> watch(0) end)
    result = fun.()
    send(watcher, {:peak, self()})
    receive do: ({:peak, bytes} -> {result, bytes})
  end

  defp watch(peak) do
    receive do
      {:peak, from} -> send(from, {:peak, max(peak, memory())})
    after
      10 -> watch(max(peak, memory()))
    end
  end

  ## Report

  def same!([first | rest]) do
    for r <- rest, r.digest != first.digest or r.mixed.digest != first.mixed.digest do
      raise "#{first.name} and #{r.name} differ: #{inspect({first.digest, first.mixed.digest, r.digest, r.mixed.digest})}"
    end

    :ok
  end

  def report(results, nothing) do
    ms = fn
      nil -> "–"
      us when us >= 100_000 -> "#{round(us / 1000)} ms"
      us when us >= 10_000 -> "#{Float.round(us / 1000, 1)} ms"
      us -> "#{:erlang.float_to_binary(us / 1000, decimals: 2)} ms"
    end

    mib = fn
      nil -> "–"
      bytes when bytes < 100 * 1_048_576 -> "#{Float.round(bytes / 1_048_576, 1)}"
      bytes -> "#{round(bytes / 1_048_576)}"
    end

    pair = fn s -> "#{ms.(s.p50)} / #{ms.(s.p99)}" end

    row = fn cells -> IO.puts("| " <> Enum.join(cells, " | ") <> " |") end

    table = fn title, head ->
      IO.puts("\n## #{title}\n")
      row.(head)
      row.(Enum.map(head, fn _ -> "---" end))
    end

    table.("Reads, alone and during writes (p50 / p99)", [
      "Database",
      "Latest, alone",
      "during writes",
      "One hour, alone",
      "during writes",
      "24 h chart, alone",
      "during writes"
    ])

    for r <- results do
      row.([
        r.name
        | for(
            kind <- [:latest, :hour, :chart],
            part <- [:reads_alone, :reads],
            do: pair.(r.mixed[part][kind])
          )
      ])
    end

    table.("Writes of 100 points, alone and during reads", [
      "Database",
      "p50 / p99, alone",
      "longest",
      "p50 / p99, during reads",
      "longest",
      "Points/s, wanted 10,000"
    ])

    for %{mixed: m} = r <- results do
      row.([
        r.name,
        pair.(m.writes_alone),
        ms.(m.writes_alone.max),
        pair.(m.writes),
        ms.(m.writes.max),
        round(m.writes.rate)
      ])
    end

    table.("Deleting the oldest day", [
      "Database",
      "Time",
      "Longest write meanwhile",
      "MiB before",
      "after",
      "Giving space back",
      "MiB after that"
    ])

    for %{deleted: d} = r <- results do
      row.([
        r.name,
        ms.(d.us),
        ms.(d.longest_write),
        mib.(d.full),
        mib.(d.after_delete),
        ms.(d.shrink_us),
        mib.(d.shrunk)
      ])
    end

    table.("Opening", [
      "Database",
      "After SIGKILL, median",
      "longest",
      "After a clean close, all days"
    ])

    for r <- results, r.recovery != nil do
      sorted = Enum.sort(r.recovery)

      row.([
        r.name,
        ms.(Enum.at(sorted, div(length(sorted), 2))),
        ms.(List.last(sorted)),
        ms.(r.reopened)
      ])
    end

    table.("Memory in MiB, without the page cache", [
      "Database",
      "Most while loading",
      "Most during reads and writes",
      "Server after loading",
      "Server after reads and writes"
    ])

    row.(["None, only making the points", mib.(nothing.load), "–", "–", "–"])

    for %{memory: m} = r <- results do
      row.([r.name, mib.(m.load), mib.(m.mixed), mib.(m.load_server), mib.(m.mixed_server)])
    end
  end
end

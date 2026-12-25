# Shared with bench/baseline.exs, which is a script and not part of any project.
Code.ensure_loaded?(TempoDB.Bench.Samples) || Code.require_file("../../samples.exs", __DIR__)

defmodule Compare do
  @moduledoc """
  Runs the same work on each database, one after the other, and compares time, space and answers.
  """
  alias TempoDB.Bench.Samples

  @type query ::
          {:latest | :points | :chart_rollup | {:chart | :chart_host, pos_integer()},
           String.t() | nil, integer(), integer()}

  @seed 20_261_224
  @hour 3_600_000_000
  @tick 5_000_000
  @batch 10_000

  def engines,
    do: %{
      "tempodb" => Compare.Tempo,
      "sqlite" => Compare.SQLite.Plain,
      "sqlite-clustered" => Compare.SQLite.Clustered,
      "duckdb" => Compare.Duck,
      "postgres" => Compare.Postgres
    }

  @doc "Runs a function in many processes that start together, and returns the microseconds."
  def at_once(count, fun) do
    tasks =
      for n <- 1..count do
        Task.async(fn ->
          receive do: (:go -> fun.(n))
        end)
      end

    {us, _} =
      :timer.tc(fn ->
        Enum.each(tasks, &send(&1.pid, :go))
        Task.await_many(tasks, :infinity)
      end)

    Process.put(:at_once, us)
    us
  end

  ## Data

  @doc "Batches of rows in order of time. `:noisy` has random digits, and times that are not even."
  def batches(kind, hosts, days) do
    per_batch = div(@batch, hosts)

    0..(days * 17_280 - 1)
    |> Stream.chunk_every(per_batch)
    |> Task.async_stream(&rows(kind, hosts, List.first(&1)..List.last(&1)),
      max_concurrency: 6,
      timeout: :infinity
    )
    |> Stream.map(&elem(&1, 1))
  end

  defp rows(:regular, hosts, ticks) do
    for {_, %{"usage" => x}, opts} <- Samples.cpu(hosts, ticks, @seed),
        do: {opts[:timestamp], opts[:tags]["host"], x}
  end

  defp rows(:noisy, hosts, ticks) do
    :rand.seed(:exsss, {@seed, ticks.first, 7})

    for {t, host, _} <- rows(:regular, hosts, ticks),
        do: {t + :rand.uniform(1_000_000), host, 100 * :rand.uniform()}
  end

  ## Work

  def run(engine, root, opts) do
    log("#{engine.name()}: load")
    dir = Path.join(root, "main")
    db = engine.open(dir)
    count = opts.hosts * opts.days * 17_280
    load_us = load(engine, db, batches(:regular, opts.hosts, opts.days))
    {settle_us, db} = :timer.tc(fn -> engine.settle(db) end)
    bytes = engine.bytes(db)

    log("#{engine.name()}: queries")
    {reads, answers} = reads(engine, db, queries(opts), opts)
    {rollup_us, db} = :timer.tc(fn -> engine.rollup(db) end)
    finish = Samples.start() + opts.days * 24 * @hour
    whole = for _ <- 1..20, do: {:chart_rollup, nil, Samples.start(), finish}
    {more, more_answers} = reads(engine, db, [{:rollup, whole}], opts)

    trip =
      if function_exported?(engine, :round_trip, 1), do: median(fn -> engine.round_trip(db) end)

    engine.close(db)

    log("#{engine.name()}: small writes")
    writes = writes(engine, Path.join(root, "writes"), opts)

    log("#{engine.name()}: noisy data")
    noisy_days = max(div(opts.days, 6), 1)
    db = engine.open(Path.join(root, "noisy"))
    load(engine, db, batches(:noisy, opts.hosts, noisy_days))
    db = engine.settle(db)
    noisy = engine.bytes(db) / (opts.hosts * noisy_days * 17_280)
    engine.close(db)

    %{
      name: engine.name(),
      rate: count / load_us * 1.0e6,
      settle_us: settle_us,
      bytes: bytes / count,
      noisy: noisy,
      rollup_us: rollup_us,
      reads: Map.merge(reads, more),
      writes: writes,
      round_trip: trip,
      answers: Map.merge(answers, more_answers)
    }
  end

  defp load(engine, db, batches) do
    Enum.reduce(batches, 0, fn rows, spent ->
      encoded = engine.encode(db, rows)
      {us, _} = :timer.tc(fn -> engine.insert(db, encoded) end)
      spent + us
    end)
  end

  defp writes(engine, dir, opts) do
    db = engine.open(dir)
    row = fn n, i -> {Samples.start() + n * @tick, Samples.name(i), n / 7} end

    timed = fn runs, size, offset ->
      batches =
        for n <- 1..runs, do: engine.encode(db, for(i <- 1..size, do: row.(offset + n, i)))

      for batch <- batches, do: elem(:timer.tc(fn -> engine.insert(db, batch) end), 0)
    end

    # The first statements prepare themselves.
    timed.(20, 1, 0)
    timed.(20, 100, 100)
    one = timed.(opts.writes, 1, 1_000)
    hundred = timed.(div(opts.writes, 2), 100, 100_000)
    each = 20

    engine.writers(db, 100, fn db, writer ->
      for n <- 1..each, do: engine.insert(db, engine.encode(db, [row.(200_000 + n, writer)]))
    end)

    many = 100 * each / Process.get(:at_once) * 1.0e6
    engine.close(db)
    %{one: percentiles(one), hundred: percentiles(hundred), many: many}
  end

  ## Reads

  # The same for all, chosen by the seed.
  defp queries(opts) do
    :rand.seed(:exsss, {@seed, 1, 1})
    start = Samples.start()
    hours = opts.days * 24

    pick = fn kind, length ->
      from = start + (:rand.uniform(hours - length + 1) - 1) * @hour
      {kind, Samples.name(:rand.uniform(opts.hosts)), from, from + length * @hour}
    end

    many = opts.reads

    [
      latest: for(_ <- 1..many, do: pick.(:latest, 1)),
      hour: for(_ <- 1..many, do: pick.(:points, 1)),
      day_host: for(_ <- 1..many, do: pick.({:chart_host, 300_000_000}, 24)),
      day_all: for(_ <- 1..div(many, 2), do: pick.({:chart, 300_000_000}, 24)),
      month: for(_ <- 1..10, do: {{:chart, @hour}, nil, start, start + hours * @hour})
    ]
  end

  defp reads(engine, db, queries, _opts) do
    results =
      for {name, list} <- queries do
        # Warm, and with everything prepared.
        for query <- Enum.take(list, 5), do: engine.query(db, query)

        {times, digests} =
          list
          |> Enum.map(fn query ->
            {us, result} = :timer.tc(fn -> engine.query(db, query) end)
            {us, digest(engine.rows(result))}
          end)
          |> Enum.unzip()

        {name, percentiles(times), digests}
      end

    {Map.new(results, fn {name, times, _} -> {name, times} end),
     Map.new(results, fn {name, _, digests} -> {name, digests} end)}
  end

  # Means differ in their last digits by the order of adding.
  @doc false
  def digest(rows) do
    rows =
      rows |> Enum.map(fn {t, host, x} -> {t, host, Float.round(x / 1, 6)} end) |> Enum.sort()

    {length(rows), :erlang.phash2(rows, 4_294_967_296)}
  end

  defp median(fun) do
    for(_ <- 1..220, do: elem(:timer.tc(fun), 0)) |> Enum.drop(20) |> percentiles() |> elem(0)
  end

  defp percentiles(times) do
    sorted = times |> Enum.sort() |> List.to_tuple()
    at = &elem(sorted, min(trunc(tuple_size(sorted) * &1), tuple_size(sorted) - 1))
    {at.(0.5), at.(0.95)}
  end

  @doc "Raises unless all databases gave the same answers."
  def same!([first | rest]) do
    for other <- rest, {name, digests} <- first.answers, other.answers[name] != digests do
      at = Enum.find_index(Enum.zip(digests, other.answers[name]), fn {a, b} -> a != b end)

      raise "#{first.name} and #{other.name} differ in #{name}, query #{at}: " <>
              inspect({Enum.at(digests, at), Enum.at(other.answers[name], at)})
    end

    first.answers |> Map.values() |> Enum.map(&length/1) |> Enum.sum()
  end

  def log(text), do: IO.puts(:stderr, "#{Time.utc_now() |> Time.truncate(:second)} #{text}")

  ## Report

  def report(results) do
    ms = fn us ->
      if us >= 100_000,
        do: "#{round(us / 1000)} ms",
        else: "#{:erlang.float_to_binary(us / 1000, decimals: 2)} ms"
    end

    pair = fn {p50, p95} -> "#{ms.(p50)} / #{ms.(p95)}" end

    number = fn n ->
      n |> round() |> Integer.to_string() |> String.replace(~r/(?<=\d)(?=(\d{3})+$)/, ",")
    end

    IO.puts("""

    ## Writing and space

    | Database | One point | 100 in a batch | 100 writers, one point each | Load, batches of 10,000 | Bytes per point | Noisy data |
    | --- | --- | --- | --- | --- | --- | --- |\
    """)

    for r <- results do
      IO.puts(
        "| #{r.name} | #{pair.(r.writes.one)} | #{pair.(r.writes.hundred)} | #{number.(r.writes.many)}/s | " <>
          "#{number.(r.rate)}/s | #{Float.round(r.bytes, 1)} | #{Float.round(r.noisy, 1)} |"
      )
    end

    IO.puts("""

    ## Reading

    | Database | Latest of one host | One hour of one host | 24 h of one host, by 5 min | 24 h of all hosts, by 5 min | Everything, by hour | The same from summaries |
    | --- | --- | --- | --- | --- | --- | --- |\
    """)

    for r <- results do
      cells =
        for name <- [:latest, :hour, :day_host, :day_all, :month, :rollup],
            do: pair.(r.reads[name])

      IO.puts("| #{r.name} | #{Enum.join(cells, " | ")} |")
    end

    IO.puts("""

    ## Work after loading

    | Database | Merging, statistics, checkpoint | Making hourly summaries |
    | --- | --- | --- |\
    """)

    for r <- results, do: IO.puts("| #{r.name} | #{ms.(r.settle_us)} | #{ms.(r.rollup_us)} |")

    for %{round_trip: trip} = r when trip != nil <- results,
        do:
          IO.puts("\nEach call to #{r.name} includes a round trip, #{ms.(trip)} for `SELECT 1`.")
  end
end

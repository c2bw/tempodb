defmodule Compare.Docker do
  @moduledoc """
  Loads the dataset of `bench/docker` into each database, asks what graphs of containers need, and then does so while
  samples are written.
  """
  alias Compare.Docker.Engine

  # TempoDB takes up to 10,000 points in one batch. DuckDB gives 2,048 rows at a time.
  @chunks 4
  @minute 60_000_000
  @hour 60 * @minute
  @day 24 * @hour
  # One round of 200 containers each 100 ms, which is 100 times as fast as they come.
  @live_rows 200
  @live_us 100_000

  def engines do
    %{
      "tempodb" => Compare.Docker.Tempo,
      "duckdb" => Compare.Docker.Duck,
      "sqlite" => Compare.Docker.SQLite,
      "postgres" => Compare.Docker.Postgres
    }
  end

  ## The dataset

  @doc "All days but the last are loaded. The start of the last one is written live."
  def dataset(dir, days, live) do
    manifest = dir |> Path.join("manifest.json") |> File.read!() |> :json.decode()
    files = manifest["files"] |> Enum.take(days) |> Enum.map(&Path.join(dir, &1["name"]))

    if length(files) < max(days, 2),
      do: raise("#{dir} has only #{length(files)} days, and 2 are needed")

    {load, [last]} = Enum.split(files, -1)
    {:ok, db} = Duckdbex.open()
    {:ok, conn} = Duckdbex.connection(db)
    list = "[" <> Enum.map_join(load, ", ", &"'#{&1}'") <> "]"

    ask = fn sql ->
      {:ok, result} = Duckdbex.query(conn, sql)
      Duckdbex.fetch_all(result)
    end

    [[rows, first]] = ask.("SELECT count(*), epoch_us(min(time)) FROM read_parquet(#{list})")
    day = div(first, @day) * @day

    # Containers without network have no rates.
    names =
      ask.(
        "SELECT container FROM read_parquet(#{list}) GROUP BY 1 HAVING count(network_rx_bytes) = count(*) ORDER BY 1"
      )
      |> List.flatten()

    batches =
      ask.(
        "SELECT * REPLACE (epoch_us(time) AS time) FROM read_parquet('#{last}') LIMIT #{live * @live_rows}"
      )
      |> Enum.chunk_every(@live_rows)

    %{
      conn: conn,
      db: db,
      files: load,
      rows: rows,
      names: names,
      live: batches,
      from: day,
      to: day + length(load) * @day,
      variant: manifest["variant"],
      containers: manifest["containers"],
      sha256: manifest["sha256"]
    }
  end

  defp each_batch(data, fun) do
    for file <- data.files do
      {:ok, result} =
        Duckdbex.query(
          data.conn,
          "SELECT * REPLACE (epoch_us(time) AS time) FROM read_parquet('#{file}')"
        )

      batches(result, fun)
    end
  end

  defp batches(result, fun) do
    case Enum.flat_map(1..@chunks, fn _ -> Duckdbex.fetch_chunk(result) end) do
      [] ->
        :ok

      rows ->
        fun.(rows)
        batches(result, fun)
    end
  end

  @doc "The questions, the same for all, chosen by a seed. Each is `{kind, container or nil, from, to}`."
  def queries(data, quick) do
    :rand.seed(:exsss, {20_261_226, 1, 1})
    names = List.to_tuple(data.names)
    minutes = div(data.to - data.from, @minute)
    span = data.to - data.from

    # Ends at any minute, as `now` does.
    pick = fn kind, one?, length ->
      length = min(length, span)
      to = data.from + length + (:rand.uniform(minutes - div(length, @minute) + 1) - 1) * @minute
      name = elem(names, :rand.uniform(tuple_size(names)) - 1)
      {kind, if(one?, do: name), to - length, to}
    end

    many = if quick, do: 10, else: 100
    some = &for(_ <- 1..&1, do: pick.(&2, &3, &4))

    [
      hour: some.(many, :points, true, @hour),
      day: some.(many, {:windows, @minute}, true, @day),
      all: some.(div(many, 5), {:windows, 15 * @minute}, true, span),
      rates: some.(many, {:rates, 5 * @minute}, true, @day),
      now: some.(many, :now, false, @minute),
      top: some.(many, :top, false, @hour),
      nodes: some.(div(many, 5), {:nodes, 5 * @minute}, false, @day)
    ]
  end

  ## One database

  def run(engine, dir, data, quick) do
    Compare.log("#{engine.name()}: load")
    db = engine.open(dir)
    spent = :counters.new(1, [])

    each_batch(data, fn rows ->
      encoded = engine.encode(db, rows)
      {us, _} = :timer.tc(fn -> engine.insert(db, encoded) end)
      :counters.add(spent, 1, us)
    end)

    {settle_us, _} = :timer.tc(fn -> engine.settle(db) end)
    bytes = engine.bytes(db)
    [[found]] = engine.query(db, {:count, nil, 0, data.to + @day})
    if found != data.rows, do: raise("#{engine.name()} has #{found} rows and not #{data.rows}")

    Compare.log("#{engine.name()}: queries")

    reads =
      for {name, list} <- queries(data, quick) do
        # Warm, and with everything prepared.
        for query <- Enum.take(list, 3), do: engine.query(db, query)

        {times, answers} =
          list |> Enum.map(&:timer.tc(fn -> engine.query(db, &1) end)) |> Enum.unzip()

        {name, times, answers}
      end

    Compare.log("#{engine.name()}: live")
    live = live(engine, db, data)
    engine.close(db)

    %{
      name: engine.name(),
      rate: data.rows / :counters.get(spent, 1) * 1.0e6,
      settle_us: settle_us,
      bytes: bytes / data.rows,
      reads: Map.new(reads, fn {name, times, _} -> {name, times} end),
      answers:
        Enum.map(reads, fn {name, _, answers} -> {name, answers} end) ++ [live: [live.answer]],
      live: live
    }
  end

  # A dashboard asks again and again, while another process writes.
  defp live(engine, db, data) do
    newest = :atomics.new(1, signed: true)
    :atomics.put(newest, 1, data.to)
    stop = :atomics.new(1, [])
    me = self()

    dashboard =
      Task.async(fn ->
        db = engine.another(db)
        ask(engine, db, data, 0, data.to)
        send(me, :ready)
        times = look(engine, db, data, newest, stop, [])
        engine.close_other(db)
        times
      end)

    receive do: (:ready -> :ok)
    begin = System.monotonic_time(:microsecond)

    writes =
      for {rows, n} <- Enum.with_index(data.live) do
        encoded = engine.encode(db, rows)
        due = begin + n * @live_us
        left = due - System.monotonic_time(:microsecond)
        if left > 0, do: Process.sleep(div(left + 999, 1000))
        from = max(due, if(left > 0, do: System.monotonic_time(:microsecond), else: due))
        engine.insert(db, encoded)
        :atomics.put(newest, 1, rows |> Enum.map(&hd/1) |> Enum.max())
        # A batch that had to wait for the one before counts from when it was due.
        System.monotonic_time(:microsecond) - from
      end

    :atomics.put(stop, 1, 1)
    dashboards = Task.await(dashboard, :infinity)
    # Every sample is there, once.
    answer = engine.query(db, {{:nodes, 5 * @minute}, nil, data.to - @hour, data.to + @day})
    %{writes: writes, dashboards: dashboards, answer: answer}
  end

  defp look(engine, db, data, newest, stop, times) do
    if :atomics.get(stop, 1) == 1 do
      times
    else
      {us, _} =
        :timer.tc(fn -> ask(engine, db, data, length(times), :atomics.get(newest, 1) + 1) end)

      look(engine, db, data, newest, stop, [us | times])
    end
  end

  # All containers now, the busiest of the last hour, and a day of one of them.
  defp ask(engine, db, data, n, to) do
    name = Enum.at(data.names, rem(n, length(data.names)))
    [_ | _] = engine.query(db, {:now, nil, to - @minute, to})
    [_ | _] = engine.query(db, {:top, nil, to - @hour, to})
    [_ | _] = engine.query(db, {{:windows, @minute}, name, to - @day, to})
  end

  ## Answers

  @doc "Raises unless all gave the same answers. Means may differ in their last digits by the order of adding."
  def same!([first | rest]) do
    for other <- rest, {name, answers} <- first.answers do
      for {{a, b}, n} <- Enum.with_index(Enum.zip(answers, other.answers[name])),
          not same?(a, b) do
        at = Enum.find(Enum.zip(a, b), fn {x, y} -> not same?(x, y) end)

        raise "#{first.name} and #{other.name} differ in #{name}, query #{n}: " <>
                "#{length(a)} and #{length(b)} rows, first #{inspect(at)}"
      end
    end

    first.answers |> Enum.map(fn {_, answers} -> length(answers) end) |> Enum.sum()
  end

  defp same?([], []), do: true
  defp same?([a | as], [b | bs]), do: same?(a, b) and same?(as, bs)

  defp same?(a, b) when is_number(a) and is_number(b),
    do: abs(a - b) <= 1.0e-9 * max(abs(a), abs(b))

  defp same?(a, b), do: a == b

  ## Report

  def report(results) do
    ms = fn us ->
      cond do
        us >= 100_000 -> "#{round(us / 1000)} ms"
        us >= 10_000 -> "#{Float.round(us / 1000, 1)} ms"
        true -> "#{:erlang.float_to_binary(us / 1000, decimals: 2)} ms"
      end
    end

    pair = fn times ->
      sorted = times |> Enum.sort() |> List.to_tuple()
      at = &elem(sorted, min(trunc(tuple_size(sorted) * &1), tuple_size(sorted) - 1))
      "#{ms.(at.(0.5))} / #{ms.(at.(0.95))}"
    end

    number = fn n ->
      n |> round() |> Integer.to_string() |> String.replace(~r/(?<=\d)(?=(\d{3})+$)/, ",")
    end

    table = fn title, head, cells ->
      IO.puts(
        "\n## #{title}\n\n| Database | #{Enum.join(head, " | ")} |\n| --- #{String.duplicate("| --- ", length(head))}|"
      )

      for r <- results, do: IO.puts("| #{r.name} | #{Enum.join(cells.(r), " | ")} |")
    end

    table.(
      "Loading and space",
      ["Rows a second", "Merging, statistics, checkpoint", "Bytes a row"],
      fn r ->
        [number.(r.rate), ms.(r.settle_us), Float.round(r.bytes, 1)]
      end
    )

    table.(
      "One container",
      ["1 h, points", "24 h by minute", "All days by 15 min", "Rates, 24 h by 5 min"],
      fn r ->
        Enum.map([:hour, :day, :all, :rates], &pair.(r.reads[&1]))
      end
    )

    table.("All containers", ["Now", "Busiest 10 of 1 h", "Nodes, 24 h by 5 min"], fn r ->
      Enum.map([:now, :top, :nodes], &pair.(r.reads[&1]))
    end)

    table.(
      "A dashboard while samples are written",
      ["Dashboard", "Seen", "Write of #{@live_rows} samples", "Longest"],
      fn r ->
        [
          pair.(r.live.dashboards),
          length(r.live.dashboards),
          pair.(r.live.writes),
          ms.(Enum.max(r.live.writes))
        ]
      end
    )
  end

  def fields, do: length(Engine.fields())
end

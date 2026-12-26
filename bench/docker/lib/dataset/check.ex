defmodule Dataset.Check do
  @moduledoc """
  Compares a generated dataset with hours of the recording that it was not made from.

  How far real windows of the same length are from those hours says how far is far.
  """
  alias Dataset.{Duck, Fleet, Settings, Trace, Writer}

  # The generator sees the first 12 hours of the trace only.
  @seen 4_320
  @seeds [1, 2, 3]
  @counters ~w(cpu_time_ns network_rx_bytes network_tx_bytes disk_read_bytes disk_write_bytes)
  @gauges ~w(cpu_percent memory_used_bytes memory_cache_bytes pids)

  @doc "Returns rows of `{measure, held_out, generated, distance, distance_of_real_windows}`. Without `vary`, only blocks are mixed."
  def run(parquet, work, vary \\ true) do
    whole = Trace.load(parquet)
    seen = Trace.load(parquet, 0..(@seen - 1))
    count = tuple_size(whole.donors)
    rounds = whole.rounds - @seen
    base = %Settings{containers: count, rounds: rounds}
    window = fn name, from -> {name, whole, %{base | vary: false, replay: from}} end

    all =
      [
        window.("held-out", @seen),
        window.("early", 0),
        window.("late", @seen - rounds)
      ] ++ for seed <- @seeds, do: {"generated-#{seed}", seen, %{base | seed: seed, vary: vary}}

    # Writing has all cores already, and measuring does not.
    for {name, trace, settings} <- all, do: Writer.write(trace, settings, Path.join(work, name))

    results =
      all
      |> Task.async_stream(
        fn {name, trace, settings} ->
          {name, measure(Path.join(work, name), Fleet.new(trace, settings))}
        end,
        max_concurrency: 3,
        timeout: :infinity
      )
      |> Map.new(&elem(&1, 1))

    held = results["held-out"]

    for {name, kind, _} <- held do
      far = fn other -> distance(kind, value(held, name), value(results[other], name)) end
      made = for seed <- @seeds, do: "generated-#{seed}"
      middle = made |> Enum.sort_by(far) |> Enum.at(1)
      real = max(far.("early"), far.("late"))

      {name, kind, show(value(held, name)), show(value(results[middle], name)), far.(middle),
       real}
    end
  end

  defp value(measures, name), do: measures |> List.keyfind!(name, 0) |> elem(2)

  # Shares of each container are compared one by one, and their mean is shown.
  defp show(%{} = each), do: Enum.sum(Map.values(each)) / map_size(each)
  defp show(x), do: x

  defp distance(:each, a, b),
    do: Enum.sum(for {donor, x} <- a, do: abs(x - Map.fetch!(b, donor))) / map_size(a)

  defp distance(:share, a, b), do: abs(a - b)
  defp distance(:size, a, b) when a == 0 or b == 0, do: if(a == b, do: 0.0, else: 1.0)
  defp distance(:size, a, b), do: abs(a - b) / a

  ## Measures

  # `{name, kind, value}`. Sizes are compared by their ratio, shares by their difference.
  defp measure(dir, fleet) do
    file = Path.join(dir, "measure.duckdb")
    duck = Duck.open(file)
    Duck.query!(duck, "SET threads = 4")

    Duck.query!(
      duck,
      "CREATE TABLE samples AS SELECT * FROM read_parquet(#{Duck.text(Path.join(dir, "day-*.parquet"))})"
    )

    Duck.query!(duck, "CHECKPOINT")
    [[rows]] = Duck.query!(duck, "SELECT count(*) FROM samples")
    duck_bytes = File.stat!(file).size / rows

    parquet =
      Path.wildcard(Path.join(dir, "day-*.parquet"))
      |> Enum.map(&File.stat!(&1).size)
      |> Enum.sum()

    tempo = tempo(duck, Path.join(dir, "tempo")) / rows

    Duck.query!(duck, "CREATE TABLE donors (container VARCHAR, donor BIGINT)")
    Duck.append!(duck, "donors", for(c <- fleet, do: [c.name, c.donor]))
    steps = Enum.map_join(@counters ++ @gauges, ", ", &"#{&1} - lag(#{&1}) OVER w AS d_#{&1}")

    Duck.query!(duck, """
    CREATE TABLE steps AS SELECT donor, s.*, #{steps}, (epoch_us(time) - lag(epoch_us(time)) OVER w) / 1e6 AS seconds
    FROM samples s JOIN donors USING (container) WINDOW w AS (PARTITION BY donor ORDER BY time)
    """)

    sizes = [
      {"bytes a row, TempoDB", :size, tempo},
      {"bytes a row, DuckDB", :size, duck_bytes},
      {"bytes a row, Parquet", :size, parquet / rows}
    ]

    measures = sizes ++ shares(duck) ++ values(duck) ++ shape(duck)
    Duck.close(duck)
    measures
  end

  defp one(duck, sql), do: duck |> Duck.query!(sql) |> hd() |> hd()

  defp shares(duck) do
    each = fn name, condition, where ->
      rows =
        Duck.query!(
          duck,
          "SELECT donor, avg((#{condition})::INT) FROM steps WHERE #{where} GROUP BY 1"
        )

      {name, :each, Map.new(rows, &List.to_tuple/1)}
    end

    [each.("share of zeros, cpu_percent", "cpu_percent = 0", "true")] ++
      for(
        f <- @gauges ++ @counters,
        do: each.("share unchanged, #{f}", "d_#{f} = 0", "d_#{f} IS NOT NULL")
      )
  end

  defp values(duck) do
    for {f, column} <-
          Enum.map(@counters, &{"increase of #{&1}", "d_#{&1}"}) ++ Enum.map(@gauges, &{&1, &1}),
        q <- [0.5, 0.9, 0.99] do
      # Zeros are counted above.
      sql = "SELECT quantile_cont(#{column}, #{q})::DOUBLE FROM steps WHERE #{column} > 0"
      {"#{f}, #{round(q * 100)}% of those above 0", :size, one(duck, sql) || 0}
    end
  end

  defp shape(duck) do
    top = fn n ->
      one(duck, """
      SELECT sum(s) FILTER (r <= #{n}) / sum(s) FROM
        (SELECT sum(cpu_percent) s, row_number() OVER (ORDER BY sum(cpu_percent) DESC) r FROM steps GROUP BY donor)
      """)
    end

    [[bursts, length]] =
      Duck.query!(duck, """
      WITH b AS (SELECT donor, time, cpu_percent > 1 AND cpu_percent > 5 * median(cpu_percent) OVER (PARTITION BY donor) AS b
                 FROM steps),
           g AS (SELECT *, row_number() OVER (PARTITION BY donor ORDER BY time)
                         - row_number() OVER (PARTITION BY donor, b ORDER BY time) AS g FROM b)
      SELECT (SELECT avg(b::INT) FROM b), avg(n) FROM (SELECT count(*) n FROM g WHERE b GROUP BY donor, g)
      """)

    like = fn column, lag ->
      one(duck, """
      SELECT avg(c) FROM (SELECT corr(x, y) c FROM
        (SELECT donor, #{column} x, lag(#{column}, #{lag}) OVER (PARTITION BY donor ORDER BY time) y FROM steps)
        GROUP BY donor) WHERE c IS NOT NULL AND NOT isnan(c)
      """)
    end

    together = fn a, b ->
      one(
        duck,
        "SELECT avg(c) FROM (SELECT corr(#{a}, #{b}) c FROM steps GROUP BY donor) WHERE c IS NOT NULL AND NOT isnan(c)"
      )
    end

    pairs =
      one(duck, """
      WITH m AS (SELECT donor, node, time_bucket(INTERVAL 1 MINUTE, time) t, avg(cpu_percent) x FROM steps GROUP BY ALL),
           p AS (SELECT corr(a.x, b.x) c FROM m a JOIN m b ON a.t = b.t AND a.node = b.node AND a.donor < b.donor
                 GROUP BY a.donor, b.donor)
      SELECT avg(abs(c)) FROM p WHERE c IS NOT NULL AND NOT isnan(c)
      """)

    [[low, high]] =
      Duck.query!(
        duck,
        "SELECT quantile_cont(seconds, 0.01), quantile_cont(seconds, 0.99) FROM steps"
      )

    [
      {"share of CPU, first container", :share, top.(1)},
      {"share of CPU, first 20", :share, top.(20)},
      {"share of samples in bursts", :share, bursts},
      {"length of bursts, samples", :size, length},
      {"cpu_percent, like 1 sample before", :share, like.("cpu_percent", 1)},
      {"cpu_percent, like 6 samples before", :share, like.("cpu_percent", 6)},
      {"cpu_percent, like 30 samples before", :share, like.("cpu_percent", 30)},
      {"memory, like 30 samples before", :share, like.("memory_used_bytes", 30)},
      {"CPU time together with network", :share,
       together.("d_cpu_time_ns", "d_network_rx_bytes")},
      {"CPU time together with cpu_percent", :share, together.("d_cpu_time_ns", "cpu_percent")},
      {"CPU of two containers of a node together", :share, pairs},
      {"seconds between samples, 1%", :size, low},
      {"seconds between samples, 99%", :size, high}
    ]
  end

  # As a collector would write it, and merged.
  defp tempo(duck, dir) do
    {:ok, db} = TempoDB.open(dir)
    [_ | names] = Dataset.Generator.columns()
    {tags, fields} = Enum.split(names, 3)

    Duck.each_chunk(duck, "SELECT * REPLACE (epoch_us(time) AS time) FROM samples", fn rows ->
      [times | columns] = Enum.zip_with(rows, & &1)
      {tag_columns, field_columns} = Enum.split(columns, 3)

      write(db, %{
        timestamps: times,
        tags: Map.new(Enum.zip(tags, tag_columns)),
        fields: Map.new(Enum.zip(fields, field_columns))
      })
    end)

    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)
    {out, 0} = System.cmd("du", ["-sb", "--apparent-size", dir])
    out |> String.split("\t") |> hd() |> String.to_integer()
  end

  defp write(db, columns) do
    case TempoDB.write_columns(db, "container", columns) do
      :ok ->
        :ok

      {:error, :busy} ->
        Process.sleep(5)
        write(db, columns)
    end
  end
end

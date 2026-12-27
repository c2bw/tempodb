defmodule TempoDB.DownsampleTest do
  @moduledoc "Queries that return only the points that matter for a chart."
  use ExUnit.Case, async: true

  alias TempoDB.{Query, Reference}

  @moduletag :tmp_dir
  @second 1_000_000

  defp open(dir, options \\ []) do
    {:ok, db} = TempoDB.open(dir, [maintenance: :manual] ++ options)
    db
  end

  # A point every 5 s with an outage of 10 minutes. `disk` is an integer beyond the exact floats.
  defp points(host, count \\ 3_000) do
    :rand.seed(:exsss, {1, 2, :erlang.phash2(host)})

    for n <- 0..(count - 1), n not in 1_000..1_119 do
      fields = %{
        cpu: if(n == 777, do: 99.5, else: :rand.uniform(200) / 10),
        memory: 4.0e9 + n * 1000 + :rand.uniform(1_000_000),
        disk: 9_007_199_254_740_993 + div(n, 100) * 2
      }

      {"hardware", n * 5 * @second, %{host: host, rack: "r1"}, fields}
    end
  end

  # In files, some of which overlap, and in memory.
  defp fill(db, points) do
    {late, rest} = points |> Enum.with_index() |> Enum.split_with(fn {_, n} -> rem(n, 7) == 0 end)
    points = Enum.map(rest ++ late, &elem(&1, 0))
    {first, rest} = Enum.split(points, 1_500)
    {second, third} = Enum.split(rest, 1_000)
    :ok = TempoDB.write_batch(db, Reference.entries(first))
    :ok = TempoDB.flush(db)
    :ok = TempoDB.write_batch(db, Reference.entries(second))
    :ok = TempoDB.flush(db)
    :ok = TempoDB.write_batch(db, Reference.entries(third))
  end

  # The same with the other implementation, which is in Elixir, from all points.
  defp expected(all, fields, count, options) do
    times = Enum.map(all, &DateTime.to_unix(&1.timestamp, :microsecond))
    columns = for field <- fields, do: Enum.map(all, & &1.fields[field])
    # A field without any value has no say.
    columns = Enum.reject(columns, fn column -> Enum.all?(column, &is_nil/1) end)
    rows = List.to_tuple(all)
    options = [backend: :elixir] ++ options

    segments =
      if options[:algorithm] do
        [column] = columns
        times |> Enum.zip(column) |> Downsampler.segments(count, options)
      else
        Downsampler.multivariate_segments(times, columns, count, options)
      end

    for segment <- segments, do: Enum.map(segment, &elem(rows, &1))
  end

  test "several fields share the points of one selection", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, points("server-01"))
    fill(db, points("server-02"))
    base = [tags: [host: "server-01"], select: [:cpu, :memory, :disk]]
    {:ok, all} = TempoDB.query(db, "hardware", base)
    assert length(all) == 2_880

    chart = base ++ [downsample: :multivariate, resolution: {:points, 200}]
    assert {:ok, points} = TempoDB.query(db, "hardware", chart)
    names = ["cpu", "memory", "disk"]
    assert [^points] = expected(all, names, 200, [])
    assert length(points) == 200
    # Points of the database as they are, integers to the last digit, and the spike.
    assert MapSet.subset?(MapSet.new(points), MapSet.new(all))
    assert Enum.any?(points, &(&1.fields["cpu"] == 99.5))
    assert Enum.all?(points, &is_integer(&1.fields["disk"]))

    gaps = [max_gap: {:minutes, 1}, gap_policy: :strict]

    assert {:ok, [before, later] = segments} =
             TempoDB.query(db, "hardware", chart ++ gaps ++ [segments: true])

    assert segments == expected(all, names, 200, max_gap: 60 * @second, gap_policy: :strict)
    assert List.last(before) == Enum.at(all, 999)
    assert hd(later) == Enum.at(all, 1_000)
    assert {:ok, flat} = TempoDB.query(db, "hardware", chart ++ gaps)
    assert flat == before ++ later

    # Backwards is the same selection.
    {:ok, back} = TempoDB.query(db, "hardware", chart ++ [order: :desc])
    assert back == Enum.reverse(points)
    {:ok, back} = TempoDB.query(db, "hardware", chart ++ gaps ++ [segments: true, order: :desc])
    assert back == [Enum.reverse(later), Enum.reverse(before)]

    # The same as a pipeline, and as a stream.
    query =
      Query.new("hardware")
      |> Query.tags(host: "server-01")
      |> Query.select([:cpu, :memory, :disk])
      |> Query.downsample(:multivariate, 200, max_gap: {:minutes, 1}, gap_policy: :strict)

    assert TempoDB.all(query, db) == {:ok, flat}
    assert query |> TempoDB.stream(db) |> Enum.to_list() == flat
    :ok = TempoDB.close(db)
  end

  # Random points with equal times, missing values and columns that came later, in files that overlap
  # and in memory. The expectation is from `query/3`, whose order the model tests check.
  test "the order is that of a query, however the points are spread", %{tmp_dir: dir} do
    :rand.seed(:exsss, {4, 5, 6})
    # With one file open at a time, a merge of these would be refused.
    dbs = for n <- [1, 16], do: open(Path.join(dir, "#{n}"), max_open_segments: n)

    for part <- 1..6 do
      points =
        for n <- 1..300 do
          fields = %{a: :rand.uniform(1000) / 10}
          fields = if part > 2, do: Map.put(fields, :b, :rand.uniform(2 ** 62)), else: fields
          fields = if :rand.uniform(9) == 1, do: %{c: n}, else: fields
          host = if part in [1, 6], do: "x", else: Enum.random(["x", "y"])
          tags = if part > 3 and host == "y", do: %{host: host, zone: "z"}, else: %{host: host}
          {"m", fields, tags: tags, timestamp: div(:rand.uniform(2_000) + part * 200, 3) - 400}
        end

      for db <- dbs do
        :ok = TempoDB.write_batch(db, points)
        if part < 6, do: :ok = TempoDB.flush(db)
      end
    end

    [one, many] = dbs

    for host <- ["x", "y"],
        select <- [[:a], [:a, :b]],
        range <- [{-400, 900}, {-100, 151}, {0, 1}],
        count <- [2, 40, 5_000] do
      base = [tags: [host: host], select: select, range: range]
      base = if host == "y", do: Keyword.put(base, :tags, host: "y", zone: "z"), else: base
      {:ok, all} = TempoDB.query(many, "m", base)
      chart = base ++ [downsample: :multivariate, resolution: {:points, count}, segments: true]
      assert {:ok, segments} = TempoDB.query(many, "m", chart)
      assert segments == expected(all, Enum.map(select, &to_string/1), count, [])
      assert {:ok, ^segments} = TempoDB.query(one, "m", chart)
    end

    # The same host with and without a zone.
    assert {:error, {:several_series, %{tags: [_, _]}}} =
             TempoDB.query(many, "m",
               tags: [host: "y"],
               select: [:a],
               downsample: :lttb,
               resolution: {:points, 9}
             )

    for db <- dbs, do: :ok = TempoDB.close(db)
  end

  # In reductions, which hardly depend on the machine: below 4, and 45 when it went point by point.
  # With one file at a time, all is done here.
  test "points in files stay packed, so that long ranges are quick", %{tmp_dir: dir} do
    db = open(dir, max_open_segments: 1)

    points =
      for n <- 0..39_999,
          do: {"m", %{a: n / 7, b: n}, tags: %{host: "x"}, timestamp: n * 5_000_000}

    for part <- Enum.chunk_every(points, 10_000), do: :ok = TempoDB.write_batch(db, part)
    :ok = TempoDB.flush(db)
    ask = fn -> TempoDB.query(db, "m", downsample: :multivariate, resolution: {:points, 100}) end
    {:ok, _} = ask.()
    {:reductions, before} = Process.info(self(), :reductions)
    {:ok, points} = ask.()
    {:reductions, later} = Process.info(self(), :reductions)
    assert length(points) == 100
    assert (later - before) / 40_000 < 10
    :ok = TempoDB.close(db)
  end

  test "one field with each algorithm", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, points("a"))

    {:ok, all} =
      TempoDB.query(db, "hardware", select: [:cpu], range: {2_000 * @second, 9_000 * @second})

    for algorithm <- [:lttb, :minmax_lttb, :minmax, :m4, :every_nth, :multivariate],
        count <- [4, 101, 5_000] do
      options = [
        select: [:cpu],
        range: {2_000 * @second, 9_000 * @second},
        downsample: algorithm,
        resolution: {:points, count},
        segments: true
      ]

      algorithm = if algorithm != :multivariate, do: [algorithm: algorithm], else: []
      assert {:ok, segments} = TempoDB.query(db, "hardware", options)
      assert segments == expected(all, ["cpu"], count, algorithm)
    end

    :ok = TempoDB.close(db)
  end

  test "missing values are gaps for all fields", %{tmp_dir: dir} do
    db = open(dir)

    for n <- 0..99 do
      fields = if n in 40..49, do: %{a: n / 2}, else: %{a: n / 2, b: rem(n * 7, 13)}
      # `c` exists, but only for another host.
      :ok = TempoDB.write(db, "m", fields, tags: %{host: "x"}, timestamp: n)
    end

    :ok = TempoDB.write(db, "m", %{c: 1.0, text: "words"}, tags: %{host: "y"}, timestamp: 5)

    chart = [
      tags: [host: "x"],
      downsample: :multivariate,
      resolution: {:points, 20},
      gap_policy: :strict
    ]

    assert {:ok, [before, later]} = TempoDB.query(db, "m", chart ++ [segments: true])
    times = &for(point <- &1, do: DateTime.to_unix(point.timestamp, :microsecond))
    assert {0, 39} = {hd(times.(before)), List.last(times.(before))}
    assert {50, 99} = {hd(times.(later)), List.last(times.(later))}

    # All fields with numbers by default. One without any value has no say.
    assert Enum.all?(before ++ later, &(Map.keys(&1.fields) == ["a", "b", "c"]))
    assert Enum.all?(before ++ later, &(&1.fields["c"] == nil))
    assert Enum.all?(before ++ later, &(&1.tags == %{"host" => "x"}))

    assert {:ok, [_ | _]} = TempoDB.query(db, "m", [select: [:c, :a]] ++ chart)
    assert {:ok, []} = TempoDB.query(db, "m", [select: [:c]] ++ chart)
    assert {:ok, []} = TempoDB.query(db, "m", [range: {500, 600}, segments: true] ++ chart)
    :ok = TempoDB.close(db)
  end

  test "strict gaps say how many points they need", %{tmp_dir: dir} do
    db = open(dir)

    for part <- 0..9,
        n <- 0..9,
        do: :ok = TempoDB.write(db, "m", %{a: n / 3, b: n}, timestamp: part * 1_000_000 + n)

    for {downsample, select} <- [multivariate: [:a, :b], lttb: [:a], m4: [:a], minmax: [:b]] do
      chart = [
        select: select,
        downsample: downsample,
        max_gap: {:milliseconds, 1},
        gap_policy: :strict,
        segments: true
      ]

      ask = &TempoDB.query(db, "m", chart ++ [resolution: {:points, &1}])

      assert {:error, {:resolution_too_low, %{points: 5, minimum: minimum}}} = ask.(5)
      assert {:error, {:resolution_too_low, _}} = ask.(minimum - 1)
      assert {:ok, segments} = ask.(minimum)
      assert length(segments) == 10
      # Without `:strict`, some are bridged.
      assert {:ok, fewer} =
               TempoDB.query(
                 db,
                 "m",
                 Keyword.delete(chart, :gap_policy) ++ [resolution: {:points, 5}]
               )

      assert length(fewer) < 10
    end

    :ok = TempoDB.close(db)
  end

  test "points of several series are refused, as they make no line", %{tmp_dir: dir} do
    db = open(dir)

    for host <- ["a", "b"],
        n <- 0..9,
        do: :ok = TempoDB.write(db, "m", %{v: n}, tags: %{host: host}, timestamp: n)

    chart = [downsample: :lttb, resolution: {:points, 5}]
    assert {:error, {:several_series, %{tags: [_, _] = tags}}} = TempoDB.query(db, "m", chart)
    assert Enum.sort(tags) == [%{"host" => "a"}, %{"host" => "b"}]
    assert {:ok, [_, _, _, _, _]} = TempoDB.query(db, "m", [tags: [host: "b"]] ++ chart)
    :ok = TempoDB.close(db)
  end

  test "the limits of a result hold", %{tmp_dir: dir} do
    db = open(dir, max_result_points: 100, max_result_bytes: 20_000)
    :ok = TempoDB.write_batch(db, for(n <- 0..999, do: {"m", %{v: n, w: n / 2}, timestamp: n}))
    chart = [select: [:v], downsample: :lttb]
    # More points may be read than returned.
    assert {:ok, points} =
             TempoDB.query(db, "m", chart ++ [resolution: {:points, 100}, range: {0, 500}])

    assert length(points) == 100

    assert {:error, {:invalid_option, %{option: :resolution}}} =
             TempoDB.query(db, "m", chart ++ [resolution: {:points, 101}])

    assert {:error, {:result_too_large, %{option: :max_result_bytes, limit: 20_000}}} =
             TempoDB.query(db, "m", downsample: :multivariate, resolution: {:points, 10})

    :ok = TempoDB.close(db)
  end

  test "options that do not fit are refused", %{tmp_dir: dir} do
    db = open(dir)
    :ok = TempoDB.write(db, "m", %{a: 1, b: 2.0, text: "x"}, timestamp: 1)
    good = [downsample: :lttb, resolution: {:points, 10}, select: [:a]]
    assert {:ok, [_]} = TempoDB.query(db, "m", good)

    for {change, option} <- [
          {[downsample: :best], :downsample},
          {[downsample: nil], :resolution},
          {[resolution: nil], :resolution},
          {[resolution: {:pixels, 3}], :resolution},
          {[resolution: {:points, 1}], :resolution},
          {[downsample: :m4, resolution: {:points, 3}], :resolution},
          {[max_gap: 60], :max_gap},
          {[gap_policy: :loose], :gap_policy},
          {[segments: 1], :segments},
          {[max_gap: false], :max_gap},
          {[gap_policy: false], :gap_policy},
          {[downsample: false], :downsample},
          {[limit: 5], :limit},
          {[aggregate: :mean], :downsample},
          {[select: [:a, :b]], :downsample},
          {[select: nil], :downsample},
          {[select: [:text], downsample: :multivariate], :downsample}
        ] do
      result = TempoDB.query(db, "m", Keyword.merge(good, change))
      assert {:error, {:invalid_option, %{option: ^option}}} = result, inspect({change, result})
    end

    for option <- [max_gap: {:seconds, 1}, gap_policy: :strict, segments: true] do
      name = elem(option, 0)
      assert {:error, {:invalid_option, %{option: ^name}}} = TempoDB.query(db, "m", [option])
    end

    :ok = TempoDB.close(db)
  end

  test "it runs in the native library", %{tmp_dir: dir} do
    assert Downsampler.native_available?()
    db = open(dir)
    :ok = TempoDB.write_batch(db, for(n <- 0..999, do: {"m", %{v: rem(n * 7, 31)}, timestamp: n}))
    handler = "downsample-#{System.unique_integer()}"

    :telemetry.attach(
      handler,
      [:tempo_db, :query, :stop],
      &__MODULE__.pass_on/4,
      {self(), Path.expand(dir)}
    )

    chart = [downsample: :lttb, resolution: {:points, 50}, segments: true]
    {:ok, [points]} = TempoDB.query(db, "m", chart)
    assert length(points) == 50
    assert_receive {:query, %{rows_returned: 50}, %{kind: :downsample, result: :ok}}
    :telemetry.detach(handler)
    :ok = TempoDB.close(db)
  end

  def pass_on(_, measurements, about, {pid, path}),
    do: if(about.path == path, do: send(pid, {:query, measurements, about}))

  test "the limit of bytes is the same in memory and in files, to the last point", %{tmp_dir: dir} do
    chart = [select: [:x], downsample: :minmax_lttb, resolution: {:points, 100}]
    entries = for n <- 1..1_500, do: {"m", %{x: rem(n * 7, 11) / 1}, timestamp: n}

    # A time, a sequence, a number and whether it is there.
    for {name, limit} <- [enough: 1_500 * 25, little: 1_500 * 25 - 1] do
      db = open(Path.join(dir, "#{name}"), max_result_bytes: limit)
      :ok = TempoDB.write_batch(db, entries)
      in_memory = TempoDB.query(db, "m", chart)
      :ok = TempoDB.flush(db)
      assert TempoDB.query(db, "m", chart) == in_memory

      if name == :enough,
        do: assert({:ok, _} = in_memory),
        else: assert({:error, {:result_too_large, %{limit: ^limit}}} = in_memory)

      :ok = TempoDB.close(db)
    end
  end
end

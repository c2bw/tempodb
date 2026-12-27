defmodule TempoDB.RollupTest do
  use ExUnit.Case, async: true

  alias TempoDB.{Chart, Reader, Reference, Rollup, Segment, TestVM}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @minute 60_000_000
  @hour 60 * @minute
  @day 24 * @hour

  defp clock(start) do
    time = :atomics.new(1, signed: true)
    :atomics.put(time, 1, start)
    {time, fn -> :atomics.get(time, 1) end}
  end

  # Eighths, so that sums have no rounding.
  defp points(times, seed) do
    :rand.seed(:exsss, {seed, 0, 0})

    for time <- times do
      x = if :rand.uniform(10) > 1, do: (:rand.uniform(2000) - 1000) / 8
      {"cpu", time, %{host: "h#{:rand.uniform(3)}"}, %{x: x, n: :rand.uniform(100), text: "t"}}
    end
  end

  defp write(db, points) do
    :ok = TempoDB.write_batch(db, Reference.entries(points))
    points
  end

  defp rollup_used(db, options) do
    {:ok, rows, stats} = Reader.all(db, "cpu", options)
    {rows, stats.rollup}
  end

  # Compares every way of asking with the list of points.
  defp check(db, points, from, to, rollups? \\ true) do
    for range <- [
          nil,
          {from, to},
          {from + 90_000_001, to - 7 * @minute - 1},
          {from + @minute, from + 2 * @minute}
        ],
        interval <- [nil, {:minutes, 5}, {:minutes, 15}, {:hours, 1}, {:days, 7}, {:minutes, 1}],
        {tags, group_by} <- [{nil, nil}, {nil, [:host]}, {%{host: "h1"}, nil}] do
      options =
        [range: range, interval: interval, tags: tags, group_by: group_by, select: [:x, :n]]
        |> Enum.reject(&(elem(&1, 1) == nil))
        |> Keyword.put(:aggregate, [:count, :sum, :min, :max, :mean])

      # Increases may read the points instead, where some have come that the rollup does not have.
      for aggregate <- [:increase, [:increase, :count, :max, :sum]] do
        options = Keyword.put(options, :aggregate, aggregate)

        assert TempoDB.query(db, "cpu", options) ==
                 {:ok, Reference.query(points, "cpu", options)},
               inspect(options)
      end

      wanted = Reference.query(points, "cpu", options)
      {rows, used} = rollup_used(db, options)
      assert rows == wanted, inspect(options)
      assert TempoDB.query(db, "cpu", [rollups: false] ++ options) == {:ok, wanted}

      if interval == {:minutes, 1}, do: assert(used == nil)

      if rollups? and range == nil and interval in [nil, {:hours, 1}, {:days, 7}],
        do: assert(used == @hour)

      if rollups? and range == nil and interval == {:minutes, 15}, do: assert(used == 5 * @minute)
    end
  end

  # A few of the queries of `check/5`.
  defp same(db, points, from) do
    for more <- [
          [interval: {:hours, 1}, group_by: [:host]],
          [interval: {:minutes, 5}, tags: %{host: "h1"}],
          [interval: {:days, 1}, range: {from + 5 * @day + 7, from + 13 * @day + 9 * @minute}]
        ] do
      options = [select: [:x, :n], aggregate: [:count, :sum, :min, :max]] ++ more
      {rows, used} = rollup_used(db, options)
      assert rows == Reference.query(points, "cpu", options), inspect(more)
      options = Keyword.put(options, :aggregate, [:increase, :min])
      assert TempoDB.query(db, "cpu", options) == {:ok, Reference.query(points, "cpu", options)}
      assert used != nil
    end
  end

  test "the same as from the points, with late ones, in memory, and after restarts", %{
    tmp_dir: dir
  } do
    options = [maintenance: :manual, rollups: [{:cpu, {:minutes, 5}}, {"cpu", {:hours, 1}}]]
    {:ok, db} = TempoDB.open(dir, options)
    from = 20_000 * @day - 6 * @hour
    to = 20_000 * @day + 6 * @hour
    any = fn count -> for _ <- 1..count, do: from + :rand.uniform(to - from) - 1 end

    # Before there is a rollup.
    points = write(db, points(any.(500), 1))
    check(db, points, from, to, false)
    :ok = TempoDB.maintain(db)

    assert {:ok, %{rollup_files: 4, measurements: %{"cpu" => %{rollups: [five, hour]}}}} =
             TempoDB.info(db)

    assert %{interval_us: 300_000_000, days: 2, stale?: false, from: nil} = five
    assert hour.interval_us == @hour
    check(db, points, from, to)

    # Only summaries are read. The edges are inside of windows without a cut.
    assert {:ok, _, stats} = Reader.all(db, "cpu", aggregate: :sum, interval: {:hours, 1})
    assert %{segments_opened: 2, rollup: @hour} = stats

    # Late points in memory, then in files, then merged, while the rollups are stale.
    points = points ++ write(db, points(any.(300), 2))
    check(db, points, from, to)
    :ok = TempoDB.flush(db)
    assert {:ok, %{measurements: %{"cpu" => %{rollups: [%{stale?: true}, _]}}}} = TempoDB.info(db)
    check(db, points, from, to)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir, options)
    check(db, points, from, to)
    points = points ++ write(db, points(any.(100), 3))
    :ok = TempoDB.maintain(db)
    # A new column comes and is summed up as well.
    more = [{"cpu", from + 1, %{host: "h1", zone: "z"}, %{n: 5, new: 7}}]
    points = points ++ write(db, more)
    check(db, points, from, to)
    :ok = TempoDB.maintain(db)
    check(db, points, from, to)

    options = [select: [:new], group_by: [:zone], aggregate: [:sum, :count]]

    assert {[
              %{tags: %{"zone" => nil}, values: %{"new" => %{sum: nil, count: 0}}},
              %{tags: %{"zone" => "z"}, values: %{"new" => %{sum: 7, count: 1}}}
            ], @hour} =
             rollup_used(db, options)

    # Text can only be counted from the points.
    assert {[_], nil} = rollup_used(db, aggregate: :count)
    assert {[_], @hour} = rollup_used(db, aggregate: :increase, select: [:n])
    assert {:ok, %{rollup_files: 4}} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
  end

  test "points go only after they are summed up, and the summaries stay", %{tmp_dir: dir} do
    start = 20_000 * @day
    {time, clock} = clock(start + @day)
    {:ok, agent} = Agent.start_link(fn -> false end)

    hook = fn operation, _ ->
      if operation == :stage_segment and Agent.get(agent, & &1), do: {:error, :eio}, else: :ok
    end

    options = [
      clock: clock,
      maintenance: :manual,
      retention: {:days, 2},
      rollups: [{"cpu", {:minutes, 5}, retention: {:days, 10}}, {"cpu", {:hours, 1}}],
      fault_hook: hook
    ]

    {:ok, db} = TempoDB.open(dir, options)
    points = write(db, points(for(n <- 0..999, do: start + n * @minute), 1))
    :ok = TempoDB.flush(db)
    :atomics.add(time, 1, 3 * @day)
    whole = [interval: {:hours, 1}, aggregate: [:count, :sum], select: [:x, :n]]
    wanted = Reference.query(points, "cpu", whole)

    # Expired, and no rollup exists yet: it can only begin after them.
    assert {:ok, []} = TempoDB.query(db, "cpu")
    assert {:ok, []} = TempoDB.query(db, "cpu", whole)
    :atomics.add(time, 1, -3 * @day)
    :ok = TempoDB.close(db)

    # The clock was wrong and had not been written down, so nothing is lost.
    {:ok, db} = TempoDB.open(dir, options)
    assert {:ok, [_ | _]} = TempoDB.query(db, "cpu")
    :ok = TempoDB.maintain(db)
    # A late point that is not in the summaries when the points expire.
    late = [{"cpu", start + 7, %{host: "h9"}, %{x: 1.0, n: 1, text: "late"}}]
    points = points ++ write(db, late)
    :ok = TempoDB.flush(db)
    :atomics.add(time, 1, 3 * @day)
    wanted_late = Reference.query(points, "cpu", whole)
    assert wanted_late != wanted
    assert {:ok, ^wanted_late} = TempoDB.query(db, "cpu", whole)

    # While summing up fails, the file with the late point stays. So does the other, as an increase can need
    # the points around a late one.
    Agent.update(agent, fn _ -> true end)
    assert {:error, {:maintenance_failed, _}} = TempoDB.maintain(db)
    assert {:ok, %{segments: 2, rollup_files: 2}} = TempoDB.info(db)
    assert {:ok, ^wanted_late} = TempoDB.query(db, "cpu", whole)
    Agent.update(agent, fn _ -> false end)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{segments: 0, rollup_files: 2}} = TempoDB.info(db)
    assert {:ok, []} = TempoDB.query(db, "cpu")
    assert {:ok, []} = TempoDB.query(db, "cpu", [rollups: false] ++ whole)
    assert {:ok, ^wanted_late} = TempoDB.query(db, "cpu", whole)

    # Ends that cut through a window lose that window, and only that.
    assert {:ok, cut} =
             TempoDB.query(db, "cpu", [range: {start + 1, start + 5 * @hour + 1}] ++ whole)

    assert cut == wanted_late |> Enum.drop(1) |> Enum.take(4)
    # A finer interval than any rollup finds nothing, and one that only the finer has works.
    assert {:ok, []} = TempoDB.query(db, "cpu", Keyword.put(whole, :interval, {:minutes, 1}))
    five = Keyword.put(whole, :interval, {:minutes, 10})
    assert {:ok, tens} = TempoDB.query(db, "cpu", five)
    assert tens == Reference.query(points, "cpu", five)
    assert {:error, {:expired, _}} = TempoDB.write(db, "cpu", %{n: 1}, timestamp: start)

    # The finer one expires too. Its configuration may be gone, but it stays.
    :atomics.add(time, 1, 20 * @day)
    assert {:ok, []} = TempoDB.query(db, "cpu", five)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{rollup_files: 1}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)
    assert {:ok, ^wanted_late} = TempoDB.query(db, "cpu", whole)
    now = start + 30 * @day
    new = write(db, [{"cpu", now, %{host: "h1"}, %{x: 1.0, n: 1, text: ""}}])
    :ok = TempoDB.maintain(db)
    assert {:ok, %{rollup_files: 3}} = TempoDB.info(db)
    assert TempoDB.query(db, "cpu", whole) == {:ok, Reference.query(points ++ new, "cpu", whole)}

    # Until it is dropped.
    assert {:error, :unknown_rollup} = TempoDB.drop_rollup(db, "cpu", {:minutes, 1})
    assert :ok = TempoDB.drop_rollup(db, "cpu", {:hours, 1})
    assert {:ok, [_]} = TempoDB.query(db, "cpu", whole)

    assert TestVM.eventually(fn ->
             length(Path.wildcard(Path.join(dir, "rollups/r000002/*/*"))) == 0
           end)

    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, options)

    assert {:error, {:invalid_option, %{option: :rollups}}} =
             TempoDB.drop_rollup(db, "cpu", {:minutes, 5})

    :ok = TempoDB.close(db)
  end

  # Counters that rise, start again, and sometimes have no value.
  defp counters(times, seed) do
    :rand.seed(:exsss, {seed, 1, 1})

    {points, _} =
      Enum.map_reduce(times, %{}, fn time, last ->
        host = Enum.random([nil, "", "a", "b"])
        old = Map.get(last, host, 0)
        new = if :rand.uniform(20) == 1, do: :rand.uniform(5), else: old + :rand.uniform(50) - 1
        # The first one gives the type.
        n = if last == %{} or :rand.uniform(6) > 1, do: new
        tags = if host, do: %{host: host}, else: %{}
        {{"cpu", time, tags, %{n: n, x: new / 8}}, Map.put(last, host, new)}
      end)

    points
  end

  defp increases(db, points, more \\ []) do
    for aggregate <- [:increase, [:count, :increase, :mean, :min]],
        interval <- [nil, {:minutes, 5}, {:minutes, 30}, {:days, 1}],
        shape <- [[], [group_by: [:host]], [tags: %{host: "a"}], [order: :desc, limit: 3]] do
      options =
        [select: [:n, :x], aggregate: aggregate, interval: interval]
        |> Enum.reject(&(elem(&1, 1) == nil))
        |> Kernel.++(shape ++ more)

      {rows, used} = rollup_used(db, options)
      assert rows == Reference.query(points, "cpu", options), inspect(options)
      used
    end
  end

  test "increases of counters from a rollup, with late points at any time", %{tmp_dir: dir} do
    options = [maintenance: :manual, rollups: [{"cpu", {:minutes, 5}}]]
    {:ok, db} = TempoDB.open(dir, options)
    from = 20_000 * @day + 22 * @hour
    first = write(db, counters(for(n <- 0..599, do: from + n * 20_000_000), 1))
    :ok = TempoDB.maintain(db)
    assert db |> increases(first) |> Enum.uniq() == [5 * @minute]
    cut = {from + 7 * @minute + 1, from + 3 * @hour - 1}
    assert db |> increases(first, range: cut) |> Enum.uniq() == [5 * @minute]

    # At the end, as it is while graphs are drawn: in memory, in a file, and in the rollup.
    next = counters(for(n <- 600..700, do: from + n * 20_000_000), 2)
    points = first ++ write(db, next)
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]
    :ok = TempoDB.flush(db)
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]
    :ok = TempoDB.maintain(db)
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]

    # Between others, at the same time as others, and before all.
    late =
      counters(for(n <- [3, 3, 250, 251, 420, 699], s <- 0..1, do: from + n * 20_000_000 + s), 3) ++
        counters([from - 1, from - @hour], 4)

    points = points ++ write(db, late)
    increases(db, points)
    :ok = TempoDB.flush(db)
    increases(db, points)
    :ok = TempoDB.maintain(db)
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]
    assert {:ok, _} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, options)
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]
    :ok = TempoDB.close(db)
  end

  test "increases stay after the points have expired", %{tmp_dir: dir} do
    start = 20_000 * @day
    {time, clock} = clock(start + @day)
    rollups = [{"cpu", {:minutes, 5}}]
    options = [clock: clock, maintenance: :manual, retention: {:days, 2}, rollups: rollups]
    {:ok, db} = TempoDB.open(dir, options)
    points = write(db, counters(for(n <- 0..299, do: start + n * @minute), 5))
    :ok = TempoDB.maintain(db)
    # It is taken, and has expired itself when it is summed up.
    points = points ++ write(db, counters([start + 90 * @minute + 7], 6))
    # Also in the first window that a query can see.
    points = points ++ write(db, counters([start + 1], 9))
    :atomics.add(time, 1, 3 * @day)
    increases(db, points)
    increases(db, points, range: {start, start + 5 * @hour})
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{segments: 0}} = TempoDB.info(db)
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]
    points = points ++ write(db, counters([start + 4 * @day, start + 4 * @day + 9], 7))
    assert db |> increases(points) |> Enum.uniq() == [5 * @minute]
    :ok = TempoDB.close(db)
  end

  test "increases beyond 64 bits and beyond the floats", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, rollups: [{"cpu", {:days, 1}}])
    big = 0x7FFFFFFFFFFFFFFF
    low = -0x8000000000000000

    points =
      for {i, n} <- Enum.with_index([low, big, low, big, 5]),
          do: {"cpu", n, %{}, %{i: i, f: if(rem(n, 2) == 0, do: -1.7e308, else: 1.7e308)}}

    write(db, points)
    :ok = TempoDB.maintain(db)
    options = [select: [:i], aggregate: :increase]
    assert {rows, @day} = rollup_used(db, options)
    assert rows == Reference.query(points, "cpu", options)
    options = [select: [:f], aggregate: :increase]
    assert {:error, {:overflow, %{aggregate: :increase}}} = TempoDB.query(db, "cpu", options)

    assert {:error, {:overflow, _}} =
             TempoDB.query(db, "cpu", [rollups: false] ++ options)

    :ok = TempoDB.close(db)
  end

  test "following points in Vortex gives the same as one by one" do
    fields = ["n", "x", "never"]
    points = counters(Enum.map(0..999, &div(&1 * 7, 3)), 8)

    rows =
      for {{_, time, tags, f}, seq} <- Enum.with_index(points, 1),
          do: {time, seq, tags[:host], f.n, f.x}

    column = fn at, type ->
      Vortex.Array.from_list!(Enum.map(rows, &elem(&1, at)), dtype: type)
    end

    table =
      Vortex.Array.from_columns!([
        {"ts_us", column.(0, :i64)},
        {"seq", column.(1, :i64)},
        {"tag:host", column.(2, {:nullable, :utf8})},
        {"field:n", column.(3, {:nullable, :i64})},
        {"field:x", column.(4, {:nullable, :f64})},
        {"field:never",
         Vortex.Array.from_list!(List.duplicate(nil, 1000), dtype: {:nullable, :i64})}
      ])

    tables = for at <- [500, 0], do: Vortex.Array.slice!(table, at, 500)

    for window <- [1, 50, 400, 5_000], after_seq <- [0, 700, 999, 1000] do
      wanted =
        rows
        |> Enum.filter(&(elem(&1, 1) > after_seq))
        |> Enum.group_by(&{div(elem(&1, 0), window) * window, {elem(&1, 2)}})
        |> Map.new(fn {key, rows} ->
          ends =
            for at <- [3, 4, nil] do
              values = for row <- rows, at, v = elem(row, at), v != nil, do: v
              pairs = Enum.zip(values, Enum.drop(values, 1))
              rises = for {a, b} <- pairs, do: if(b >= a, do: b - a, else: b)
              rise = if rises != [], do: Enum.sum(rises)
              {length(values), List.first(values), List.last(values), rise}
            end

          {key, {elem(hd(rows), 0), elem(List.last(rows), 0), ends}}
        end)

      assert TempoDB.Storage.Vortex.follow(tables, ["host"], fields, 0, window, after_seq) ==
               {:ok, wanted}
    end
  end

  test "a rollup that begins after points have expired starts with a whole window", %{
    tmp_dir: dir
  } do
    start = 20_000 * @day
    {time, clock} = clock(start)
    options = [clock: clock, maintenance: :manual, retention: {:hours, 2}]
    {:ok, db} = TempoDB.open(dir, options)
    points = write(db, points(for(n <- 0..59, do: start + n * @minute), 1))
    :atomics.add(time, 1, 2 * @hour + 7 * @minute)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, [rollups: [{"cpu", {:minutes, 5}}]] ++ options)
    :ok = TempoDB.maintain(db)
    :atomics.add(time, 1, 10 * @hour)
    :ok = TempoDB.maintain(db)
    from = DateTime.from_unix!(start + 10 * @minute, :microsecond)

    assert {:ok, %{segments: 0, measurements: %{"cpu" => %{rollups: [%{from: ^from}]}}}} =
             TempoDB.info(db)

    options = [interval: {:minutes, 5}, aggregate: :sum, select: [:n]]
    assert {:ok, windows} = TempoDB.query(db, "cpu", options)
    assert windows == points |> Reference.query("cpu", options) |> Enum.drop(2)
    :ok = TempoDB.close(db)
  end

  test "sums beyond 64 bits and beyond the floats", %{tmp_dir: dir} do
    big = 0x7FFFFFFFFFFFFFFF
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, rollups: [{"m", {:days, 1}}])

    for _ <- 1..2 do
      for _ <- 1..2,
          do: :ok = TempoDB.write(db, "m", %{i: big, j: -big, f: 1.7e308}, timestamp: 1)

      :ok = TempoDB.maintain(db)
    end

    assert {:ok, [%{values: values}], %{rollup: @day, segments_opened: 1}} =
             Reader.all(db, "m", select: [:i, :j], aggregate: :sum)

    assert values == %{"i" => 4 * big, "j" => -4 * big}
    assert {:error, {:overflow, _}} = TempoDB.query(db, "m", select: [:f], aggregate: :mean)

    assert {:ok, [%{values: %{"f" => 1.7e308}}]} =
             TempoDB.query(db, "m", select: [:f], aggregate: :max)

    :ok = TempoDB.close(db)
  end

  test "finished days of a month share a table, also with late points and gaps", %{tmp_dir: dir} do
    options = [maintenance: :manual, rollups: [{:cpu, {:minutes, 5}}, {"cpu", {:hours, 1}}]]
    {:ok, db} = TempoDB.open(dir, options)
    # From 2024-10-04, 70 days without 2024-10-10 and 2024-10-11.
    from = 20_000 * @day
    days = Enum.to_list(0..69) -- [6, 7]
    to = from + 70 * @day
    points = write(db, points(for(d <- days, n <- 0..4, do: from + d * @day + n * 4 * @hour), 1))
    :ok = TempoDB.maintain(db)

    # October, November, December up to the 10th, and the two newest days of each rollup.
    assert {:ok, %{rollup_files: 10, measurements: %{"cpu" => %{rollups: rollups}}}} =
             TempoDB.info(db)

    assert Enum.all?(rollups, &(&1.stale? == false))
    same(db, points, from)

    assert {:ok, _, %{segments_opened: 5, rollup: @hour}} =
             Reader.all(db, "cpu", aggregate: :sum, interval: {:hours, 1})

    # Late points within a table, in its gap, before it and in several of its days, some in memory.
    late = fn seed, days ->
      points(for(d <- days, n <- 1..5, do: from + d * @day + n * 7 * @minute), seed)
    end

    points = points ++ write(db, late.(2, [6, 12, 13, 40]))
    same(db, points, from)
    :ok = TempoDB.flush(db)
    same(db, points, from)
    points = points ++ write(db, late.(3, [7, 12, 69]))
    :ok = TempoDB.maintain(db)
    points = points ++ write(db, late.(4, [12, 68]))
    check(db, points, from, to)
    assert {:ok, %{rollup_files: 10}} = TempoDB.verify(db)

    # A new column, and new days.
    :ok = TempoDB.write(db, "cpu", %{y: 1.5}, timestamp: from + 3 * @day, tags: %{rack: "r"})
    points = points ++ write(db, points([from + 71 * @day, from + 72 * @day], 5))
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, options)
    assert {:ok, %{rollup_files: 10}} = TempoDB.verify(db)
    query = [interval: {:hours, 1}, aggregate: :sum, select: [:n], group_by: [:host]]
    with_new = {"cpu", from + 3 * @day, %{rack: "r"}, %{n: nil}}

    assert TempoDB.query(db, "cpu", query) ==
             {:ok, Reference.query(points ++ [with_new], "cpu", query)}

    query = Keyword.put(query, :select, [:y])
    assert {:ok, rows} = TempoDB.query(db, "cpu", Keyword.put(query, :group_by, [:rack]))
    assert %{values: %{"y" => 1.5}} = Enum.find(rows, &(&1.tags["rack"] == "r"))
    :ok = TempoDB.close(db)
  end

  test "which tables of a rollup are combined" do
    rollup = %Rollup{id: 3, measurement_id: 1, window: @hour}

    table = fn day, last, rows ->
      struct(Segment,
        id: "#{day}",
        rollup_id: 3,
        measurement_id: 1,
        day: Segment.month(day * @day),
        min_ts: day * @day,
        max_ts: last * @day,
        rows: rows,
        bytes: 1000
      )
    end

    days = fn range, rows -> for d <- range, do: table.(d, d, rows) end

    pick = fn tables, enough ->
      for {^rollup, olds, []} <- Rollup.combine([rollup], tables, enough),
          do: Enum.map(olds, &String.to_integer(&1.id))
    end

    # Never the two newest days, nor those of different months.
    assert pick.(days.(0..4, 24), 2) == [[0, 1, 2]]
    assert pick.(days.(0..3, 24), 2) == [[0, 1]]
    assert pick.(days.(0..2, 24), 2) == []
    assert pick.(days.(29..34, 24), 2) == [[29, 30], [31, 32]]
    # Not for few of them, unless asked to.
    assert pick.(days.(0..4, 24), 4) == []
    assert pick.([table.(0, 9, 240) | days.(10..14, 24)], 4) == [[0, 10, 11, 12]]
    # Only as many as make a small table.
    assert pick.(days.(0..8, 6_000), 2) == [[0, 1], [2, 3], [4, 5]]
    assert pick.(days.(0..8, 10_000), 2) == []

    assert pick.(
             [%{table.(0, 0, 1) | bytes: 400_000}, %{table.(1, 1, 1) | bytes: 400_000}] ++
               days.(5..6, 1),
             2
           ) == []

    assert Segment.month(0) == 0 and Segment.month(-1) == -31 and Segment.month(45 * @day) == 31
  end

  # In reductions, which hardly depend on the machine. About 46, and 65 when all rows went
  # through a map.
  test "a long chart takes little work for each of its rows", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, rollups: [{"cpu", {:hours, 1}}])

    points =
      for n <- 0..(30 * 24 - 1),
          h <- 1..5,
          do: {"cpu", n * @hour + h, %{host: "h#{h}"}, %{n: n * h}}

    write(db, points)
    :ok = TempoDB.maintain(db)
    # One late point and some in memory: only their windows are merged.
    points = points ++ write(db, [{"cpu", 9 * @hour, %{host: "h1"}, %{n: 5}}])
    :ok = TempoDB.flush(db)
    points = points ++ write(db, [{"cpu", 700 * @hour, %{host: "h2"}, %{n: 7}}])
    options = [aggregate: :mean, select: [:n], interval: {:hours, 1}, group_by: [:host]]
    query = fn -> TempoDB.query(db, "cpu", options) end
    assert query.() == {:ok, Reference.query(points, "cpu", options)}

    work = fn ->
      {:reductions, before} = Process.info(self(), :reductions)
      {:ok, rows} = query.()
      {:reductions, later} = Process.info(self(), :reductions)
      assert length(rows) == 3600
      later - before
    end

    # The least of some, as waiting for others on a busy computer counts too.
    least = for(_ <- 1..5, do: work.()) |> Enum.min()
    assert least / 3600 < 60
    :ok = TempoDB.close(db)
  end

  test "rollups refresh by themselves after flushes", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, rollups: [{"cpu", {:minutes, 5}}])
    points = write(db, points(for(n <- 0..20, do: n * @day), 1))
    :ok = TempoDB.flush(db)
    # More days than one job takes. In the end all but the two newest share a table.
    assert TestVM.eventually(fn ->
             match?({:ok, %{rollup_files: 3, maintaining: false}}, TempoDB.info(db))
           end)

    options = [interval: {:days, 1}, aggregate: :sum, select: [:n]]
    assert {:ok, windows, %{rollup: 300_000_000}} = Reader.all(db, "cpu", options)
    assert windows == Reference.query(points, "cpu", options)
    :ok = TempoDB.close(db)
  end

  test "dropping a rollup starts no other work when maintenance is manual", %{tmp_dir: dir} do
    rollups = [{"cpu", {:minutes, 5}}, {"cpu", {:hours, 1}}]
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, rollups: rollups)
    write(db, points([1, 2], 1))
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)
    write(db, points([3, 4], 2))
    :ok = TempoDB.flush(db)
    assert :ok = TempoDB.drop_rollup(db, "cpu", {:hours, 1})

    # Neither merged nor refreshed.
    assert {:ok, %{segments: 2, maintaining: false, measurements: %{"cpu" => %{rollups: [left]}}}} =
             TempoDB.info(db)

    assert left.stale?
    :ok = TempoDB.close(db)
  end

  test "wrong options" do
    for rollups <- [
          :x,
          [{"cpu"}],
          [{"cpu", {:minutes, 7}}],
          [{"cpu", {:days, 2}}],
          [{"cpu", {:minutes, 5}, keep: 1}],
          [{"cpu", {:minutes, 5}, retention: 5}],
          [{"cpu", {:hours, 1}}, {:cpu, {:minutes, 60}}]
        ],
        do:
          assert(
            {:error, {:invalid_option, %{option: :rollups}}} = TempoDB.open("x", rollups: rollups)
          )
  end

  test "fewer points for a chart keep the ends and the peak" do
    points =
      for n <- 0..9_999 do
        y = if n == 5_000, do: 100.0, else: :math.sin(n / 500)
        %{timestamp: DateTime.from_unix!(n), y: if(n == 77, do: nil, else: y)}
      end

    reduced = Chart.reduce(points, 200, & &1.y)
    assert length(reduced) == 200
    assert reduced -- points == []
    assert hd(reduced) == hd(points)
    assert List.last(reduced) == List.last(points)
    assert Enum.any?(reduced, &(&1.y == 100.0))
    assert reduced == Enum.sort_by(reduced, & &1.timestamp, DateTime)
    assert Chart.reduce(Enum.take(points, 78), 200, & &1.y) == Enum.take(points, 77)
    assert Chart.reduce(points, 2, & &1.y) == [hd(points), List.last(points)]
    assert Chart.reduce([], 2, & &1.y) == []
  end
end

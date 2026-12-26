defmodule TempoDB.ModelCase do
  @moduledoc "Random histories, compared with a plain list. Failures shrink, and print their seed."
  import ExUnit.Assertions
  use ExUnitProperties

  alias TempoDB.Reference

  @day 86_400_000_000

  defp time do
    # Few distinct times around two midnights, one of them before 1970, for many ties.
    gen(all(day <- member_of([-1, 0, 20_000]), offset <- integer(-3..3)), do: day * @day + offset)
  end

  defp point do
    one_of([
      gen all(
            time <- time(),
            host <- member_of(["", "a", "ü"]),
            n <- integer(),
            more <- one_of([constant({%{}, %{}}), more()]),
            # Eighths add up without rounding, in whatever order.
            x <- one_of([nil, map(integer(-1000..1000), &(&1 / 8))])
          ) do
        {tags, fields} = more
        {"cpu", time, Map.merge(%{host: host}, tags), Map.merge(%{n: n, x: x}, fields)}
      end,
      gen all(time <- time(), ok <- boolean(), text <- string(:printable, max_length: 5)) do
        {"log.é/..", time, %{}, %{ok: ok, text: text}}
      end
    ])
  end

  # Columns that come later, or never.
  defp more do
    gen all(zone <- member_of([nil, "z", ""]), extra <- member_of([nil, true, false])) do
      {if(zone, do: %{zone: zone}, else: %{}), if(extra != nil, do: %{a: extra}, else: %{})}
    end
  end

  defp command do
    frequency([
      {6, tuple({constant(:write), list_of(point(), min_length: 1, max_length: 8)})},
      {2, constant(:flush)},
      {1, constant(:maintain)},
      {1, tuple({constant(:advance), member_of([1, 10, 20_000])})},
      {1, constant(:reopen)},
      {1, constant(:crash)},
      {4, tuple({constant(:query), options()})}
    ])
  end

  defp options do
    gen all(
          a <- time(),
          b <- time(),
          range? <- boolean(),
          order <- member_of([:asc, :desc]),
          limit <- one_of([nil, integer(1..5)]),
          select <- member_of([nil, [:n], ["x", :n]]),
          tags <- member_of([nil, %{host: "a"}, [host: ""], %{"host" => "none"}]),
          aggregate <-
            member_of([
              nil,
              :count,
              :sum,
              :min,
              :max,
              :mean,
              :increase,
              [:count, :mean, :increase]
            ]),
          interval <- member_of([nil, {:milliseconds, 1}, {:hours, 7}, {:days, 1}, {:days, 30}]),
          group_by <- member_of([nil, [:host], [:zone, :host]])
        ) do
      options = [order: order, limit: limit, select: select, tags: tags]
      options = if range?, do: [range: {min(a, b), max(a, b)}] ++ options, else: options

      options =
        if aggregate,
          do:
            [
              aggregate: aggregate,
              interval: interval,
              group_by: group_by,
              select: select || [:n, :x]
            ] ++ Keyword.delete(options, :select),
          else: options

      Enum.reject(options, fn {_, value} -> value == nil end)
    end
  end

  def run(dir, runs, seed) do
    check all(commands <- list_of(command(), max_length: 25), max_runs: runs, initial_seed: seed) do
      path = Path.join(dir, "db-#{System.unique_integer([:positive])}")
      time = :atomics.new(1, signed: true)
      :atomics.put(time, 1, 5 * @day)
      floor = if rem(seed, 2) == 0, do: 10 * @day

      options = [
        flush_rows: 12,
        max_batch_points: 10,
        max_buffer_rows: 40,
        compact_files: 2,
        clock: fn -> :atomics.get(time, 1) end,
        rollups: [{"cpu", {:hours, 1}}, {:cpu, {:days, 1}, retention: :infinity}],
        measurement_retention: if(floor, do: %{cpu: {:days, 10}}, else: %{})
      ]

      # What the test itself has to know, passed where the options are.
      options = {options, time, floor}
      # The first points fix the types, which nil could not.
      first = [
        {"cpu", 0, %{host: "a"}, %{n: 0, x: 0.0}},
        {"log.é/..", 0, %{}, %{ok: true, text: ""}}
      ]

      {:ok, db} = TempoDB.open(path, elem(options, 0))
      :ok = TempoDB.write_batch(db, Reference.entries(first))
      # Rollups begin before anything expires.
      :ok = TempoDB.maintain(db)

      {db, points} =
        Enum.reduce(commands, {db, first}, fn command, {db, points} ->
          step(command, db, points, path, options)
        end)

      compare(db, points, options)
      :ok = TempoDB.close(db)
      {:ok, db} = TempoDB.open(path, elem(options, 0))
      compare(db, points, options)
      assert {:ok, %{points: total}} = TempoDB.verify(db)
      if !floor, do: assert(total == length(points))
      :ok = TempoDB.maintain(db)
      compare(db, points, options)
      assert {:ok, %{segments: files, points: total}} = TempoDB.verify(db)
      if !floor, do: assert(total == length(points))
      # Five days around the midnights, for two measurements.
      assert files <= 10
      :ok = TempoDB.close(db)
      File.rm_rf!(path)
    end
  end

  defp step({:write, batch}, db, points, _, options) do
    expired =
      Enum.find_index(batch, fn {m, time, _, _} -> m == "cpu" and time < cutoff(options) end)

    case TempoDB.write_batch(db, Reference.entries(batch)) do
      {:error, {:expired, %{index: index}}} ->
        assert index == expired
        {db, points}

      _ when expired != nil ->
        flunk("took a point that has expired")

      :ok ->
        {db, points ++ batch}

      {:error, :busy} ->
        # The flush that makes room is under way.
        :ok = TempoDB.flush(db)
        :ok = TempoDB.write_batch(db, Reference.entries(batch))
        {db, points ++ batch}
    end
  end

  defp step(:flush, db, points, _, _) do
    :ok = TempoDB.flush(db)
    {db, points}
  end

  defp step(:maintain, db, points, _, _) do
    :ok = TempoDB.maintain(db)
    {db, points}
  end

  defp step({:advance, days}, db, points, _, {_, time, _}) do
    :atomics.add(time, 1, days * @day)
    {db, points}
  end

  defp step(:reopen, db, points, path, options) do
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(path, elem(options, 0))
    {db, points}
  end

  # The death of the process inside this VM. test/integration/crash_test.exs kills whole VMs.
  defp step(:crash, db, points, path, options) do
    monitor = Process.monitor(db)
    Process.exit(db, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
    {:ok, db} = TempoDB.open(path, [lock_timeout: 5_000] ++ elem(options, 0))
    {db, points}
  end

  defp step({:query, options}, db, points, _, context) do
    if :zone in (options[:group_by] || []) and
         not Enum.any?(points, &is_map_key(elem(&1, 2), :zone)) do
      assert {:error, {:unknown_column, %{name: "zone"}}} = TempoDB.query(db, "cpu", options)
      {db, points}
    else
      query(options, db, points, cutoff(context))
    end
  end

  # The longest rollup that fits gives whole windows, whether their points have expired or not.
  defp visible(options, floor) do
    {from, to} = options[:range] || {-1.0e18, 1.0e18}
    window = &(&1 * Integer.floor_div(trunc(&2), &1))

    used =
      if :increase not in List.wrap(options[:aggregate]) do
        Enum.find([@day, div(@day, 24)], fn length ->
          options[:interval] != {:milliseconds, 1} and
            not (length == @day and options[:interval] == {:hours, 7}) and
            -window.(length, -from) < window.(length, to)
        end)
      end

    fn time ->
      time >= floor or
        (used != nil and time >= -window.(used, -from) and time < window.(used, to))
    end
  end

  defp cutoff({_, _, nil}), do: -1.0e30
  defp cutoff({_, time, length}), do: :atomics.get(time, 1) - length

  defp query(options, db, points, floor) do
    reference = &Reference.query(points, "cpu", [floor: floor] ++ &1)
    raw = [rollups: false] ++ options

    if options[:aggregate],
      do: assert(TempoDB.query(db, "cpu", raw) === {:ok, reference.(options)})

    options =
      if options[:aggregate], do: [visible: visible(options, floor)] ++ options, else: options

    wanted = reference.(options)
    options = Keyword.delete(options, :visible)
    assert TempoDB.query(db, "cpu", options) === {:ok, wanted}
    query = struct!(TempoDB.Query, [measurement: :cpu] ++ options)
    assert TempoDB.all(query, db) === {:ok, wanted}
    assert query |> TempoDB.stream(db) |> Enum.to_list() === wanted

    unless options[:aggregate] do
      options = Keyword.drop(options, [:order, :limit])

      assert TempoDB.latest(db, "cpu", options) ===
               {:ok, options |> reference.() |> List.last()}
    end

    {db, points}
  end

  defp compare(db, points, options) do
    for measurement <- ["cpu", "log.é/.."] do
      opts = if measurement == "cpu", do: [floor: cutoff(options)], else: []
      assert {:ok, found} = TempoDB.query(db, measurement)
      assert found === Reference.query(points, measurement, opts)
      assert TempoDB.latest(db, measurement) === {:ok, List.last(found)}
    end
  end
end

# Modules run at the same time, tests of one module do not.
for part <- 1..10 do
  defmodule Module.concat(TempoDB, "ModelTest#{part}") do
    use ExUnit.Case, async: true

    @moduletag :tmp_dir
    @moduletag :capture_log
    # Each part syncs thousands of times, so it depends on how busy the disk is.
    @moduletag timeout: 300_000

    test "queries agree with a list after any history, part #{part}", %{tmp_dir: dir} do
      # Each part needs its own seed, or all would try the same.
      TempoDB.ModelCase.run(dir, 25, ExUnit.configuration()[:seed] * 100 + unquote(part))
    end
  end
end

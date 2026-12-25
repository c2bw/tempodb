defmodule TempoDB.PackedMaintenanceTest do
  @moduledoc "Merging, rollups and expiry when small tables share files."
  use ExUnit.Case, async: true

  alias TempoDB.{Compaction, Offline, Options, Pack, Reference, Segment, TestVM}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @day 86_400_000_000
  @hour 3_600_000_000
  @names for n <- 1..12, do: "m#{n}"
  @options [maintenance: :manual, flush_interval: :infinity]

  defp files(dir, kind), do: dir |> Path.join("#{kind}/**/*.*") |> Path.wildcard() |> Enum.sort()

  # Over two days, 20 points of each measurement for each batch, some of them late.
  defp points(names, batch) do
    for {name, m} <- Enum.with_index(names), n <- 1..20 do
      fields = %{"value_#{name}" => n * m / 8, n: n}
      fields = if batch > 1, do: Map.put(fields, :late, "é#{n}"), else: fields
      {name, rem(n, 2) * @day + n * @hour + batch, %{host: "h#{rem(n, 3)}"}, fields}
    end
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 5_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))

    :ok = TempoDB.flush(db)
    points
  end

  defp check(db, points, names \\ @names) do
    for name <- names do
      assert TempoDB.query(db, name) == {:ok, Reference.query(points, name)}

      options = [
        aggregate: [:count, :sum, :min, :max],
        select: [:n],
        interval: {:hours, 6},
        group_by: [:host]
      ]

      assert TempoDB.query(db, name, options) == {:ok, Reference.query(points, name, options)}
    end
  end

  # Runs a function and returns the maintenance jobs that ended meanwhile.
  defp jobs(db, fun) do
    test = self()
    id = make_ref()
    {:ok, %{path: path}} = TempoDB.info(db)

    :telemetry.attach(
      id,
      [:tempo_db, :maintenance, :stop],
      fn _, measured, about, _ ->
        if about[:path] in [nil, path], do: send(test, {id, about.kind, measured})
      end,
      nil
    )

    fun.()
    :telemetry.detach(id)
    collect(id)
  end

  defp collect(id) do
    receive do
      {^id, kind, measured} -> [{kind, measured} | collect(id)]
    after
      0 -> []
    end
  end

  defp table(id, measurement, bytes, more \\ []) do
    struct(Segment, [id: id, measurement_id: measurement, day: 0, bytes: bytes] ++ more)
  end

  defp pick(segments, packs, force?, keep \\ fn _ -> :infinity end) do
    {:ok, options} = Options.new(path: "x", compact_files: 3, compact_bytes: 2_000_000)

    case Compaction.pick(segments, packs, options, keep, force?) do
      nil -> nil
      tables -> tables |> Enum.map(& &1.id) |> Enum.sort()
    end
  end

  test "which packs are merged" do
    pack = fn id, dropped ->
      struct(Pack, id: id, day: 0, index_offset: 20_000, dropped: dropped)
    end

    in_pack = fn pack, n, bytes -> table("#{pack}#{n}", n, bytes, pack: pack) end
    tables = fn packs -> for p <- packs, n <- 1..2, do: in_pack.(p, n, 10_000) end
    packs = for p <- ["a", "b", "c"], do: pack.(p, [])

    # Whole files of about one size, whatever measurements they have.
    assert pick(tables.(["a", "b"]), packs, false) == nil
    assert pick(tables.(["a", "b", "c"]), packs, false) == ~w(a1 a2 b1 b2 c1 c2)
    assert pick(tables.(["a", "b"]), packs, true) == ~w(a1 a2 b1 b2)
    assert pick(tables.(["a"]), packs, true) == nil
    # A small file of its own counts like a pack.
    assert pick([table("z", 7, 20_000) | tables.(["a", "b"])], packs, false) == ~w(a1 a2 b1 b2 z)

    # Not with others that are kept for another time, and not with rollups.
    keep = &if(&1.measurement_id == 7, do: 5, else: :infinity)
    assert pick([table("z", 7, 20_000) | tables.(["a", "b"])], packs, false, keep) == nil
    rollup = table("r", 1, 20_000, rollup_id: 1)
    assert pick([rollup | tables.(["a", "b"])], packs, false) == nil
    assert pick([rollup | tables.(["a"])], packs, true) == nil

    # What was dropped is worth a rewrite when it is more than half.
    assert pick([in_pack.("a", 1, 12_000)], [pack.("a", [44])], false) == nil
    assert pick([in_pack.("a", 1, 9_000)], [pack.("a", [44])], false) == ["a1"]
    assert pick([in_pack.("a", 1, 12_000)], [pack.("a", [44])], true) == ["a1"]

    # A small one goes into the large one of its measurement only when asked to.
    large = table("l", 1, 900_000)
    assert pick([large | tables.(["a"])], packs, false) == nil
    assert pick([large | tables.(["a"])], packs, true) == ["a1", "l"]
    assert pick([%{large | bytes: 1_999_000} | tables.(["a"])], packs, true) == nil
  end

  # This runs after each flush, in the process that takes all writes. In reductions, which hardly
  # depend on the machine: about 20 for each table, and 90 when all of them were grouped.
  test "days that are done cost little", _ do
    day = fn day, pack ->
      %{table("#{day}-#{pack}", 1, 5_000, pack: "#{day}-#{pack}") | day: day}
    end

    pack = fn day, pack -> struct(Pack, id: "#{day}-#{pack}", day: day, index_offset: 500_044) end
    tables = for d <- 1..300, m <- 1..100, do: %{day.(d, 0) | measurement_id: m, id: "#{d}/#{m}"}
    packs = for d <- 1..300, do: pack.(d, 0)

    for force? <- [false, true] do
      {:reductions, before} = Process.info(self(), :reductions)
      assert pick(tables, packs, force?) == nil
      {:reductions, later} = Process.info(self(), :reductions)
      assert (later - before) / length(tables) < 60
    end

    # And a day with work is still found among them.
    more = for p <- 1..3, do: day.(77, p)
    packs = packs ++ for p <- 1..3, do: %{pack.(77, p) | index_offset: 5_044}
    assert pick(more ++ tables, packs, false) == ~w(77-1 77-2 77-3)
  end

  test "one job merges all measurements of a day, and copies what is alone", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, @options)
    points = write(db, points(@names, 1))
    {:ok, %{files: old}} = Offline.inventory(backup(db, dir, "one"))
    points = Enum.reduce(2..4, points, &(&2 ++ write(db, points(["m1", "m2", "m3"], &1))))
    assert {:ok, %{segments: 42, packs: 8}} = TempoDB.info(db)

    jobs = jobs(db, fn -> :ok = TempoDB.maintain(db) end)
    assert [{:compaction, %{files_read: 8, files_written: 2}}] = jobs
    assert {:ok, %{segments: 24, packs: 2, obsolete_files: 0}} = TempoDB.info(db)
    assert length(files(dir, "packs")) == 2
    assert files(dir, "segments") == []
    check(db, points)
    assert {:ok, %{points: 420}} = TempoDB.verify(db)

    # Those with one table have the same bytes as before.
    {:ok, %{files: new}} = Offline.inventory(backup(db, dir, "two"))
    sums = fn files -> MapSet.new(files, & &1.sha256) end
    assert MapSet.size(MapSet.intersection(sums.(old), sums.(new))) == 18

    assert jobs(db, fn -> :ok = TempoDB.maintain(db) end) == []
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, @options)
    check(db, points)
    :ok = TempoDB.close(db)
  end

  defp backup(db, dir, name) do
    path = Path.join([Path.dirname(dir), Path.basename(dir) <> "-" <> name])
    File.rm_rf!(path)
    {:ok, _} = TempoDB.backup(db, path)
    on_exit(fn -> File.rm_rf!(path) end)
    path
  end

  test "packs are merged without being asked", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, flush_interval: :infinity, compact_files: 3)
    points = Enum.flat_map(1..9, &write(db, points(@names, &1)))
    assert TestVM.eventually(fn -> match?({:ok, %{packs: 2}}, TempoDB.info(db)) end)
    check(db, points)
    assert files(dir, "segments") == []
    :ok = TempoDB.close(db)
  end

  test "a table that becomes large leaves its pack, and small ones follow it", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, @options)
    :rand.seed(:exsss, {1, 2, 3})

    wide = fn first, count ->
      for n <- first..(first + count - 1),
          do: {"wide", n, %{host: "w"}, %{n: n, text: Base.encode64(:rand.bytes(3_000))}}
    end

    others = for name <- ["a", "b"], n <- 1..10, do: {name, n, %{host: "x"}, %{n: n}}
    points = write(db, wide.(1, 100) ++ others) ++ write(db, wide.(101, 100) ++ others)
    assert files(dir, "segments") == []
    :ok = TempoDB.maintain(db)
    assert [_] = files(dir, "segments")
    assert [_] = files(dir, "packs")
    check(db, points, ["a", "b", "wide"])

    points = points ++ write(db, wide.(201, 5) ++ others)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{segments: 3, packs: 1}} = TempoDB.info(db)
    assert [_] = files(dir, "segments")
    check(db, points, ["a", "b", "wide"])
    assert jobs(db, fn -> :ok = TempoDB.maintain(db) end) == []
    :ok = TempoDB.close(db)
  end

  test "expired tables leave a pack, and its space comes back", %{tmp_dir: dir} do
    options = [clock: fn -> 5 * @day end] ++ @options
    {:ok, db} = TempoDB.open(dir, options)
    points = write(db, points(@names, 1))
    :ok = TempoDB.close(db)

    # A file can go between the two calls.
    size = fn ->
      Enum.sum(
        for path <- files(dir, "packs"), {:ok, %{size: size}} <- [File.stat(path)], do: size
      )
    end

    before = size.()

    # Four of twelve: the others are not written again by themselves.
    kept = fn count -> Map.new(Enum.take(@names, count), &{&1, {:days, 1}}) end
    auto = Keyword.put(options, :maintenance, :auto)
    {:ok, db} = TempoDB.open(dir, [measurement_retention: kept.(4)] ++ auto)
    assert TestVM.eventually(fn -> match?({:ok, %{segments: 16}}, TempoDB.info(db)) end)
    :ok = TempoDB.close(db)
    assert size.() == before

    # Nine of twelve.
    {:ok, db} = TempoDB.open(dir, [measurement_retention: kept.(9)] ++ auto)
    assert TestVM.eventually(fn -> size.() < before / 2 and length(files(dir, "packs")) == 2 end)
    assert {:ok, %{segments: 6, packs: 2}} = TempoDB.info(db)
    check(db, points, Enum.drop(@names, 9))
    for name <- Enum.take(@names, 9), do: assert(TempoDB.query(db, name) == {:ok, []})
    :ok = TempoDB.close(db)

    # When asked to, even for one.
    after_nine = size.()
    {:ok, db} = TempoDB.open(dir, [measurement_retention: kept.(10)] ++ options)
    :ok = TempoDB.maintain(db)
    assert size.() < after_nine
    check(db, points, Enum.drop(@names, 10))
    assert {:ok, %{points: 40}} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
  end

  test "points and summaries that expire together are both gone", %{tmp_dir: dir} do
    clock = :atomics.new(1, [])
    :atomics.put(clock, 1, 2 * @day)
    # The summaries are in files of their own, which come first when the database is opened.
    rollups = [{"m1", {:hours, 1}, retention: {:days, 3}}]
    options = [clock: fn -> :atomics.get(clock, 1) end, retention: {:days, 3}, rollups: rollups]
    {:ok, db} = TempoDB.open(dir, options ++ @options)
    write(db, points(["m1", "m2"], 1))
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, options ++ @options)
    assert {:ok, %{segments: 4}} = TempoDB.info(db)
    :atomics.put(clock, 1, 9 * @day)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{segments: 0, packs: 0, measurements: %{"m1" => m1}}} = TempoDB.info(db)
    assert %{flushed_points: 0, rollups: [%{days: 0}]} = m1
    assert files(dir, "{packs,rollups,segments}") == []
    :ok = TempoDB.close(db)
  end

  test "measurements that got different retentions are separated", %{tmp_dir: dir} do
    options = [clock: fn -> 5 * @day end] ++ @options
    {:ok, db} = TempoDB.open(dir, options)
    points = write(db, points(@names, 1))
    :ok = TempoDB.close(db)
    longer = %{"m1" => {:days, 20}, "m2" => {:days, 20}}
    {:ok, db} = TempoDB.open(dir, [measurement_retention: longer] ++ options)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{segments: 24, packs: 4}} = TempoDB.info(db)
    assert jobs(db, fn -> :ok = TempoDB.maintain(db) end) == []
    check(db, points)
    :ok = TempoDB.close(db)
  end

  test "rollups of a month are refreshed together, in one pack", %{tmp_dir: dir} do
    rollups = for name <- @names, do: {name, {:hours, 1}}
    {:ok, db} = TempoDB.open(dir, [rollups: rollups] ++ @options)
    points = write(db, points(@names, 1))
    jobs = jobs(db, fn -> :ok = TempoDB.maintain(db) end)
    assert [{:rollup, %{files_read: 2, files_written: 1}}] = jobs
    assert {:ok, %{rollup_files: 24}} = TempoDB.verify(db)
    assert files(dir, "rollups") == []
    assert length(files(dir, "packs")) == 3
    check(db, points)

    # Two have new points. Their old summaries are dropped, and the new ones join the others.
    points = points ++ write(db, points(["m1", "m2"], 2))
    check(db, points)
    :ok = TempoDB.maintain(db)
    assert {:ok, %{rollup_files: 24}} = TempoDB.verify(db)
    assert length(files(dir, "packs")) == 3
    check(db, points)
    :ok = TempoDB.close(db)

    # Without its points, which are gone, a summary is all there is.
    later = [clock: fn -> 9 * @day end, retention: {:days, 2}, rollups: rollups] ++ @options
    {:ok, db} = TempoDB.open(dir, later)
    :ok = TempoDB.maintain(db)
    assert length(files(dir, "packs")) == 1
    options = [aggregate: [:count, :sum], select: [:n], interval: {:hours, 6}]

    for name <- @names do
      assert TempoDB.query(db, name) == {:ok, []}
      assert TempoDB.query(db, name, options) == {:ok, Reference.query(points, name, options)}
    end

    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, Keyword.put(later, :rollups, tl(rollups)))
    :ok = TempoDB.drop_rollup(db, "m1", {:hours, 1})
    assert {:ok, []} = TempoDB.query(db, "m1", options)
    assert {:ok, %{rollup_files: 22}} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
  end

  for {operation, matches} <- [
        stage_pack: ~r{},
        append: ~r{\.pack$},
        sync: ~r{\.pack$},
        link: ~r{\.pack$},
        sync_dir: ~r{packs/}
      ] do
    test "a merge that fails at #{operation} changes nothing", %{tmp_dir: dir} do
      failing = :atomics.new(1, [])
      matches = unquote(Macro.escape(matches))

      hook = fn operation, path ->
        if operation == unquote(operation) and path =~ matches and :atomics.get(failing, 1) == 1,
          do: {:error, :eio},
          else: :ok
      end

      {:ok, db} = TempoDB.open(dir, [fault_hook: hook] ++ @options)
      points = Enum.flat_map(1..2, &write(db, points(@names, &1)))
      before = files(dir, "packs")
      :atomics.put(failing, 1, 1)
      assert {:error, {:maintenance_failed, _}} = TempoDB.maintain(db)
      assert files(dir, "packs") == before
      assert Path.wildcard(Path.join(dir, "tmp/*")) == []
      check(db, points)
      :atomics.put(failing, 1, 0)
      :ok = TempoDB.maintain(db)
      assert length(files(dir, "packs")) == 2
      check(db, points)
      :ok = TempoDB.close(db)
    end
  end

  test "a damaged table in a pack is not copied into a good one", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, @options)
    for n <- 1..2, do: write(db, points(@names, n))
    :ok = TempoDB.close(db)
    path = hd(files(dir, "packs"))
    {:ok, {_, %{index_offset: at}}} = Pack.find(path)
    whole = File.read!(path)
    <<head::binary-size(at - 1), last, rest::binary>> = whole
    File.write!(path, [head, Bitwise.bxor(last, 1), rest])
    {:ok, db} = TempoDB.open(dir, @options)

    assert {:error, {:maintenance_failed, %{reason: {:corrupt_segment, %{path: ^path}}}}} =
             TempoDB.maintain(db)

    assert path in files(dir, "packs")
    :ok = TempoDB.close(db)
  end

  # Many histories of small and large batches, compared with a list.
  for seed <- 1..4 do
    test "random history #{seed} with small and large tables", %{tmp_dir: dir} do
      :rand.seed(:exsss, {unquote(seed), 2, 3})

      options =
        [compact_files: 3, rollups: [{"m1", {:hours, 1}}, {"m2", {:hours, 1}}]] ++ @options

      {:ok, db} = TempoDB.open(dir, options)

      {db, points} =
        Enum.reduce(1..14, {db, []}, fn step, {db, points} ->
          names = Enum.take_random(@names, :rand.uniform(12))

          new =
            for name <- names, n <- 1..Enum.random([1, 5, 40]) do
              more = if step > 7 and name != "m3", do: %{"new_#{rem(step, 3)}" => n}, else: %{}
              time = Enum.random(0..1) * @day + :rand.uniform(50) * @hour / 4
              {name, trunc(time), %{host: "h#{rem(n, 3)}"}, Map.merge(%{n: n * step}, more)}
            end

          large =
            if step in [3, 9],
              do:
                for(
                  n <- 1..17_000,
                  do: {"m4", n * 1_000, %{host: "big"}, %{n: n, r: :rand.uniform()}}
                ),
              else: []

          points = points ++ write(db, new ++ large)
          if :rand.uniform(3) == 1, do: :ok = TempoDB.maintain(db)

          if :rand.uniform(5) == 1 do
            :ok = TempoDB.close(db)
            {:ok, db} = TempoDB.open(dir, options)
            {db, points}
          else
            {db, points}
          end
        end)

      there = points |> Enum.map(&elem(&1, 0)) |> Enum.uniq()
      check(db, points, there)
      :ok = TempoDB.maintain(db)
      check(db, points, there)
      {:ok, info} = TempoDB.info(db)

      assert info.segments ==
               points |> Enum.uniq_by(&{elem(&1, 0), div(elem(&1, 1), @day)}) |> length()

      assert {:ok, %{points: count}} = TempoDB.verify(db)
      assert count == length(points)
      :ok = TempoDB.close(db)
    end
  end
end

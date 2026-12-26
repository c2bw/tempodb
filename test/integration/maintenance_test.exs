defmodule TempoDB.MaintenanceTest do
  @moduledoc "Merging files, schemas that grow, and points that expire."
  use ExUnit.Case, async: true

  alias TempoDB.{Compaction, Options, Query, Reader, Reference, Segment, TestVM}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @day 86_400_000_000

  defp files(dir), do: Path.wildcard(Path.join(dir, "segments/**/*.vortex"))

  defp clock(start) do
    time = :atomics.new(1, signed: true)
    :atomics.put(time, 1, start)
    {time, fn -> :atomics.get(time, 1) end}
  end

  test "which files are merged" do
    {:ok, options} = Options.new(path: "x", compact_files: 3, compact_bytes: 1_000_000)

    segment = fn n, day, bytes ->
      struct(Segment, id: "#{n}", measurement_id: 1, day: day, bytes: bytes)
    end

    pick = fn segments, force? ->
      (Compaction.pick(segments, [], options, fn _ -> 1 end, force?) || [])
      |> Enum.map(& &1.id)
      |> Enum.sort()
    end

    # Three of one size, but not a large one with two small ones.
    small = for n <- 1..2, do: segment.(n, 0, 5_000)
    assert pick.(small, false) == []
    assert pick.([segment.(3, 0, 6_000) | small], false) == ["1", "2", "3"]
    assert pick.([segment.(3, 0, 500_000) | small], false) == []
    assert pick.([segment.(3, 1, 5_000) | small], false) == []
    assert pick.(small, true) == ["1", "2"]
    assert pick.([segment.(3, 0, 999_000) | small], true) == ["1", "2"]
    assert pick.([segment.(3, 0, 999_000), hd(small)], true) == []
    # A crowded day is merged whatever the sizes, the smallest first.
    crowd = for n <- 1..16, do: segment.(n, 0, 6_000 * Integer.pow(2, div(n, 2)))
    assert pick.(crowd, false) == ["1", "2", "3"]
  end

  test "files that are merged follow each other in time" do
    {:ok, options} = Options.new(path: "x", compact_files: 3, compact_bytes: 1_000_000)

    # Each is an hour, and `more` can say otherwise.
    segment = fn n, bytes, more ->
      times = [min_ts: n * 100, max_ts: n * 100 + 99]
      struct(Segment, [id: "#{n}", measurement_id: 1, day: 0, bytes: bytes] ++ times ++ more)
    end

    pick = fn segments, force? ->
      (Compaction.pick(Enum.shuffle(segments), [], options, fn _ -> 1 end, force?) || [])
      |> Enum.map(&String.to_integer(&1.id))
      |> Enum.sort()
    end

    # The smallest ones are at both ends of the day, with others between them.
    ends =
      for {n, bytes} <- [{1, 5_000}, {2, 6_000}, {3, 6_000}, {4, 5_500}, {5, 5_000}],
          do: segment.(n, bytes, [])

    assert pick.(ends, false) in [[1, 2, 3], [3, 4, 5]]

    # Not over a larger one, unless the day is crowded or this is asked for.
    split =
      for {n, bytes} <- [{1, 5_000}, {2, 5_000}, {3, 60_000}, {4, 5_000}],
          do: segment.(n, bytes, [])

    assert pick.(split, false) == []
    assert pick.(split, true) == [1, 2, 3]
    # What is left does not fit into one, and is left alone.
    assert pick.([segment.(1, 600_000, []), segment.(2, 600_000, [])], true) == []

    apart =
      for {n, bytes} <- [{1, 600_000}, {2, 1_500_000}, {3, 600_000}], do: segment.(n, bytes, [])

    {:ok, larger} = Options.new(path: "x", compact_files: 3, compact_bytes: 2_000_000)
    assert Compaction.pick(apart, [], larger, fn _ -> 1 end, true) == nil

    # A few late points do not change which files are next to each other.
    late = for n <- 1..5, do: segment.(n, 5_000 + 100 * n, if(n == 5, do: [min_ts: 0], else: []))
    assert pick.(tl(tl(late)), false) == [3, 4, 5]

    # Large files are not written again for each small one that comes.
    crowd = for n <- 1..16, do: segment.(n, if(n < 14, do: 300_000, else: 5_000), [])
    assert pick.(crowd, false) == [14, 15, 16]
  end

  test "after merging, a time is in one file", _ do
    {:ok, options} = Options.new(path: "x")

    merge = fn merge, segments, force? ->
      case Compaction.pick(segments, [], options, fn _ -> 1 end, force?) do
        nil ->
          segments

        inputs ->
          assert length(inputs) > 1
          {first, last} = {Enum.min_by(inputs, & &1.min_ts), Enum.max_by(inputs, & &1.max_ts)}
          bytes = inputs |> Enum.map(& &1.bytes) |> Enum.sum()
          assert bytes <= options.compact_bytes
          id = inputs |> Enum.map(& &1.id) |> Enum.max()
          new = %{first | id: id <> "m", max_ts: last.max_ts, bytes: bytes}
          merge.(merge, [new | segments -- inputs], force?)
      end
    end

    # A day with a flush each five minutes, of several sizes.
    for bytes <- [20_000, 250_000, 4_000_000] do
      segments =
        Enum.reduce(1..288, [], fn n, segments ->
          size = bytes + div(bytes * :rand.uniform(300), 1000)
          times = [min_ts: n * 300, max_ts: n * 300 + 299]
          new = struct(Segment, [id: "#{n}", measurement_id: 1, day: 0, bytes: size] ++ times)
          merge.(merge, [new | segments], false)
        end)

      # Small files are chosen without the large ones, as they can have many measurements. So where one
      # small one is left behind, a time can be in two.
      most = if bytes == 250_000, do: 2, else: 1

      for segments <- [segments, merge.(merge, segments, true)], n <- 1..288 do
        assert Enum.count(segments, &(&1.min_ts <= n * 300 and n * 300 <= &1.max_ts)) in 1..most
      end
    end
  end

  test "merging keeps every point and its order, while readers and writers go on", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, compact_files: 4)
    :rand.seed(:exsss, {1, 2, 3})

    points =
      for n <- 1..600 do
        fields = if n > 300, do: %{n: n, late: "é#{n}"}, else: %{n: n}
        {"m", :rand.uniform(50) - 25, %{host: "h#{rem(n, 3)}"}, fields}
      end

    for batch <- Enum.chunk_every(points, 60),
        do:
          (
            :ok = TempoDB.write_batch(db, Reference.entries(batch))
            :ok = TempoDB.flush(db)
          )

    wanted = Reference.query(points, "m")
    assert {:ok, ^wanted} = TempoDB.query(db, "m")
    before = files(dir)
    assert length(before) == 20

    # A stream that has read one point of the old files.
    test = self()

    reader =
      Task.async(fn ->
        Query.new("m")
        |> TempoDB.stream(db)
        |> Enum.map(fn point ->
          if !Process.put(:held, true),
            do:
              (
                send(test, :held)
                receive(do: (:go -> :ok))
              )

          point
        end)
      end)

    assert_receive :held, 5_000
    assert :ok = TempoDB.maintain(db)
    assert {:ok, ^wanted} = TempoDB.query(db, "m")
    assert {:ok, %{segments: 2, obsolete_files: obsolete}} = TempoDB.info(db)
    # The reader still has the first ones. Those between were never seen by it.
    assert obsolete >= 20
    assert before -- files(dir) == []

    send(reader.pid, :go)
    assert Task.await(reader) == wanted
    assert TestVM.eventually(fn -> length(files(dir)) == 2 end)
    assert {:ok, %{obsolete_files: 0, checkpoint: 600, last_sequence: 600}} = TempoDB.info(db)
    assert {:ok, %{points: 600, segments: 2}} = TempoDB.verify(db)
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir)
    assert {:ok, ^wanted} = TempoDB.query(db, "m")
    :ok = TempoDB.close(db)
  end

  test "small files of a day merge by themselves", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, compact_files: 4)

    for n <- 1..20,
        do:
          (
            :ok = TempoDB.write(db, "m", %{n: n}, timestamp: n)
            :ok = TempoDB.flush(db)
          )

    assert TestVM.eventually(fn -> length(files(dir)) <= 5 end)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert Enum.map(points, & &1.fields["n"]) == Enum.to_list(1..20)
    :ok = TempoDB.close(db)
  end

  test "failed maintenance leaves everything as it was", %{tmp_dir: dir} do
    {:ok, agent} = Agent.start_link(fn -> nil end)

    hook = fn operation, _ ->
      if Agent.get(agent, &(&1 == operation)), do: {:error, :enospc}, else: :ok
    end

    {:ok, db} = TempoDB.open(dir, maintenance: :manual, fault_hook: hook)

    for n <- 1..3,
        do:
          (
            :ok = TempoDB.write(db, "m", %{n: n}, timestamp: n)
            :ok = TempoDB.flush(db)
          )

    {:ok, wanted} = TempoDB.query(db, "m")
    before = files(dir)

    for operation <- [:mkdir, :stage_segment, :link, :manifest_durable, :current_staged] do
      Agent.update(agent, fn _ -> operation end)

      assert {:error, {:maintenance_failed, %{reason: {:io, %{reason: :enospc}}}}} =
               TempoDB.maintain(db)

      assert {:ok, %{health: {:degraded, %{maintenance: _}}}} = TempoDB.info(db)
      assert {:ok, ^wanted} = TempoDB.query(db, "m")
      Agent.update(agent, fn _ -> nil end)
      assert files(dir) == before
      assert File.ls!(Path.join(dir, "tmp")) -- ["current", "manifest"] == []
    end

    # Files that cannot be deleted are tried again.
    Agent.update(agent, fn _ -> :delete end)
    assert :ok = TempoDB.maintain(db)
    assert {:ok, %{obsolete_files: 3, segments: 1, health: :ok}} = TempoDB.info(db)
    Agent.update(agent, fn _ -> nil end)
    assert {:ok, ^wanted} = TempoDB.query(db, "m")
    assert TestVM.eventually(fn -> length(files(dir)) == 1 end)

    # When the outcome is unknown, the instance stops, and recovery finds one of both states.
    :ok = TempoDB.write(db, "m", %{n: 4}, timestamp: 4)
    :ok = TempoDB.flush(db)
    Agent.update(agent, fn _ -> :current_renamed end)
    assert {:error, {:unknown_outcome, _}} = TempoDB.maintain(db)
    assert TestVM.eventually(fn -> TempoDB.info(db) == {:error, :closed} end)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    assert {:ok, [_, _, _, _]} = TempoDB.query(db, "m")
    assert length(files(dir)) == 1
    :ok = TempoDB.close(db)
  end

  test "a damaged file is not merged into a good one", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)

    for n <- 1..2,
        do:
          (
            :ok = TempoDB.write(db, "m", %{n: n}, timestamp: n)
            :ok = TempoDB.flush(db)
          )

    :ok = TempoDB.close(db)
    path = hd(files(dir))
    <<first, rest::binary>> = File.read!(path)
    File.write!(path, <<Bitwise.bxor(first, 1), rest::binary>>)
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)

    assert {:error, {:maintenance_failed, %{reason: {:corrupt_segment, %{path: ^path}}}}} =
             TempoDB.maintain(db)

    assert length(files(dir)) == 2
    :ok = TempoDB.close(db)
  end

  test "three versions of a schema in files and memory", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)

    points = [
      {"m", 1, %{b: "1"}, %{m: 1}},
      {"m", 2, %{b: "1", a: "2"}, %{m: 2, a: 1.5}},
      # Two more in one batch, the second without the first's column.
      {"m", 3, %{c: "3"}, %{z: true}},
      {"m", 4, %{b: "1"}, %{m: 4, y: "y"}}
    ]

    [one, two, three, four] = Reference.entries(points)

    check = fn db ->
      assert {:ok, found} = TempoDB.query(db, "m")
      assert found == Reference.query(points, "m")

      assert Enum.map(found, & &1.tags) == [
               %{"b" => "1"},
               %{"a" => "2", "b" => "1"},
               %{"c" => "3"},
               %{"b" => "1"}
             ]

      assert hd(found).fields == %{"m" => 1, "a" => nil, "z" => nil, "y" => nil}

      for options <- [
            [tags: %{a: "2"}],
            [tags: %{b: "1"}, select: [:a]],
            [select: [:z, :m], order: :desc]
          ],
          do:
            assert(
              TempoDB.query(db, "m", options) == {:ok, Reference.query(points, "m", options)}
            )

      for aggregate <- [:count, :sum, :increase] do
        options = [aggregate: aggregate, group_by: [:a, :c], select: [:m, :a]]
        assert TempoDB.query(db, "m", options) == {:ok, Reference.query(points, "m", options)}
      end
    end

    :ok = TempoDB.write_batch(db, [one])
    :ok = TempoDB.flush(db)
    :ok = TempoDB.write_batch(db, [two])
    :ok = TempoDB.flush(db)
    :ok = TempoDB.write_batch(db, [three, four])
    check.(db)
    assert {:ok, %{measurements: %{"m" => %{version: 3}}}} = TempoDB.info(db)
    assert {:error, {:schema_conflict, %{field: "z"}}} = TempoDB.write(db, "m", %{z: 1})
    assert {:error, {:invalid_point, %{name: "new"}}} = TempoDB.write(db, "m", %{new: nil})
    assert {:ok, %{measurements: %{"m" => %{version: 3}}}} = TempoDB.info(db)

    Process.exit(db, :kill)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000, maintenance: :manual)
    check.(db)
    :ok = TempoDB.flush(db)
    check.(db)
    # A file of the first version has no such tag, so it is not even opened.
    assert {:ok, [_], %{segments_opened: 1}} = Reader.all(db, "m", tags: %{a: "2"})
    :ok = TempoDB.maintain(db)
    assert length(files(dir)) == 1
    check.(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir, schema_changes: :fixed)
    check.(db)
    assert {:error, {:schema_conflict, _}} = TempoDB.write(db, "m", %{m: 1})
    :ok = TempoDB.close(db)
  end

  test "points expire at once, for good, and their files later", %{tmp_dir: dir} do
    {time, clock} = clock(10 * @day)

    options = [
      clock: clock,
      retention: {:days, 2},
      measurement_retention: %{"audit" => :infinity},
      maintenance: :manual
    ]

    {:ok, db} = TempoDB.open(dir, options)

    for day <- 8..10,
        hour <- [0, 12],
        measurement <- ["m", "audit"],
        do:
          :ok =
            TempoDB.write(db, measurement, %{h: day * 24 + hour},
              timestamp: day * @day + hour * 3_600_000_000
            )

    hours = fn db, options ->
      {:ok, points} = TempoDB.query(db, "m", options)
      Enum.map(points, &rem(&1.fields["h"], 24 * 8))
    end

    assert hours.(db, []) == [0, 12, 24, 36, 48, 60]

    assert {:error, {:expired, %{measurement: "m", before: ~U[1970-01-09 00:00:00.000000Z]}}} =
             TempoDB.write(db, "m", %{h: 1}, timestamp: 8 * @day - 1)

    assert {:error, {:expired, %{index: 1}}} =
             TempoDB.write_batch(db, [
               {"audit", %{h: 0}, timestamp: 0},
               {"new", %{h: 0}, timestamp: 0}
             ])

    assert {:ok, %{last_sequence: 12}} = TempoDB.info(db)

    # In memory, half a day on.
    :atomics.add(time, 1, div(@day, 4))
    assert hours.(db, []) == [12, 24, 36, 48, 60]
    :ok = TempoDB.flush(db)
    assert length(files(dir)) == 6
    # The file has one point that is wanted, so it stays.
    :ok = TempoDB.maintain(db)
    assert length(files(dir)) == 6
    :atomics.add(time, 1, div(@day, 2))
    assert hours.(db, []) == [24, 36, 48, 60]
    assert hours.(db, range: {0, 9 * @day}) == []
    assert {:ok, [%{values: %{"h" => 4}}]} = TempoDB.query(db, "m", aggregate: :count)
    :ok = TempoDB.maintain(db)
    assert length(files(dir)) == 5
    refute File.exists?(Path.join(dir, "segments/m000001/1970-01-09"))

    # A clock that goes back, and an option that changes, bring nothing back.
    :atomics.put(time, 1, 9 * @day)
    assert hours.(db, []) == [24, 36, 48, 60]
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, clock: clock, maintenance: :manual)
    assert hours.(db, []) == [24, 36, 48, 60]
    assert {:error, {:expired, _}} = TempoDB.write(db, "m", %{h: 1}, timestamp: 8 * @day)
    assert {:ok, [_, _, _, _, _, _]} = TempoDB.query(db, "audit")
    :ok = TempoDB.close(db)

    # Everything expires. The measurement, its schema and the numbering stay.
    :atomics.put(time, 1, 100 * @day)
    {:ok, db} = TempoDB.open(dir, options)
    :ok = TempoDB.maintain(db)
    assert {:ok, []} = TempoDB.query(db, "m")
    assert {:ok, nil} = TempoDB.latest(db, "m")
    assert {:ok, []} = TempoDB.query(db, "m", aggregate: :sum)
    assert Path.wildcard(Path.join(dir, "segments/m000001/*")) == []

    assert {:error, {:schema_conflict, _}} =
             TempoDB.write(db, "m", %{h: "x"}, timestamp: 100 * @day)

    assert {:ok, %{last_sequence: 12, checkpoint: 12}} = TempoDB.info(db)
    :ok = TempoDB.write(db, "m", %{h: 1}, timestamp: 100 * @day)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, options)
    assert {:ok, [_]} = TempoDB.query(db, "m")
    assert {:ok, %{last_sequence: 13}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "points that expired in the log do not come back", %{tmp_dir: dir} do
    {time, clock} = clock(10 * @day)
    options = [clock: clock, retention: {:days, 1}, maintenance: :manual]
    {:ok, db} = TempoDB.open(dir, options)
    :ok = TempoDB.write(db, "m", %{n: 1}, timestamp: 10 * @day)
    Process.exit(db, :kill)
    :atomics.put(time, 1, 12 * @day)
    {:ok, db} = TempoDB.open(dir, [lock_timeout: 5_000] ++ options)
    assert {:ok, %{recovery: %{replayed_points: 1}}} = TempoDB.info(db)
    assert {:ok, []} = TempoDB.query(db, "m")
    :ok = TempoDB.maintain(db)
    assert files(dir) == []
    :ok = TempoDB.close(db)
  end

  test "expire deletes old files without flushing active points or compacting", %{tmp_dir: dir} do
    {time, clock} = clock(10 * @day)
    options = [clock: clock, retention: {:days, 2}, maintenance: :manual]
    {:ok, db} = TempoDB.open(dir, options)

    for day <- [8, 9, 10] do
      :ok = TempoDB.write(db, "m", %{v: day}, timestamp: day * @day)
      :ok = TempoDB.flush(db)
    end

    # Two segments on day 10 (would be merged by maintain, left alone by expire).
    :ok = TempoDB.write(db, "m", %{v: 11}, timestamp: 10 * @day + 1)
    :ok = TempoDB.flush(db)
    assert length(files(dir)) == 4

    # An unflushed point in memory.
    :ok = TempoDB.write(db, "m", %{v: 12}, timestamp: 10 * @day + 2)
    {:ok, %{checkpoint: before_cp, last_sequence: 5}} = TempoDB.info(db)
    assert before_cp == 4

    # Advance clock so day 8 expires.
    :atomics.put(time, 1, 11 * @day)
    assert :ok = TempoDB.expire(db)
    assert length(files(dir)) == 3
    {:ok, %{checkpoint: ^before_cp, last_sequence: 5}} = TempoDB.info(db)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert Enum.map(points, & &1.fields["v"]) == [9, 10, 11, 12]
    :ok = TempoDB.close(db)
  end

  test "a reader that takes too long loses its snapshot, and nobody else does", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, max_read_time: 200, maintenance: :manual)
    # Two files of different days, so that the second is not open yet.
    for n <- 0..1,
        do:
          (
            :ok = TempoDB.write(db, "m", %{n: n}, timestamp: n * @day)
            :ok = TempoDB.flush(db)
          )

    for n <- 0..1,
        do:
          (
            :ok = TempoDB.write(db, "m", %{n: n}, timestamp: n * @day + 1)
            :ok = TempoDB.flush(db)
          )

    slow = fn before ->
      Query.new("m")
      |> TempoDB.stream(db)
      |> Enum.each(fn _ -> if !Process.put(:slept, true), do: before.() end)
    end

    assert_raise TempoDB.Error, ~r/snapshot_expired/, fn ->
      slow.(fn ->
        Process.sleep(300)
        :ok = TempoDB.maintain(db)
        assert length(files(dir)) == 2
      end)
    end

    assert {:ok, %{active_readers: 0, obsolete_files: 0}} = TempoDB.info(db)
    assert {:ok, [_, _, _, _]} = TempoDB.query(db, "m")
    :ok = TempoDB.close(db)
  end
end

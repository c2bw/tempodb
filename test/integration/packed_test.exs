defmodule TempoDB.PackedTest do
  @moduledoc "Databases with many measurements, whose small tables share files."
  use ExUnit.Case, async: true

  alias TempoDB.{Offline, Pack, Reference, TestVM}
  alias TempoDB.Storage.{Layout, Manifest}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @day 86_400_000_000
  @names for n <- 1..12, do: "m#{n}"
  @options [maintenance: :manual, flush_interval: :infinity]

  defp files(dir, kind), do: dir |> Path.join("#{kind}/**/*.*") |> Path.wildcard() |> Enum.sort()

  # Points of some measurements over two days. Each measurement has a field of its own.
  defp points(names, count, first \\ 0) do
    for {name, m} <- Enum.with_index(names), n <- first..(first + count - 1) do
      tags = if rem(n, 5) == 0, do: %{}, else: %{host: "h#{rem(n, 3)}"}
      value = Enum.at([n / 4, n * m, "é#{n}", rem(n, 2) == 0], rem(m, 4))
      {name, n * div(2 * @day, 100), tags, %{"value_#{name}" => value, n: n}}
    end
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 5_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))
  end

  defp check(db, points, names \\ @names) do
    for name <- names do
      assert TempoDB.query(db, name) == {:ok, Reference.query(points, name)}

      for options <- [
            [order: :desc, limit: 7],
            [tags: %{host: "h1"}, range: {@day - 5, 2 * @day}],
            [aggregate: [:count, :sum], select: [:n], interval: {:hours, 6}, group_by: [:host]]
          ] do
        assert TempoDB.query(db, name, options) == {:ok, Reference.query(points, name, options)}
      end

      assert TempoDB.latest(db, name) == {:ok, Reference.latest(points, name)}
    end
  end

  defp filled(dir, options \\ []) do
    {:ok, db} = TempoDB.open(dir, options ++ @options)
    points = points(@names, 100)
    write(db, points)
    :ok = TempoDB.flush(db)
    {db, points}
  end

  test "small tables of a day share a file, and answer as before", %{tmp_dir: dir} do
    {db, points} = filled(dir)
    assert [_, _] = files(dir, "packs")
    assert files(dir, "segments") == []

    assert {:ok, %{segments: 24, packs: 2, segment_bytes: bytes}} = TempoDB.info(db)
    assert bytes == dir |> files("packs") |> Enum.map(&File.stat!(&1).size) |> Enum.sum()
    check(db, points)

    chart = [select: [:n], tags: %{host: "h1"}, downsample: :lttb, resolution: {:points, 10}]
    assert {:ok, [_ | _] = drawn} = TempoDB.query(db, "m1", chart)
    assert length(drawn) <= 10

    # With points in memory beside them, and in a second pack.
    more = points(@names, 20, 60)
    write(db, more)
    check(db, points ++ more)
    :ok = TempoDB.flush(db)
    assert {:ok, %{packs: packs}} = TempoDB.info(db)
    assert packs > 2
    check(db, points ++ more)
    assert {:ok, %{points: 1_440}} = TempoDB.verify(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir, @options)
    assert {:ok, %{packs: ^packs, recovery: %{unknown_files: 0}}} = TempoDB.info(db)
    check(db, points ++ more)
    :ok = TempoDB.close(db)
  end

  test "a table that is alone or large has its own file", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, @options)
    alone = for n <- 1..10, do: {"alone", 5 * @day + n, %{}, %{n: n}}
    large = for n <- 1..17_000, do: {"large", n, %{}, %{n: n}}
    small = for name <- ["a", "b"], n <- 1..10, do: {name, n, %{}, %{n: n}}
    # Few rows, but over the limit for bytes, as nothing repeats in them.
    :rand.seed(:exsss, {1, 2, 3})
    wide = for n <- 1..300, do: {"wide", n, %{}, %{n: n, text: Base.encode64(:rand.bytes(3_000))}}
    write(db, alone ++ large ++ small ++ wide)
    :ok = TempoDB.flush(db)
    assert [_] = files(dir, "packs")
    assert [_, _, _] = files(dir, "segments")
    assert {:ok, %{segments: 5, packs: 1}} = TempoDB.info(db)

    for {name, wanted} <- [{"alone", 10}, {"large", 17_000}, {"wide", 300}, {"a", 10}, {"b", 10}] do
      options = [aggregate: :count, select: [:n]]
      assert {:ok, [%{values: %{"n" => ^wanted}}]} = TempoDB.query(db, name, options)
    end

    :ok = TempoDB.close(db)
  end

  test "measurements that are kept for different times do not share a file", %{tmp_dir: dir} do
    now = 3 * @day
    clock = :atomics.new(1, [])
    :atomics.put(clock, 1, now)

    options = [
      clock: fn -> :atomics.get(clock, 1) end,
      retention: {:days, 30},
      measurement_retention: %{"m1" => {:days, 5}, "m2" => {:days, 5}, "m3" => :infinity}
    ]

    {db, points} = filled(dir, options)
    # For each day one of m1 and m2, one of the nine others, and m3 is alone.
    assert length(files(dir, "packs")) == 4
    assert length(files(dir, "segments")) == 2
    check(db, points)

    # The packs of m1 and m2 go with them.
    :atomics.put(clock, 1, now + 4 * @day)
    :ok = TempoDB.maintain(db)
    assert length(files(dir, "packs")) == 2
    assert {:ok, []} = TempoDB.query(db, "m1")
    check(db, points, @names -- ["m1", "m2"])
    :ok = TempoDB.close(db)
  end

  test "merges and expiry take tables out of packs, and the pack goes last", %{tmp_dir: dir} do
    {db, points} = filled(dir)
    more = points(["m1", "m2"], 50)
    write(db, more)
    :ok = TempoDB.flush(db)
    before = files(dir, "packs")

    # A stream that has read one point of the old tables.
    {:suspended, [first], resume} =
      "m1"
      |> TempoDB.Query.new()
      |> TempoDB.stream(db)
      |> Enumerable.reduce({:cont, []}, &{:suspend, [&1 | &2]})

    :ok = TempoDB.maintain(db)
    check(db, points ++ more)
    assert {:ok, %{points: 1_300}} = TempoDB.verify(db)
    # One table for each measurement and day.
    assert {:ok, %{segments: 24}} = TempoDB.info(db)

    # The files that it needs are still there, and it gets the rest.
    assert before -- files(dir, "packs") == []

    finish = fn
      finish, {:suspended, all, resume} -> finish.(finish, resume.({:cont, all}))
      _, {_, all} -> Enum.reverse(all)
    end

    assert [^first | _] = all = finish.(finish, resume.({:cont, [first]}))
    assert {:ok, all} == TempoDB.query(db, "m1")
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir, @options)
    check(db, points ++ more)
    assert {:ok, %{recovery: %{unknown_files: 0, removed_segments: 0}}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "damage is found, names the pack, and leaves the others alone", %{tmp_dir: tmp} do
    dir = Path.join(tmp, "db")
    {db, points} = filled(dir)
    :ok = TempoDB.close(db)
    {:ok, manifest} = Manifest.load(dir)
    [table] = Enum.filter(manifest.segments, &(&1.day == 0 and &1.measurement_id == 1))
    path = Layout.segment(dir, table)
    whole = File.read!(path)

    flip =
      &(binary_part(whole, 0, &1) <>
          <<Bitwise.bxor(:binary.at(whole, &1), 1)>> <>
          binary_part(whole, &1 + 1, byte_size(whole) - &1 - 1))

    # In a table: only that one.
    File.write!(path, flip.(table.offset + 30))
    schema = Enum.find(manifest.schemas, &(&1.id == 1))
    {:ok, db} = TempoDB.open(dir, @options)
    damaged = {:corrupt_segment, %{segment: table.id, path: path, reason: :checksum}}
    assert TempoDB.query(db, schema.measurement) == {:error, damaged}
    assert TempoDB.verify(db) == {:error, damaged}
    check(db, points, @names -- [schema.measurement])
    :ok = TempoDB.close(db)
    assert Offline.verify(dir) == {:error, {:damaged, %{problems: [damaged]}}}

    saved = Path.join(tmp, "saved")
    assert {:ok, %{points: 1_150, lost: lost}} = Offline.salvage(dir, saved)
    assert %{points: 50, files: [^damaged]} = lost
    {:ok, db} = TempoDB.open(saved, @options)
    check(db, points, @names -- [schema.measurement])
    left = Enum.reject(points, &(elem(&1, 1) < @day))
    check(db, left, [schema.measurement])
    :ok = TempoDB.close(db)

    # In the index: all tables of the day. The other day can be saved.
    [%{index_offset: at}] = Enum.filter(manifest.packs, &(&1.day == 0))
    File.write!(path, flip.(at + 40))
    assert {:error, {:corrupt_segment, %{path: ^path}}} = TempoDB.open(dir)
    assert {:error, {:damaged, %{problems: [{:corrupt_segment, _}]}}} = Offline.verify(dir)
    saved = Path.join(tmp, "saved-2")
    assert {:ok, %{points: 600, lost: %{files: [_]}}} = Offline.salvage(dir, saved)
    {:ok, db} = TempoDB.open(saved, @options)
    check(db, left)
    :ok = TempoDB.close(db)

    File.rm!(path)
    assert {:error, {:corrupt_segment, %{reason: :enoent}}} = TempoDB.open(dir)
  end

  test "a pack that was cut off is found everywhere, and the other day can be saved", %{
    tmp_dir: tmp
  } do
    dir = Path.join(tmp, "db")
    {db, points} = filled(dir)
    :ok = TempoDB.close(db)
    [path, _] = files(dir, "packs")
    whole = File.read!(path)

    for size <- [0, 20, 5_000, byte_size(whole) - 60, byte_size(whole) - 1] do
      File.write!(path, binary_part(whole, 0, size))
      damaged = {:error, {:corrupt_segment, %{path: path, reason: {:size, size}}}}
      {:error, {:corrupt_segment, open}} = TempoDB.open(dir)
      assert {:error, {:corrupt_segment, Map.take(open, [:path, :reason])}} == damaged
      assert {:error, {:damaged, %{problems: [{:corrupt_segment, ^open}]}}} = Offline.verify(dir)
      saved = Path.join(tmp, "saved-#{size}")
      assert {:ok, %{points: 600, lost: %{files: [_]}}} = Offline.salvage(dir, saved)
      {:ok, db} = TempoDB.open(saved, @options)
      check(db, Enum.reject(points, &(elem(&1, 1) < @day)))
      :ok = TempoDB.close(db)
      # Nothing was changed in the damaged one.
      assert File.stat!(path).size == size
    end

    File.write!(path, whole)
    assert {:ok, %{points: 1_200}} = Offline.verify(dir)
  end

  test "backups have the packs, also with dropped tables", %{tmp_dir: dir} do
    path = Path.join(dir, "db")
    {db, points} = filled(path)
    more = points(["m1"], 50)
    write(db, more)
    :ok = TempoDB.maintain(db)
    backup = Path.join(dir, "backup")
    assert {:ok, %{points: 1_250, segments: 24}} = TempoDB.backup(db, backup)
    :ok = TempoDB.close(db)
    assert {:ok, %{points: 1_250}} = Offline.verify(backup)

    assert {:ok, %{files: files}} = Offline.inventory(backup)
    packed = Enum.filter(files, & &1.offset)
    assert packed != []

    for %{path: file, offset: offset, bytes: bytes, sha256: sum} <- packed do
      part = binary_part(File.read!(Path.join(backup, file)), offset, bytes)
      assert Base.encode16(:crypto.hash(:sha256, part), case: :lower) == sum
      assert Vortex.read!({:binary, part}) |> Vortex.Array.length() > 0
    end

    restored = Path.join(dir, "restored")
    assert {:ok, _} = TempoDB.restore(backup, restored)
    {:ok, db} = TempoDB.open(restored, @options)
    check(db, points ++ more)
    :ok = TempoDB.close(db)

    # Damage in a table that counts is an error. What was dropped does not matter.
    [file | _] = files(backup, "packs")
    {:ok, {_, %{index_offset: at}}} = Pack.find(file)
    whole = File.read!(file)
    tail = binary_part(whole, at, byte_size(whole) - at)
    changed = Bitwise.bxor(:binary.at(whole, at - 1), 1)
    File.write!(file, [binary_part(whole, 0, at - 1), changed, tail])

    assert {:error, {:corrupt_segment, %{path: ^file}}} =
             TempoDB.restore(backup, Path.join(dir, "x"))

    refute File.exists?(Path.join(dir, "x"))
  end

  test "packs that a crash left behind go, and those of others stay", %{tmp_dir: dir} do
    {db, points} = filled(dir)
    :ok = TempoDB.close(db)
    [one, _] = files(dir, "packs")
    {:ok, {database, _}} = Pack.owner(one)
    disk = %TempoDB.Storage.Disk{}
    {:ok, %{segments: [table | _]}} = Manifest.load(dir)

    for {id, owner} <- [
          {String.duplicate("a", 32), database},
          {String.duplicate("b", 32), <<0::128>>}
        ] do
      {:ok, bytes} = Pack.read(one, table)
      {:ok, writer} = Pack.create(disk, Path.join(Path.dirname(one), id <> ".pack"), owner, id, 0)
      {:ok, writer} = Pack.append(writer, table, bytes)
      {:ok, _, _} = Pack.finish(writer)
    end

    {:ok, db} = TempoDB.open(dir, @options)
    assert {:ok, %{recovery: %{removed_segments: 1, unknown_files: 1}}} = TempoDB.info(db)
    check(db, points)
    :ok = TempoDB.close(db)
    assert length(files(dir, "packs")) == 3
  end

  for {operation, matches} <- [
        stage_pack: ~r{},
        append: ~r{\.pack$},
        sync: ~r{\.pack$},
        mkdir: ~r{packs/},
        link: ~r{\.pack$},
        sync_dir: ~r{packs/}
      ] do
    test "a flush that fails at #{operation} of a pack loses nothing", %{tmp_dir: dir} do
      left = :atomics.new(1, [])

      hook = fn operation, path ->
        matches = unquote(Macro.escape(matches))

        if operation == unquote(operation) and path =~ matches and
             :atomics.sub_get(left, 1, 1) >= 0,
           do: {:error, :enospc},
           else: :ok
      end

      {:ok, db} = TempoDB.open(dir, [fault_hook: hook] ++ @options)
      points = points(@names, 100)
      write(db, points)
      :atomics.put(left, 1, 1)
      assert {:error, {:flush_failed, _}} = TempoDB.flush(db)
      check(db, points, ["m1", "m12"])
      assert TestVM.eventually(fn -> match?({:ok, %{health: :ok}}, TempoDB.info(db)) end)
      :ok = TempoDB.flush(db)
      check(db, points)
      assert {:ok, %{points: 1_200}} = TempoDB.verify(db)
      assert length(files(dir, "packs")) == 2
      assert File.ls!(Path.join(dir, "tmp")) == []
      :ok = TempoDB.close(db)
    end
  end
end

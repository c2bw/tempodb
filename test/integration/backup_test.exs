defmodule TempoDB.BackupTest do
  use ExUnit.Case, async: true

  alias TempoDB.{Offline, Reader, Reference, TestVM}
  alias TempoDB.Storage.{Disk, Manifest}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @hour 3_600_000_000
  @day 24 * @hour
  @start 20_000 * @day

  # Points of three days, some late, some without a host.
  defp points(from, to) do
    for n <- from..to do
      tags = if rem(n, 7) == 0, do: %{}, else: %{host: "h#{rem(n, 3)}"}
      {"cpu", @start + rem(n * 7919, 72) * @hour + n, tags, %{n: n, usage: n / 8}}
    end
  end

  defp write(db, points) do
    :ok = TempoDB.write_batch(db, Reference.entries(points))
    points
  end

  defp options, do: [maintenance: :manual, rollups: [{"cpu", {:hours, 1}}]]

  # A database with files, a rollup and points that are only in the log.
  defp database(dir) do
    {:ok, db} = TempoDB.open(dir, options())
    one = write(db, points(1, 200))
    :ok = TempoDB.maintain(db)
    two = write(db, points(201, 300))
    :ok = TempoDB.flush(db)
    {db, one ++ two}
  end

  @queries [
    [],
    [tags: %{host: "h1"}, order: :desc],
    [
      aggregate: [:count, :sum, :min, :max],
      interval: {:hours, 6},
      group_by: [:host],
      select: [:n]
    ]
  ]

  defp check(db, points) do
    for query <- @queries,
        do:
          assert(TempoDB.query(db, "cpu", query) == {:ok, Reference.query(points, "cpu", query)})
  end

  # Everything in a directory, with its contents.
  defp tree(dir) do
    for path <- [dir | Path.wildcard(Path.join(dir, "**"), match_dot: true)], into: %{} do
      content =
        if File.regular?(path), do: :crypto.hash(:sha256, File.read!(path)), else: :directory

      {path, content}
    end
  end

  defp file(dir, pattern), do: dir |> Path.join(pattern) |> Path.wildcard() |> hd()

  defp flip(path) do
    bytes = File.read!(path)
    at = div(byte_size(bytes), 2)
    {head, <<byte, rest::binary>>} = :erlang.split_binary(bytes, at)
    File.chmod!(path, 0o644)
    File.write!(path, [head, Bitwise.bxor(byte, 1), rest])
  end

  test "a backup under writes and maintenance has a whole prefix of the batches", %{tmp_dir: dir} do
    {db, points} = database(Path.join(dir, "db"))
    test = self()

    # Batches of ten, flushes and merges that delete files, for as long as the backups take.
    writer =
      Task.async(fn ->
        Stream.iterate(301, &(&1 + 10))
        |> Enum.reduce_while([], fn n, done ->
          batch = write(db, points(n, n + 9))
          if rem(n, 50) == 1, do: :ok = TempoDB.maintain(db)
          send(test, :wrote)

          receive do
            :stop -> {:halt, done ++ batch}
          after
            0 -> {:cont, done ++ batch}
          end
        end)
      end)

    backups =
      for n <- 1..5 do
        assert_receive :wrote, 5_000
        path = Path.join(dir, "backup-#{n}")
        assert {:ok, %{path: ^path} = made} = TempoDB.backup(db, path)
        made
      end

    send(writer.pid, :stop)
    points = points ++ Task.await(writer)
    check(db, points)
    :ok = TempoDB.close(db)
    # The source is gone.
    File.rm_rf!(Path.join(dir, "db"))

    for made <- backups do
      assert rem(made.sequence, 10) == 0 and made.points == made.sequence
      before = tree(made.path)
      assert {:error, {:is_backup, _}} = TempoDB.open(made.path)
      assert {:ok, %{sequence: sequence, points_in_log: 0}} = Offline.verify(made.path)
      assert sequence == made.sequence
      restored = made.path <> "-restored"
      assert {:ok, %{sequence: ^sequence}} = TempoDB.restore(made.path, restored)
      assert tree(made.path) == before

      {:ok, db} = TempoDB.open(restored, options())
      expected = Enum.take(points, sequence)
      check(db, expected)
      # It works on, without touching the backup.
      more = write(db, points(100_001, 100_010))
      :ok = TempoDB.maintain(db)
      check(db, expected ++ more)
      :ok = TempoDB.close(db)
      assert tree(made.path) == before
    end

    sequences = Enum.map(backups, & &1.sequence)
    assert sequences == Enum.sort(sequences)
    assert Path.wildcard(Path.join(dir, "*.partial-*")) == []
  end

  test "a failure at any step leaves nothing behind, and no half of a copy", %{tmp_dir: dir} do
    {db, points} = database(Path.join(dir, "db"))
    :ok = TempoDB.close(db)
    # Steps count only in this process, so those of the instance are left alone.
    test = self()
    steps = :counters.new(1, [])
    fail_at = :counters.new(1, [])

    hook = fn _, _ ->
      if self() == test do
        :counters.add(steps, 1, 1)
        if :counters.get(steps, 1) == :counters.get(fail_at, 1), do: {:error, :eio}, else: :ok
      else
        :ok
      end
    end

    {:ok, db} = TempoDB.open(Path.join(dir, "db"), [fault_hook: hook] ++ options())

    try_all = fn copy ->
      attempt = fn n, name ->
        :counters.put(steps, 1, 0)
        :counters.put(fail_at, 1, n)
        copy.(Path.join(dir, name))
      end

      assert {:ok, _} = attempt.(0, "whole")
      count = :counters.get(steps, 1)
      assert count > 50

      for n <- 1..count do
        name = "try-#{n}"
        path = Path.join(dir, name)
        assert {:error, {:io, %{reason: :eio}}} = attempt.(n, name)
        # Only the last step comes after the rename, and then all of it is there.
        assert File.exists?(path) == (n == count)
        if n == count, do: assert({:ok, %{points: 300}} = Offline.verify(path))
        File.rm_rf!(path)
      end

      assert Path.wildcard(Path.join(dir, "*.partial-*")) == []
      Path.join(dir, "whole")
    end

    backup = try_all.(&TempoDB.backup(db, &1))
    File.rename!(backup, Path.join(dir, "backup"))
    check(db, points)
    restored = try_all.(&TempoDB.Backup.restore(Path.join(dir, "backup"), &1, %Disk{hook: hook}))
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(restored, options())
    check(db, points)
    :ok = TempoDB.close(db)
  end

  test "damaged backups are refused, and destinations that are in use", %{tmp_dir: dir} do
    {db, _} = database(Path.join(dir, "db"))
    backup = Path.join(dir, "backup")
    {:ok, _} = TempoDB.backup(db, backup)

    for path <- [backup, Path.join(dir, "db"), Path.join(dir, "db/tmp/x"), nil],
        do: assert({:error, {:invalid_destination, _}} = TempoDB.backup(db, path))

    # An empty one is fine.
    File.mkdir_p!(Path.join(dir, "empty"))
    assert {:ok, _} = TempoDB.backup(db, Path.join(dir, "empty"))
    :ok = TempoDB.close(db)

    assert {:error, {:not_a_backup, _}} =
             TempoDB.restore(Path.join(dir, "db"), Path.join(dir, "new"))

    assert {:error, {:invalid_destination, _}} = TempoDB.restore(backup, Path.join(dir, "db"))
    assert {:error, _} = TempoDB.restore(Path.join(dir, "none"), Path.join(dir, "new"))

    damages = [
      &flip(file(&1, "segments/**/*.vortex")),
      # The summaries of all days share a file.
      &flip(file(&1, "packs/**/*.pack")),
      &flip(file(&1, "manifests/*")),
      &flip(file(&1, "CURRENT")),
      &File.rm!(file(&1, "segments/**/*.vortex")),
      &File.rm!(file(&1, "VERSION")),
      &File.rm!(file(&1, "CURRENT")),
      &File.rm_rf!(file(&1, "packs")),
      &File.write!(file(&1, "BACKUP"), "x"),
      &File.write!(file(&1, "VERSION"), "tempodb-storage 2\n"),
      fn copy ->
        path = file(copy, "segments/**/*.vortex")
        File.rename!(path, Path.join(dir, "elsewhere"))
        File.ln_s!(Path.join(dir, "elsewhere"), path)
      end
    ]

    for {damage, n} <- Enum.with_index(damages) do
      copy = Path.join(dir, "copy-#{n}")
      File.cp_r!(backup, copy)
      damage.(copy)
      assert {:error, _} = TempoDB.restore(copy, Path.join(dir, "new")), "damage #{n}"
      assert {:error, _} = Offline.verify(copy), "damage #{n}"
      refute File.exists?(Path.join(dir, "new"))
    end

    assert Path.wildcard(Path.join(dir, "*.partial-*")) == []
  end

  test "offline tools only read, and list every problem", %{tmp_dir: dir} do
    path = Path.join(dir, "db")
    # Killed, so that there are points in the log only.
    script = """
    {:ok, db} = TempoDB.open(hd(System.argv()), maintenance: :manual)
    for n <- 1..3 do
      :ok = TempoDB.write(db, "cpu", %{n: n}, tags: %{host: "a"}, timestamp: n * 86_400_000_000)
      if n < 3, do: :ok = TempoDB.flush(db)
    end
    :ok = TempoDB.write(db, "new", %{x: 1.5}, timestamp: 1)
    IO.puts("DONE")
    Process.sleep(:infinity)
    """

    vm = TestVM.start(script, [path])
    {:ok, _, _} = TestVM.await_line(vm, "DONE")
    assert {:error, :already_open} = Offline.verify(path)
    assert {:error, :already_open} = Offline.salvage(path, Path.join(dir, "new"))
    :ok = TestVM.kill(vm)
    assert TestVM.eventually(fn -> Offline.verify(path) != {:error, :already_open} end)

    [log] = Path.wildcard(Path.join(path, "wal/*"))
    whole = File.read!(log)
    File.write!(log, whole <> "TPF1 cut")
    before = tree(path)

    assert {:ok, inventory} = Offline.inventory(path)
    assert %{version: 3, kind: :database, sequence: 4, files: [file, _]} = inventory
    assert inventory.log == %{points: 2, unfinished_bytes: 8, error: nil}
    assert %{measurement: "cpu", rows: 1, rollup_interval_us: nil} = file
    assert File.regular?(Path.join(path, file.path))

    assert %{
             "cpu" => %{points_in_files: 2, first: ~U[1970-01-02 00:00:00.000000Z]},
             "new" => %{points_in_files: 0, first: nil, fields: %{"x" => :float64}}
           } = inventory.measurements

    assert {:ok, %{points: 4, points_in_log: 2, sequence: 4, unfinished_bytes: 8}} =
             Offline.verify(path)

    assert tree(path) == before

    # Both files and the log: the second frame after the checkpoint.
    [one, two] = Path.wildcard(Path.join(path, "segments/**/*.vortex"))
    flip(one)
    File.rm!(two)
    size = byte_size(whole)
    File.write!(log, binary_part(whole, 0, size - 1) <> <<Bitwise.bxor(:binary.last(whole), 1)>>)
    before = tree(path)

    assert {:error, {:damaged, %{problems: problems}}} = Offline.verify(path)

    assert [
             {:corrupt_segment, %{path: ^one}},
             {:corrupt_segment, %{path: ^two}},
             {:corrupt_wal, _}
           ] =
             problems

    # What is whole can be saved, and the rest is named.
    assert {:ok, %{points: 1, sequence: 3, lost: lost}} =
             Offline.salvage(path, Path.join(dir, "saved"))

    assert %{points: 2, files: [_, _], log: {:corrupt_wal, _}, manifest: nil} = lost
    assert tree(path) == before
    {:ok, db} = TempoDB.open(Path.join(dir, "saved"))
    assert {:ok, [%{fields: %{"n" => 3}}]} = TempoDB.query(db, "cpu")
    assert {:error, :unknown_measurement} = TempoDB.query(db, "new")
    :ok = TempoDB.write(db, "cpu", %{n: 4}, timestamp: 0)
    :ok = TempoDB.close(db)
    assert {:error, {:invalid_destination, _}} = Offline.salvage(path, Path.join(dir, "saved"))
  end

  test "salvage without damage, without CURRENT, and without any manifest", %{tmp_dir: dir} do
    path = Path.join(dir, "db")
    {db, points} = database(path)
    :ok = TempoDB.close(db)

    assert {:ok, %{points: 300, lost: %{points: 0, files: [], log: nil, manifest: nil}}} =
             Offline.salvage(path, Path.join(dir, "one"))

    File.rm!(Path.join(path, "CURRENT"))
    assert {:error, {:corrupt_root, _}} = TempoDB.open(path)

    assert {:ok, %{points: 300, lost: %{manifest: {:corrupt_root, _}, files: []}}} =
             Offline.salvage(path, Path.join(dir, "two"))

    {:ok, db} = TempoDB.open(Path.join(dir, "two"), options())
    check(db, points)
    :ok = TempoDB.close(db)

    path |> Path.join("manifests/*") |> Path.wildcard() |> Enum.each(&File.rm!/1)
    assert {:error, {:corrupt_root, _}} = Offline.salvage(path, Path.join(dir, "three"))
    refute File.exists?(Path.join(dir, "three"))
  end

  test "sets of tag values never hide a point, through flushes and merges", %{tmp_dir: dir} do
    :rand.seed(:exsss, {5, 5, 5})
    path = Path.join(dir, "db")
    {:ok, db} = TempoDB.open(path, options())
    long = String.duplicate("x", 300)

    # Tags with few values, with too many, with long ones, and one that only some files have.
    points =
      for round <- 1..8, reduce: [] do
        points ->
          batch =
            for n <- 1..60 do
              tags =
                %{few: Enum.random(["", "é", "a#{round}"]), many: "m#{:rand.uniform(500)}"}
                |> then(&if(round > 4, do: Map.put(&1, :late, "l#{round}"), else: &1))
                |> then(&if(:rand.uniform(4) == 1, do: Map.delete(&1, :few), else: &1))
                |> Map.put(:long, "#{:rand.uniform(3)}#{long}")

              {"cpu", @start + :rand.uniform(3 * @day), tags, %{n: n}}
            end

          write(db, batch)
          :ok = if rem(round, 3) == 0, do: TempoDB.maintain(db), else: TempoDB.flush(db)
          points ++ batch
      end

    values = %{
      few: ["", "é", "none"] ++ for(n <- 1..8, do: "a#{n}"),
      many: ["m1", "m2", "m3", "none"],
      long: ["1" <> long, "9" <> long],
      late: ["l4", "l5", "l8"]
    }

    compare = fn ->
      for {tag, values} <- values, value <- values, reduce: 0 do
        pruned ->
          options = [tags: %{tag => value}]
          wanted = Reference.query(points, "cpu", options)
          assert {:ok, ^wanted, stats} = Reader.all(db, "cpu", options)
          aggregate = [aggregate: :count, interval: {:hours, 1}, select: [:n]] ++ options

          for rollups <- [true, false] do
            assert TempoDB.query(db, "cpu", [rollups: rollups] ++ aggregate) ==
                     {:ok, Reference.query(points, "cpu", aggregate)}
          end

          if value == "none" and tag == :few, do: assert(stats.segments_opened == 0)
          pruned + stats.segments_pruned
      end
    end

    before = compare.()
    assert before > 20
    :ok = TempoDB.maintain(db)
    compare.()
    assert {:ok, _} = TempoDB.verify(db)
    :ok = TempoDB.close(db)

    # Verification compares the sets with the files.
    {:ok, manifest} = Manifest.load(path)
    [first | rest] = manifest.segments
    [_ | sets] = first.tag_sets
    wrong = %{manifest | segments: [%{first | tag_sets: [["other"] | sets]} | rest]}
    :ok = Manifest.commit(%Disk{}, path, %{wrong | generation: manifest.generation + 1})

    assert {:error, {:damaged, %{problems: [{:corrupt_segment, %{reason: :tag_sets}}]}}} =
             Offline.verify(path)
  end
end

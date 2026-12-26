defmodule TempoDB.RecoveryTest do
  @moduledoc "Damaged and unusual directories. Nothing may be repaired or left out silently."
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  alias TempoDB.Storage.{Layout, WAL}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @day 86_400_000_000

  setup %{tmp_dir: tmp}, do: {:ok, dir: Path.join(tmp, "db")}

  defp put(db, time, value),
    do: TempoDB.write(db, "m", %{v: value}, tags: %{t: "x"}, timestamp: time)

  defp values(db) do
    {:ok, points} = TempoDB.query(db, "m")
    Enum.map(points, & &1.fields["v"])
  end

  # Ends an instance without its closing flush, as a crash would.
  defp kill(db) do
    monitor = Process.monitor(db)
    Process.exit(db, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
  end

  defp reopen(dir, opts \\ []), do: TempoDB.open(dir, [lock_timeout: 5_000] ++ opts)
  defp logs(dir), do: Path.wildcard(Path.join(dir, "wal/*.log"))
  defp segments(dir), do: Path.wildcard(Path.join(dir, "segments/**/*.vortex"))

  # Three points in the log, of which one is in a file.
  defp sample(dir) do
    {:ok, db} = TempoDB.open(dir)
    :ok = put(db, 1, 1)
    :ok = TempoDB.flush(db)
    :ok = put(db, 2, 2)
    :ok = put(db, 3, 3)
    kill(db)
    # Wait for the lock, so that tests can change files.
    {:ok, lock} = TempoDB.Storage.Lock.acquire(Layout.lock(dir), 5_000)
    TempoDB.Storage.Lock.release(lock)
  end

  test "a flush right after recovery keeps the empty log that it found", %{dir: dir} do
    {:ok, db} = TempoDB.open(dir, flush_rows: 10, fault_hook: &stop_at_stage/2)
    for time <- 1..10, do: :ok = put(db, time, time)
    # A log for points from 11 on exists by now, and is empty.
    assert length(logs(dir)) == 2
    kill(db)

    # The replayed points are enough for a flush, which starts at once.
    {:ok, db} = reopen(dir, flush_rows: 10)
    :ok = TempoDB.flush(db)
    # A flush answers once it is durable, and removes old logs after that.
    {:ok, _} = TempoDB.info(db)
    assert [log] = logs(dir)
    :ok = put(db, 11, 11)
    assert File.stat!(log).size > WAL.header_size()
    kill(db)
    {:ok, db} = reopen(dir)
    assert values(db) == Enum.to_list(1..11)
    :ok = TempoDB.close(db)
  end

  defp stop_at_stage(:stage_segment, _), do: Process.sleep(:infinity)
  defp stop_at_stage(_, _), do: :ok

  test "an unfinished frame is cut off, kept as evidence, and reported", %{dir: dir} do
    sample(dir)
    [log] = logs(dir)
    whole = File.read!(log)
    # Every length that the last write may have been cut to.
    frame = div(byte_size(whole) - WAL.header_size(), 2)

    for cut <- [1, 3, 4, 23, 24, 25, frame - 1] do
      copy = "#{dir}-#{cut}"
      File.cp_r!(dir, copy)
      [log] = logs(copy)
      File.write!(log, binary_part(whole, 0, byte_size(whole) - frame + cut))
      assert {:ok, db} = TempoDB.open(copy)
      assert values(db) == [1, 2]
      {:ok, %{recovery: %{discarded_tail: tail}}} = TempoDB.info(db)
      assert %{bytes: ^cut, evidence: evidence} = tail

      assert File.read!(Path.join(copy, evidence)) ==
               binary_part(whole, byte_size(whole) - frame, cut)

      # The next write goes after the last good frame.
      :ok = put(db, 4, 4)
      kill(db)
      {:ok, db} = reopen(copy)
      assert values(db) == [1, 2, 4]
      :ok = TempoDB.close(db)
    end
  end

  test "a damaged log is an error, and stays as it is", %{dir: dir} do
    sample(dir)
    [log] = logs(dir)
    whole = File.read!(log)

    # Every byte counts, in the header and in both frames.
    for at <- 0..(byte_size(whole) - 1) do
      {head, <<byte, rest::binary>>} = :erlang.split_binary(whole, at)
      changed = <<head::binary, Bitwise.bxor(byte, 0x10), rest::binary>>
      File.write!(log, changed)
      assert {:error, {:corrupt_wal, _}} = TempoDB.open(dir), "byte #{at}"
      assert File.read!(log) == changed
    end

    # Zeros at the end are not provably an unfinished write.
    File.write!(log, whole <> <<0::size(800)>>)
    assert {:error, {:corrupt_wal, %{reason: reason}}} = TempoDB.open(dir)
    assert reason in [:checksum, :frame_header]

    File.write!(log, whole)
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [1, 2, 3]
    :ok = TempoDB.close(db)
  end

  test "missing, foreign and doubled logs", %{dir: dir} do
    sample(dir)
    [log] = logs(dir)
    whole = File.read!(log)
    File.rm!(log)
    assert {:error, {:corrupt_wal, %{reason: {:missing, first_seq: 2}}}} = TempoDB.open(dir)

    # The log of another database.
    other = dir <> "-other"
    sample(other)
    File.cp!(hd(logs(other)), log)
    assert {:error, {:corrupt_wal, %{reason: :identity}}} = TempoDB.open(dir)
    File.write!(log, whole)

    # A log that begins within another one, and one after a hole.
    for first <- [3, 9] do
      extra = Layout.wal(dir, first)
      <<head::binary-24, _::binary>> = whole
      head = <<head::binary, first::64>>
      File.write!(extra, <<head::binary, :erlang.crc32(head)::32>>)

      assert {:error, {:corrupt_wal, %{reason: {:sequence, ^first, expected: 4}}}} =
               TempoDB.open(dir)

      File.rm!(extra)
    end

    # An unfinished frame is only fine in the newest log.
    File.write!(log, whole <> "TPF1")
    head = <<binary_part(whole, 0, 24)::binary, 4::64>>
    File.write!(Layout.wal(dir, 4), <<head::binary, :erlang.crc32(head)::32>>)
    assert {:error, {:corrupt_wal, %{reason: :incomplete_frame}}} = TempoDB.open(dir)
  end

  test "damaged VERSION, CURRENT and manifest, without falling back", %{dir: dir} do
    sample(dir)
    assert length(Path.wildcard(Path.join(dir, "manifests/*"))) == 2

    for file <- ["VERSION", "CURRENT", "manifests/000000000002.manifest"] do
      path = Path.join(dir, file)
      whole = File.read!(path)

      for bytes <- [
            nil,
            "",
            binary_part(whole, 0, 5),
            "x" <> whole,
            binary_part(whole, 0, byte_size(whole) - 1) <>
              <<Bitwise.bxor(:binary.last(whole), 1)>>
          ] do
        if bytes, do: File.write!(path, bytes), else: File.rm!(path)
        assert {:error, {:corrupt_root, _}} = TempoDB.open(dir), "#{file}: #{inspect(bytes)}"
      end

      File.write!(path, whole)
    end

    File.write!(Path.join(dir, "VERSION"), "tempodb-storage 4\n")
    before = File.ls!(dir)
    assert {:error, {:unsupported_version, %{found: 4, supported: [3]}}} = TempoDB.open(dir)
    File.write!(Path.join(dir, "VERSION"), "tempodb-storage 2\n")
    assert {:error, {:unsupported_version, %{found: 2, supported: [3]}}} = TempoDB.open(dir)
    assert File.ls!(dir) == before
  end

  test "damaged segments", %{dir: dir} do
    sample(dir)
    [path] = segments(dir)
    whole = File.read!(path)

    File.rm!(path)
    assert {:error, {:corrupt_segment, %{reason: :enoent}}} = TempoDB.open(dir)
    File.write!(path, whole <> "x")
    assert {:error, {:corrupt_segment, %{reason: {:size, _}}}} = TempoDB.open(dir)
    File.rm!(path)
    File.write!(path <> ".real", whole)
    File.ln_s!(path <> ".real", path)

    assert {:error, {:corrupt_segment, %{reason: {:unexpected_file_type, :symlink}}}} =
             TempoDB.open(dir)

    File.rm!(path)

    # With the right size, damage shows before any point of the file is returned.
    {head, <<byte, rest::binary>>} = :erlang.split_binary(whole, 20)
    File.write!(path, <<head::binary, Bitwise.bxor(byte, 1), rest::binary>>)
    {:ok, db} = TempoDB.open(dir)
    assert {:error, {:corrupt_segment, %{reason: :checksum}}} = TempoDB.query(db, "m")
    assert {:error, {:corrupt_segment, %{reason: :checksum}}} = TempoDB.verify(db)
    # A query that does not need the file still works.
    assert {:ok, [_, _]} = TempoDB.query(db, "m", range: {2, 10})
    assert {:ok, %{fields: %{"v" => 3}}} = TempoDB.latest(db, "m")
    kill(db)
  end

  test "directories that are not ours stay untouched", %{dir: dir} do
    File.mkdir_p!(dir)
    File.write!(Path.join(dir, "notes.txt"), "mine")
    assert {:error, {:not_a_database, %{found: ["notes.txt"]}}} = TempoDB.open(dir)
    assert File.ls!(dir) == ["notes.txt"]

    # Our names with other contents, and no VERSION.
    other = dir <> "-2"
    File.mkdir_p!(Path.join(other, "wal"))
    File.write!(Path.join(other, "wal/my.log"), "mine")
    assert {:error, {:corrupt_root, %{missing: "VERSION"}}} = TempoDB.open(other)

    file = dir <> "-file"
    File.write!(file, "")
    assert {:error, {:io, _}} = TempoDB.open(file)

    assert {:error, {:unsupported_filesystem, %{filesystem: "proc"}}} =
             TempoDB.open("/proc/self/task")
  end

  test "a read-only directory", %{dir: dir} do
    sample(dir)
    File.rm!(Path.join(dir, "LOCK"))
    File.chmod!(dir, 0o500)
    on_exit(fn -> File.chmod!(dir, 0o700) end)
    assert {:error, {:lock_unavailable, _}} = TempoDB.open(dir)
    assert {:error, {:io, %{reason: :eacces}}} = TempoDB.open(Path.join(dir, "new"))
  end

  test "leftovers go only when they are provably ours", %{dir: dir} do
    sample(dir)
    [segment] = segments(dir)
    folder = Path.dirname(segment)
    orphan = String.duplicate("a", 32)

    # A segment of ours that no manifest names, as after a crash.
    {:ok, schema} =
      {:ok,
       %TempoDB.Schema{id: 1, measurement: "m", version: 1, tags: ["t"], fields: [{"v", :int64}]}}

    {:ok, manifest} = TempoDB.Storage.Manifest.load(dir)
    metadata = TempoDB.Storage.Vortex.metadata(manifest.database_id, orphan, schema, 0)

    {:ok, _, _} =
      TempoDB.Storage.Vortex.write(Path.join(folder, orphan <> ".vortex"), schema, metadata, [
        [{{5, 5}, {"x"}, {5}}]
      ])

    # The same of another database, one with a name of no form of ours, and a link to elsewhere.
    foreign = String.duplicate("b", 32)
    metadata = TempoDB.Storage.Vortex.metadata(<<0::128>>, foreign, schema, 0)

    {:ok, _, _} =
      TempoDB.Storage.Vortex.write(Path.join(folder, foreign <> ".vortex"), schema, metadata, [
        [{{5, 5}, {"x"}, {5}}]
      ])

    File.write!(Path.join(folder, "mine.txt"), "mine")
    outside = dir <> "-outside"
    File.mkdir_p!(outside)
    File.write!(Path.join(outside, "keep"), "keep")
    File.mkdir_p!(Path.join(dir, "tmp/job-" <> orphan))
    File.ln_s!(outside, Path.join(dir, "tmp/job-" <> orphan <> "/link"))
    File.mkdir_p!(Path.join(dir, "tmp/other"))

    {:ok, db} = TempoDB.open(dir)
    assert {:ok, %{recovery: recovery}} = TempoDB.info(db)
    assert %{removed_segments: 1, removed_jobs: 1, unknown_files: 3} = recovery
    assert values(db) == [1, 2, 3]
    :ok = TempoDB.close(db)
    assert Enum.sort(File.ls!(folder)) |> Enum.member?(orphan <> ".vortex") == false
    assert File.exists?(Path.join(folder, foreign <> ".vortex"))
    assert File.read!(Path.join(outside, "keep")) == "keep"
    assert File.exists?(Path.join(dir, "tmp/other"))
  end

  test "a log beyond the limits is replayed in parts", %{dir: dir} do
    {:ok, db} = TempoDB.open(dir)

    batch =
      &for(n <- 1..10, do: {"m", %{v: &1 * 10 + n}, timestamp: &1 * @day + n, tags: %{t: "x"}})

    for n <- 0..9, do: :ok = TempoDB.write_batch(db, batch.(n))
    # A measurement that only the last part knows.
    :ok = TempoDB.write(db, "late", %{v: 1})
    kill(db)

    {:ok, db} = reopen(dir, max_buffer_rows: 25, flush_rows: 25, max_batch_points: 10)
    assert {:ok, %{recovery: recovery, last_sequence: 101}} = TempoDB.info(db)
    assert %{replayed_batches: 11, replayed_points: 101, checkpoints: checkpoints} = recovery
    assert checkpoints >= 4
    assert values(db) == Enum.to_list(1..100)
    assert {:ok, [_]} = TempoDB.query(db, "late")
    kill(db)
    {:ok, db} = reopen(dir)
    assert {:ok, %{recovery: %{skipped_batches: skipped}}} = TempoDB.info(db)
    assert skipped >= 8
    assert values(db) == Enum.to_list(1..100)
    :ok = TempoDB.close(db)
  end

  test "a cut-off write is logged without its contents", %{dir: dir} do
    sample(dir)
    [log] = logs(dir)
    File.write!(log, "TPF1secret", [:append])

    text =
      capture_log(fn ->
        {:ok, db} = TempoDB.open(dir)
        TempoDB.close(db)
      end)

    assert text =~ "discarded an unfinished write"
    refute text =~ "secret"
  end
end

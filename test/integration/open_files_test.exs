defmodule TempoDB.OpenFilesTest do
  @moduledoc "Files stay open between queries, but not once they are deleted, and nobody closes what others read."
  use ExUnit.Case, async: true

  alias TempoDB.{Client, OpenFiles, Plan, Query, Snapshot}

  @moduletag :tmp_dir
  @day 86_400_000_000
  @start 20_000 * @day

  defp open(dir, more \\ []) do
    {:ok, db} = TempoDB.open(dir, [maintenance: :manual, flush_interval: :infinity] ++ more)
    db
  end

  # One file for each day, unless a small one is alone.
  defp fill(db, days, count \\ 3_000) do
    for day <- days do
      entries =
        for n <- 1..count,
            do: {"m", %{n: n}, tags: %{host: "h#{rem(n, 2)}"}, timestamp: @start + day * @day + n}

      :ok = TempoDB.write_batch(db, entries)
      :ok = TempoDB.flush(db)
    end
  end

  # What this VM has open below a directory, also if it is deleted.
  defp descriptors(dir) do
    for fd <- File.ls!("/proc/self/fd"),
        {:ok, path} <- [File.read_link("/proc/self/fd/#{fd}")],
        String.starts_with?(path, Path.expand(dir)) and path =~ ".vortex",
        do: path
  end

  # A cancelled scan can hold its file for a moment longer.
  defp eventually(fun, tries \\ 200) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("did not happen")
      true -> Process.sleep(10) && eventually(fun, tries - 1)
    end
  end

  defp table(db) do
    {:ok, context} = Client.context(db)
    {_, header} = TempoDB.Catalog.current(context.epoch)
    {context, header.open_files}
  end

  defp snapshot(db) do
    {context, _} = table(db)
    {:ok, plan} = Plan.new("m", [], context.options)
    {:ok, snapshot} = Snapshot.take(context, {:snapshot, plan})
    snapshot
  end

  test "a file is opened once, and closed with the instance", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, [0])
    assert {:ok, [_ | _]} = TempoDB.query(db, "m", limit: 5)
    assert [path] = descriptors(dir)
    {_, table} = table(db)
    [{_, file, _}] = :ets.tab2list(table)

    for options <- [[], [order: :desc], [aggregate: :count], [tags: %{host: "h1"}, limit: 1]],
        do: assert({:ok, [_ | _]} = TempoDB.query(db, "m", options))

    assert [{_, ^file, _}] = :ets.tab2list(table)
    assert descriptors(dir) == [path]
    :ok = TempoDB.close(db)
    eventually(fn -> descriptors(dir) == [] end)
  end

  test "queries at the same time have a handle each", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, [0])
    snapshots = for _ <- 1..7, do: snapshot(db)
    [segment] = hd(snapshots).segments
    files = for s <- snapshots, do: elem({:ok, _} = Snapshot.open(s, segment), 1)
    assert files |> Enum.uniq_by(& &1.reference) |> length() == 7
    {_, table} = table(db)
    # Neither this nor the others that give theirs back close one that is in use.
    OpenFiles.close_all(table)
    {last, others} = List.pop_at(snapshots, -1)
    Enum.each(others, &Snapshot.release/1)
    assert :ets.info(table, :size) == 4
    assert {:ok, %{n: 3_000}} = Vortex.aggregate(List.last(files), n: :count)
    Snapshot.release(last)
    eventually(fn -> length(descriptors(dir)) == 4 end)
    :ok = TempoDB.close(db)
  end

  test "there are never many", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, 0..69, 2)
    {:ok, points} = TempoDB.query(db, "m")
    assert length(points) == 140
    {:ok, columns} = TempoDB.columns(db, "m", tags: %{host: "h1"})
    assert length(columns.timestamps) == 70
    eventually(fn -> length(descriptors(dir)) <= 64 end)
    assert {_, table} = table(db)
    assert :ets.info(table, :size) in 48..64
    {:ok, [_]} = TempoDB.query(db, "m", order: :desc, limit: 1)
    :ok = TempoDB.close(db)
  end

  # Two that find one too many can choose the same one to close.
  test "there are never many, also if they are given back at the same time", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, [0], 2)
    [path] = Path.wildcard(Path.join(dir, "segments/**/*.vortex"))
    table = OpenFiles.new()

    1..16
    |> Enum.map(fn n ->
      Task.async(fn ->
        for i <- 1..100 do
          {:ok, file} = Vortex.open(path)
          :ok = OpenFiles.put(table, {n, i}, file, fn -> true end)
        end
      end)
    end)
    |> Task.await_many(60_000)

    # Both can also find one to close.
    assert :ets.info(table, :size) in 48..64
    eventually(fn -> length(descriptors(dir)) == :ets.info(table, :size) end)
    OpenFiles.close_all(table)
    eventually(fn -> descriptors(dir) == [] end)
    :ok = TempoDB.close(db)
  end

  test "files that were merged do not stay open, also if a query still had them",
       %{tmp_dir: dir} do
    db = open(dir)
    fill(db, [0, 0, 0])
    {:ok, before} = TempoDB.query(db, "m")
    old = descriptors(dir)
    assert length(old) == 3
    reader = snapshot(db)
    opened = for s <- reader.segments, do: elem({:ok, _} = Snapshot.open(reader, s), 1)
    :ok = TempoDB.maintain(db)
    assert {:ok, ^before} = TempoDB.query(db, "m")

    # The reader goes on with what it has, and gives it back after the files went out of the manifest.
    for file <- opened, do: assert({:ok, %{n: 3_000}} = Vortex.aggregate(file, n: :count))
    [file | _] = opened
    Snapshot.close(reader, file)
    {_, table} = table(db)
    ids = Enum.map(reader.segments, & &1.id)
    assert Enum.any?(:ets.tab2list(table), fn {{id, _}, _, _} -> id in ids end)
    Snapshot.release(reader)
    eventually(fn -> not Enum.any?(descriptors(dir), &(&1 =~ "(deleted)")) end)
    assert [_] = descriptors(dir)
    assert {:ok, ^before} = TempoDB.query(db, "m")
    :ok = TempoDB.close(db)
  end

  test "a reader whose snapshot was taken back leaves nothing open", %{tmp_dir: dir} do
    db = open(dir, max_read_time: 50)
    fill(db, [0, 0])
    reader = snapshot(db)
    for s <- reader.segments, do: {:ok, _} = Snapshot.open(reader, s)
    Process.sleep(60)
    :ok = TempoDB.maintain(db)
    # They are deleted, and only this process has them open.
    eventually(fn -> length(Enum.filter(descriptors(dir), &(&1 =~ "(deleted)"))) == 2 end)
    Snapshot.release(reader)
    eventually(fn -> not Enum.any?(descriptors(dir), &(&1 =~ "(deleted)")) end)
    {_, table} = table(db)
    ids = Enum.map(reader.segments, & &1.id)
    refute Enum.any?(:ets.tab2list(table), fn {{id, _}, _, _} -> id in ids end)
    :ok = TempoDB.close(db)
  end

  test "a reader outlives the instance, or is killed", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, [0])
    test = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        reader = snapshot(db)
        {:ok, _} = Snapshot.open(reader, hd(reader.segments))
        send(test, :opened)
        Process.sleep(:infinity)
      end)

    assert_receive :opened
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}
    eventually(fn -> descriptors(dir) == [] end)

    reader = snapshot(db)
    {:ok, _} = Snapshot.open(reader, hd(reader.segments))
    {:ok, context} = Client.context(db)
    monitor = Process.monitor(context.pid)
    Process.unlink(context.pid)
    Process.exit(context.pid, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}
    Snapshot.release(reader)
    eventually(fn -> descriptors(dir) == [] end)
  end

  test "queries of all kinds beside flushes and merges", %{tmp_dir: dir} do
    db = open(dir, compact_files: 2)
    fill(db, [0, 1])
    stop = :atomics.new(1, [])

    readers =
      for n <- 1..6 do
        Task.async(fn ->
          fn -> :atomics.get(stop, 1) end
          |> Stream.repeatedly()
          |> Stream.take_while(&(&1 == 0))
          |> Enum.reduce(0, fn _, count ->
            {:ok, [%{values: %{"n" => found}}]} = TempoDB.query(db, "m", aggregate: :count)
            assert rem(found, 1_000) == 0
            {:ok, %{timestamps: times}} = TempoDB.columns(db, "m", tags: %{host: "h#{rem(n, 2)}"})
            assert rem(length(times), 500) == 0
            {:ok, [_, _]} = TempoDB.query(db, "m", limit: 2, order: Enum.random([:asc, :desc]))
            assert [_] = Query.new("m") |> TempoDB.stream(db) |> Enum.take(1)
            count + 1
          end)
        end)
      end

    for _ <- 1..6 do
      fill(db, [0, 1], 1_000)
      :ok = TempoDB.maintain(db)
    end

    :atomics.put(stop, 1, 1)
    assert Enum.all?(Task.await_many(readers, 30_000), &(&1 > 0))
    eventually(fn -> not Enum.any?(descriptors(dir), &(&1 =~ "(deleted)")) end)
    :ok = TempoDB.close(db)
    eventually(fn -> descriptors(dir) == [] end)
  end
end

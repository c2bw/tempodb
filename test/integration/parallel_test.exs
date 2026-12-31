defmodule TempoDB.ParallelTest do
  @moduledoc "Aggregates that read several files at once."
  # Not async: it traces calls.
  use ExUnit.Case, async: false

  alias TempoDB.{Reference, TestVM}
  alias TempoDB.Storage.Vortex, as: Adapter

  @moduletag :tmp_dir
  @moduletag :capture_log
  @day 86_400_000_000
  @days 12

  # A file for each day. Tenths do not add up exactly, so the order of adding shows.
  defp points do
    for day <- 0..(@days - 1), n <- 0..19, host <- ["a", "b"] do
      {"m", day * @day + n * 1_000_000, %{host: host}, %{v: (day * 7 + n) / 10}}
    end
  end

  defp filled(dir, options \\ []) do
    {:ok, db} = TempoDB.open(dir, [maintenance: :manual] ++ options)
    :ok = TempoDB.write_batch(db, Reference.entries(points()))
    :ok = TempoDB.flush(db)
    {:ok, %{segments: @days}} = TempoDB.info(db)
    db
  end

  # The processes that read groups from files while a function runs, one entry for each file. A
  # process cannot trace itself, so another one gets the messages.
  defp readers(function) do
    collector = spawn_link(fn -> collect([]) end)
    :erlang.trace_pattern({Adapter, :group, 7}, true, [:global])
    :erlang.trace(self(), true, [:call, :set_on_spawn, {:tracer, collector}])
    result = function.()
    :erlang.trace(self(), false, [:call, :set_on_spawn])
    :erlang.trace_pattern({Adapter, :group, 7}, false, [:global])
    reference = :erlang.trace_delivered(:all)
    receive do: ({:trace_delivered, :all, ^reference} -> :ok)
    send(collector, {:pids, self()})
    receive do: ({:pids, pids} -> {result, pids})
  end

  defp collect(pids) do
    receive do
      {:trace, pid, :call, {Adapter, :group, _}} -> collect([pid | pids])
      {:pids, from} -> send(from, {:pids, pids})
    end
  end

  test "many files are read by several processes, with the result of one", %{tmp_dir: dir} do
    db = filled(dir)

    for options <- [
          [aggregate: [:mean, :sum, :count, :min, :max], group_by: [:host]],
          [aggregate: :mean, interval: {:days, 5}, group_by: [:host]],
          [aggregate: :sum, interval: {:hours, 1}, order: :desc]
        ] do
      {{:ok, found}, pids} = readers(fn -> TempoDB.query(db, "m", options) end)
      assert length(pids) == @days
      assert length(Enum.uniq(pids)) > 1
      assert self() not in pids
      assert length(found) == length(Reference.query(points(), "m", [select: [:v]] ++ options))
      # To the last bit, every time, because files are added up in their order.
      for _ <- 1..5, do: assert(TempoDB.query(db, "m", options) === {:ok, found})
    end

    :ok = TempoDB.close(db)
  end

  test "one file, or a limit of one, needs no other process", %{tmp_dir: dir} do
    db = filled(Path.join(dir, "a"))
    one = [aggregate: :sum, range: {0, @day}]
    assert {{:ok, [_]}, [pid]} = readers(fn -> TempoDB.query(db, "m", one) end)
    assert pid == self()
    :ok = TempoDB.close(db)

    db = filled(Path.join(dir, "b"), max_open_segments: 1)
    {{:ok, [_]}, pids} = readers(fn -> TempoDB.query(db, "m", aggregate: :sum) end)
    assert Enum.uniq(pids) == [self()]
    assert length(pids) == @days
    :ok = TempoDB.close(db)
  end

  test "a large file is read in parts, cut only between windows", %{tmp_dir: dir} do
    {:ok, whole} = TempoDB.open(Path.join(dir, "whole"), max_open_segments: 1)
    {:ok, db} = TempoDB.open(Path.join(dir, "parts"))

    # Negative times too, and tenths, whose sums show in what order they were added.
    for part <- 0..9, db <- [whole, db] do
      batch =
        for n <- 1..10_000,
            do: {"m", -@day + (part * 10_000 + n) * 800_000, %{h: "#{rem(n, 3)}"}, %{v: n / 10}}

      :ok = TempoDB.write_batch(db, Reference.entries(batch))
    end

    for db <- [whole, db], do: :ok = TempoDB.maintain(db)
    {:ok, %{segments: 1}} = TempoDB.info(db)

    for options <- [
          [interval: {:minutes, 7}],
          [interval: {:hours, 5}, group_by: [:h]],
          [interval: {:minutes, 1}, group_by: [:h], range: {-@day + 3_333_333, -9_999_999}],
          [interval: {:minutes, 9}, tags: %{h: "1"}, order: :desc]
        ] do
      options = [aggregate: [:mean, :sum, :count, :min, :max]] ++ options
      {{:ok, found}, pids} = readers(fn -> TempoDB.query(db, "m", options) end)
      assert length(Enum.uniq(pids)) > 1, inspect(options)
      {wanted, [_]} = readers(fn -> TempoDB.query(whole, "m", options) end)
      assert wanted === {:ok, found}
      assert found != []
    end

    # There is nothing to cut without windows, or with a single one, or with few points.
    for options <- [
          [],
          [interval: {:days, 2}],
          [interval: {:minutes, 1}, range: {-@day, -@day + 3_600_000_000}]
        ] do
      assert {{:ok, [_ | _]}, [_]} =
               readers(fn -> TempoDB.query(db, "m", [aggregate: :sum] ++ options) end)
    end

    for db <- [whole, db], do: :ok = TempoDB.close(db)
  end

  test "which windows of several files have to be merged" do
    for {ranges, wanted} <- [
          {[], []},
          {[{0, 5}], []},
          {[{0, 5}, {6, 9}], []},
          {[{0, 5}, {5, 9}], [{5, 5}]},
          {[{0, 20}, {3, 4}, {4, 6}, {10, 30}, {25, 26}], [{3, 6}, {10, 20}, {25, 26}]},
          {[{0, 9}, {0, 9}, {2, 4}], [{0, 9}]}
        ],
        do: assert(TempoDB.Aggregate.shared(ranges) == wanted)
  end

  test "a file that is read in parts counts once", %{tmp_dir: dir} do
    test = self()

    :telemetry.attach(
      dir,
      [:tempo_db, :query, :stop],
      fn _, measurements, %{path: path}, _ ->
        if path == dir, do: send(test, {:query, measurements})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(dir) end)
    {:ok, db} = TempoDB.open(dir)

    for part <- 0..5 do
      batch = for n <- 1..10_000, do: {"m", (part * 10_000 + n) * 1_000_000, %{}, %{v: n}}
      :ok = TempoDB.write_batch(db, Reference.entries(batch))
    end

    :ok = TempoDB.maintain(db)

    {{:ok, _}, pids} =
      readers(fn -> TempoDB.query(db, "m", aggregate: :sum, interval: {:hours, 1}) end)

    assert length(pids) > 1
    assert_receive {:query, %{segments_opened: 1, segments_considered: 1}}
    :ok = TempoDB.close(db)
  end

  test "with many queries at once, each stays in its own process", %{tmp_dir: dir} do
    db = filled(dir)
    test = self()

    # More than Vortex has threads by default, each in the middle of a stream.
    others =
      for _ <- 1..20 do
        spawn_link(fn ->
          TempoDB.Query.new("m")
          |> TempoDB.stream(db)
          |> Enum.each(fn _ ->
            send(test, {:reading, self()})
            receive do: (:stop -> exit(:normal))
          end)
        end)
      end

    for pid <- others, do: assert_receive({:reading, ^pid}, 5_000)
    {{:ok, busy}, pids} = readers(fn -> TempoDB.query(db, "m", aggregate: :sum) end)
    assert Enum.uniq(pids) == [self()]
    for pid <- others, do: send(pid, :stop)
    assert TestVM.eventually(fn -> match?({:ok, %{active_readers: 0}}, TempoDB.info(db)) end)
    {{:ok, idle}, pids} = readers(fn -> TempoDB.query(db, "m", aggregate: :sum) end)
    assert length(Enum.uniq(pids)) > 1
    assert idle === busy
    :ok = TempoDB.close(db)
  end

  test "the event of a query counts the files of all processes", %{tmp_dir: dir} do
    test = self()

    :telemetry.attach(
      dir,
      [:tempo_db, :query, :stop],
      fn _, measurements, %{path: path}, _ ->
        if path == dir, do: send(test, {:query, measurements})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(dir) end)
    db = filled(dir)
    {:ok, _} = TempoDB.query(db, "m", aggregate: :sum, group_by: [:host])
    assert_receive {:query, %{segments_opened: @days, rows_read: rows, rows_returned: 2}}
    assert rows == 2 * @days
    :ok = TempoDB.close(db)
  end

  test "a damaged file is an error, and leaves nothing open", %{tmp_dir: dir} do
    db = filled(dir)
    [_, _, damaged | _] = files = Enum.sort(Path.wildcard(Path.join(dir, "segments/**/*.vortex")))
    assert length(files) == @days
    whole = File.read!(damaged)
    File.write!(damaged, binary_part(whole, 0, byte_size(whole) - 9) <> "123456789")
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)
    segments = Path.join(dir, "segments")

    for _ <- 1..5 do
      assert {:error, {:corrupt_segment, _}} = TempoDB.query(db, "m", aggregate: :sum)
    end

    :erlang.garbage_collect()
    assert TestVM.eventually(fn -> TestVM.only_idle_files?(db, segments) end)
    assert TestVM.open_files(damaged) == 0
    assert {:ok, %{active_readers: 0}} = TempoDB.info(db)
    # The caller goes on, also one that traps exits, and gets no stray messages.
    refute_received _
    :ok = TempoDB.close(db)
  end

  test "too many windows are an error, in whatever file", %{tmp_dir: dir} do
    db = filled(dir, max_result_points: 25)
    limit = {:error, {:result_too_large, %{option: :max_result_points, limit: 25}}}
    # Each file has 20, which only together are too many.
    assert TempoDB.query(db, "m", aggregate: :sum, interval: {:seconds, 1}) == limit
    # Each file alone has 40.
    options = [aggregate: :sum, interval: {:seconds, 1}, group_by: [:host]]
    assert TempoDB.query(db, "m", options) == limit
    :ok = TempoDB.close(db)
  end
end

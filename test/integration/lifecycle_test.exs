defmodule TempoDB.LifecycleTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  alias TempoDB.{Buffer, Reader, Reference, TestVM}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @hour 3_600_000_000

  defp put(db, value), do: TempoDB.write(db, "m", %{v: value}, timestamp: value)

  # A hook that holds the first worker until it gets `:go`, and tells the test.
  defp gate do
    test = self()

    fn
      :stage_segment, _ ->
        send(test, {:staging, self()})
        receive do: (:go -> :ok)

      _, _ ->
        :ok
    end
  end

  # A process that holds a snapshot, as a slow query does.
  defp reader(db) do
    test = self()

    pid =
      spawn(fn ->
        {:ok, context} = TempoDB.Client.context(db)

        request =
          {{:snapshot, %{measurement: "m", from: 0, to: 9 * @hour, aggregates: nil, tags: []}},
           make_ref()}

        {:ok, snapshot} = TempoDB.Client.call(context, request)
        send(test, {:reading, self()})

        receive do
          {:read, from} ->
            rows =
              for {table, last} <- snapshot.tables,
                  value <-
                    Buffer.fold(table, 1, 0, 9 * @hour, last, [], fn _, _, {v}, all ->
                      [v | all]
                    end)
                    |> Enum.reverse(),
                  do: value

            send(from, {:rows, rows})
        end
      end)

    assert_receive {:reading, ^pid}
    pid
  end

  test "instances under a supervisor, independent of each other", %{tmp_dir: tmp} do
    names = [:tempo_one, :tempo_two]
    children = for name <- names, do: {TempoDB, name: name, path: Path.join(tmp, "#{name}")}
    {:ok, supervisor} = Supervisor.start_link(children, strategy: :one_for_one)

    for {name, value} <- Enum.zip(names, [1, 2]), do: :ok = put(name, value)
    assert {:ok, [%{fields: %{"v" => 1}}]} = TempoDB.query(:tempo_one, "m")
    assert {:ok, [%{fields: %{"v" => 2}}]} = TempoDB.query(:tempo_two, "m")
    assert {:error, :supervised} = TempoDB.close(:tempo_one)
    assert {:error, :already_open} = TempoDB.open(Path.join(tmp, "tempo_one"), lock_timeout: 0)

    # A crash restarts one of them, with its points.
    other = Process.whereis(:tempo_two)
    pid = Process.whereis(:tempo_one)
    Process.exit(pid, :kill)
    assert TestVM.eventually(fn -> match?({:ok, [_]}, TempoDB.query(:tempo_one, "m")) end)
    assert Process.whereis(:tempo_two) == other

    Supervisor.stop(supervisor)
    assert {:error, :closed} = put(:tempo_one, 3)
    # The directory is free at once.
    assert {:ok, db} = TempoDB.open(Path.join(tmp, "tempo_one"), lock_timeout: 0)
    assert {:ok, [_]} = TempoDB.query(db, "m")
    :ok = TempoDB.close(db)
  end

  test "child IDs differ, and a failed start tells why", %{tmp_dir: tmp} do
    ids =
      for opts <- [[name: :a, path: "x"], [name: :b, path: "x"], [path: "x"]],
          do: TempoDB.child_spec(opts).id

    assert ids == Enum.uniq(ids)
    Process.flag(:trap_exit, true)
    File.write!(Path.join(tmp, "other"), "")
    assert {:error, {:not_a_database, _}} = TempoDB.start_link(path: tmp)
    assert {:error, {:invalid_option, %{option: :path}}} = TempoDB.start_link([])
  end

  test "close, reopen under the same name and path at once, many times", %{tmp_dir: dir} do
    for value <- 1..15 do
      assert {:ok, db} = TempoDB.open(dir, name: :tempo_again, lock_timeout: 0)
      :ok = put(db, value)
      assert :ok = TempoDB.close(:tempo_again)
      assert {:error, :closed} = TempoDB.close(db)
    end

    {:ok, db} = TempoDB.open(dir)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert length(points) == 15
    :ok = TempoDB.close(db)
    assert {:error, :closed} = TempoDB.info(db)
    assert {:error, :closed} = TempoDB.write(:nobody, "m", %{v: 1})
  end

  test "paths through symbolic links are one database", %{tmp_dir: tmp} do
    dir = Path.join(tmp, "real")
    link = Path.join(tmp, "link")
    {:ok, db} = TempoDB.open(dir)
    File.ln_s!(dir, link)
    assert {:error, :already_open} = TempoDB.open(link, lock_timeout: 0)
    assert {:error, :already_open} = TempoDB.open(Path.join(dir, "../real/."), lock_timeout: 0)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(link)
    assert {:ok, %{path: ^dir}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "a snapshot stays the same during writes and a flush", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    for value <- 1..3, do: :ok = put(db, value)
    pid = reader(db)
    :ok = put(db, 4)
    :ok = TempoDB.flush(db)
    :ok = put(db, 0)
    assert {:ok, %{active_readers: 1}} = TempoDB.info(db)
    send(pid, {:read, self()})
    assert_receive {:rows, [1, 2, 3]}
    # The memory goes when the reader has gone, also without a word.
    assert TestVM.eventually(fn -> :sys.get_state(db).retired == [] end)
    assert {:ok, %{active_readers: 0}} = TempoDB.info(db)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert Enum.map(points, & &1.fields["v"]) == [0, 1, 2, 3, 4]
    :ok = TempoDB.close(db)
  end

  test "close waits for readers up to its limit", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    :ok = put(db, 1)
    pid = reader(db)
    close = Task.async(fn -> TempoDB.close(db) end)
    assert TestVM.eventually(fn -> :sys.get_state(db).closing != nil end)
    assert {:error, :closed} = put(db, 2)
    assert {:error, :closed} = TempoDB.query(db, "m")
    send(pid, {:read, self()})
    assert Task.await(close) == :ok

    {:ok, db} = TempoDB.open(dir, close_timeout: 50)
    pid = reader(db)
    :ok = put(db, 2)
    assert {:error, {:readers_active, %{count: 1}}} = TempoDB.close(db)
    Process.exit(pid, :kill)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 0)
    # Flushed, in spite of the reader.
    assert {:ok, %{segments: 2, recovery: %{replayed_points: 0}}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "close reports a flush that fails, and loses nothing", %{tmp_dir: dir} do
    hook = fn
      :stage_segment, _ -> {:error, :enospc}
      _, _ -> :ok
    end

    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    :ok = put(db, 1)
    assert {:error, {:flush_failed, _}} = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 0)
    assert {:ok, [_]} = TempoDB.query(db, "m")
    :ok = TempoDB.close(db)
  end

  test "each waiter is answered when its points are durable", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, fault_hook: gate())
    assert :ok = TempoDB.flush(db)
    :ok = put(db, 1)
    first = for _ <- 1..3, do: Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:staging, worker}
    assert TestVM.eventually(fn -> length(:sys.get_state(db).waiters) == 3 end)
    # This one needs a second flush.
    :ok = put(db, 2)
    second = Task.async(fn -> TempoDB.flush(db) end)
    assert TestVM.eventually(fn -> length(:sys.get_state(db).waiters) == 4 end)
    send(worker, :go)
    assert Task.await_many(first) == [:ok, :ok, :ok]
    assert_receive {:staging, worker}
    assert Task.yield(second, 50) == nil
    send(worker, :go)
    assert Task.await(second) == :ok
    assert {:ok, %{segments: 2, checkpoint: 2}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "a full buffer answers busy, and a flush makes room", %{tmp_dir: dir} do
    opts = [fault_hook: gate(), flush_rows: 5, max_buffer_rows: 8, max_batch_points: 4]
    {:ok, db} = TempoDB.open(dir, opts)
    batch = &for(value <- &1, do: {"m", %{v: value}, timestamp: value})
    :ok = TempoDB.write_batch(db, batch.(1..4))
    :ok = TempoDB.write_batch(db, batch.(5..7))
    assert_receive {:staging, worker}
    assert {:error, :busy} = TempoDB.write_batch(db, batch.(8..9))
    :ok = put(db, 8)
    assert {:error, :busy} = put(db, 9)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert length(points) == 8
    send(worker, :go)
    assert TestVM.eventually(fn -> put(db, 9) == :ok end)
    flush = Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:staging, worker}
    send(worker, :go)
    :ok = Task.await(flush)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert length(points) == 9
    :ok = TempoDB.close(db)
  end

  test "a full buffer below the threshold still starts a flush", %{tmp_dir: dir} do
    opts = [flush_rows: 10, max_buffer_rows: 10, max_batch_points: 4, flush_interval: :infinity]
    {:ok, db} = TempoDB.open(dir, opts)
    batch = &for(value <- &1, do: {"m", %{v: value}, timestamp: value})
    for first <- [1, 4, 7], do: :ok = TempoDB.write_batch(db, batch.(first..(first + 2)))
    assert {:error, :busy} = TempoDB.write_batch(db, batch.(10..12))
    assert TestVM.eventually(fn -> TempoDB.write_batch(db, batch.(10..12)) == :ok end)
    :ok = TempoDB.close(db)
  end

  test "requests beyond the limit are refused at once", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, max_pending_requests: 4)
    :ok = :sys.suspend(db)
    {:ok, %{slots: slots}} = TempoDB.Client.context(db)

    # One after the other: of several at the same moment, each may count the others and be refused.
    tasks =
      for value <- 1..12 do
        task = Task.async(fn -> put(db, value) end)

        assert TestVM.eventually(fn ->
                 not Process.alive?(task.pid) or :ets.info(slots, :size) == value
               end)

        task
      end

    assert Enum.count(tasks, &(not Process.alive?(&1.pid))) == 8
    # A caller that dies gives its slot back in the end, and its write may still happen.
    assert {:error, {:unknown_outcome, %{reason: :timeout}}} ==
             Task.await(
               Task.async(fn ->
                 victim = Enum.find(tasks, &Process.alive?(&1.pid))
                 Process.unlink(victim.pid)
                 {:ok, context} = TempoDB.Client.context(db)
                 [{key, _, _} | _] = :ets.tab2list(context.slots)
                 :ets.delete(context.slots, key)
                 TempoDB.write(db, "m", %{v: 99}, timestamp: 99, timeout: 20)
               end)
             )

    :ok = :sys.resume(db)
    results = Task.await_many(tasks)
    assert Enum.count(results, &(&1 == :ok)) == 4
    assert Enum.count(results, &(&1 == {:error, :busy})) == 8
    assert TestVM.eventually(fn -> match?({:ok, [_, _, _, _, _]}, TempoDB.query(db, "m")) end)
    :ok = TempoDB.close(db)
  end

  test "slots of dead callers come back", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, max_pending_requests: 1)
    {:ok, context} = TempoDB.Client.context(db)
    {dead, monitor} = spawn_monitor(fn -> :ok end)
    assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
    :ets.insert(context.slots, {make_ref(), dead, 0})
    assert {:error, :busy} = put(db, 1)
    send(db, :sweep)
    :sys.get_state(db)
    assert :ok = put(db, 1)
    # Closing needs no slot.
    :ets.insert(context.slots, {make_ref(), self(), 0})
    assert {:error, :busy} = put(db, 1)
    :ok = TempoDB.close(db)
  end

  test "limits on readers and results", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, max_readers: 1, max_result_points: 3)
    for value <- 1..4, do: :ok = put(db, value)
    pid = reader(db)
    assert {:error, :busy} = TempoDB.query(db, "m")
    Process.exit(pid, :kill)
    assert TestVM.eventually(fn -> TempoDB.query(db, "m") != {:error, :busy} end)
    too_large = {:error, {:result_too_large, %{option: :max_result_points, limit: 3}}}
    assert TempoDB.query(db, "m") == too_large
    assert {:ok, [_, _, _]} = TempoDB.query(db, "m", limit: 3)
    assert {:ok, [_, _, _]} = TempoDB.query(db, "m", range: {2, 5})
    assert {:error, {:invalid_option, %{option: :limit}}} = TempoDB.query(db, "m", limit: 4)
    # Errors give their lease back.
    assert {:ok, %{active_readers: 0}} = TempoDB.info(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir, max_result_bytes: 600)
    assert {:error, {:result_too_large, %{option: :max_result_bytes}}} = TempoDB.query(db, "m")
    :ok = TempoDB.close(db)
  end

  test "only files that can matter are opened, one at a time when they follow each other",
       %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, max_open_segments: 1)

    for hour <- 0..5 do
      :ok =
        TempoDB.write_batch(db, for(n <- 0..9, do: {"m", %{v: n}, timestamp: hour * @hour + n}))

      :ok = TempoDB.flush(db)
    end

    assert {:ok, points, stats} = Reader.all(db, "m", range: {2 * @hour, 4 * @hour})
    assert length(points) == 20

    assert %{segments_considered: 6, segments_pruned: 4, segments_opened: 2, rows_read: 20} =
             stats

    assert {:ok, [_], %{segments_opened: 1}} = Reader.all(db, "m", limit: 1)
    assert {:ok, _, %{segments_opened: 1, rows_read: 1}} = Reader.latest(db, "m", [])
    assert {:ok, points, %{segments_opened: 6}} = Reader.all(db, "m", [])
    assert length(points) == 60
    assert TestVM.eventually(fn -> TestVM.only_idle_files?(db, Path.join(dir, "segments")) end)

    # A late file over all hours overlaps each of them.
    :ok =
      TempoDB.write_batch(
        db,
        for(hour <- 0..5, do: {"m", %{v: hour}, timestamp: hour * @hour + 5})
      )

    :ok = TempoDB.flush(db)
    assert {:error, {:too_many_open_segments, %{limit: 1}}} = TempoDB.query(db, "m")
    assert TestVM.eventually(fn -> TestVM.only_idle_files?(db, Path.join(dir, "segments")) end)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir)
    assert {:ok, points} = TempoDB.query(db, "m")
    assert length(points) == 66
    :ok = TempoDB.close(db)
  end

  test "bad requests", %{tmp_dir: dir} do
    {:ok, db} =
      TempoDB.open(dir,
        max_batch_points: 3,
        max_batch_bytes: 500,
        max_measurements: 2,
        flush_interval: 60_000
      )

    assert {:error, :unknown_measurement} = TempoDB.query(db, "m")
    assert {:error, :unknown_measurement} = TempoDB.latest(db, "m")

    # One bad point, of any kind, and nothing of the batch is there.
    good = {"m", %{v: 1}, timestamp: 1}

    for {bad, code} <- [
          {{"m", %{v: 1.0}, timestamp: 2}, :schema_conflict},
          {{"m", %{}}, :invalid_point},
          {:point, :invalid_point},
          {{"n", %{v: nil}}, :invalid_point}
        ] do
      assert {:error, {^code, %{index: 1}}} = TempoDB.write_batch(db, [good, bad])
      assert {:error, :unknown_measurement} = TempoDB.query(db, "m")
      assert {:ok, %{last_sequence: 0, measurements: none}} = TempoDB.info(db)
      assert none == %{}
    end

    assert :ok = TempoDB.write_batch(db, [])

    assert {:error, {:batch_too_large, %{option: :max_batch_points}}} =
             TempoDB.write_batch(db, List.duplicate(good, 4))

    big = {"m", %{v: String.duplicate("x", 600)}}

    assert {:error, {:batch_too_large, %{option: :max_batch_bytes}}} =
             TempoDB.write_batch(db, [big])

    assert {:error, {:invalid_point, _}} = TempoDB.write_batch(db, [good | :improper])
    :ok = TempoDB.write_batch(db, [good, {"n", %{v: 1}}])
    assert {:error, {:limit_exceeded, _}} = TempoDB.write(db, "o", %{v: 1})
    assert {:error, {:schema_conflict, context}} = TempoDB.write(db, "m", %{v: "x"})
    refute Map.has_key?(context, :index)

    for opts <- [
          [range: {2, 1}],
          [range: 1],
          [range: {:last, 1, :fortnights}],
          [tag: %{}],
          [limit: 0],
          :x
        ] do
      assert {:error, {:invalid_option, _}} = TempoDB.query(db, "m", opts)
    end

    assert {:error, {:invalid_option, _}} = TempoDB.latest(db, "m", limit: 1)
    assert {:error, {:invalid_measurement, _}} = TempoDB.query(db, "")
    assert {:error, {:invalid_option, _}} = TempoDB.write(db, "m", %{v: 1}, tag: 1)
    assert {:error, {:invalid_option, _}} = TempoDB.write(db, "m", %{v: 1}, timeout: -1)
    assert {:error, {:invalid_option, _}} = TempoDB.open(dir, durability: :none)
    :ok = TempoDB.close(db)
  end

  test "the clock is asked once per batch, and the timer flushes", %{tmp_dir: dir} do
    ticks = :counters.new(1, [])

    clock = fn ->
      :counters.add(ticks, 1, 1)
      :counters.get(ticks, 1)
    end

    {:ok, db} = TempoDB.open(dir, clock: clock, flush_interval: 30)
    :ok = TempoDB.write_batch(db, [{"m", %{v: 1}}, {"m", %{v: 2}}, {"m", %{v: 3}, timestamp: 0}])
    assert {:ok, points} = TempoDB.query(db, "m")

    assert Enum.map(points, &{DateTime.to_unix(&1.timestamp, :microsecond), &1.fields["v"]}) == [
             {0, 3},
             {1, 1},
             {1, 2}
           ]

    assert TestVM.eventually(fn ->
             match?({:ok, %{buffered_points: 0, segments: 1}}, TempoDB.info(db))
           end)

    :ok = TempoDB.close(db)
  end

  test "many writers and readers during flushes", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, flush_rows: 200)

    writers =
      for writer <- 1..8 do
        Task.async(fn ->
          for n <- 1..60 do
            # Times go back and forth over two days.
            time = rem(n * 7919, 100) * 1_000_000_000 * 1_000 + n
            point = {"m", time, %{w: "#{writer}"}, %{n: n}}
            write_until_done(db, point)
            point
          end
        end)
      end

    readers =
      for _ <- 1..4 do
        Task.async(fn ->
          for _ <- 1..40 do
            case TempoDB.query(db, "m") do
              {:ok, points} ->
                times = Enum.map(points, &DateTime.to_unix(&1.timestamp, :microsecond))
                assert times == Enum.sort(times)
                assert points == Enum.uniq(points)
                # Nothing that was written by one process before is missing.
                for {_, ns} <- Enum.group_by(points, & &1.tags["w"], & &1.fields["n"]),
                    do: assert(Enum.sort(ns) == Enum.to_list(1..length(ns)))

              {:error, reason} ->
                assert reason in [:unknown_measurement, :busy]
            end
          end
        end)
      end

    points = writers |> Task.await_many(60_000) |> Enum.concat()
    Task.await_many(readers, 60_000)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir)
    {:ok, found} = TempoDB.query(db, "m")
    key = &{&1.timestamp, &1.tags}
    assert Enum.sort_by(found, key) == points |> Reference.query("m") |> Enum.sort_by(key)
    :ok = TempoDB.close(db)
  end

  defp write_until_done(db, point) do
    case TempoDB.write_batch(db, Reference.entries([point])) do
      :ok -> :ok
      {:error, :busy} -> Process.sleep(1) && write_until_done(db, point)
    end
  end

  test "crash reports do not show points", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)

    log =
      capture_log(fn ->
        # A request that no client sends.
        monitor = Process.monitor(db)
        spawn(fn -> GenServer.call(db, {:request, make_ref(), {:write, :secret, 0}}) end)
        assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
        Process.sleep(20)
      end)

    # Other tests that run meanwhile log too, and end processes on purpose.
    own = log |> String.split(~r/^(?=\d\d:\d\d:\d\d\.\d+ )/m) |> Enum.filter(&(&1 =~ inspect(db)))
    assert Enum.any?(own, &(&1 =~ "terminating"))
    refute Enum.any?(own, &(&1 =~ "{:write, :secret"))
  end
end

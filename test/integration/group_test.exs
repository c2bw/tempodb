defmodule TempoDB.GroupTest do
  @moduledoc "Writes that wait together, and share one sync."
  use ExUnit.Case, async: true

  alias TempoDB.TestVM

  @moduletag :tmp_dir
  @moduletag :capture_log

  # Counts appends and syncs of the log. One of them can be made to fail.
  defp open(dir, options \\ []) do
    counts = :counters.new(2, [])
    {:ok, failing} = Agent.start_link(fn -> nil end)

    hook = fn operation, path ->
      if operation == :wal_sync, do: :counters.add(counts, 1, 1)
      log? = operation == :wal_sync or String.ends_with?(path, ".log")

      case log? && Agent.get(failing, & &1) do
        {^operation, result} ->
          Agent.update(failing, fn _ -> nil end)
          result

        _ ->
          :ok
      end
    end

    {:ok, db} = TempoDB.open(dir, [fault_hook: hook] ++ options)
    fail = fn operation, result -> Agent.update(failing, fn _ -> {operation, result} end) end
    {db, fn -> :counters.get(counts, 1) end, fail}
  end

  # Runs functions that each make one request, in processes of their own, so that all requests
  # wait in this order before the first is looked at. Returns their results.
  defp together(db, functions) do
    :ok = :sys.suspend(db)
    {:message_queue_len, before} = Process.info(db, :message_queue_len)

    tasks =
      for {function, n} <- Enum.with_index(functions, 1) do
        task = Task.async(function)

        assert TestVM.eventually(fn ->
                 Process.info(db, :message_queue_len) == {:message_queue_len, before + n}
               end)

        task
      end

    :ok = :sys.resume(db)
    Task.await_many(tasks)
  end

  defp put(db, value, time \\ nil),
    do: fn -> TempoDB.write(db, "m", %{v: value}, timestamp: time || value) end

  defp values(db) do
    {:ok, points} = TempoDB.query(db, "m")
    Enum.map(points, & &1.fields["v"])
  end

  defp kill(db) do
    monitor = Process.monitor(db)
    Process.exit(db, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
  end

  defp healthy?(db),
    do: TestVM.eventually(fn -> match?({:ok, %{health: :ok}}, TempoDB.info(db)) end)

  test "writes that wait share one sync, and survive a crash", %{tmp_dir: dir} do
    {db, syncs, _} = open(dir)
    assert together(db, for(n <- 1..20, do: put(db, n))) == List.duplicate(:ok, 20)
    assert syncs.() == 1
    assert values(db) == Enum.to_list(1..20)
    kill(db)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    assert values(db) == Enum.to_list(1..20)
    assert {:ok, %{last_sequence: 20, recovery: %{replayed_batches: 20}}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "the event of a sync says how many writes it was for", %{tmp_dir: dir} do
    test = self()

    :telemetry.attach(
      dir,
      [:tempo_db, :wal, :sync],
      fn _, measurements, %{path: path}, _ ->
        if path == dir, do: send(test, {:synced, measurements})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(dir) end)
    {db, _, _} = open(dir)
    together(db, for(n <- 1..3, do: put(db, n)))
    assert_receive {:synced, %{writes: 3, bytes: bytes, duration: _}}
    :ok = put(db, 4).()
    assert_receive {:synced, %{writes: 1, bytes: one}}
    assert bytes > 2 * one
    :ok = TempoDB.close(db)
  end

  for {name, operation, result} <- [
        {"sync", :wal_sync, {:error, :eio}},
        {"append", :append, {:error, :enospc}},
        # Whole frames of the first writes are in the file, and still have to go.
        {"append that ends in between", :append, {:partial, 150, :enospc}}
      ] do
    test "a failed #{name} is unknown to all of its writers, and leaves nothing",
         %{tmp_dir: dir} do
      {db, _, fail} = open(dir)
      :ok = put(db, 1).()
      fail.(unquote(operation), unquote(Macro.escape(result)))
      results = together(db, for(n <- 2..5, do: put(db, n)))
      assert [_, _, _, _] = for({:error, {:unknown_outcome, _}} = error <- results, do: error)
      assert values(db) == [1]
      assert healthy?(db)
      :ok = put(db, 6).()
      kill(db)
      {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
      assert values(db) == [1, 6]
      :ok = TempoDB.close(db)
    end
  end

  test "a write that is refused does not touch the others", %{tmp_dir: dir} do
    {db, syncs, _} = open(dir)
    # The first one makes the measurement, which the second does not fit.
    assert [:ok, {:error, {:schema_conflict, _}}, :ok] =
             together(db, [put(db, 1), put(db, "text", 2), put(db, 3)])

    assert syncs.() == 1
    assert values(db) == [1, 3]
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [1, 3]
    :ok = TempoDB.close(db)
  end

  test "a refusal does not rest on a write that then failed", %{tmp_dir: dir} do
    {db, _, fail} = open(dir)
    fail.(:wal_sync, {:error, :eio})

    # Without the first write, the second would have been the one to make the measurement.
    assert [{:error, {:unknown_outcome, _}}, {:error, {:unavailable, _}}] =
             together(db, [put(db, 1), put(db, "text", 2)])

    assert healthy?(db)
    assert :ok = put(db, "text", 2).()
    assert values(db) == ["text"]
    :ok = TempoDB.close(db)
  end

  test "new measurements and columns of one group build on each other", %{tmp_dir: dir} do
    {db, _, _} = open(dir)
    write = fn m, fields, time -> fn -> TempoDB.write(db, m, fields, timestamp: time) end end

    assert [:ok, :ok, :ok, :ok] =
             together(db, [
               write.("a", %{x: 1}, 1),
               write.("b", %{y: 1.5}, 2),
               write.("a", %{x: 2, z: true}, 3),
               write.("a", %{x: 3}, 4)
             ])

    check = fn db ->
      {:ok, a} = TempoDB.query(db, "a")
      assert Enum.map(a, &{&1.fields["x"], &1.fields["z"]}) == [{1, nil}, {2, true}, {3, nil}]
      assert {:ok, [%{fields: %{"y" => 1.5}}]} = TempoDB.query(db, "b")
      {:ok, info} = TempoDB.info(db)
      assert info.measurements["a"].version == 2
    end

    check.(db)
    kill(db)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    check.(db)
    :ok = TempoDB.close(db)
  end

  # The rows and first sequences of the inserts into a buffer while a function runs.
  defp inserts(db, function) do
    session = :trace.session_create(:inserts, self(), [])
    :trace.process(session, db, true, [:call])
    :trace.function(session, {TempoDB.Buffer, :insert, 5}, true, [:local])
    result = function.()
    :sys.get_state(db)
    :trace.session_destroy(session)
    {result, counts([])}
  end

  defp counts(done) do
    receive do
      {:trace, _, :call, {_, :insert, [_, _, count, first, _]}} -> counts([{count, first} | done])
    after
      0 -> Enum.reverse(done)
    end
  end

  test "the rows of a group go into the buffer at once, up to a write that changes a schema",
       %{tmp_dir: dir} do
    {db, _, _} = open(dir)
    write = fn m, fields, time -> fn -> TempoDB.write(db, m, fields, timestamp: time) end end
    :ok = write.("a", %{x: 0}, 0).()

    batch = fn ->
      TempoDB.write_batch(db, for(t <- 5..6, m <- ["a", "b"], do: {m, %{x: t}, timestamp: t}))
    end

    {results, inserts} =
      inserts(db, fn ->
        together(db, [
          write.("a", %{x: 1}, 1),
          # A new measurement has no other version, and goes along with those behind it.
          write.("b", %{x: 2}, 2),
          write.("a", %{x: "text"}, 2),
          write.("a", %{x: 3, y: "new"}, 3),
          write.("a", %{x: 4}, 4),
          write.("b", %{x: 4}, 4),
          batch,
          write.("b", %{x: 7, z: 1.5}, 7),
          write.("a", %{x: 8, y: "é"}, 8)
        ])
      end)

    assert [:ok, :ok, {:error, {:schema_conflict, _}} | rest] = results
    assert Enum.all?(rest, &(&1 == :ok))
    assert inserts == [{1, 2}, {8, 3}, {2, 11}]

    check = fn db ->
      {:ok, a} = TempoDB.query(db, "a")
      {:ok, b} = TempoDB.query(db, "b")

      assert Enum.map(a, &{DateTime.to_unix(&1.timestamp, :microsecond), &1.fields["y"]}) ==
               [{0, nil}, {1, nil}, {3, "new"}, {4, nil}, {5, nil}, {6, nil}, {8, "é"}]

      assert Enum.map(a, & &1.fields["x"]) == [0, 1, 3, 4, 5, 6, 8]
      assert Enum.map(b, & &1.fields["x"]) == [2, 4, 5, 6, 7]
      assert Enum.map(b, & &1.fields["z"]) == [nil, nil, nil, nil, 1.5]
      {:ok, info} = TempoDB.info(db)
      assert info.last_sequence == 12
      assert info.buffered_points == 12
      info.buffered_bytes
    end

    bytes = check.(db)
    # Each point counts with the columns that it has.
    assert bytes == 12 * 240 + 24 * 15 + 5
    kill(db)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    # From the log, every write is a frame of its own.
    check.(db)
    assert {:ok, %{recovery: %{replayed_batches: 9}}} = TempoDB.info(db)
    assert :ok = TempoDB.flush(db)
    assert {:ok, _} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
  end

  test "a group stays within the memory that writes may use", %{tmp_dir: dir} do
    {db, _, _} = open(dir, max_buffer_rows: 3, flush_rows: 3, max_batch_points: 3)
    results = together(db, for(n <- 1..5, do: put(db, n)))
    assert results == [:ok, :ok, :ok, {:error, :busy}, {:error, :busy}]
    # The refusal has started a flush, which makes room.
    assert TestVM.eventually(fn -> put(db, 4).() == :ok end)
    assert values(db) == [1, 2, 3, 4]
    :ok = TempoDB.close(db)
  end

  test "large writes are not all put off to one sync", %{tmp_dir: dir} do
    {db, syncs, _} = open(dir)
    text = String.duplicate("x", 40_000)
    large = for n <- 1..60, do: {"m", %{v: text}, timestamp: n}
    # Each is over a megabyte, after which nobody else is taken along.
    write = fn -> TempoDB.write_batch(db, large) end
    assert together(db, [write, write, write]) == [:ok, :ok, :ok]
    assert syncs.() == 3
    :ok = TempoDB.close(db)
  end

  test "other requests that wait in between are answered", %{tmp_dir: dir} do
    {db, _, _} = open(dir)
    info = fn -> TempoDB.info(db) end
    results = together(db, [put(db, 1), info, fn -> TempoDB.flush(db) end, put(db, 2)])
    assert [:ok, {:ok, %{last_sequence: seen}}, :ok, :ok] = results
    assert seen in [1, 2]
    assert values(db) == [1, 2]
    :ok = TempoDB.close(db)
  end

  test "a write behind a close is taken or refused, and never lost", %{tmp_dir: dir} do
    {db, _, _} = open(dir)
    results = together(db, [put(db, 1), fn -> TempoDB.close(db) end, put(db, 2)])
    assert [:ok, :ok, second] = results
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == if(second == :ok, do: [1, 2], else: [1])
    :ok = TempoDB.close(db)
  end

  test "many writers, with flushes, until a crash", %{tmp_dir: dir} do
    {db, _, _} = open(dir, flush_rows: 300)

    writers =
      for writer <- 1..50 do
        Task.async(fn ->
          Enum.reduce_while(1..10_000, 0, fn n, confirmed ->
            case put(db, writer * 100_000 + n).() do
              :ok -> {:cont, n}
              {:error, :busy} -> {:cont, confirmed}
              {:error, _} -> {:halt, confirmed}
            end
          end)
        end)
      end

    assert TestVM.eventually(fn ->
             match?({:ok, %{last_sequence: n}} when n > 2_000, TempoDB.info(db))
           end)

    kill(db)
    confirmed = Task.await_many(writers)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    found = values(db)
    assert found == Enum.uniq(found)
    by_writer = Enum.group_by(found, &div(&1, 100_000), &rem(&1, 100_000))

    for {last, writer} <- Enum.with_index(confirmed, 1) do
      # All that was confirmed, in its order, and at most the one that was under way.
      assert by_writer[writer] in [Enum.to_list(1..last//1), Enum.to_list(1..(last + 1))]
    end

    assert {:ok, _} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
  end
end

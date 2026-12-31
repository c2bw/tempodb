defmodule TempoDB.CommitTest do
  @moduledoc "What goes on while a manifest is being committed."
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  # Stops the first commit after `arm` at a step, until it is told to go on with a result.
  defp holding(step) do
    test = self()
    armed = :atomics.new(1, [])

    hook = fn operation, _ ->
      if operation == step and :atomics.exchange(armed, 1, 0) == 1 do
        send(test, {:held, self()})
        receive do: ({:go_on, result} -> result)
      else
        :ok
      end
    end

    {hook, fn -> :atomics.put(armed, 1, 1) end}
  end

  defp put(db, n, name \\ "m"), do: TempoDB.write(db, name, %{v: n}, timestamp: n * 1_000_000)

  defp values(db) do
    {:ok, points} = TempoDB.query(db, "m")
    Enum.map(points, & &1.fields["v"])
  end

  for step <- [:segments_linked, :manifest_durable, :current_renamed] do
    test "writes and queries go on at #{step}", %{tmp_dir: dir} do
      {hook, arm} = holding(unquote(step))
      {:ok, db} = TempoDB.open(dir, fault_hook: hook)
      :ok = put(db, 1)
      arm.()
      flush = Task.async(fn -> TempoDB.flush(db) end)
      assert_receive {:held, holder}
      :ok = put(db, 2)
      # Also of a measurement that the new manifest does not know, and with a new column.
      :ok = put(db, 3, "new")
      :ok = TempoDB.write(db, "m", %{v: 4, w: 1.5}, timestamp: 4_000_000)
      assert values(db) == [1, 2, 4]
      assert {:ok, %{flushing: true, segments: 0}} = TempoDB.info(db)
      # This one has to wait for another flush.
      later = Task.async(fn -> TempoDB.flush(db) end)
      send(holder, {:go_on, :ok})
      assert :ok = Task.await(flush)
      assert :ok = Task.await(later)
      assert values(db) == [1, 2, 4]
      assert {:ok, %{buffered_points: 0, log_files: 1}} = TempoDB.info(db)
      assert {:ok, %{points: 4}} = TempoDB.verify(db)
      :ok = TempoDB.close(db)
      {:ok, db} = TempoDB.open(dir)
      assert values(db) == [1, 2, 4]
      :ok = TempoDB.close(db)
    end
  end

  test "points that came during a commit that ends uncertain are kept", %{tmp_dir: dir} do
    {hook, arm} = holding(:current_renamed)
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    monitor = Process.monitor(db)
    :ok = put(db, 1)
    arm.()
    flush = Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:held, holder}
    :ok = put(db, 2)
    send(holder, {:go_on, {:error, :eio}})
    assert {:error, {:unknown_outcome, _}} = Task.await(flush)
    assert_receive {:DOWN, ^monitor, _, _, {:shutdown, {:uncertain_publication, _}}}
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [1, 2]
    :ok = TempoDB.close(db)
  end

  test "a commit whose process dies stops the instance", %{tmp_dir: dir} do
    {hook, arm} = holding(:manifest_durable)
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    monitor = Process.monitor(db)
    :ok = put(db, 1)
    arm.()
    flush = Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:held, holder}
    :ok = put(db, 2)
    Process.exit(holder, :kill)
    assert {:error, {:unknown_outcome, _}} = Task.await(flush)
    assert_receive {:DOWN, ^monitor, _, _, {:shutdown, {:uncertain_publication, _}}}
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [1, 2]
    :ok = TempoDB.close(db)
  end

  test "a commit ends with its instance", %{tmp_dir: dir} do
    {hook, arm} = holding(:manifest_durable)
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    Process.unlink(db)
    :ok = put(db, 1)
    arm.()
    spawn(fn -> TempoDB.flush(db) end)
    assert_receive {:held, holder}
    monitor = Process.monitor(holder)
    :ok = put(db, 2)
    Process.exit(db, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    assert values(db) == [1, 2]
    :ok = TempoDB.close(db)
  end

  test "closing waits for a commit", %{tmp_dir: dir} do
    {hook, arm} = holding(:manifest_durable)
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    :ok = put(db, 1)
    arm.()
    flush = Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:held, holder}
    close = Task.async(fn -> TempoDB.close(db) end)
    refute Task.yield(close, 100)
    send(holder, {:go_on, :ok})
    assert :ok = Task.await(flush)
    assert :ok = Task.await(close)
    assert File.ls!(Path.join(dir, "tmp")) == []
    {:ok, db} = TempoDB.open(dir)
    assert {:ok, %{segments: 1, buffered_points: 0}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "maintenance and dropping a rollup wait for a commit", %{tmp_dir: dir} do
    {hook, arm} = holding(:manifest_durable)
    options = [maintenance: :manual, fault_hook: hook]
    {:ok, db} = TempoDB.open(dir, [rollups: [{"m", {:minutes, 1}}]] ++ options)
    for n <- 1..2, do: :ok = put(db, n)
    :ok = TempoDB.flush(db)
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir, options)
    :ok = put(db, 3)
    arm.()
    flush = Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:held, holder}
    drop = Task.async(fn -> TempoDB.drop_rollup(db, "m", {:minutes, 1}) end)
    maintain = Task.async(fn -> TempoDB.maintain(db) end)
    refute Task.yield(drop, 50)
    refute Task.yield(maintain, 50)
    send(holder, {:go_on, :ok})
    for task <- [flush, drop, maintain], do: assert(:ok = Task.await(task))
    assert {:ok, %{rollup_files: 0, segments: 1}} = TempoDB.info(db)
    assert values(db) == [1, 2, 3]
    :ok = TempoDB.close(db)
  end
end

defmodule TempoDB.FaultTest do
  @moduledoc "Steps on disk that fail while the instance goes on."
  use ExUnit.Case, async: true

  alias TempoDB.TestVM

  @moduletag :tmp_dir
  @moduletag :capture_log

  # A hook that fails the given operations as long as the test says so.
  defp faults do
    {:ok, agent} = Agent.start_link(fn -> %{} end)

    hook = fn operation, path ->
      Agent.get_and_update(agent, fn faults ->
        with {matches, result, times} when times > 0 <- faults[operation],
             true <- matches == nil or path =~ matches do
          {result, Map.put(faults, operation, {matches, result, times - 1})}
        else
          _ -> {:ok, faults}
        end
      end)
    end

    set = fn operation, result, times, matches ->
      Agent.update(agent, &Map.put(&1, operation, {matches, result, times}))
    end

    {hook, set}
  end

  defp put(db, value, opts \\ []),
    do: TempoDB.write(db, "m", %{v: value}, [timestamp: value] ++ opts)

  defp values(db) do
    {:ok, points} = TempoDB.query(db, "m")
    Enum.map(points, & &1.fields["v"])
  end

  defp health(db) do
    {:ok, info} = TempoDB.info(db)
    info.health
  end

  defp healthy?(db), do: TestVM.eventually(fn -> health(db) == :ok end)

  for {name, operation, result} <- [
        {"a failed append", :append, {:error, :enospc}},
        {"half an append", :append, {:partial, 30, :enospc}},
        {"a failed sync", :wal_sync, {:error, :eio}}
      ] do
    test "#{name} is reported as unknown, and the log is repaired", %{tmp_dir: dir} do
      {hook, set} = faults()
      {:ok, db} = TempoDB.open(dir, fault_hook: hook)
      :ok = put(db, 1)
      set.(unquote(operation), unquote(Macro.escape(result)), 1, ~r/\.log$/)
      assert {:error, {:unknown_outcome, %{reason: {:io, %{reason: reason}}}}} = put(db, 2)
      assert reason in [:enospc, :eio]
      # The points from before can be read all the time.
      assert values(db) == [1]
      assert healthy?(db)
      :ok = put(db, 3)
      assert values(db) == [1, 3]

      monitor = Process.monitor(db)
      Process.exit(db, :kill)
      assert_receive {:DOWN, ^monitor, _, _, _}, 5_000
      {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
      assert values(db) == [1, 3]
      :ok = TempoDB.close(db)
    end
  end

  test "writes stop while the log cannot be repaired", %{tmp_dir: dir} do
    {hook, set} = faults()
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    # Also the first write to an empty log, whose file has to be replaced.
    set.(:wal_sync, {:error, :eio}, 1, nil)
    set.(:truncate, {:error, :eio}, 3, nil)
    assert {:error, {:unknown_outcome, _}} = put(db, 1)
    assert {:error, {:unavailable, _}} = put(db, 2)
    assert {:degraded, %{log: _}} = health(db)
    # A rejected write leaves no measurement behind.
    assert {:error, :unknown_measurement} = TempoDB.query(db, "m")
    assert healthy?(db)
    :ok = put(db, 3)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [3]
    :ok = TempoDB.close(db)
  end

  for {operation, matches} <- [
        {:stage_segment, nil},
        {:mkdir, ~r{segments/m\d+/}},
        {:link, nil},
        {:append, ~r{tmp/manifest$}},
        {:sync, ~r{tmp/manifest$}},
        {:rename, ~r{\d\.manifest$}},
        {:append, ~r{tmp/current$}},
        {:sync, ~r{tmp/current$}},
        {:sync_dir, ~r{segments/m\d+/}}
      ] do
    test "a flush that fails at #{operation} #{inspect(matches)} loses nothing and is retried",
         %{tmp_dir: dir} do
      {hook, set} = faults()
      {:ok, db} = TempoDB.open(dir, fault_hook: hook)
      :ok = put(db, 1)
      :ok = TempoDB.flush(db)
      :ok = put(db, 2)
      :ok = put(db, 86_400_000_003)
      set.(unquote(operation), {:error, :enospc}, 2, unquote(Macro.escape(matches)))
      # An explicit flush tries again at once.
      assert {:error, {:flush_failed, _}} = TempoDB.flush(db)
      assert {:degraded, %{flush: _}} = health(db)
      assert values(db) == [1, 2, 86_400_000_003]
      # The later tries come by themselves.
      assert healthy?(db)
      :ok = TempoDB.flush(db)
      assert values(db) == [1, 2, 86_400_000_003]
      assert {:ok, %{buffered_points: 0, segments: segments}} = TempoDB.info(db)
      assert {:ok, %{points: 3}} = TempoDB.verify(db)
      # No try left a file behind.
      assert length(Path.wildcard(Path.join(dir, "segments/**/*.vortex"))) == segments
      assert File.ls!(Path.join(dir, "tmp")) == []
      :ok = TempoDB.close(db)
    end
  end

  test "a flush that cannot begin its log keeps the old one usable", %{tmp_dir: dir} do
    {hook, set} = faults()
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    :ok = put(db, 1)
    # The file of the new log is there, but maybe not durable.
    set.(:sync_dir, {:error, :eio}, 1, ~r/wal$/)
    assert {:error, {:flush_failed, _}} = TempoDB.flush(db)
    assert healthy?(db)
    :ok = put(db, 2)
    :ok = TempoDB.flush(db)
    :ok = put(db, 3)
    assert values(db) == [1, 2, 3]
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [1, 2, 3]
    :ok = TempoDB.close(db)
  end

  for {operation, matches} <- [
        {:rename, ~r/CURRENT/},
        {:current_renamed, nil},
        {:sync_dir, ~r/db$/}
      ] do
    test "an uncertain commit at #{operation} stops the instance", %{tmp_dir: tmp} do
      dir = Path.join(tmp, "db")
      {hook, set} = faults()
      {:ok, db} = TempoDB.open(dir, fault_hook: hook)
      monitor = Process.monitor(db)
      :ok = put(db, 1)
      set.(unquote(operation), {:error, :eio}, 1, unquote(Macro.escape(matches)))
      assert {:error, {:unknown_outcome, _}} = TempoDB.flush(db)
      assert_receive {:DOWN, ^monitor, _, _, {:shutdown, {:uncertain_publication, _}}}, 5_000
      assert {:error, :closed} = put(db, 2)

      {:ok, db} = TempoDB.open(dir)
      assert values(db) == [1]
      :ok = TempoDB.flush(db)
      assert {:ok, %{points: 1}} = TempoDB.verify(db)
      :ok = TempoDB.close(db)
    end
  end

  test "logs that cannot be deleted are tried again", %{tmp_dir: dir} do
    {hook, set} = faults()
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    set.(:delete, {:error, :eperm}, 1, ~r/\.log$/)
    :ok = put(db, 1)
    :ok = TempoDB.flush(db)
    assert {:ok, %{log_files: 2}} = TempoDB.info(db)
    :ok = put(db, 2)
    :ok = TempoDB.flush(db)
    assert {:ok, %{log_files: 1}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "a creation that fails can be repeated", %{tmp_dir: tmp} do
    for operation <- [:mkdir, :append, :sync, :rename, :sync_dir, :current_staged] do
      dir = Path.join(tmp, "#{operation}")
      {hook, set} = faults()
      set.(operation, {:error, :enospc}, 1, nil)
      assert {:error, {:io, %{reason: :enospc}}} = TempoDB.open(dir, fault_hook: hook)
      assert {:ok, db} = TempoDB.open(dir, fault_hook: hook)
      :ok = put(db, 1)
      :ok = TempoDB.close(db)
    end
  end

  test "a worker that dies does not take the instance with it", %{tmp_dir: dir} do
    {:ok, once} = Agent.start_link(fn -> true end)

    hook = fn
      :stage_segment, _ ->
        if Agent.get_and_update(once, &{&1, false}), do: Process.exit(self(), :kill), else: :ok

      _, _ ->
        :ok
    end

    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    :ok = put(db, 1)
    assert {:error, {:flush_failed, %{reason: :worker_crashed}}} = TempoDB.flush(db)
    :ok = TempoDB.flush(db)
    assert values(db) == [1]
    :ok = TempoDB.close(db)
  end

  test "losing the lock helper stops the instance", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    :ok = put(db, 1)
    monitor = Process.monitor(db)
    {:os_pid, pid} = :sys.get_state(db).lock.port |> Port.info(:os_pid)
    TestVM.signal_kill(pid)
    assert_receive {:DOWN, ^monitor, _, _, {:shutdown, :lock_lost}}, 5_000
    {:ok, db} = TempoDB.open(dir)
    assert values(db) == [1]
    :ok = TempoDB.close(db)
  end
end

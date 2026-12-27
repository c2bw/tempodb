defmodule TempoDB.CrashWorkload do
  @moduledoc false
  # What the VM does that test/integration/crash_test.exs kills: it creates a database, writes
  # batches over two days and two measurements, and flushes while late points arrive. The other
  # workload adds columns, merges files and lets points expire. The last one has several writers whose
  # writes share a sync.

  alias TempoDB.Reference

  @midnight 1_798_156_800_000_000
  @second 1_000_000

  def workloads, do: ["flush", "maintain", "group"]

  @doc "How many batches can be under way at once."
  def together("group"), do: 4
  def together(_), do: 1

  @doc "Options to open the result with. The clock is at the end of the workload."
  def options(workload) when workload in ["flush", "group"], do: []

  def options("maintain"),
    do: [
      clock: fn -> @midnight + 7200 * @second end,
      retention: {:days, 1},
      maintenance: :manual,
      rollups: [{"cpu", {:minutes, 5}}, {"disk", {:hours, 1}}, {"memory", {:hours, 1}}]
    ]

  def floor(workload) when workload in ["flush", "group"], do: -1.0e30
  def floor("maintain"), do: @midnight - 22 * 3600 * @second

  def batches("maintain") do
    for n <- 1..5 do
      cpu = %{batch: n} |> then(&if(n >= 2, do: Map.put(&1, :extra, "x"), else: &1))
      tags = if n >= 3, do: %{host: "a", zone: "z"}, else: %{host: "a"}
      expiring = {"memory", @midnight - 23 * 3600 * @second + n, %{}, %{batch: n}}
      # On the day of "cpu", so that both are in one pack, also their rollups.
      disk = {"disk", @midnight + n * @second, %{}, %{batch: n}}
      [{"cpu", @midnight + n * @second, tags, cpu}, disk] ++ if(n < 4, do: [expiring], else: [])
    end
  end

  def batches("group"), do: batches("flush")

  def batches("flush") do
    for number <- 1..7 do
      offset = number * @second

      [
        # The first two around midnight UTC, then a late one, then one with a time of another batch.
        {"cpu", @midnight - offset, %{host: "a"}, %{batch: number, usage: number / 1}},
        {"cpu", @midnight + offset, %{host: "b"}, %{batch: number, usage: nil}},
        {"memory", @midnight - 3600 * @second, %{}, %{batch: number, note: "Größe #{number}"}},
        {"memory", @midnight + offset, %{}, %{batch: number, note: ""}}
      ]
      |> Enum.take(if number == 1, do: 2, else: 4)
    end
  end

  @doc "Holds before the given step, for ever. Step 0 never comes."
  def run(workload, dir, hold_at) do
    steps = :counters.new(1, [])

    hook = fn operation, path ->
      :counters.add(steps, 1, 1)

      if :counters.get(steps, 1) == hold_at do
        if operation == :append and String.ends_with?(path, ".log") do
          {:partial, cut(workload), fn -> hold("append:half") end}
        else
          hold(operation)
        end
      else
        :ok
      end
    end

    steps(workload, dir, hook)
    IO.puts("STEPS #{:counters.get(steps, 1)}")
  end

  # In the first frame, or in the second of a group.
  defp cut("group"), do: 300
  defp cut(_), do: 40

  defp steps("group", dir, hook) do
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    {first, second} = Enum.split(batches("group"), 3)
    write_together(db, first)
    flush = Task.async(fn -> TempoDB.flush(db) end)
    write_together(db, second)
    :ok = Task.await(flush, :infinity)
    :ok = TempoDB.close(db)
  end

  defp steps("flush", dir, hook) do
    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    [first, second, third, fourth, fifth, sixth, seventh] = batches("flush")
    write(db, first)
    write(db, second)
    :ok = TempoDB.flush(db)
    write(db, third)
    write(db, fourth)
    flush = Task.async(fn -> TempoDB.flush(db) end)
    write(db, fifth)
    write(db, sixth)
    :ok = Task.await(flush, :infinity)
    write(db, seventh)
    :ok = TempoDB.close(db)
  end

  defp steps("maintain", dir, hook) do
    time = :atomics.new(1, signed: true)
    :atomics.put(time, 1, @midnight)

    options =
      Keyword.merge(options("maintain"), clock: fn -> :atomics.get(time, 1) end, fault_hook: hook)

    {:ok, db} = TempoDB.open(dir, options)
    [first, second, third, fourth, fifth] = batches("maintain")

    for batch <- [first, second, third] do
      write(db, batch)
      :ok = TempoDB.flush(db)
    end

    maintain = Task.async(fn -> TempoDB.maintain(db) end)
    write(db, fourth)
    :ok = Task.await(maintain, :infinity)
    :atomics.put(time, 1, @midnight + 7200 * @second)
    :ok = TempoDB.maintain(db)
    write(db, fifth)
    :ok = TempoDB.close(db)
  end

  defp write(db, batch) do
    :ok = TempoDB.write_batch(db, Reference.entries(batch), timeout: :infinity)
    IO.puts("ACK")
  end

  # All wait in their order before the first is looked at.
  defp write_together(db, batches) do
    :ok = :sys.suspend(db, :infinity)

    writers =
      for {batch, n} <- Enum.with_index(batches, 1) do
        writer = Task.async(fn -> write(db, batch) end)
        wait_for_writes(db, n)
        writer
      end

    :ok = :sys.resume(db, :infinity)
    Task.await_many(writers, :infinity)
  end

  # Other messages may come in between, such as the end of a flush.
  defp wait_for_writes(db, count) do
    {:messages, messages} = Process.info(db, :messages)

    write? = fn
      {_, _, {:request, _, request}} when is_tuple(request) ->
        elem(request, 0) in [:write, :write_fitted]

      _ ->
        false
    end

    if Enum.count(messages, write?) < count do
      Process.sleep(1)
      wait_for_writes(db, count)
    end
  end

  defp hold(name) do
    IO.puts("HOLD #{name}")
    Process.sleep(:infinity)
  end
end

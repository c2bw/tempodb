defmodule TempoDB.CrashTest do
  @moduledoc """
  Kills a separate VM with SIGKILL, at every single step that TempoDB makes on disk, and opens
  what is left. This shows safety against the death of a process, not against a loss of power.
  """
  use ExUnit.Case, async: true

  alias TempoDB.{CrashWorkload, Reference, TestVM}
  alias TempoDB.Storage.{Layout, Manifest}

  @moduletag :tmp_dir
  @moduletag timeout: 900_000

  @child """
  [workload, dir, step] = System.argv()
  TempoDB.CrashWorkload.run(workload, dir, String.to_integer(step))
  """

  # Runs the workload up to a step, kills it there, and returns what it had confirmed.
  defp crash(workload, dir, step) do
    vm = TestVM.start(@child, [workload, dir, Integer.to_string(step)])

    case TestVM.await_line(vm, "HOLD") do
      {:ok, lines, "HOLD " <> name} ->
        :ok = TestVM.kill(vm)
        {:killed, name, acknowledged(lines)}

      {:exit, 0, lines} ->
        {:finished, acknowledged(lines), Enum.find(lines, &String.starts_with?(&1, "STEPS"))}

      other ->
        flunk("the workload ended with #{inspect(other)}")
    end
  end

  defp acknowledged(lines),
    do: Enum.count(lines, &String.starts_with?(&1, "ACK"))

  defp check(workload, dir, step, name, acknowledged) do
    options = [lock_timeout: 5_000] ++ CrashWorkload.options(workload)
    at = "step #{step} (#{name}), #{acknowledged} batches acknowledged"
    assert {:ok, db} = TempoDB.open(dir, options), at
    {:ok, info} = TempoDB.info(db)
    batches = CrashWorkload.batches(workload)

    # Batches are numbered by a field, and must be there from the first to some last one: all
    # confirmed ones, and at most those that were under way.
    last = info.last_sequence |> then(&Enum.find_index(sums(batches), fn sum -> sum == &1 end))
    assert last != nil, "#{at}: #{info.last_sequence} points are not whole batches"
    assert last in acknowledged..(acknowledged + CrashWorkload.together(workload)), at
    # Of a group that was cut in its second frame, the first is whole.
    if name == "group: append:half", do: assert(last in [1, 4], at)
    expected = batches |> Enum.take(last) |> Enum.concat()

    for measurement <- ["cpu", "disk", "memory"] do
      wanted = Reference.query(expected, measurement, floor: CrashWorkload.floor(workload))

      case TempoDB.query(db, measurement) do
        {:ok, points} -> assert points == wanted, at
        {:error, :unknown_measurement} -> assert wanted == [], at
      end
    end

    # It works on, and what it writes stays too.
    more = [{"cpu", 1_798_156_800_000_000, %{host: "after"}, %{batch: 99}}]
    assert :ok = TempoDB.write_batch(db, Reference.entries(more)), at
    assert :ok = TempoDB.maintain(db), at
    assert {:ok, %{points: points, segments: files}} = TempoDB.verify(db), at

    if workload == "maintain" and Enum.any?(expected, &(elem(&1, 0) == "memory")) do
      # Summed up before they were deleted, and exactly once.
      options = [aggregate: :count, interval: {:hours, 1}]
      assert {:ok, windows} = TempoDB.query(db, "memory", options), at
      total = windows |> Enum.map(& &1.values["batch"]) |> Enum.sum()
      {:ok, %{measurements: %{"memory" => %{rollups: [%{from: from}]}}}} = TempoDB.info(db)
      from = DateTime.to_unix(from, :microsecond)
      times = for {"memory", time, _, _} <- expected, do: time
      at = "#{at}: #{total} of #{length(times)} summed up, from #{from}"

      # A crash before there was a rollup makes it begin at the floor of now, after all of them.
      # Otherwise it began a day before the workload, and must have every one.
      later = CrashWorkload.floor(workload)
      assert from in [later - 2 * 3_600_000_000, later], at
      assert total == Enum.count(times, &(&1 >= from)), at
      if acknowledged == length(batches), do: assert(total == length(times), at)
    end

    alive = Enum.filter(expected, &(elem(&1, 1) >= CrashWorkload.floor(workload)))
    assert points == length(alive) + 1, at
    # Nothing is left behind of files that were merged or have expired.
    {:ok, manifest} = Manifest.load(dir)
    named = manifest.segments |> Enum.map(&Layout.segment(dir, &1)) |> Enum.uniq() |> Enum.sort()
    there = Path.wildcard(Path.join(dir, "{segments,rollups,packs}/**/*.{vortex,pack}"))
    assert Enum.sort(there) == named, at
    assert {:ok, %{rollup_files: summaries}} = TempoDB.verify(db), at
    assert length(manifest.segments) == files + summaries, at
    days = Enum.uniq_by(alive ++ more, fn {m, time, _, _} -> {m, TempoDB.Segment.day(time)} end)
    assert files == length(days), at
    assert :ok = TempoDB.close(db), at
    assert File.ls!(Path.join(dir, "tmp")) == [], at
    assert length(Path.wildcard(Path.join(dir, "wal/*"))) == 1, at

    assert {:ok, db} = TempoDB.open(dir, options), at
    assert TempoDB.query(db, "cpu") == {:ok, Reference.query(expected ++ more, "cpu")}, at
    assert :ok = TempoDB.close(db), at
  end

  defp sums(batches), do: Enum.scan([0 | Enum.map(batches, &length/1)], &+/2)

  test "no acknowledged point is lost, doubled or split, whatever step a crash hits",
       %{tmp_dir: dir} do
    all =
      for workload <- CrashWorkload.workloads() do
        {:finished, all, "STEPS " <> steps} = crash(workload, Path.join(dir, workload), 0)
        assert all == length(CrashWorkload.batches(workload))
        for step <- 1..String.to_integer(steps), do: {workload, step}
      end
      |> Enum.concat()

    names =
      all
      |> Task.async_stream(
        fn {workload, step} ->
          dir = Path.join(dir, "#{workload}-#{step}")

          case crash(workload, dir, step) do
            {:killed, name, acknowledged} ->
              check(workload, dir, step, "#{workload}: #{name}", acknowledged)
              File.rm_rf!(dir)
              name

            # Two processes take steps, so the count differs a little between runs.
            {:finished, _, _} ->
              nil
          end
        end,
        # Each child is a VM of about 80 MB. Too many for the CPUs would starve the other tests.
        max_concurrency: min(20, 2 * System.schedulers_online()),
        ordered: false,
        timeout: 120_000
      )
      |> Enum.map(fn {:ok, name} -> name end)
      |> Enum.reject(&is_nil/1)

    IO.puts(
      "\n  killed at #{length(names)} of #{length(all)} steps, #{names |> Enum.uniq() |> length()} kinds"
    )

    # The points of the failure matrix are among them.
    for name <- ~w(append:half wal_appended wal_synced stage_segment segment_linked
                   segments_linked manifest_durable current_staged current_renamed
                   current_durable logs_reclaimed files_reclaimed),
        do: assert(name in names, name)
  end

  test "a crash during recovery from a crash", %{tmp_dir: dir} do
    # The write that is half there makes recovery cut the log.
    dir = Path.join(dir, "db")
    {:finished, _, _} = crash("flush", dir, 0)
    [log] = Path.wildcard(Path.join(dir, "wal/*.log"))
    File.write!(log, "TPF1 cut off", [:append])

    hold = """
    hook = fn
      :tail_saved, _ -> IO.puts("HOLD"); Process.sleep(:infinity)
      _, _ -> :ok
    end
    TempoDB.open(hd(System.argv()), fault_hook: hook)
    """

    vm = TestVM.start(hold, [dir])
    assert {:ok, _, "HOLD"} = TestVM.await_line(vm, "HOLD")
    :ok = TestVM.kill(vm)

    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    {:ok, info} = TempoDB.info(db)
    assert %{bytes: 12, evidence: evidence} = info.recovery.discarded_tail
    assert File.read!(Path.join(dir, evidence)) == "TPF1 cut off"
    assert info.last_sequence == CrashWorkload.batches("flush") |> Enum.concat() |> length()
    :ok = TempoDB.close(db)
  end
end

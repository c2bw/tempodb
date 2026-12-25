defmodule TempoDB.FixtureTest do
  @moduledoc "The five points of the implementation plan, in every state that they go through."
  use ExUnit.Case, async: true

  alias TempoDB.TestVM

  @moduletag :tmp_dir
  @noon ~U[2026-12-24 12:00:00.000000Z]
  @points [{0, "a", 10.0}, {10, "b", 90.0}, {5, "a", 20.0}, {5, "a", 30.0}, {60, "a", 40.0}]

  defp at(seconds), do: DateTime.add(@noon, seconds, :second)

  defp write(db, {seconds, host, usage}),
    do:
      :ok = TempoDB.write(db, "cpu", %{usage: usage}, tags: %{host: host}, timestamp: at(seconds))

  defp usage(points), do: Enum.map(points, & &1.fields["usage"])

  defp check(db) do
    minute = {at(0), at(60)}
    assert {:ok, points} = TempoDB.query(db, "cpu", range: minute)
    assert usage(points) == [10.0, 20.0, 30.0, 90.0]

    assert hd(points) == %TempoDB.Point{
             timestamp: at(0),
             tags: %{"host" => "a"},
             fields: %{"usage" => 10.0}
           }

    assert {:ok, two} = TempoDB.query(db, "cpu", range: minute, limit: 2)
    assert usage(two) == [10.0, 20.0]
    assert {:ok, %{fields: %{"usage" => 40.0}}} = TempoDB.latest(db, "cpu")
    assert {:ok, all} = TempoDB.query(db, "cpu")
    assert usage(all) == [10.0, 20.0, 30.0, 90.0, 40.0]
    assert {:ok, []} = TempoDB.query(db, "cpu", range: {at(5), at(5)})
    assert {:ok, []} = TempoDB.query(db, "cpu", range: {at(61), at(99)})
    integers = {DateTime.to_unix(at(5), :microsecond), DateTime.to_unix(at(10), :microsecond)}
    assert {:ok, middle} = TempoDB.query(db, "cpu", range: integers)
    assert usage(middle) == [20.0, 30.0]
  end

  test "in memory only", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    Enum.each(@points, &write(db, &1))
    check(db)
    :ok = TempoDB.close(db)
  end

  test "over two files and memory, reopened, and read by Vortex alone", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    [one, two, three, four, five] = @points
    Enum.each([one, two], &write(db, &1))
    :ok = TempoDB.flush(db)
    Enum.each([three, four], &write(db, &1))
    :ok = TempoDB.flush(db)
    write(db, five)
    assert {:ok, %{segments: 2, buffered_points: 1, checkpoint: 4}} = TempoDB.info(db)
    check(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(dir)
    assert {:ok, %{segments: 3, buffered_points: 0}} = TempoDB.info(db)
    check(db)
    :ok = TempoDB.close(db)

    # Another VM that has only Vortex.
    files = Path.wildcard(Path.join(dir, "segments/**/*.vortex"))

    script = """
    for path <- System.argv(), row <- path |> Vortex.read!() |> Vortex.Array.to_rows!(),
        do: IO.puts(Enum.join([row["seq"], row["tag:host"], row["field:usage"], row["ts_us"]], " "))
    """

    {out, 0} = TestVM.run(script, files)
    noon = DateTime.to_unix(@noon)

    assert out |> String.split("\n", trim: true) |> Enum.sort() == [
             "1 a 10.0 #{noon}000000",
             "2 b 90.0 #{noon + 10}000000",
             "3 a 20.0 #{noon + 5}000000",
             "4 a 30.0 #{noon + 5}000000",
             "5 a 40.0 #{noon + 60}000000"
           ]

    [{metadata, _} | _] =
      for path <- files, do: {Vortex.with_file!(path, &Vortex.metadata!/1), path}

    assert %{"tempodb.measurement" => "cpu", "tempodb.utc_day" => "2026-12-24"} = metadata

    assert metadata["tempodb.columns"] ==
             "tag:host\ttag\tstring\thost\nfield:usage\tfield\tfloat64\tusage\n"
  end

  test "while a flush is under way", %{tmp_dir: dir} do
    test = self()

    hook = fn
      :manifest_durable, _ ->
        :ok

      :stage_segment, _ ->
        send(test, {:staging, self()})
        receive do: (:go -> :ok)

      _, _ ->
        :ok
    end

    {:ok, db} = TempoDB.open(dir, fault_hook: hook)
    Enum.each(@points, &write(db, &1))
    flush = Task.async(fn -> TempoDB.flush(db) end)
    assert_receive {:staging, worker}
    assert {:ok, %{flushing: true, buffered_points: 5}} = TempoDB.info(db)
    check(db)
    send(worker, :go)
    assert Task.await(flush) == :ok
    check(db)
    :ok = TempoDB.close(db)
  end

  test "after the VM is killed with part of the points in memory", %{tmp_dir: dir} do
    script = """
    {:ok, db} = TempoDB.open(hd(System.argv()))
    noon = ~U[2026-12-24 12:00:00.000000Z]
    points = #{inspect(@points)}
    for {{seconds, host, usage}, number} <- Enum.with_index(points, 1) do
      time = DateTime.add(noon, seconds, :second)
      :ok = TempoDB.write(db, "cpu", %{usage: usage}, tags: %{host: host}, timestamp: time)
      if number in [2, 4], do: :ok = TempoDB.flush(db)
    end
    IO.puts("DONE")
    Process.sleep(:infinity)
    """

    vm = TestVM.start(script, [dir])
    assert {:ok, _, _} = TestVM.await_line(vm, "DONE")
    assert {:error, :already_open} = TempoDB.open(dir, lock_timeout: 0)
    :ok = TestVM.kill(vm)
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    assert {:ok, %{recovery: %{replayed_points: 1}, segments: 2}} = TempoDB.info(db)
    check(db)
    :ok = TempoDB.close(db)
  end
end

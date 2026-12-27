defmodule TempoDB.FlushVisibilityTest do
  use ExUnit.Case, async: true
  @moduletag :tmp_dir

  # The instance reports a flush right after its commit, and waits for the handler.
  test "a query never sees points in both the buffer and its new file", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)
    test = self()
    # A process that asked before has what it needs to read without the instance.
    reader = spawn_link(fn -> reader(db, test) end)
    assert_receive :ready
    handler = inspect(test)

    ask = fn _, _, _, _ ->
      if self() == db do
        send(reader, {:ask, self()})
        receive do: (:asked -> :ok), after: (5_000 -> :ok)
      end
    end

    :ok = :telemetry.attach(handler, [:tempo_db, :flush, :stop], ask, nil)
    on_exit(fn -> :telemetry.detach(handler) end)
    for n <- 1..3, do: :ok = TempoDB.write(db, "cpu", %{n: n}, timestamp: n)
    :ok = TempoDB.flush(db)
    assert_receive {:seen, {{:ok, [%{values: %{"n" => 3}}]}, {:ok, points}}}
    assert length(points) == 3
    :ok = TempoDB.close(db)
  end

  # Then there are two buffers, that of the flush and the one for new points.
  test "columns, charts and increases while a flush is under way", %{tmp_dir: dir} do
    test = self()

    # Only the first flush. Closing flushes too.
    hold = fn held ->
      fn operation, _ ->
        if operation == :stage_segment and :atomics.exchange(held, 1, 1) == 0 do
          send(test, {:held, self()})
          receive do: (:go_on -> :ok)
        end

        :ok
      end
    end

    :rand.seed(:exsss, {1, 2, 3})

    entries =
      for n <- 1..3_000 do
        tags = if n > 1_000, do: %{host: "a", zone: "é"}, else: %{host: "a"}
        fields = %{n: :rand.uniform(1_000), x: :rand.uniform(1_000) / 10, s: "s#{rem(n, 7)}"}
        {"m", Enum.take_random(fields, 2) |> Map.new(), tags: tags, timestamp: n * 1_000_000}
      end

    {early, new} = Enum.split(entries, 2_000)
    # Points at the times of the others, or all after them.
    for {name, later} <- [apart: [], late: for({m, f, o} <- entries, do: {m, f, o})] do
      later = Enum.take_every(later, 3) ++ new
      {:ok, one} = TempoDB.open(Path.join(dir, "#{name}-one"), maintenance: :manual)
      :ok = TempoDB.write_batch(one, early)
      :ok = TempoDB.write_batch(one, later)
      wanted = answers(one)
      :ok = TempoDB.close(one)

      options = [maintenance: :manual, fault_hook: hold.(:atomics.new(1, []))]
      {:ok, db} = TempoDB.open(Path.join(dir, "#{name}-two"), options)
      :ok = TempoDB.write_batch(db, early)
      flush = Task.async(fn -> TempoDB.flush(db) end)
      assert_receive {:held, holder}, 5_000
      :ok = TempoDB.write_batch(db, later)
      assert answers(db) == wanted
      send(holder, :go_on)
      :ok = Task.await(flush)
      assert answers(db) == wanted
      :ok = TempoDB.close(db)
    end
  end

  defp answers(db) do
    zone = [tags: %{zone: "é"}]

    columns =
      for options <- [[], [order: :desc], [limit: 700], [limit: 1_300, order: :desc], zone] do
        {:ok, columns} = TempoDB.columns(db, "m", options)
        columns
      end

    increases =
      for options <- [[], [interval: {:minutes, 7}], [interval: {:minutes, 7}, group_by: [:zone]]] do
        options = [aggregate: [:increase, :count, :max], select: [:n, :x]] ++ options
        {:ok, rows} = TempoDB.query(db, "m", options)
        rows
      end

    charts =
      for name <- [:n, :x] do
        chart = [select: [name], downsample: :minmax_lttb, resolution: {:points, 200}]
        {:ok, points} = TempoDB.query(db, "m", chart ++ zone)
        points
      end

    several = [select: [:n], downsample: :minmax_lttb, resolution: {:points, 200}]
    assert {:error, {:several_series, _}} = TempoDB.query(db, "m", several)
    {columns, increases, charts}
  end

  defp reader(db, test) do
    TempoDB.query(db, "cpu")
    send(test, :ready)

    receive do
      {:ask, from} ->
        send(
          test,
          {:seen, {TempoDB.query(db, "cpu", aggregate: :count), TempoDB.query(db, "cpu")}}
        )

        send(from, :asked)
    end
  end
end

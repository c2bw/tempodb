defmodule TempoDB.ReadAheadTest do
  @moduledoc "Files that are read ahead of the one whose rows are made give the same points in the same order."
  use ExUnit.Case, async: true

  alias TempoDB.{Reader, Reference, TestVM}

  @moduletag :tmp_dir
  @second 1_000_000
  @day 86_400 * @second
  @start 20_000 * @day

  defp open(dir, more \\ []) do
    {:ok, db} = TempoDB.open(dir, [maintenance: :manual, flush_interval: :infinity] ++ more)
    db
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 10_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))

    points
  end

  # A file for each day.
  defp fill(db, days) do
    for day <- days do
      write(db, day(day))
      :ok = TempoDB.flush(db)
    end
  end

  # Two points for each time. The field `late` is not in the first files.
  defp day(day, count \\ 3_000) do
    for n <- 1..count do
      fields = %{n: day * count + n, s: if(rem(n, 5) > 0, do: "é#{n}")}
      fields = if day > 2, do: Map.put(fields, :late, n / 7), else: fields
      {"m", @start + day * @day + div(n, 2) * @second, %{host: "h#{rem(div(n, 3), 3)}"}, fields}
    end
  end

  defp check(db, points, ranges) do
    for range <- ranges, host <- ["h0", "h2", "nobody"], order <- [:asc, :desc] do
      options = [range: range, tags: %{host: host}, order: order]
      expected = Reference.query(points, "m", options)
      assert TempoDB.query(db, "m", options) == {:ok, expected}, inspect(options)
      {:ok, columns} = TempoDB.columns(db, "m", options)

      assert columns.timestamps ==
               Enum.map(expected, &DateTime.to_unix(&1.timestamp, :microsecond)),
             inspect(options)

      for {name, column} <- columns.fields,
          do: assert(column == Enum.map(expected, & &1.fields[name]), inspect({name, options}))

      assert columns.tags["host"] == Enum.map(expected, & &1.tags["host"])
    end
  end

  test "files apart, overlapping ones between them, and memory", %{tmp_dir: dir} do
    db = open(dir)

    points =
      for day <- 0..7, reduce: [] do
        points ->
          points = points ++ write(db, day(day))
          :ok = TempoDB.flush(db)
          points
      end

    ranges = [
      {@start, @start + 20 * @day},
      # Within the first and the last file, and at equal times.
      {@start + 700 * @second, @start + 6 * @day + 701 * @second},
      {@start + 2 * @day, @start + 4 * @day}
    ]

    check(db, points, ranges)
    # Two days have a second file with the same times, and another one has late points in memory.
    late = fn day -> for {m, t, tags, f} <- day(day, 800), do: {m, t, tags, %{f | n: -f.n}} end
    points = points ++ write(db, late.(3) ++ late.(6))
    :ok = TempoDB.flush(db)
    points = points ++ write(db, late.(1) ++ day(9))
    check(db, points, ranges)
    :ok = TempoDB.close(db)
  end

  test "files with more in them than is read ahead", %{tmp_dir: dir} do
    db = open(dir)
    text = String.duplicate("x", 9_000)

    points =
      for day <- 0..3, reduce: [] do
        points ->
          count = if day == 1, do: 2_200, else: 100

          more =
            for n <- 1..count do
              s = if day == 1, do: "#{n}#{text}", else: "#{n}"
              {"m", @start + day * @day + n, %{host: "h"}, %{s: s}}
            end

          points = points ++ Enum.flat_map(Enum.chunk_every(more, 500), &write(db, &1))
          :ok = TempoDB.flush(db)
          points
      end

    for order <- [:asc, :desc] do
      options = [tags: %{host: "h"}, order: order]
      assert TempoDB.query(db, "m", options) == {:ok, Reference.query(points, "m", options)}
    end

    :ok = TempoDB.close(db)
  end

  test "errors end what is under way, and nothing stays open", %{tmp_dir: dir} do
    db = open(dir, max_result_points: 2_500)
    fill(db, 0..7)
    segments = Path.join(dir, "segments")
    too_many = {:error, {:result_too_large, %{option: :max_result_points, limit: 2_500}}}
    for _ <- 1..5, do: assert(TempoDB.columns(db, "m", tags: %{host: "h1"}) == too_many)
    assert TestVM.eventually(fn -> TestVM.only_idle_files?(db, segments) end)
    :ok = TempoDB.close(db)

    [_, _, damaged | _] = Enum.sort(Path.wildcard(Path.join(segments, "**/*.vortex")))
    whole = File.read!(damaged)
    File.write!(damaged, binary_part(whole, 0, byte_size(whole) - 9) <> "123456789")
    db = open(dir)

    for _ <- 1..5,
        do:
          assert(
            {:error, {:corrupt_segment, %{path: ^damaged}}} =
              TempoDB.columns(db, "m", tags: %{host: "h1"})
          )

    assert TestVM.eventually(fn -> TestVM.only_idle_files?(db, segments) end)
    refute_received _
    :ok = TempoDB.close(db)
  end

  test "only with a filter on tags, without a limit, and with few callers", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, 0..3)
    {:ok, context} = TempoDB.Client.context(db)
    tags = [tags: %{host: "h1"}]

    # How many processes a call starts itself. For tasks that is one, which starts them.
    started = fn options ->
      test = self()

      caller =
        spawn(fn ->
          receive do: (:go -> :ok)
          {:ok, _, stats} = Reader.columns(db, "m", options)
          send(test, {:stats, stats})
        end)

      :erlang.trace(caller, true, [:procs])
      send(caller, :go)
      assert_receive {:stats, %{segments_opened: opened}}, 10_000
      assert_receive {:trace, ^caller, :exit, _}, 5_000
      {opened, length(for {:trace, ^caller, :spawn, _, _} <- flush([]), do: 1)}
    end

    assert {4, 1} = started.(tags)
    assert {4, 0} = started.([])
    assert {_, 0} = started.([limit: 3_500] ++ tags)

    {:ok, plan} = TempoDB.Plan.new("m", [], context.options)
    readers = for _ <- 1..3, do: elem(TempoDB.Snapshot.take(context, {:snapshot, plan}), 1)
    assert {4, 0} = started.(tags)
    Enum.each(readers, &TempoDB.Snapshot.release/1)
    :ok = TempoDB.close(db)
  end

  defp flush(found) do
    receive do
      message -> flush([message | found])
    after
      0 -> found
    end
  end
end

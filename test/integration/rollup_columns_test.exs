defmodule TempoDB.RollupColumnsTest do
  # Refreshes that pass the rows of old tables on as columns, against the points themselves.
  use ExUnit.Case, async: true

  alias TempoDB.{Offline, Reader, Rollup, Segment, Snapshot}
  alias TempoDB.Storage.{Manifest, Vortex}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @minute 60_000_000
  @hour 60 * @minute
  @day 24 * @hour
  # The first of a month.
  @start 19_997 * @day

  # A point a minute for each host. Without a host for the first one. Eighths, so that sums have no rounding.
  defp fill(db, from, minutes, hosts, more \\ %{}) do
    for part <- Enum.chunk_every(minutes, max(div(8_000, hosts), 1)) do
      entries =
        for m <- part, h <- 1..hosts do
          tags = if h == 1, do: %{}, else: %{"host" => "h#{h}"}
          tags = Map.put(tags, "zone", "z#{rem(h, 3)}")
          fields = Map.merge(%{"x" => rem(m * h, 77) / 8, "n" => rem(m, 50) * h}, more)
          {"cpu", fields, tags: tags, timestamp: from + m * @minute + h}
        end

      :ok = TempoDB.write_batch(db, entries)
    end

    :ok = TempoDB.flush(db)
  end

  # The same answers with and without rollups.
  defp same(db, range, fields \\ ["x", "n"]) do
    for {interval, group_by} <- [{{:minutes, 1}, ["host", "zone"]}, {{:hours, 1}, ["zone"]}],
        aggregate <- [[:count, :sum, :min, :max], :increase] do
      options = [
        range: range,
        interval: interval,
        group_by: group_by,
        aggregate: aggregate,
        select: fields
      ]

      {:ok, [_ | _] = wanted} = TempoDB.query(db, "cpu", [rollups: false] ++ options)
      {:ok, found, stats} = Reader.all(db, "cpu", options)
      assert stats.rollup == @minute
      # Not with `==`, whose difference would be a long one to print.
      assert Enum.find(Enum.zip(found, wanted), fn {a, b} -> a != b end) == nil
      assert length(found) == length(wanted)
    end
  end

  defp tables(dir) do
    {:ok, manifest} = Manifest.load(dir)
    {manifest, Enum.filter(manifest.segments, &(&1.rollup_id > 0))}
  end

  defp inside(dir, manifest, table, fun) do
    schemas = %{1 => List.last(manifest.schemas)}
    source = %{root: dir, verified: :ets.new(:verified, [:public]), schemas: schemas, tables: []}

    Snapshot.with_local(source, 1, fn snapshot ->
      {:ok, file} = Snapshot.open(snapshot, table)
      fun.(file)
    end)
  end

  defp verified(db, dir) do
    assert {:ok, _} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
    assert {:ok, _} = Offline.verify(dir)
    tables(dir)
  end

  defp open(dir, options \\ []) do
    defaults = [
      maintenance: :manual,
      flush_interval: :infinity,
      rollups: [{"cpu", {:minutes, 1}}]
    ]

    {:ok, db} = TempoDB.open(dir, Keyword.merge(defaults, options))
    db
  end

  # 20 hosts have a known set, and 40 do not. The table is a large one from the start.
  for hosts <- [20, 40] do
    test "a day with #{hosts} hosts, late points, a new column and compaction", %{tmp_dir: dir} do
      hosts = unquote(hosts)
      last = div(17_000, hosts)
      db = open(dir)
      range = {@start, @start + @day}
      fill(db, @start, 0..(last - 1), hosts)
      :ok = TempoDB.maintain(db)

      # At the end, late at the beginning, and in two files that are merged.
      fill(db, @start, last..(last + 9), hosts)
      :ok = TempoDB.maintain(db)
      fill(db, @start, 3..5, hosts)
      :ok = TempoDB.maintain(db)
      fill(db, @start, 200..202, hosts)
      fill(db, @start, (last + 10)..(last + 11), hosts)
      :ok = TempoDB.maintain(db)
      same(db, range)

      # Old rows have nothing for a new column.
      fill(db, @start, (last + 12)..(last + 13), hosts, %{"new" => 5})
      :ok = TempoDB.maintain(db)
      same(db, range, ["n", "new"])

      {_, [table]} = verified(db, dir)
      assert table.rows == (last + 14) * hosts
      known = if hosts == 20, do: Enum.sort(for(h <- 2..20, do: "h#{h}"))
      assert table.tag_sets == [["z0", "z1", "z2"], known]
    end
  end

  test "windows that have expired take their tag values with them", %{tmp_dir: dir} do
    time = :atomics.new(1, signed: true)
    :atomics.put(time, 1, @start + @day)

    options = [
      clock: fn -> :atomics.get(time, 1) end,
      rollups: [{"cpu", {:minutes, 1}, retention: {:days, 1}}]
    ]

    db = open(dir, options)
    # One host is only there in the first hour, and so are 40 others.
    gone =
      for h <- 1..40,
          do: {"cpu", %{"x" => 1.0}, tags: %{"host" => "gone#{h}"}, timestamp: @start + h}

    :ok = TempoDB.write_batch(db, gone)
    fill(db, @start, 0..999, 20)
    :ok = TempoDB.maintain(db)
    :atomics.add(time, 1, 2 * @hour)
    fill(db, @start, 1000..1001, 20)
    :ok = TempoDB.maintain(db)
    same(db, {@start + 2 * @hour, @start + @day})

    {_, [table]} = verified(db, dir)
    assert table.min_ts == @start + 2 * @hour
    assert table.rows == 882 * 20

    assert Enum.sort(table.tag_sets) == [
             Enum.sort(for(h <- 2..20, do: "h#{h}")),
             ["z0", "z1", "z2"]
           ]
  end

  test "days of a month together, with late points between copied days", %{tmp_dir: dir} do
    db = open(dir, compact_files: 2)
    days = 0..7

    for day <- days do
      fill(db, @start + day * @day, 0..99, 5)
      :ok = TempoDB.maintain(db)
    end

    range = {@start, @start + 8 * @day}
    same(db, range)
    {_, combined} = tables(dir)
    assert Enum.any?(combined, &(Segment.day(&1.max_ts) > Segment.day(&1.min_ts)))

    # Two days of the table in the middle, one of them before all of its points.
    fill(db, @start + 2 * @day, 50..52, 6)
    fill(db, @start + 4 * @day - @hour, 0..2, 6)
    :ok = TempoDB.maintain(db)
    same(db, range)
    {_, [_ | _]} = verified(db, dir)
  end

  test "rows count up through the chunks, and none of them is large", %{tmp_dir: dir} do
    db = open(dir)
    fill(db, @start, 0..899, 20)
    :ok = TempoDB.maintain(db)
    fill(db, @start, 500..501, 20)
    :ok = TempoDB.maintain(db)
    {manifest, [table]} = verified(db, dir)
    schema = List.last(manifest.schemas)

    inside(dir, manifest, table, fn file ->
      {:ok, rows} = Vortex.table_at(file, Rollup.schema(schema), 0, table.rows)
      {:ok, %{"seq" => seqs, "ts_us" => times}} = Vortex.lists(rows)
      assert seqs == Enum.to_list(1..18_000)
      assert times == Enum.sort(times)
    end)
  end

  test "rows that are too large for a chunk are copied too", %{tmp_dir: dir} do
    db = open(dir)
    # Vortex counts a text that repeats itself only once.
    long = fn -> Base.encode64(:rand.bytes(2_400)) end

    write = fn minutes ->
      for m <- minutes do
        entries =
          for h <- 1..10,
              do:
                {"cpu", %{"x" => m / 8},
                 tags: %{"host" => "#{m} #{h} #{long.()}"}, timestamp: @start + m * @minute}

        :ok = TempoDB.write_batch(db, entries)
      end

      :ok = TempoDB.flush(db)
    end

    write.(0..399)
    :ok = TempoDB.maintain(db)
    write.(400..401)
    :ok = TempoDB.maintain(db)
    count = [aggregate: :count, interval: {:hours, 1}]
    assert TempoDB.query(db, "cpu", count) == TempoDB.query(db, "cpu", [rollups: false] ++ count)
    {manifest, [table]} = verified(db, dir)
    assert table.rows == 4020
    assert table.tag_sets == [nil]
    schema = Rollup.schema(List.last(manifest.schemas))

    inside(dir, manifest, table, fn file ->
      assert Vortex.table_at(file, schema, 0, 4020) == :too_large
      assert {:ok, _} = Vortex.table_at(file, schema, 0, 256)
    end)
  end
end

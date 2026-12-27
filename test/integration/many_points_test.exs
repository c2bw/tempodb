defmodule TempoDB.ManyPointsTest do
  @moduledoc "Large results are read in another way than small ones and streams, and must be the same."
  use ExUnit.Case, async: true

  alias TempoDB.{Point, Query, Room, Schema}
  alias TempoDB.Storage.Vortex, as: Adapter

  @moduletag :tmp_dir
  @second 1_000_000

  # A stream merges rows, as small results do.
  defp streamed(db, options) do
    query =
      Enum.reduce(options, Query.new("m"), fn
        {:range, {from, to}}, query -> Query.range(query, from, to)
        {:tags, tags}, query -> Query.tags(query, tags)
        {:select, names}, query -> Query.select(query, names)
        {:order, order}, query -> Query.order(query, order)
        {:limit, limit}, query -> Query.limit(query, limit)
      end)

    query |> TempoDB.stream(db) |> Enum.to_list()
  end

  defp check(db, fields) do
    for options <- [
          [],
          [order: :desc],
          [tags: %{host: "a"}],
          [tags: %{host: "b", zone: "é"}, order: :desc],
          [tags: %{host: "nobody"}],
          [range: {1_000 * @second, 4_321 * @second + 1}],
          [range: {500 * @second, 5_000 * @second}, order: :desc, tags: %{host: "a"}],
          [limit: 2_000],
          [limit: 3_333, order: :desc],
          [limit: 5_000, tags: %{host: "a"}],
          [select: [hd(fields)]],
          [select: Enum.take(fields, 2), order: :desc],
          [select: Enum.take(fields, -4)]
        ] do
      wanted = streamed(db, options)
      assert {:ok, wanted} == TempoDB.query(db, "m", options), inspect(options)
      assert {:ok, columns} = TempoDB.columns(db, "m", options)
      times = Enum.map(wanted, &DateTime.to_unix(&1.timestamp, :microsecond))
      assert columns.timestamps == times, inspect(options)

      for {name, column} <- columns.fields,
          do: assert(column == Enum.map(wanted, & &1.fields[name]), inspect({name, options}))

      for {name, column} <- columns.tags,
          do: assert(column == Enum.map(wanted, & &1.tags[name]), inspect({name, options}))
    end
  end

  # Some values are missing, some times are equal, and columns come later.
  defp entries(numbers, fields) do
    for n <- numbers do
      time = div(n, 3) * @second * 3 + if(rem(n, 5) == 0, do: 7, else: 0)
      host = Enum.random(["a", "b", "c"])
      tags = if n > 2_000, do: %{host: host, zone: Enum.random(["é", "z"])}, else: %{host: host}
      some = Enum.take_random(if(n > 2_000, do: fields, else: Enum.take(fields, 3)), 3)
      {"m", Map.new(some, &{&1, value(&1, n)}), tags: tags, timestamp: time}
    end
  end

  defp value("i" <> _, n), do: :rand.uniform(1_000_000) - n
  defp value("f" <> _, n), do: n / 7
  defp value("s" <> _, n), do: String.duplicate("é", rem(n, 9))
  defp value("b" <> _, n), do: rem(n, 2) == 0

  for count <- [1, 2, 3, 4, 5, 7] do
    @tag count: count
    test "#{count} fields in memory, in files, in both, and while a flush is under way",
         %{tmp_dir: dir, count: count} do
      :rand.seed(:exsss, {1, 2, count})
      fields = Enum.take(["i1", "f1", "s1", "b1", "i2", "f2", "s2"], count)
      test = self()
      held = :atomics.new(1, [])

      hold = fn operation, _ ->
        # The third flush.
        if operation == :stage_segment and :atomics.add_get(held, 1, 1) == 3 do
          send(test, {:held, self()})
          receive do: (:go_on -> :ok)
        end

        :ok
      end

      {:ok, db} = TempoDB.open(dir, maintenance: :manual, fault_hook: hold)
      :ok = TempoDB.write_batch(db, entries(1..3_000, fields))
      check(db, fields)
      :ok = TempoDB.flush(db)
      check(db, fields)
      # Behind the file, then between its times.
      :ok = TempoDB.write_batch(db, entries(3_010..6_000, fields))
      check(db, fields)
      :ok = TempoDB.write_batch(db, entries(1_000..4_000, fields))
      check(db, fields)
      :ok = TempoDB.flush(db)
      :ok = TempoDB.write_batch(db, entries(2_000..5_000, fields))
      flush = Task.async(fn -> TempoDB.flush(db) end)
      assert_receive {:held, holder}, 5_000
      :ok = TempoDB.write_batch(db, entries(1..6_500//2, fields))
      check(db, fields)
      send(holder, :go_on)
      :ok = Task.await(flush)
      check(db, fields)
      :ok = TempoDB.close(db)
    end
  end

  test "more rows that share times than become lists at once", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, max_batch_points: 50_000)
    write = &TempoDB.write_batch(db, for(n <- &1, do: {"m", %{n: n}, timestamp: n}))
    :ok = write.(1..80_000//2)
    :ok = TempoDB.flush(db)
    :ok = write.(2..80_000//2)

    for {order, wanted} <- [asc: Enum.to_list(1..80_000), desc: Enum.to_list(80_000..1//-1)] do
      {:ok, columns} = TempoDB.columns(db, "m", order: order)
      assert {columns.timestamps, columns.fields["n"]} == {wanted, wanted}
      {:ok, points} = TempoDB.query(db, "m", order: order)
      assert Enum.map(points, & &1.fields["n"]) == wanted
    end

    :ok = TempoDB.close(db)
  end

  # Sums of tenths show in which order they were added up.
  test "increases do not depend on where the points are, to the last bit", %{tmp_dir: dir} do
    :rand.seed(:exsss, {3, 2, 1})

    entries =
      for n <- 1..9_000 do
        fields = %{x: :rand.uniform(10_000) / 10, n: Enum.random([nil, n])}

        {"m", fields,
         tags: %{host: "h#{rem(n, 3)}", zone: "z#{rem(n, 2)}"}, timestamp: n * @second}
      end

    # Two files that share times, a file on its own, and late points in memory.
    {first, rest} =
      Enum.split_with(entries, fn {_, _, o} -> rem(o[:timestamp], 5 * @second) in [0, @second] end)

    {early, late} = Enum.split_with(rest, fn {_, _, o} -> o[:timestamp] < 6_000 * @second end)
    {second, third} = Enum.split(early, 1_500)
    {:ok, one} = TempoDB.open(Path.join(dir, "one"), maintenance: :manual)
    {:ok, many} = TempoDB.open(Path.join(dir, "many"), maintenance: :manual)

    # Equal times would come in another order.
    for part <- [first, second, third, late], do: :ok = TempoDB.write_batch(one, part)

    for part <- [first, second, third] do
      :ok = TempoDB.write_batch(many, part)
      :ok = TempoDB.flush(many)
    end

    :ok = TempoDB.write_batch(many, late)

    for aggregate <- [:increase, [:increase, :count, :sum, :min, :max, :mean]],
        more <- [
          [],
          [interval: {:minutes, 7}],
          [interval: {:minutes, 5}, group_by: [:zone]],
          [interval: {:hours, 1}, tags: %{host: "h1"}, group_by: [:host]],
          [interval: {:minutes, 5}, tags: %{host: "h1"}, group_by: [:zone]],
          [range: {100 * @second, 8_000 * @second}, interval: {:seconds, 10}]
        ] do
      options = [aggregate: aggregate, select: [:x, :n]] ++ more
      {:ok, [_ | _] = wanted} = TempoDB.query(one, "m", options)
      assert {:ok, wanted} == TempoDB.query(many, "m", options), inspect(options)
    end

    for db <- [one, many], do: :ok = TempoDB.close(db)
  end

  test "of two limits, the one that the points reach first is named", %{tmp_dir: dir} do
    # The later ones are longer.
    text = &String.duplicate("x", if(&1 <= 2_500, do: 1, else: 50))
    entries = for n <- 1..3_000, do: {"m", %{s: text.(n)}, tags: %{host: "a"}, timestamp: n}
    size = &(Point.overhead(2) + 1 + byte_size(text.(&1)))
    bytes = fn count -> Enum.sum(for n <- 1..count, do: size.(n)) end

    for {points, limit, wanted} <- [
          {3_000, bytes.(3_000), :ok},
          {2_999, bytes.(3_000), :max_result_points},
          {3_000, bytes.(3_000) - 1, :max_result_bytes},
          # Both are too low, and one is reached before.
          {2_700, bytes.(2_800), :max_result_points},
          {2_800, bytes.(2_700), :max_result_bytes},
          # At the same point.
          {2_700, bytes.(2_701) - 1, :max_result_points},
          {2_701, bytes.(2_701) - 1, :max_result_bytes}
        ] do
      path = Path.join(dir, "#{points}-#{limit}")
      options = [maintenance: :manual, max_result_points: points, max_result_bytes: limit]
      {:ok, db} = TempoDB.open(path, options)
      :ok = TempoDB.write_batch(db, entries)

      for _ <- [:memory, :file] do
        case TempoDB.query(db, "m") do
          {:ok, points} -> assert {wanted, length(points)} == {:ok, 3_000}
          {:error, {:result_too_large, %{option: option}}} -> assert option == wanted
        end

        :ok = TempoDB.flush(db)
      end

      :ok = TempoDB.close(db)
    end
  end

  test "a caller stays as it was", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)
    :ok = TempoDB.write_batch(db, entries(1..10_000, ["i1", "f1", "s1"]))
    flags = fn -> Process.info(self(), [:min_heap_size, :max_heap_size, :links, :messages]) end
    before = flags.()
    {:ok, wanted} = TempoDB.query(db, "m")
    {:ok, _} = TempoDB.columns(db, "m")
    assert flags.() == before
    assert_raise RuntimeError, fn -> Room.with_room(1_000_000, fn -> raise "x" end) end
    assert flags.() == before

    # A limit of its own is far above the result, but below what would be reserved.
    task =
      Task.async(fn ->
        Process.flag(:max_heap_size, %{size: 1_500_000, kill: true, error_logger: false})
        Room.with_room(16_000_000, fn -> :alive end)
      end)

    assert Task.await(task) == :alive
    assert length(wanted) == 10_000
    :ok = TempoDB.close(db)
  end

  test "rows that are not in order are found" do
    schema = %Schema{id: 1, measurement: "m", version: 1, tags: [], fields: [{"v", :int64}]}
    longs = &for(v <- &1, into: <<>>, do: <<v::little-signed-64>>)

    table = fn keys ->
      {times, seqs} = Enum.unzip(keys)
      count = length(keys)
      packed = {count, {longs.(times), longs.(seqs)}, [], [{longs.(seqs), nil, nil}]}
      {:ok, table} = Adapter.from_packed(packed, schema)
      table
    end

    assert Adapter.in_order?(table.([{1, 5}, {1, 6}, {2, 1}]), 2) == {:ok, true}
    assert Adapter.in_order?(table.([{1, 5}, {1, 6}, {2, 1}]), 1) == {:ok, false}
    assert Adapter.in_order?(table.([{1, 6}, {1, 5}, {2, 1}]), 2) == {:ok, false}
    assert Adapter.in_order?(table.([{2, 1}, {1, 5}]), 2) == {:ok, false}
    assert Adapter.in_order?(table.([{2, 1}]), 2) == {:ok, true}
  end
end

defmodule TempoDB.EtsBufferTest do
  use ExUnit.Case, async: true

  alias TempoDB.EtsBuffer, as: Buffer
  alias TempoDB.Schema

  defp row(time, seq), do: {{time, seq}, {"host-#{seq}"}, {seq / 1, "text #{seq}", nil}}

  test "a view ends at its sequence, whatever is written later" do
    buffer = Buffer.insert(Buffer.new(), [{1, row(5, 1)}, {1, row(1, 2)}, {2, row(0, 3)}], 0)
    later = Buffer.insert(buffer, [{1, row(3, 4)}, {1, row(9, 5)}], 0)
    keys = fn {rows, next} -> {Enum.map(rows, &elem(&1, 0)), next} end

    assert keys.(Buffer.rows(later.table, 1, {0, 0}, 100, 3, 10)) == {[{1, 2}, {5, 1}], :done}
    assert keys.(Buffer.rows(later.table, 1, {0, 0}, 100, 5, 2)) == {[{1, 2}, {3, 4}], {3, 4}}
    assert keys.(Buffer.rows(later.table, 1, {3, 4}, 9, 5, 2)) == {[{5, 1}], :done}
  end

  # Everything that `read/3` returns, in batches.
  defp read_all(table, query, position) do
    case Buffer.read(table, query, position) do
      {rows, :done} -> [rows]
      {rows, next} -> [rows | read_all(table, query, next)]
    end
  end

  test "reading finds the rows of a range with their tags, in both directions" do
    minute = 60_000_000

    # Dense, with many rows in one bucket of time, and sparse, with buckets that have one or none.
    for {name, step} <- [dense: 1_000, mixed: 40 * minute, sparse: 700 * minute] do
      rows =
        for seq <- 1..3_000 do
          place = rem(seq * 37, 1_500) - 700
          # In the mixed one, 50 rows at a time are close together.
          time = if name == :mixed, do: div(place, 50) * step + rem(place, 50), else: place * step

          tags =
            if seq < 1_000, do: {"h#{rem(seq, 7)}"}, else: {"h#{rem(seq, 7)}", "r#{rem(seq, 2)}"}

          {rem(seq, 9) |> div(4), {{time, seq}, tags, {seq}}}
        end

      buffer = Buffer.insert(Buffer.new(), rows, 0)
      times = rows |> Enum.map(fn {_, {{time, _}, _, _}} -> time end) |> Enum.sort()
      at = &Enum.at(times, &1)

      for id <- 0..3,
          {from, to} <- [
            {hd(times), List.last(times) + 1},
            {-10_000_000 * minute, 10_000_000 * minute},
            {at.(700), at.(2_300)},
            {at.(1_400), at.(1_400) + 1},
            {at.(1_500), at.(1_500)},
            {List.last(times) + 1, List.last(times) + step}
          ],
          wanted <- [[], [{0, "h3"}], [{0, "h3"}, {1, "r1"}], [{0, "nobody"}]],
          last_seq <- [3_000, 1_234],
          {order, count} <- [asc: 512, desc: 512, asc: 7, desc: 1] do
        expected =
          for {^id, {{time, seq}, tags, _} = row} <- Enum.sort(rows),
              time >= from and time < to and seq <= last_seq,
              Enum.all?(wanted, fn {n, value} ->
                n < tuple_size(tags) and elem(tags, n) == value
              end),
              do: row

        expected = if order == :desc, do: Enum.reverse(expected), else: expected

        query = %{
          id: id,
          order: order,
          from: from,
          to: to,
          last_seq: last_seq,
          wanted: wanted,
          count: count
        }

        batches = read_all(buffer.table, query, Buffer.start(query))
        assert Enum.concat(batches) == expected, inspect({name, query})
        assert Enum.all?(batches, &(length(&1) <= count))
      end
    end
  end

  test "rows that are written between two batches do not disturb a reader" do
    first = for seq <- 1..2_000, do: {1, row(seq * 10, seq)}
    buffer = Buffer.insert(Buffer.new(), first, 0)

    for order <- [:asc, :desc] do
      query = %{id: 1, order: order, from: 0, to: 30_000, last_seq: 2_000, wanted: [], count: 100}
      {rows, next} = Buffer.read(buffer.table, query, Buffer.start(query))
      # Before, among and after what was read.
      base = if order == :asc, do: 2_000, else: 7_000
      more = for n <- 1..5_000, do: {1, row(n * 5, base + n)}
      Buffer.insert(buffer, more, 0)
      found = rows ++ Enum.concat(read_all(buffer.table, query, next))
      expected = Enum.map(first, &elem(&1, 1))
      assert found == if(order == :asc, do: expected, else: Enum.reverse(expected))
    end
  end

  # Each step takes the lock of the table, for which readers and the writer wait.
  test "few of many rows are found with little work" do
    minute = 60_000_000

    rows =
      for seq <- 1..40_000,
          do: {1, {{div(seq, 10) * 5_000_000, seq}, {"h#{rem(seq, 10)}"}, {seq}}}

    buffer = Buffer.insert(Buffer.new(), rows, 0)
    to = 19_995_000_001

    query = %{
      id: 1,
      order: :asc,
      from: to - 60 * minute,
      to: to,
      last_seq: 40_000,
      wanted: [{0, "h3"}],
      count: 512
    }

    :erlang.trace(self(), true, [:call])
    steps = [:next_lookup, :prev_lookup]
    for name <- steps, do: :erlang.trace_pattern({:ets, name, 2}, true, [:call_time])
    # Other tests run at the same time, so only the calls of this process count.
    calls = fn name ->
      {:call_time, all} = :erlang.trace_info({:ets, name, 2}, :call_time)
      Enum.sum(for {pid, count, _, _} <- all, pid == self(), do: count)
    end

    found = Enum.concat(read_all(buffer.table, query, Buffer.start(query)))
    assert length(found) == 720
    # Of 7,200 rows in the range.
    assert calls.(:next_lookup) in 1..1_000

    [{{_, 39_993}, _, _}] =
      buffer.table |> Buffer.read(%{query | order: :desc, count: 1}, {to, 0}) |> elem(0)

    assert calls.(:prev_lookup) in 1..50

    # A short range in a crowded bucket goes from row to row, rather than through all that is there.
    crowd = Buffer.insert(Buffer.new(), for(seq <- 1..40_000, do: {1, row(seq, seq)}), 0)
    before = calls.(:next_lookup)
    short = %{query | from: 30_000, to: 31_000, wanted: []}

    assert crowd.table |> read_all(short, Buffer.start(short)) |> Enum.concat() |> length() ==
             1_000

    assert calls.(:next_lookup) - before >= 1_000

    for name <- steps, do: :erlang.trace_pattern({:ets, name, 2}, false, [:call_time])
  end

  test "folding sees the same rows as reading them, wherever a range starts and ends" do
    rows = for seq <- 1..5_000, do: {rem(seq, 7) |> div(3), row(rem(seq * 37, 900) - 300, seq)}
    buffer = Buffer.insert(Buffer.new(), rows, 0)
    collect = fn time, tags, fields, acc -> [{time, tags, fields} | acc] end

    for id <- 0..3,
        {from, to} <- [
          {-300, 600},
          {-999, 999},
          {-300, -10},
          {0, 600},
          {5, 6},
          {7, 7},
          {700, 800}
        ],
        last_seq <- [5_000, 2_345, 0] do
      expected =
        for {^id, {{time, seq}, tags, fields}} <- Enum.sort(rows),
            time >= from and time < to and seq <= last_seq,
            do: {time, tags, fields}

      found = Buffer.fold(buffer.table, id, from, to, last_seq, [], collect)
      assert Enum.reverse(found) == expected
    end
  end

  test "rows are counted by measurement and day, in whatever order they come" do
    day = 86_400_000_000
    times = [0, day - 1, day, -1, -day, -day - 1, 0]
    rows = for {time, n} <- Enum.with_index(times ++ times), do: {rem(n, 3), row(time, n + 1)}

    count = fn rows ->
      Enum.frequencies_by(rows, fn {id, {{t, _}, _, _}} -> {id, Integer.floor_div(t, day)} end)
    end

    # The same time in two measurements, one after the other.
    rows = rows ++ [{1, row(5, 15)}, {2, row(5, 16)}, {2, row(6, 17)}, {1, row(7, 18)}]
    {first, second} = Enum.split(rows, 7)
    buffer = Buffer.new() |> Buffer.insert(first, 0) |> Buffer.insert(second, 0)
    assert buffer.partitions == count.(rows)
    assert buffer.rows == length(rows)
  end

  test "chunks keep order and respect both bounds" do
    rows = for seq <- 1..100, do: {1, row(rem(seq * 37, 50), seq)}
    buffer = Buffer.insert(Buffer.new(), rows, 0)
    expected = rows |> Enum.map(&elem(&1, 1)) |> Enum.sort()

    for {max_rows, max_bytes} <- [{7, 1_000_000}, {100, 2_000}, {1, 1}] do
      chunks = Enum.to_list(Buffer.chunks(buffer.table, 1, 0, max_rows, max_bytes))
      assert Enum.concat(chunks) == expected
      assert Enum.all?(chunks, &(length(&1) <= max_rows))
      size = fn chunk -> chunk |> Enum.map(fn row -> Schema.row_bytes(row) end) |> Enum.sum() end
      assert Enum.all?(chunks, &(length(&1) == 1 or size.(&1) <= max_bytes))
    end
  end

  test "the memory estimate is not below what ETS takes" do
    for text <- ["", String.duplicate("x", 60), String.duplicate("x", 1000)], tags <- [0, 4] do
      rows =
        for seq <- 1..2_000 do
          tags = List.to_tuple(List.duplicate(text, tags))
          {1, {{seq, seq}, tags, {seq, seq / 1, text <> "#{seq}"}}}
        end

      buffer = Buffer.insert(Buffer.new(), rows, 0)
      estimate = rows |> Enum.map(&Schema.row_bytes(elem(&1, 1))) |> Enum.sum()
      # Binaries over 64 bytes are outside the table, and at least partly shared.
      actual = :ets.info(buffer.table, :memory) * :erlang.system_info(:wordsize)

      assert estimate >= actual,
             "#{estimate} < #{actual} for #{byte_size(text)} bytes, #{tags} tags"

      assert estimate <= 3 * (actual + 2_000 * (tags + 1) * byte_size(text))
    end
  end
end

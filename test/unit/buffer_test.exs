defmodule TempoDB.BufferTest do
  @moduledoc "The native buffer gives what the one in ETS gives."
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TempoDB.{Buffer, EtsBuffer, Native, Schema, Segment}
  alias TempoDB.Storage.{Codec, Vortex}

  @minute 60_000_000
  @i64 0x7FFFFFFFFFFFFFFF
  @first DateTime.to_unix(~U[-9999-01-01 00:00:00.000000Z], :microsecond)
  @last DateTime.to_unix(~U[9999-12-31 23:59:59.999999Z], :microsecond)

  # A measurement that gets columns twice, and one without tags.
  @tags ["a", "b", "c"]
  @fields [{"f", :float64}, {"i", :int64}, {"s", :string}, {"b", :boolean}, {"g", :float64}]
  @versions [{1, 1}, {1, 4}, {3, 5}]
  @bare %Schema{id: 9, measurement: "bare", version: 1, tags: [], fields: [{"i", :int64}]}

  defp schemas(version) do
    {tags, fields} = Enum.at(@versions, version)

    wide = %Schema{
      id: 1,
      measurement: "wide",
      version: version + 1,
      tags: Enum.take(@tags, tags),
      fields: Enum.take(@fields, fields)
    }

    %{1 => wide, 9 => @bare}
  end

  # Rows are `{id, time, tags, fields}`.
  defp payload(rows) do
    Enum.reduce(rows, <<>>, fn {id, time, tags, fields}, done ->
      Codec.row(done, id, {{time, nil}, tags, fields})
    end)
  end

  defp insert!(buffer, rows, schemas) do
    first = buffer.last_seq + 1
    {:ok, buffer} = Buffer.insert(buffer, payload(rows), length(rows), first, schemas)
    buffer
  end

  # Both buffers after some batches, given as `{version, rows}`.
  defp both(batches) do
    Enum.reduce(batches, {EtsBuffer.new(), Buffer.new()}, fn {version, rows}, {ets, native} ->
      keyed =
        for {{id, time, tags, fields}, seq} <- Enum.with_index(rows, native.last_seq + 1),
            do: {id, {{time, seq}, tags, fields}}

      bytes = keyed |> Enum.map(fn {_, row} -> Schema.row_bytes(row) end) |> Enum.sum()

      # Readers between two writes make the buffer sort late points, which the next write must undo.
      Buffer.fold(native.table, 1, @first, @last, native.last_seq, nil, fn _, _, _, _ ->
        nil
      end)

      {EtsBuffer.insert(ets, keyed, bytes), insert!(native, rows, schemas(version))}
    end)
  end

  defp read_all(module, table, query, place, done \\ []) do
    {rows, next} = module.read(table, query, place)
    assert length(rows) <= query.count
    done = [rows | done]

    if next == :done,
      do: done |> Enum.reverse() |> Enum.concat(),
      else: read_all(module, table, query, next, done)
  end

  # Files with the same types, values and statistics, and the values of tags. Their bytes can differ if a column has
  # short and long strings, as Vortex then keeps the bytes of the short ones in small files.
  defp same_file!(schema, chunks, wanted) do
    [{known, content}, other] =
      for chunks <- [chunks, wanted] do
        {:ok, bytes, stats, sets} = Vortex.build(schema, chunks)
        {:ok, file} = Elixir.Vortex.open({:binary, bytes})
        {:ok, table} = Elixir.Vortex.collect(file)
        columns = Elixir.Vortex.Array.to_columns!(table, structs: false)
        {{stats, sets}, exact({Elixir.Vortex.Array.dtype(table), columns})}
      end

    assert {known, content} == other
    known
  end

  # What each call returns, apart.
  defp blocks(_table, _query, :done), do: []

  defp blocks(table, query, place) do
    {rows, next} = Buffer.read(table, query, place)
    [rows | blocks(table, query, next)]
  end

  # ETS keeps rows as short as they were. `==` would take 1 for 1.0, and 0.0 for -0.0.
  defp same!(native, ets) do
    full = fn {key, tags, fields} -> {key, pad(tags, 3), pad(fields, 5)} end
    assert exact(Enum.map(native, full)) == exact(Enum.map(ets, full))
  end

  defp pad(tuple, size),
    do: List.to_tuple(Tuple.to_list(tuple) ++ List.duplicate(nil, size - tuple_size(tuple)))

  defp exact(term), do: :erlang.term_to_binary(term, [:deterministic])

  defp query(more), do: Map.merge(%{order: :asc, wanted: [], count: 1000, last_seq: @i64}, more)

  ## Random rows

  defp or_nil(data), do: frequency([{4, data}, {1, constant(nil)}])

  defp time do
    frequency([
      # Few of them, so that some are equal, over some buckets and two days.
      {10, map(integer(-30..30), &(&1 * @minute))},
      {3, integer((-10 * @minute)..(10 * @minute))},
      {1, member_of([0, -1, 5 * @minute, 5 * @minute - 1, 1440 * @minute, @first, @last])}
    ])
  end

  # Any float, from its bits. `float/0` takes ever longer with each run.
  defp value(:float64) do
    bits =
      map({integer(0..1), integer(0..0x7FE), integer(0..0xFFFFFFFFFFFFF)}, fn {sign, exp, part} ->
        <<float::float-64>> = <<sign::1, exp::11, part::52>>
        float
      end)

    one_of([bits, member_of([0.0, -0.0, 1.5, -2.25])])
  end

  defp value(:int64), do: one_of([integer(), member_of([@i64, -@i64 - 1, 0])])
  defp value(:string), do: one_of([string(:printable, max_length: 8), string(:ascii, length: 70)])
  defp value(:boolean), do: boolean()

  defp tuple_of(data), do: data |> fixed_list() |> map(&List.to_tuple/1)

  defp row(version) do
    %{1 => %{tags: tags, fields: fields}} = schemas(version)
    tag = or_nil(member_of(["", "x", "y", "é"]))
    tags = tuple_of(Enum.map(tags, fn _ -> tag end))
    fields = tuple_of(Enum.map(fields, fn {_, type} -> or_nil(value(type)) end))

    frequency([
      {5, tuple({constant(1), time(), tags, fields})},
      {1, tuple({constant(9), time(), constant({}), tuple_of([value(:int64)])})}
    ])
  end

  # Versions only rise.
  defp batches do
    gen all(
          counts <- fixed_list(for _ <- 0..2, do: integer(0..4)),
          batches <-
            fixed_list(
              for {count, version} <- Enum.with_index(counts), _ <- 1..count//1 do
                tuple({constant(version), list_of(row(version), min_length: 1, max_length: 40)})
              end
            )
        ) do
      batches
    end
  end

  # The batches of a query, whose places go from the start to the end.
  defp batches_of(read, place) do
    Stream.unfold(place, fn
      :done -> nil
      place -> read.(place)
    end)
  end

  # Rows as columns, as lists and packed, against rows that have only the columns of their bucket.
  defp same_columns!(table, query, rows) do
    at = &if(&2 < tuple_size(&1), do: elem(&1, &2))
    column = fn part, place -> Enum.map(rows, &at.(elem(&1, part), place)) end
    {times, seqs} = rows |> Enum.map(&elem(&1, 0)) |> Enum.unzip()
    start = Buffer.start(query)

    batches = batches_of(&Buffer.columns(table, query, &1), start) |> Enum.to_list()

    for {count, times, seqs, tags, fields} <- batches do
      assert count <= query.count
      for column <- [times, seqs | tags ++ fields], do: assert(length(column) == count)
      assert {length(tags), length(fields)} == {length(query.tags), length(query.fields)}
    end

    all = fn get -> Enum.flat_map(batches, get) end
    assert {all.(&elem(&1, 1)), all.(&elem(&1, 2))} == {times, seqs}

    for {part, places} <- [{1, query.tags}, {2, query.fields}],
        {place, n} <- Enum.with_index(places) do
      assert exact(all.(&Enum.at(elem(&1, part + 2), n))) == exact(column.(part, place))
    end

    # Counted first, then in front of what is there, up to any place.
    {sizes, _} =
      batches_of(
        fn place ->
          {sizes, next} = Buffer.sizes(table, query, place)
          {{sizes, next}, next}
        end,
        start
      )
      |> Enum.map_reduce({0, 0}, fn {{count, bytes}, next}, {rows, sum} ->
        {{rows + count, sum + bytes, next}, {rows + count, sum + bytes}}
      end)

    for {count, bytes, next} <- Enum.uniq([hd(sizes), List.last(sizes)]) do
      some = Enum.take(rows, count)

      columns =
        for {part, places} <- [{1, query.tags}, {2, query.fields}] do
          for place <- places, do: for(row <- some, do: at.(elem(row, part), place))
        end

      texts = for column <- Enum.concat(columns), v <- column, is_binary(v), do: byte_size(v)
      assert bytes == Enum.sum(texts)
      old = &Enum.map(&1, fn _ -> [:old] end)
      lists = {[:old], old.(query.tags), old.(query.fields)}
      [tags, fields] = for part <- columns, do: Enum.map(part, &(&1 ++ [:old]))
      wanted = {Enum.take(times, count) ++ [:old], tags, fields}
      assert exact(Buffer.prepend(table, query, next, lists)) == exact(wanted)
    end

    types = Enum.map(@fields, &elem(&1, 1))
    numbers = for place <- query.fields, place in [0, 1, 4], do: {place, Enum.at(types, place)}
    # The other measurement has an integer first.
    numbers = if query.id == 9, do: [], else: numbers
    query = %{query | fields: numbers}
    batches = batches_of(&Buffer.packed(table, query, &1), start) |> Enum.to_list()
    all = fn get -> batches |> Enum.map(get) |> IO.iodata_to_binary() end
    longs = &for(<<v::little-signed-64 <- &1>>, do: v)
    assert longs.(all.(fn {_, _, {times, _}, _} -> times end)) == times
    assert longs.(all.(fn {_, _, {_, seqs}, _} -> seqs end)) == seqs

    for {{place, type}, n} <- Enum.with_index(numbers) do
      values = column.(2, place)
      valid = for v <- values, into: <<>>, do: if(v == nil, do: <<0>>, else: <<1>>)

      packed =
        for v <- values, into: <<>> do
          if type == :int64, do: <<v || 0::little-signed-64>>, else: <<v || 0.0::float-little-64>>
        end

      assert all.(fn {_, _, _, fields} -> fields |> Enum.at(n) |> elem(1) end) == valid
      assert all.(fn {_, _, _, fields} -> fields |> Enum.at(n) |> elem(0) end) == packed
    end

    sets = for {_, tags, _} <- rows, do: query.tags |> Enum.map(&at.(tags, &1)) |> List.to_tuple()

    Enum.reduce(batches, sets, fn {count, series, _, _}, sets ->
      {these, sets} = Enum.split(sets, count)
      assert series == these |> Enum.uniq() |> Enum.take(2)
      sets
    end)
  end

  property "queries and folds see the same rows in the same order" do
    check all(
            batches <- batches(),
            asks <-
              list_of(
                fixed_map(%{
                  id: member_of([1, 1, 1, 9, 5]),
                  order: member_of([:asc, :desc]),
                  from: time(),
                  to: time(),
                  seen: integer(0..100),
                  # From one row to more than there are, on both kinds of schedulers.
                  count: member_of([1, 3, 100, 101, 1000]),
                  wanted:
                    member_of([[], [{0, "x"}], [{0, "y"}, {1, "é"}], [{2, ""}], [{0, "none"}]]),
                  view:
                    fixed_map(%{
                      tags: member_of([[], [0], [0, 1, 2], [2, 0]]),
                      fields: member_of([[], [1], [0, 1, 2, 3, 4], [4, 2, 0]])
                    })
                }),
                length: 12
              ),
            max_runs: 150
          ) do
      {ets, native} = both(batches)

      assert Map.take(native, [:rows, :bytes, :partitions]) ==
               Map.take(ets, [:rows, :bytes, :partitions])

      assert Buffer.size(native.table) == ets.rows

      for ask <- asks do
        # The view of a moment between two writes, or within one.
        query = Map.put(ask, :last_seq, div(ets.rows * ask.seen, 100))
        start = Buffer.start(query)
        assert start == EtsBuffer.start(query)
        wanted = read_all(EtsBuffer, ets.table, query, start)
        same!(read_all(Buffer, native.table, query, start), wanted)
        same_columns!(native.table, Map.merge(query, ask.view), wanted)

        %{id: id, from: from, to: to, last_seq: last_seq} = query

        fold = fn module, table ->
          add = fn time, tags, fields, rows -> [{time, tags, fields} | rows] end
          module.fold(table, id, from, to, last_seq, [], add, query.wanted)
        end

        same!(fold.(Buffer, native.table), fold.(EtsBuffer, ets.table))
        span = Buffer.span(native.table, id, from, to)
        # ETS looks for no row if the range is empty.
        if from < to,
          do: assert(span == EtsBuffer.span(ets.table, id, from, to)),
          else: assert(!span)
      end

      for {{id, day}, count} <- ets.partitions,
          {rows, bytes} <- [{8192, 4_000_000}, {7, 2_000}] do
        {from, to} = Segment.day_range(day)
        last = batches |> Enum.map(&elem(&1, 0)) |> Enum.max(fn -> 0 end)
        schema = schemas(last)[id]
        query = query(%{id: id, from: from, to: to, count: rows})
        # Rows from the library, as those of ETS are shorter if they are from before a column.
        wanted = EtsBuffer.split_blocks(blocks(native.table, query, Buffer.start(query)), bytes)
        same!(Enum.concat(wanted), Enum.concat(EtsBuffer.chunks(ets.table, id, day, rows, bytes)))
        chunks = Enum.to_list(Buffer.chunks(native, schema, day, rows, bytes))
        assert Enum.map(chunks, &(&1 |> elem(1) |> elem(0))) == Enum.map(wanted, &length/1)
        assert %{rows: ^count} = same_file!(schema, chunks, wanted) |> elem(0)
      end

      EtsBuffer.delete(ets)
      Buffer.delete(native)
    end
  end

  # As `EtsBuffer.sums/4` returns them.
  defp sums(tables, ranges, query, max) do
    with {:ok, windows, groups, fields} <- Buffer.sums(tables, ranges, query, max) do
      keys = Enum.zip(windows, groups)
      assert Enum.uniq(keys) == keys

      columns =
        for field <- fields,
            do: Enum.zip_with(Keyword.values(field), &Map.new(Enum.zip(query.stats, &1)))

      rows =
        if columns == [], do: Enum.map(keys, fn _ -> [] end), else: Enum.zip_with(columns, & &1)

      {:ok, Map.new(Enum.zip(keys, rows))}
    end
  end

  defp interval do
    member_of([
      nil,
      1,
      7_000_000,
      @minute,
      5 * @minute,
      60 * @minute,
      7 * @minute,
      1440 * @minute,
      @i64
    ])
  end

  defp stats do
    # The planner only takes numbers for others than the count.
    one_of([
      tuple({constant([:count]), list_of(member_of([0, 1, 2, 3, 4]), max_length: 3)}),
      tuple(
        {member_of([[:count, :sum], [:count, :min, :max], [:count, :max, :sum, :min]]),
         list_of(member_of([0, 1, 4]), min_length: 1, max_length: 3)}
      )
    ])
  end

  property "sums are those of adding up row by row, to the last bit" do
    check all(
            # Two buffers, as while a flush is under way, with the same tag values in another order.
            first <- batches(),
            second <- batches(),
            asks <-
              list_of(
                fixed_map(%{
                  interval: interval(),
                  tags: member_of([[], [0], [2], [2, 0], [0, 1, 2]]),
                  wanted: member_of([[], [], [{0, "x"}], [{0, "y"}, {1, "é"}], [{0, "none"}]]),
                  stats: stats(),
                  ranges: list_of(tuple({time(), time()}), min_length: 1, max_length: 3),
                  seen: tuple({integer(0..100), integer(50..100)}),
                  max: member_of([1, 3, 1_000, 1_000, 1_000])
                }),
                length: 12
              ),
            max_runs: 200
          ) do
      buffers = [both(first), both(second)]

      for ask <- asks do
        {stats, fields} = ask.stats
        query = Map.merge(ask, %{id: 1, stats: stats, fields: fields})

        tables = fn at ->
          for {pair, seen} <- Enum.zip(buffers, Tuple.to_list(ask.seen)),
              do: {elem(pair, at).table, div(elem(pair, 0).rows * seen, 100)}
        end

        wanted = EtsBuffer.sums(tables.(0), ask.ranges, query, ask.max)
        assert exact(sums(tables.(1), ask.ranges, query, ask.max)) == exact(wanted)
      end

      for {ets, native} <- buffers, do: {EtsBuffer.delete(ets), Buffer.delete(native)}
    end
  end

  # As `EtsBuffer.increases/5` returns them.
  defp increases(source, range, query, before, max) do
    with {{:ok, windows, groups, fields}, series, lasts} <-
           Buffer.increases(source, range, query, before, max) do
      keys = Enum.zip(windows, groups) ++ Enum.map(series, &{:last, &1})
      assert Enum.uniq(keys) == keys

      columns =
        for field <- fields,
            do: Enum.zip_with(Keyword.values(field), &Map.new(Enum.zip(query.stats, &1)))

      Map.new(Enum.zip(keys, Enum.zip_with(columns, & &1) ++ Enum.zip_with(lasts, & &1)))
    end
  end

  # What is known so far, for the points that follow.
  defp before(parts) do
    windows = for {{window, _}, _} <- parts, is_integer(window), do: window
    latest = Enum.max(windows, fn -> nil end)
    stats = [:count, :sum, :min, :max, :increase]

    {for({{:last, tags}, values} <- parts, do: {tags, values}),
     for {{window, group}, fields} <- parts, is_integer(window), window == latest do
       {window, group, for(field <- fields, do: Enum.map(stats, &field[&1]))}
     end}
  end

  property "increases are those of following row by row, also after earlier points" do
    check all(
            batches <- batches(),
            asks <-
              list_of(
                fixed_map(%{
                  interval: interval(),
                  tags: member_of([[], [0], [2], [2, 0], [0, 1, 2]]),
                  wanted: member_of([[], [], [{0, "x"}], [{0, "y"}, {1, "é"}], [{0, "none"}]]),
                  stats: member_of([[:count, :increase], [:count, :increase, :max, :sum, :min]]),
                  fields:
                    list_of(member_of([{0, :float64}, {1, :int64}, {4, :float64}]),
                      min_length: 1,
                      max_length: 3
                    ),
                  times: list_of(time(), length: 3),
                  seen: integer(50..100),
                  max: member_of([1, 3, 6, 1_000, 1_000, 1_000])
                }),
                length: 12
              ),
            max_runs: 200
          ) do
      {ets, native} = both(batches)

      for ask <- asks do
        query = Map.merge(ask, %{id: 1, series: ask.tags ++ ([0, 1, 2] -- ask.tags)})
        [from, middle, to] = Enum.sort(ask.times)
        seen = div(ets.rows * ask.seen, 100)

        Enum.reduce_while([{from, middle}, {middle, to}], {[], []}, fn range, before ->
          wanted = EtsBuffer.increases({ets.table, seen}, range, query, before, ask.max)
          found = increases({native.table, seen}, range, query, before, ask.max)
          assert exact(found) == exact(wanted)
          if wanted == :too_many, do: {:halt, nil}, else: {:cont, before(wanted)}
        end)
      end

      EtsBuffer.delete(ets)
      Buffer.delete(native)
    end
  end

  test "increases of floats in tenths, of counters that start again and beyond the floats" do
    :rand.seed(:exsss, {7, 8, 9})

    rows =
      for _ <- 1..3_000 do
        f =
          if :rand.uniform(300) == 1,
            do: Enum.random([1.7e308, -1.7e308]),
            else: :rand.uniform(1_000) / 10

        i = Enum.random([nil, :rand.uniform(1_000), @i64, -@i64 - 1])
        time = :rand.uniform(180 * @minute) - 60 * @minute
        {1, time, {Enum.random(["x", "y", nil])}, {f, i, nil, nil}}
      end

    {ets, native} = both([{1, rows}])
    query = %{id: 1, series: [0, 1, 2], fields: [{0, :float64}, {1, :int64}], wanted: []}

    for interval <- [nil, @minute, 7 * @minute, 60 * @minute], tags <- [[], [0]] do
      query =
        Map.merge(query, %{interval: interval, tags: tags, stats: [:count, :sum, :increase]})

      Enum.reduce([{@first, 11 * @minute}, {11 * @minute, @last}], {[], []}, fn range, before ->
        wanted = EtsBuffer.increases({ets.table, 3_000}, range, query, before, 100_000)
        found = increases({native.table, 3_000}, range, query, before, 100_000)
        assert exact(found) == exact(wanted)
        before(wanted)
      end)
    end
  end

  describe "sums" do
    defp sum(rows, more \\ %{}, max \\ 1_000) do
      buffer = insert!(Buffer.new(), rows, schemas(1))
      query = %{id: 1, interval: nil, tags: [], fields: [0, 1], wanted: []}
      query = Map.merge(Map.put(query, :stats, [:count, :sum, :min, :max]), more)
      sums([{buffer.table, buffer.last_seq}], [{@first, @last}], query, max)
    end

    defp values(all), do: for({f, i} <- all, do: {1, 5, {"x"}, {f, i, nil, nil}})

    test "of integers are exact, and of floats are infinite for ever" do
      big = List.duplicate({1.7e308, @i64}, 5) ++ [{-1.7e308, 1}]
      assert {:ok, %{{0, {}} => [f, i]}} = sum(values(big))
      assert f == %{count: 6, sum: :infinity, min: -1.7e308, max: 1.7e308}
      assert i == %{count: 6, sum: 5 * @i64 + 1, min: 1, max: @i64}
      small = List.duplicate({-1.7e308, -@i64 - 1}, 3)
      assert {:ok, %{{0, {}} => [%{sum: :infinity}, %{sum: sum}]}} = sum(values(small))
      assert sum == 3 * (-@i64 - 1)
    end

    test "keep the first of equal values, and have nil without any" do
      for zeros <- [[0.0, -0.0], [-0.0, 0.0]] do
        assert {:ok, %{{0, {}} => [f, i]}} = sum(values(Enum.map(zeros, &{&1, nil})))
        assert exact([f.min, f.max]) == exact([hd(zeros), hd(zeros)])
        assert i == %{count: 0, sum: nil, min: nil, max: nil}
      end

      # A single one is not added to anything.
      assert {:ok, %{{0, {}} => [f, _]}} = sum(values([{-0.0, 1}]))
      assert exact(f.sum) == exact(-0.0)
    end

    # Tenths, whose sums show in what order they were added.
    test "add floats in the same order as before" do
      :rand.seed(:exsss, {4, 5, 6})

      pairs =
        for _ <- 1..2 do
          rows =
            for _ <- 1..2_000 do
              time = :rand.uniform(180 * @minute) - 60 * @minute
              {1, time, {"h#{:rand.uniform(2)}"}, {:rand.uniform(1_000) / 10, nil, nil, nil}}
            end

          both([{1, rows}])
        end

      tables = fn at -> for pair <- pairs, do: {elem(pair, at).table, 2_000} end
      # Whole buckets, parts of some at the ends, and two ranges with the same windows.
      ranges = [
        [{@first, @last}],
        [{-7 * @minute, 61 * @minute}],
        [{0, 12 * @minute}, {12 * @minute, 100 * @minute}]
      ]

      query = %{id: 1, tags: [0], fields: [0], wanted: [], stats: [:count, :sum]}

      results =
        for ranges <- ranges,
            interval <- [nil, 7_000_000, @minute, 5 * @minute, 7 * @minute, 60 * @minute] do
          query = Map.put(query, :interval, interval)
          wanted = EtsBuffer.sums(tables.(0), ranges, query, 100_000)

          assert exact(sums(tables.(1), ranges, query, 100_000)) == exact(wanted),
                 inspect({ranges, interval})

          wanted
        end

      assert length(results) == 18
    end

    test "stop at the limit of groups" do
      rows = for n <- 1..50, do: {1, n, {"h#{n}"}, {1.0, n, nil, nil}}
      assert {:ok, parts} = sum(rows, %{tags: [0]}, 50)
      assert map_size(parts) == 50
      assert sum(rows, %{tags: [0]}, 49) == :too_many
      assert sum(rows, %{interval: 1}, 49) == :too_many
    end

    test "of more rows than one hold of the lock takes" do
      # Late points too, in one bucket.
      times = for n <- 1..120_001, do: rem(n * 7_919, 120_001)
      buffer = insert!(Buffer.new(), for(t <- times, do: {9, t, {}, {t}}), schemas(0))
      query = %{id: 9, tags: [], fields: [0], wanted: [], stats: [:count, :sum]}

      for interval <- [nil, 1_000, 5 * @minute], from <- [0, 11] do
        query = Map.put(query, :interval, interval)
        {:ok, parts} = sums([{buffer.table, 120_001}], [{from, @last}], query, 1_000)

        assert parts |> Map.values() |> Enum.map(fn [part] -> part.count end) |> Enum.sum() ==
                 120_001 - from

        assert parts |> Map.values() |> Enum.map(fn [part] -> part.sum end) |> Enum.sum() ==
                 Enum.sum(from..120_000)
      end
    end

    test "of a buffer that was deleted raise" do
      buffer = insert!(Buffer.new(), [{9, 1, {}, {1}}], schemas(0))
      Buffer.delete(buffer)
      query = %{id: 9, interval: nil, tags: [], fields: [0], wanted: [], stats: [:count]}
      assert_raise ArgumentError, fn -> Buffer.sums([{buffer.table, 1}], [{0, 5}], query, 10) end
    end
  end

  test "a query goes on where it was, also when late points came meanwhile" do
    rows = fn times -> for t <- times, do: {9, t, {}, {t}} end
    buffer = insert!(Buffer.new(), rows.(1..500), schemas(0))

    for order <- [:asc, :desc], count <- [100, 150] do
      query = query(%{id: 9, order: order, from: 0, to: 1000, count: count, last_seq: 500})
      {first, place} = Buffer.read(buffer.table, query, Buffer.start(query))
      more = Buffer.new() |> insert!(rows.(1..500), schemas(0))
      more = insert!(more, rows.(Enum.shuffle(1..500)), schemas(0))
      rest = read_all(Buffer, more.table, query, place)
      times = Enum.map(first ++ rest, fn {{time, _}, _, _} -> time end)
      assert times == if(order == :asc, do: Enum.to_list(1..500), else: Enum.to_list(500..1//-1))
    end
  end

  test "late points between reads leave the rows as a new sort would have them" do
    :rand.seed(:exsss, {1, 2, 3})
    schema = %{9 => @bare}
    ask = query(%{id: 9, from: 0, to: 15 * @minute, count: 100_000})

    for {spread, most} <- [{15 * @minute, 300}, {20, 40}, {15 * @minute, 3}] do
      Enum.reduce(1..60, {Buffer.new(), []}, fn round, {buffer, rows} ->
        # Points in order at first, and many of one time where the spread is small.
        times = for _ <- 1..:rand.uniform(most), do: :rand.uniform(spread) - 1
        times = if round < 5, do: Enum.sort(times), else: times
        seqs = Enum.zip(times, (buffer.last_seq + 1)..(buffer.last_seq + length(times)))
        buffer = insert!(buffer, for({t, seq} <- seqs, do: {9, t, {}, {seq}}), schema)
        rows = seqs ++ rows

        # Some inserts follow each other without a reader.
        if :rand.uniform(3) > 1 do
          {found, :done} = Buffer.read(buffer.table, ask, {0, 0})
          assert found == for({_, seq} = key <- Enum.sort(rows), do: {key, {}, {seq}})
          seen = div(buffer.last_seq, 2)
          {found, :done} = Buffer.read(buffer.table, %{ask | last_seq: seen}, {0, 0})

          assert Enum.map(found, &elem(&1, 0)) ==
                   Enum.sort(for {_, s} = k <- rows, s <= seen, do: k)
        end

        {buffer, rows}
      end)
    end
  end

  test "one bucket never holds two orders of its rows" do
    rows = fn range -> for t <- range, do: {9, t, {}, {t}} end
    buffer = insert!(Buffer.new(), rows.(10_000..1//-1), schemas(0))
    ask = query(%{id: 9, from: 0, to: @minute})
    empty = Native.buffer_memory(buffer.table)
    Buffer.read(buffer.table, ask, {0, 0})
    order = Native.buffer_memory(buffer.table) - empty
    assert order in 40_000..40_100

    # The rows have room for this one. The old order stays until a reader makes the next one of it.
    buffer = insert!(buffer, rows.(1..1), schemas(0))
    assert Native.buffer_memory(buffer.table) - empty == order
    Buffer.read(buffer.table, ask, {0, 0})
    assert Native.buffer_memory(buffer.table) - empty == order + 4
    assert buffer.bytes + buffer.overhead > Native.buffer_memory(buffer.table)
  end

  test "one wanted row among many is found in several calls" do
    rows = for t <- 1..120_000, do: {1, t, {if(t == 60_000, do: "x", else: "y")}, {1.0}}
    buffer = insert!(Buffer.new(), rows, schemas(0))

    for order <- [:asc, :desc], count <- [1, 1000] do
      query = query(%{id: 1, order: order, from: 0, to: @last, wanted: [{0, "x"}], count: count})

      assert {[], {_, _} = place} =
               Buffer.read(buffer.table, query, Buffer.start(query))

      assert [{{60_000, 60_000}, {"x"}, {1.0}}] =
               read_all(Buffer, buffer.table, query, place)
    end
  end

  describe "a damaged payload" do
    property "gives the reason of the codec and adds nothing" do
      check all(
              rows <- list_of(row(2), min_length: 1, max_length: 8),
              whole = payload(rows),
              at <- integer(0..(byte_size(whole) - 1)),
              damage <-
                one_of([
                  constant(:cut),
                  constant(:more),
                  constant(:count),
                  tuple({constant(:byte), integer(0..255)}),
                  # As long as strings can be, or longer, and floats that are none.
                  tuple(
                    {constant(:bytes), member_of([<<-1::32>>, <<-2::32>>, <<0x7FF0::16, 0::48>>])}
                  )
                ]),
              max_runs: 1_500
            ) do
        <<before::binary-size(^at), byte, rest::binary>> = whole

        {bytes, count} =
          case damage do
            :cut -> {before, length(rows)}
            :more -> {whole <> <<byte>>, length(rows)}
            :count -> {whole, length(rows) + 1}
            {:byte, other} -> {before <> <<other>> <> rest, length(rows)}
            {:bytes, more} -> {before <> more <> rest, length(rows)}
          end

        schemas = schemas(2)
        codec = Codec.run(fn -> Codec.take_rows(bytes, 1, count, schemas) end)
        buffer = Buffer.new()
        found = Buffer.insert(buffer, bytes, count, 1, schemas)

        case codec do
          {:ok, rows} ->
            assert {:ok, buffer} = found
            everything = fn id -> query(%{id: id, from: -@i64, to: @i64}) end

            for id <- [1, 9] do
              query = everything.(id)
              wanted = Enum.sort(for {^id, row} <- rows, elem(elem(row, 0), 0) < @i64, do: row)
              found = read_all(Buffer, buffer.table, query, {-@i64 - 1, 0})
              found = Enum.filter(found, fn {{time, _}, _, _} -> time >= -@i64 end)
              wanted = Enum.filter(wanted, fn {{time, _}, _, _} -> time >= -@i64 end)
              same!(found, wanted)
            end

          {:error, reason} ->
            assert found == {:error, reason}
            assert Buffer.size(buffer.table) == 0
            assert Buffer.span(buffer.table, 1, @first, @last) == nil
            # It can still be used.
            assert {:ok, %{rows: 1}} =
                     Buffer.insert(buffer, payload([{9, 1, {}, {1}}]), 1, 1, schemas)
        end
      end
    end

    test "has floats that Elixir does not know" do
      for bits <- [0x7FF0000000000000, 0xFFF0000000000000, 0x7FF8000000000000] do
        bytes = <<1::32, 5::64, 1::32, "x", 1, bits::64>>
        buffer = Buffer.new()
        assert {:error, :value} = Buffer.insert(buffer, bytes, 1, 1, schemas(0))
      end
    end
  end

  test "a payload that is refused leaves nothing of itself" do
    good = [{1, 1, {"x"}, {1.5}}, {1, 2, {"y"}, {2.5}}]
    buffer = insert!(Buffer.new(), good, schemas(0))
    memory = Native.buffer_memory(buffer.table)
    everything = query(%{id: 1, from: 0, to: @last})
    rows = Buffer.read(buffer.table, everything, {0, 0})

    # New tag values, a new bucket and new columns, before a row that is cut. For both kinds of calls.
    for count <- [2, 500] do
      new = for n <- 1..count, do: {1, n * 10 * @minute, {"new #{n}"}, {1.5, 1, "s", true}}
      bytes = payload(new)
      cut = binary_part(bytes, 0, byte_size(bytes) - 1)
      assert {:error, :value} = Buffer.insert(buffer, cut, count, 3, schemas(1))
      assert {:error, :trailing_bytes} = Buffer.insert(buffer, bytes, count - 1, 3, schemas(1))
      assert Native.buffer_memory(buffer.table) == memory
      assert Buffer.read(buffer.table, everything, {0, 0}) == rows
      assert Buffer.span(buffer.table, 1, 0, @last) == {1, 2}
      assert Buffer.size(buffer.table) == 2
    end

    # The schemas of then are not known, and the numbers of its tag values are free.
    more = [{1, 3, {"z"}, {3.5}}, {1, 4, {"x"}, {4.5}}, {1, 5, {"z"}, {5.5}}]
    assert {:ok, buffer} = Buffer.insert(buffer, payload(more), 3, 3, %{})
    {rows, :done} = Buffer.read(buffer.table, everything, {0, 0})
    assert Enum.map(rows, &elem(&1, 1)) == [{"x"}, {"y"}, {"z"}, {"x"}, {"z"}]
    assert Enum.map(rows, &elem(&1, 2)) == [{1.5}, {2.5}, {3.5}, {4.5}, {5.5}]
  end

  test "sequences only rise" do
    row = payload([{9, 1, {}, {1}}])
    {:ok, buffer} = Buffer.insert(Buffer.new(), row, 1, 5, schemas(0))

    for seq <- [5, 4, 0],
        do:
          assert_raise(ArgumentError, fn ->
            Buffer.insert(buffer, row, 1, seq, schemas(0))
          end)

    assert {:ok, %{last_seq: 9}} = Buffer.insert(buffer, row, 1, 9, schemas(0))
  end

  test "a buffer that was deleted raises as ETS does, and has no memory" do
    rows = for t <- 1..5_000, do: {1, t, {"#{t}"}, {1.0}}
    buffer = insert!(Buffer.new(), rows, schemas(0))
    assert Native.buffer_memory(buffer.table) > 100_000
    assert Buffer.delete(buffer)
    assert Buffer.delete(buffer)
    long = query(%{id: 1, from: 0, to: 10})

    for call <- [
          fn -> Buffer.read(buffer.table, long, {0, 0}) end,
          fn -> Buffer.read(buffer.table, %{long | count: 1}, {0, 0}) end,
          fn -> Buffer.span(buffer.table, 1, 0, 10) end,
          fn -> insert!(buffer, [{9, 1, {}, {1}}], schemas(0)) end,
          fn -> Native.buffer_memory(buffer.table) end
        ],
        do: assert_raise(ArgumentError, call)
  end

  test "the end of the process that made a buffer ends the buffer" do
    test = self()

    for reason <- [:normal, :kill] do
      {pid, monitor} =
        spawn_monitor(fn ->
          send(test, {:buffer, insert!(Buffer.new(), [{9, 1, {}, {1}}], schemas(0))})
          receive do: (:stop -> :ok)
        end)

      assert_receive {:buffer, buffer}
      # Another process can read it, and its end changes nothing.
      assert Task.await(Task.async(fn -> Buffer.span(buffer.table, 9, 0, 5) end)) == {1, 1}
      assert Buffer.span(buffer.table, 9, 0, 5) == {1, 1}

      if reason == :kill, do: Process.exit(pid, :kill), else: send(pid, :stop)
      assert_receive {:DOWN, ^monitor, _, _, _}
      assert gone?(buffer, 100)
    end
  end

  defp gone?(_, 0), do: false

  defp gone?(buffer, tries) do
    Buffer.span(buffer.table, 9, 0, 5)
    Process.sleep(10)
    gone?(buffer, tries - 1)
  rescue
    ArgumentError -> true
  end

  test "schemas that a buffer got before can be left out" do
    row = fn id, tags, fields -> payload([{id, 1, tags, fields}]) end
    {:ok, buffer} = Buffer.insert(Buffer.new(), row.(1, {"x"}, {1.5}), 1, 1, schemas(0))
    {:ok, buffer} = Buffer.insert(buffer, row.(1, {"x"}, {2.5}), 1, 2, %{})
    newer = Map.take(schemas(1), [1])
    {:ok, buffer} = Buffer.insert(buffer, row.(1, {"x"}, {3.5, 1, "s", true}), 1, 3, newer)
    {:ok, buffer} = Buffer.insert(buffer, row.(1, {"x"}, {4.5, 2, "s", nil}), 1, 4, %{})
    {:ok, buffer} = Buffer.insert(buffer, row.(9, {}, {7}), 1, 5, %{})
    assert {:error, :measurement} = Buffer.insert(buffer, row.(2, {}, {7}), 1, 6, %{})

    firsts = Buffer.fold(buffer.table, 1, 0, 5, 5, [], fn _, _, f, all -> [elem(f, 0) | all] end)
    assert firsts == [4.5, 3.5, 2.5, 1.5]
    assert Buffer.size(buffer.table) == 5
  end

  test "the memory estimate is not below what it takes" do
    fields = [{"i", :int64}, {"f", :float64}, {"s", :string}]

    for text <- ["", String.duplicate("x", 60), String.duplicate("x", 1000)],
        tags <- [0, 1, 4],
        # In one bucket, and with one row in each.
        step <- [1, 5 * @minute] do
      names = for n <- 1..tags//1, do: "t#{n}"
      schema = %Schema{id: 1, measurement: "m", version: 1, tags: names, fields: fields}

      rows =
        for seq <- 1..3_000 do
          # No value is there twice.
          tags = for(n <- 1..tags//1, do: "#{seq} #{n} #{text}") |> List.to_tuple()
          {1, -seq * step, tags, {seq, seq / 1, "#{seq}" <> text}}
        end

      buffer = insert!(Buffer.new(), rows, %{1 => schema})
      # A reader makes it sort.
      Buffer.read(buffer.table, query(%{id: 1, from: @first, to: 0}), {@first, 0})
      actual = Native.buffer_memory(buffer.table)

      limit = buffer.bytes + buffer.overhead

      assert limit >= actual,
             "#{limit} < #{actual} for #{byte_size(text)} bytes, #{tags} tags, step #{step}"
    end
  end

  test "for usual points the overhead is next to nothing" do
    rows = for t <- 1..20_000, do: {1, t * 1_000_000, {"host-#{rem(t, 50)}"}, {1.5}}
    buffer = insert!(Buffer.new(), rows, schemas(0))
    assert buffer.overhead < buffer.bytes / 100
    assert buffer.bytes > 3 * Native.buffer_memory(buffer.table)
  end

  describe "chunks for a file" do
    test "are as from rows, also with many tag values and late points" do
      :rand.seed(:exsss, {7, 8, 9})
      word = fn -> String.duplicate("é", :rand.uniform(40)) end

      for {values, sets?} <- [{40, false}, {32, true}] do
        rows =
          for n <- 1..6_000 do
            tags = {"h#{rem(n, values)}", Enum.random([nil, "x"]), nil}

            fields =
              {n / 7, Enum.random([nil, n]), word.(), Enum.random([nil, true, false]), -0.0}

            {1, :rand.uniform(60 * @minute), tags, fields}
          end

        buffer = insert!(Buffer.new(), rows, schemas(2))
        schema = schemas(2)[1]
        query = query(%{id: 1, from: 0, to: 1440 * @minute, count: 2_500})
        wanted = EtsBuffer.split_blocks(blocks(buffer.table, query, {0, 0}), 400_000)
        chunks = Enum.to_list(Buffer.chunks(buffer, schema, 0, 2_500, 400_000))
        assert Enum.map(chunks, &(&1 |> elem(1) |> elem(0))) == Enum.map(wanted, &length/1)
        # Some end for their bytes, and some for their rows.
        assert length(chunks) > 3
        assert {_, [hosts, ["x"], []]} = same_file!(schema, chunks, wanted)
        assert is_list(hosts) == sets?
      end
    end

    test "have only the rows of their view, and end with the buffer" do
      rows = for n <- 1..10, do: {9, 11 - n, {}, {n}}
      buffer = insert!(Buffer.new(), rows, schemas(0))
      view = Buffer.chunks(%{buffer | last_seq: 4}, @bare, 0, 3, 10_000)
      stats = Enum.map(view, &elem(&1, 1))
      # Rows, first and last time, lowest and highest sequence.
      assert stats == [{3, 7, 9, 2, 4}, {1, 10, 10, 1, 1}]
      assert Enum.to_list(Buffer.chunks(buffer, @bare, 1, 3, 10_000)) == []
      Buffer.delete(buffer)
      assert_raise ArgumentError, fn -> Enum.to_list(view) end
    end
  end

  test "a buffer can be deleted while others write and read" do
    for round <- 1..60 do
      buffer = Buffer.new()

      # New tag values and late points each time, in short calls and long ones.
      writer =
        Task.async(fn ->
          Enum.reduce_while(Stream.iterate(1, &(&1 + 1)), buffer, fn n, buffer ->
            count = if rem(n, 2) == 0, do: 20, else: 2_000
            row = &{1, :rand.uniform(20 * @minute), {"#{n} #{rem(&1, 50)}"}, {n / 1}}

            case ended(fn -> insert!(buffer, Enum.map(1..count, row), schemas(0)) end) do
              :ended -> {:halt, :ended}
              buffer -> {:cont, buffer}
            end
          end)
        end)

      readers =
        for count <- [5, 1_000] do
          Task.async(fn ->
            ask = query(%{id: 1, order: :desc, from: 0, to: @last, count: count})

            Stream.repeatedly(fn ->
              ended(fn ->
                {rows, _} = Buffer.read(buffer.table, ask, Buffer.start(ask))
                # Each tag value is that of its row.
                for {_, {tag}, {f}} <- rows, do: true = String.starts_with?(tag, "#{trunc(f)} ")
              end)
            end)
            |> Enum.find(&(&1 == :ended))
          end)
        end

      Process.sleep(rem(round, 12))
      Buffer.delete(buffer)
      assert Task.await_many([writer | readers]) == [:ended, :ended, :ended]
      assert_raise ArgumentError, fn -> Native.buffer_memory(buffer.table) end
    end
  end

  defp ended(fun) do
    fun.()
  rescue
    ArgumentError -> :ended
  end

  test "readers see whole batches while a writer adds late points" do
    buffer = Buffer.new()
    seen = :atomics.new(1, [])
    size = 250

    readers =
      for n <- 1..8 do
        Task.async(fn ->
          Stream.repeatedly(fn ->
            last = :atomics.get(seen, 1)
            {from, to} = {-@i64, @i64}

            if rem(n, 2) == 0 do
              add = fn _, _, {batch}, all -> Map.update(all, batch, 1, &(&1 + 1)) end
              all = Buffer.fold(buffer.table, 9, from, to, last, %{}, add)
              assert all == for(n <- 1..div(last, size)//1, into: %{}, do: {n, size})
            else
              # Short calls, which may find a lock taken.
              query = query(%{id: 9, order: :desc, from: from, to: to, last_seq: last, count: 5})
              {rows, _} = Buffer.read(buffer.table, query, {to, 0})
              assert Enum.all?(rows, fn {{_, seq}, _, _} -> seq <= last end)
              assert length(rows) == 5 or last == 0
              keys = Enum.map(rows, &elem(&1, 0))
              assert keys == Enum.sort(keys, :desc)
            end

            last
          end)
          |> Enum.find(&(&1 == 200 * size))
        end)
      end

    Enum.reduce(1..200, buffer, fn batch, buffer ->
      rows = for _ <- 1..size, do: {9, :rand.uniform(20 * @minute), {}, {batch}}
      # Some batches are small enough for a short call.
      {some, others} = Enum.split(rows, 50)
      buffer = buffer |> insert!(some, schemas(0)) |> insert!(others, schemas(0))
      :atomics.put(seen, 1, buffer.last_seq)
      buffer
    end)

    Task.await_many(readers, 30_000)
  end
end

defmodule TempoDB.NativeBufferTest do
  @moduledoc "The native buffer gives what the one in ETS gives."
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TempoDB.{Buffer, Native, NativeBuffer, Schema}
  alias TempoDB.Storage.Codec

  if System.get_env("TEMPO_DB_NATIVE") == "false", do: @moduletag(:skip)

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
    {:ok, buffer} = NativeBuffer.insert(buffer, payload(rows), length(rows), first, schemas)
    buffer
  end

  # Both buffers after some batches, given as `{version, rows}`.
  defp both(batches) do
    Enum.reduce(batches, {Buffer.new(), NativeBuffer.new()}, fn {version, rows}, {ets, native} ->
      keyed =
        for {{id, time, tags, fields}, seq} <- Enum.with_index(rows, native.last_seq + 1),
            do: {id, {{time, seq}, tags, fields}}

      bytes = keyed |> Enum.map(fn {_, row} -> Schema.row_bytes(row) end) |> Enum.sum()

      # Readers between two writes make the buffer sort late points, which the next write must undo.
      NativeBuffer.fold(native.table, 1, @first, @last, native.last_seq, nil, fn _, _, _, _ ->
        nil
      end)

      {Buffer.insert(ets, keyed, bytes), insert!(native, rows, schemas(version))}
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
                    member_of([[], [{0, "x"}], [{0, "y"}, {1, "é"}], [{2, ""}], [{0, "none"}]])
                }),
                length: 12
              ),
            max_runs: 150
          ) do
      {ets, native} = both(batches)

      assert Map.take(native, [:rows, :bytes, :partitions]) ==
               Map.take(ets, [:rows, :bytes, :partitions])

      assert NativeBuffer.size(native.table) == ets.rows

      for ask <- asks do
        # The view of a moment between two writes, or within one.
        query = Map.put(ask, :last_seq, div(ets.rows * ask.seen, 100))
        start = NativeBuffer.start(query)
        assert start == Buffer.start(query)
        wanted = read_all(Buffer, ets.table, query, start)
        same!(read_all(NativeBuffer, native.table, query, start), wanted)

        %{id: id, from: from, to: to, last_seq: last_seq} = query

        fold = fn module, table ->
          add = fn time, tags, fields, rows -> [{time, tags, fields} | rows] end
          module.fold(table, id, from, to, last_seq, [], add, query.wanted)
        end

        same!(fold.(NativeBuffer, native.table), fold.(Buffer, ets.table))
        span = NativeBuffer.span(native.table, id, from, to)
        # ETS looks for no row if the range is empty.
        if from < to,
          do: assert(span == Buffer.span(ets.table, id, from, to)),
          else: assert(!span)
      end

      for {{id, day}, count} <- ets.partitions,
          {rows, bytes} <- [{8192, 4_000_000}, {7, 2_000}] do
        chunks = Enum.to_list(NativeBuffer.chunks(native, id, day, rows, bytes))
        assert chunks |> Enum.map(&length/1) |> Enum.sum() == count
        assert Enum.all?(chunks, &(length(&1) <= rows))
        same!(Enum.concat(chunks), Enum.concat(Buffer.chunks(ets.table, id, day, rows, bytes)))
      end

      Buffer.delete(ets)
      NativeBuffer.delete(native)
    end
  end

  test "a query goes on where it was, also when late points came meanwhile" do
    rows = fn times -> for t <- times, do: {9, t, {}, {t}} end
    buffer = insert!(NativeBuffer.new(), rows.(1..500), schemas(0))

    for order <- [:asc, :desc], count <- [100, 150] do
      query = query(%{id: 9, order: order, from: 0, to: 1000, count: count, last_seq: 500})
      {first, place} = NativeBuffer.read(buffer.table, query, NativeBuffer.start(query))
      more = NativeBuffer.new() |> insert!(rows.(1..500), schemas(0))
      more = insert!(more, rows.(Enum.shuffle(1..500)), schemas(0))
      rest = read_all(NativeBuffer, more.table, query, place)
      times = Enum.map(first ++ rest, fn {{time, _}, _, _} -> time end)
      assert times == if(order == :asc, do: Enum.to_list(1..500), else: Enum.to_list(500..1//-1))
    end
  end

  test "one wanted row among many is found in several calls" do
    rows = for t <- 1..120_000, do: {1, t, {if(t == 60_000, do: "x", else: "y")}, {1.0}}
    buffer = insert!(NativeBuffer.new(), rows, schemas(0))

    for order <- [:asc, :desc], count <- [1, 1000] do
      query = query(%{id: 1, order: order, from: 0, to: @last, wanted: [{0, "x"}], count: count})

      assert {[], {_, _} = place} =
               NativeBuffer.read(buffer.table, query, NativeBuffer.start(query))

      assert [{{60_000, 60_000}, {"x"}, {1.0}}] =
               read_all(NativeBuffer, buffer.table, query, place)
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
        buffer = NativeBuffer.new()
        found = NativeBuffer.insert(buffer, bytes, count, 1, schemas)

        case codec do
          {:ok, rows} ->
            assert {:ok, buffer} = found
            everything = fn id -> query(%{id: id, from: -@i64, to: @i64}) end

            for id <- [1, 9] do
              query = everything.(id)
              wanted = Enum.sort(for {^id, row} <- rows, elem(elem(row, 0), 0) < @i64, do: row)
              found = read_all(NativeBuffer, buffer.table, query, {-@i64 - 1, 0})
              found = Enum.filter(found, fn {{time, _}, _, _} -> time >= -@i64 end)
              wanted = Enum.filter(wanted, fn {{time, _}, _, _} -> time >= -@i64 end)
              same!(found, wanted)
            end

          {:error, reason} ->
            assert found == {:error, reason}
            assert NativeBuffer.size(buffer.table) == 0
            assert NativeBuffer.span(buffer.table, 1, @first, @last) == nil
            # It can still be used.
            assert {:ok, %{rows: 1}} =
                     NativeBuffer.insert(buffer, payload([{9, 1, {}, {1}}]), 1, 1, schemas)
        end
      end
    end

    test "has floats that Elixir does not know" do
      for bits <- [0x7FF0000000000000, 0xFFF0000000000000, 0x7FF8000000000000] do
        bytes = <<1::32, 5::64, 1::32, "x", 1, bits::64>>
        buffer = NativeBuffer.new()
        assert {:error, :value} = NativeBuffer.insert(buffer, bytes, 1, 1, schemas(0))
      end
    end
  end

  test "sequences only rise" do
    row = payload([{9, 1, {}, {1}}])
    {:ok, buffer} = NativeBuffer.insert(NativeBuffer.new(), row, 1, 5, schemas(0))

    for seq <- [5, 4, 0],
        do:
          assert_raise(ArgumentError, fn ->
            NativeBuffer.insert(buffer, row, 1, seq, schemas(0))
          end)

    assert {:ok, %{last_seq: 9}} = NativeBuffer.insert(buffer, row, 1, 9, schemas(0))
  end

  test "a buffer that was deleted raises as ETS does, and has no memory" do
    rows = for t <- 1..5_000, do: {1, t, {"#{t}"}, {1.0}}
    buffer = insert!(NativeBuffer.new(), rows, schemas(0))
    assert Native.buffer_memory(buffer.table) > 100_000
    assert NativeBuffer.delete(buffer)
    assert NativeBuffer.delete(buffer)
    long = query(%{id: 1, from: 0, to: 10})

    for call <- [
          fn -> NativeBuffer.read(buffer.table, long, {0, 0}) end,
          fn -> NativeBuffer.read(buffer.table, %{long | count: 1}, {0, 0}) end,
          fn -> NativeBuffer.span(buffer.table, 1, 0, 10) end,
          fn -> insert!(buffer, [{9, 1, {}, {1}}], schemas(0)) end,
          fn -> Native.buffer_memory(buffer.table) end
        ],
        do: assert_raise(ArgumentError, call)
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

      buffer = insert!(NativeBuffer.new(), rows, %{1 => schema})
      # A reader makes it sort.
      NativeBuffer.read(buffer.table, query(%{id: 1, from: @first, to: 0}), {@first, 0})
      actual = Native.buffer_memory(buffer.table)

      limit = buffer.bytes + buffer.overhead

      assert limit >= actual,
             "#{limit} < #{actual} for #{byte_size(text)} bytes, #{tags} tags, step #{step}"
    end
  end

  test "for usual points the overhead is next to nothing" do
    rows = for t <- 1..20_000, do: {1, t * 1_000_000, {"host-#{rem(t, 50)}"}, {1.5}}
    buffer = insert!(NativeBuffer.new(), rows, schemas(0))
    assert buffer.overhead < buffer.bytes / 100
    assert buffer.bytes > 3 * Native.buffer_memory(buffer.table)
  end

  test "readers see whole batches while a writer adds late points" do
    buffer = NativeBuffer.new()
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
              all = NativeBuffer.fold(buffer.table, 9, from, to, last, %{}, add)
              assert all == for(n <- 1..div(last, size)//1, into: %{}, do: {n, size})
            else
              # Short calls, which may find a lock taken.
              query = query(%{id: 9, order: :desc, from: from, to: to, last_seq: last, count: 5})
              {rows, _} = NativeBuffer.read(buffer.table, query, {to, 0})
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

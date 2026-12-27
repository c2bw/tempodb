defmodule TempoDB.NativeBuffer do
  @moduledoc false
  # Points in memory, in columns of the native library, see docs/design-native-buffer.md. It will take the place of
  # `TempoDB.Buffer`, and nothing uses it yet.
  #
  # Rows are only ever added, with rising sequence numbers. Together with the highest number at some moment, a buffer
  # is therefore a view that does not change, and readers need no copy.
  #
  # Functions raise `ArgumentError` after `delete/1`, as ETS does for a table that is gone.

  alias TempoDB.{Native, Point, Schema, Segment}

  @enforce_keys [:table]
  # `bytes` is the estimate that options and telemetry use. It is far above what rows take here, but not if only a few
  # of them are in each bucket. So `overhead` has what buckets, their columns and different tag values take
  # besides, and a limit on memory needs both.
  defstruct [:table, rows: 0, bytes: 0, overhead: 0, last_seq: 0, partitions: %{}]

  # Rows that a fold reads at once.
  @chunk 1_000

  # A call for so few rows and bytes stays on a normal scheduler, unless it would have to wait there. Going to a dirty
  # one takes longer than such a call.
  @short_rows 100
  @short_bytes 65_536
  # So many rows are looked at in one call. A reader holds the lock of a bucket for that long.
  @short_steps 1_000
  @steps 50_000

  @type t :: %__MODULE__{}

  def new, do: %__MODULE__{table: Native.buffer_new()}

  @doc "Frees the memory at once. Whoever still reads gets an `ArgumentError`."
  def delete(%__MODULE__{table: table}) do
    :ok = Native.buffer_delete(table)
    true
  end

  @doc """
  Adds `count` rows from their bytes in the log, without the schemas before them. `schemas` has at least those of
  the rows, by ID. The first row gets the sequence `first_seq`, which must be higher than any before.

  Returns `{:error, reason}` as `TempoDB.Storage.Codec.take_rows/4` does, and then adds nothing.
  """
  def insert(buffer, _payload, 0, _first_seq, _schemas), do: {:ok, buffer}

  def insert(buffer, payload, count, first_seq, schemas) do
    shapes =
      for {id, %Schema{} = schema} <- schemas,
          do: {id, length(schema.tags), Enum.map(schema.fields, &elem(&1, 1))}

    args = [buffer.table, payload, {count, first_seq}, shapes]
    short? = count <= @short_rows and byte_size(payload) <= @short_bytes

    with {:ok, days, text, columns, new} <-
           call(short?, :buffer_insert_short, :buffer_insert, args) do
      bytes = count * Point.overhead(0) + columns * (Point.overhead(1) - Point.overhead(0)) + text

      {:ok,
       %{
         buffer
         | rows: buffer.rows + count,
           bytes: buffer.bytes + bytes,
           overhead: buffer.overhead + new,
           last_seq: first_seq + count - 1,
           partitions: Map.merge(buffer.partitions, Map.new(days), fn _, a, b -> a + b end)
       }}
    end
  end

  defp call(true, short, long, args) do
    with :busy <- apply(Native, short, args), do: apply(Native, long, args)
  end

  defp call(false, _short, long, args), do: apply(Native, long, args)

  @doc """
  Returns some rows of a query and the place to go on from, or `:done`. There can be none in between.

  A query is `%{id, order, from, to, last_seq, wanted, count}`. `wanted` has the places and values of tags, and
  `count` is how many rows to return at most. The first place is `start/1`. Rows have all columns that their
  bucket has, with nil for those that came later.
  """
  def read(table, query, place) do
    short? = query.count <= @short_rows
    steps = if short?, do: @short_steps, else: @steps
    %{id: id, from: from, to: to, last_seq: last_seq} = query
    how = {id, from, to, last_seq, query.order == :desc, query.count, steps}
    call(short?, :buffer_read_short, :buffer_read, [table, how, query.wanted, place])
  end

  def start(%{order: :asc, from: from}), do: {from, 0}
  def start(%{order: :desc, to: to}), do: {to, 0}

  @doc """
  Folds the rows with a time from `from` to before `to`, a sequence of at most `last_seq` and the wanted tags,
  in their order, with a function that gets the time, the tags, the fields and the accumulator.
  """
  def fold(table, id, from, to, last_seq, acc, fun, wanted \\ []) do
    query = query(id, from, to, last_seq, wanted, @chunk)
    fold_from(table, query, start(query), acc, fun)
  end

  defp query(id, from, to, last_seq, wanted, count) do
    %{
      id: id,
      order: :asc,
      from: from,
      to: to,
      last_seq: last_seq,
      wanted: wanted,
      count: count
    }
  end

  defp fold_from(_table, _query, :done, acc, _fun), do: acc

  defp fold_from(table, query, place, acc, fun) do
    {rows, next} = read(table, query, place)

    acc =
      Enum.reduce(rows, acc, fn {{time, _}, tags, fields}, acc ->
        fun.(time, tags, fields, acc)
      end)

    fold_from(table, query, next, acc, fun)
  end

  @doc """
  The first and last time that a query could return, or `nil`. Later writes can make it larger, never smaller.
  """
  def span(table, id, from, to),
    do: call(true, :buffer_span_short, :buffer_span, [table, id, from, to])

  @doc "The number of rows, also after `delete/1`."
  def size(table), do: Native.buffer_size(table)

  @doc "Streams the rows of one measurement and day in chunks that are bounded in rows and bytes."
  def chunks(%__MODULE__{table: table, last_seq: last_seq}, id, day, max_rows, max_bytes) do
    {from, to} = Segment.day_range(day)
    query = query(id, from, to, last_seq, [], max_rows)

    query
    |> start()
    |> Stream.unfold(fn
      :done -> nil
      place -> read(table, query, place)
    end)
    |> Stream.flat_map(&split(&1, max_bytes))
  end

  defp split(rows, max_bytes) do
    Enum.chunk_while(
      rows,
      {[], 0},
      fn row, {chunk, bytes} ->
        size = Schema.row_bytes(row)

        if chunk != [] and bytes + size > max_bytes,
          do: {:cont, Enum.reverse(chunk), {[row], size}},
          else: {:cont, {[row | chunk], bytes + size}}
      end,
      fn
        {[], _} -> {:cont, nil}
        {chunk, _} -> {:cont, Enum.reverse(chunk), nil}
      end
    )
  end
end

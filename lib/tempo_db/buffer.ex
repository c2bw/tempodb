defmodule TempoDB.Buffer do
  @moduledoc false
  # Points in memory, in columns of the native library, see docs/design-native-buffer.md. The tests
  # compare it with one in ETS.
  #
  # Rows are only ever added, with rising sequence numbers. Together with the highest number at some moment, a buffer
  # is therefore a view that does not change, and readers need no copy.
  #
  # Functions raise `ArgumentError` after `delete/1`, and after the end of the process that made the buffer, as ETS does
  # for a table that is gone.

  alias TempoDB.{Native, Point, Schema, Segment}
  alias TempoDB.Storage.Vortex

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

  # The length of the buckets in the library, in microseconds.
  @bucket_us 300_000_000

  @doc "A buffer that lasts until `delete/1`, or until the end of the process that calls this."
  def new, do: %__MODULE__{table: Native.buffer_new()}

  @doc "Frees the memory at once. Whoever still reads gets an `ArgumentError`. Does nothing the second time."
  def delete(%__MODULE__{table: table}), do: Native.buffer_delete(table)

  @doc "What counts for a limit on memory."
  def memory(%__MODULE__{bytes: bytes, overhead: overhead}), do: bytes + overhead

  @doc """
  Adds `count` rows from their bytes in the log, without the schemas before them. The first row gets the sequence
  `first_seq`, which must be higher than any before.

  `schemas` has those of the rows by ID, which have all columns of them. The buffer keeps them, so those that it was
  given before can be left out if they are the same.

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

  @doc """
  As `read/3`, but returns `{count, times, seqs, tags, fields}` with a list for each column. The query also has `tags` and
  `fields`, the places of the wanted ones.
  """
  def columns(table, query, place) do
    columns = {query.tags, query.fields}
    Native.buffer_columns(table, long(query), columns, query.wanted, place)
  end

  # Rows that go in front of lists at once.
  @prepend 4_096
  @longest_count 0xFFFFFFFF

  @doc "As `columns/3`, but returns only `{count, bytes}`, the latter of all strings in these columns."
  def sizes(table, query, place) do
    columns = {query.tags, query.fields}
    Native.buffer_sizes(table, long(query), columns, query.wanted, place)
  end

  @doc """
  Puts the rows of a query in front of `{times, tags, fields}`, which has a list for each column of the query: all rows up to
  the place that `sizes/3` returned last, that one included.
  """
  def prepend(table, query, last, lists) do
    query = %{query | order: if(query.order == :asc, do: :desc, else: :asc), count: @prepend}

    place =
      case {last, query.order} do
        {:done, _} -> start(query)
        {{time, seq}, :desc} -> {time, seq + 1}
        {{time, seq}, :asc} -> {time, seq - 1}
      end

    prepend_from(table, long(query), {query.tags, query.fields}, query.wanted, place, lists)
  end

  defp prepend_from(_, _, _, _, :done, lists), do: lists

  defp prepend_from(table, query, columns, wanted, place, lists) do
    {lists, place} = Native.buffer_prepend(table, query, columns, wanted, place, lists)
    prepend_from(table, query, columns, wanted, place, lists)
  end

  @doc """
  As `columns/3`, but returns `{count, series, {times, seqs}, fields}` with packed numbers. `fields` of the query has the type
  of each too, `{place, type}`, and each is returned as `{numbers, validity}`. `series` has the different tags of the rows, as
  tuples in the order in which they come, but not more than two.
  """
  def packed(table, query, place) do
    columns = {query.tags, query.fields}
    Native.buffer_packed(table, long(query), columns, query.wanted, place)
  end

  @doc """
  As `columns/3`, but returns `{count, {times, seqs}, tags, fields}` for `TempoDB.Storage.Vortex.from_packed/2`. `fields` of
  the query has the type of each too.
  """
  def table(table, query, place) do
    columns = {query.tags, query.fields}
    Native.buffer_table(table, long(query), columns, query.wanted, place)
  end

  @doc "How many rows a query has, whatever its `count` is."
  def count(table, query) do
    query = Map.merge(query, %{tags: [], fields: [], count: @longest_count})
    count_from(table, query, start(query), 0)
  end

  defp count_from(_, _, :done, sum), do: sum

  defp count_from(table, query, place, sum) do
    {{count, _}, next} = sizes(table, query, place)
    count_from(table, query, next, sum + count)
  end

  defp long(%{id: id, from: from, to: to, last_seq: last_seq} = query),
    do: {id, from, to, last_seq, query.order == :desc, query.count, @steps}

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

  # Shorter windows than this never had whole buckets of their own.
  @minute 60_000_000
  @longest 0x7FFFFFFFFFFFFFFF

  @doc """
  Adds up the rows of some ranges of time, `{from, to}`, in some buffers, given as `{table, last_seq}`.

  A query is `%{id, interval, tags, fields, wanted, stats}`. `tags` and `fields` have the places of columns, and `stats`
  some of `:count`, `:sum`, `:min` and `:max`. Without an interval there is one window, 0.

  Returns `{:ok, windows, groups, fields}`, or `:too_many` if that were more than `max`. The first two are lists, and
  each field is a keyword list with the values of each stat. No two have the same window and group. A sum of floats
  beyond the largest one is `:infinity`.

  Floats are added range by range, in each buffer by buffer, and there in the order of the rows. But where windows and
  buckets fit into each other, whole buckets are added up on their own first. The last digits of a sum depend on that,
  and should not change from one version to the next.
  """
  def sums(tables, ranges, query, max) do
    %{interval: interval, id: id} = query

    apart? =
      interval != nil and interval >= @minute and
        (rem(interval, @bucket_us) == 0 or rem(@bucket_us, interval) == 0)

    # Longer ones than all of time make the same windows, and the library has 64 bits.
    question = {id, interval && min(interval, @longest), apart?, max}
    %{tags: tags, fields: fields, wanted: wanted, stats: stats} = query
    Native.buffer_sums(tables, ranges, question, tags, fields, wanted, stats)
  end

  @doc """
  As `sums/4` for the rows of one table, `{table, last_seq}`, from one time to another, also with the stat `:increase`. It
  is that of each series, which are rows with the same `series` tags, added up. All rows are added in their order.

  `query.fields` are `{place, type}`. `before` is `{lasts, begun}`, what earlier points left: `{tags, values}` with the last
  values of each series, and `{window, group, fields}` with `[count, sum, min, max, increase]` of each field, for windows
  that can go on. Returns `{{:ok, windows, groups, fields}, series, lasts}` with those and the new ones, where
  `lasts` has a list for each field. `:too_many` if the groups and series are more than `max` together.
  """
  def increases(source, range, query, before, max) do
    %{interval: interval, tags: tags, series: series, fields: fields} = query
    question = {query.id, interval && min(interval, @longest), false, max}
    tags = {tags, series}

    Native.buffer_increases(
      source,
      range,
      question,
      tags,
      fields,
      query.wanted,
      query.stats,
      before
    )
  end

  @doc """
  Calls a function with a source for `increases/5` that has the rows of `{count, times, seqs, tags, fields}`, with a list for
  each column. They must be in order of time and sequence, and the fields numbers of the given types. The place of
  a column is that in the lists.
  """
  def with_rows({_, times, seqs, tags, fields}, id, types, fun) do
    table = Native.buffer_new()

    try do
      :ok = Native.buffer_fill(table, id, types, {times, seqs, tags, fields})
      # Sequences do not rise here, so there is no moment to look at.
      fun.({table, @longest})
    after
      Native.buffer_delete(table)
    end
  end

  @doc """
  The first and last time that a query could return, or `nil`. Later writes can make it larger, never smaller.
  """
  def span(table, id, from, to),
    do: call(true, :buffer_span_short, :buffer_span, [table, id, from, to])

  @doc "The number of rows, also after `delete/1`."
  def size(table), do: Native.buffer_size(table)

  @doc """
  Streams the rows of the measurement of a schema on one day, in chunks that are bounded in rows and bytes. `schema` is
  the newest one.

  A chunk is `{:packed, stats, keys, tags, fields, sets}`, for `TempoDB.Storage.Vortex.write/4`.
  """
  def chunks(%__MODULE__{} = buffer, schema, day, max_rows, max_bytes) do
    {from, to} = Segment.day_range(day)
    rows = {schema.id, from, to, buffer.last_seq}
    shape = {length(schema.tags), Enum.map(schema.fields, &elem(&1, 1))}
    overhead = Point.overhead(0)
    more = Point.overhead(1) - overhead

    # Chunks that end early for their bytes do not move the ends of those after `max_rows`. So files are as they were
    # when rows were read and then split.
    Stream.unfold({{from, 0}, max_rows}, fn {place, left} ->
      limits = {left, max_bytes, overhead, more}

      with {{stats, keys, tags, fields, sets}, place} <-
             Native.buffer_pack(buffer.table, rows, place, shape, limits, Vortex.set_limits()) do
        left = left - elem(stats, 0)
        next = {place, if(left == 0, do: max_rows, else: left)}
        {{:packed, stats, keys, tags, fields, sets}, next}
      else
        :done -> nil
      end
    end)
  end
end

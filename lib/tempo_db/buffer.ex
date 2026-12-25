defmodule TempoDB.Buffer do
  @moduledoc false
  # Points in memory, in an ETS table ordered by measurement, time and sequence. Before the time, keys have the
  # bucket of time it is in, because ETS finds all keys with the same beginning in one go.
  #
  # Rows are only ever added, with rising sequence numbers. Together with the highest number at
  # some moment, the table is therefore a view that does not change, and readers need no copy.

  alias TempoDB.{Schema, Segment}

  @enforce_keys [:table]
  defstruct [:table, :cache, rows: 0, bytes: 0, last_seq: 0, partitions: %{}]

  # Rows that a fold reads at once.
  @chunk 1_000

  @type t :: %__MODULE__{}

  # Buckets are exact 5-minute intervals (300_000_000 us), aligning with 5m/15m/1h/1d windows.
  @bucket_us 300_000_000
  # After so many steps within a bucket, ETS searches the rest of it.
  @steps 32

  # An ordered table has a single lock, which each step of a walk takes. Four readers that walked it at
  # once took eight times as long as one, so `read/3` and `fold/8` take many rows at a time where they can. With
  # `write_concurrency` walks do not wait for each other either, but each step takes longer, and
  # queries for single points were slower.
  @table [:ordered_set, :protected, read_concurrency: true]
  @cache [:set, :public, read_concurrency: true, write_concurrency: true]

  def bucket_us, do: @bucket_us
  def bucket(time), do: Integer.floor_div(time, @bucket_us)

  def new,
    do: %__MODULE__{table: :ets.new(__MODULE__, @table), cache: :ets.new(__MODULE__, @cache)}

  def delete(%__MODULE__{table: table, cache: cache}) do
    :ets.delete(table)
    if cache, do: :ets.delete(cache)
    true
  end

  @doc "Adds rows, given as `{measurement_id, row}` in order of their sequence."
  def insert(buffer, [], _bytes), do: buffer

  def insert(buffer, rows, bytes) do
    {ets_rows, partitions, count, last_seq} =
      prep_insert(rows, buffer.partitions, buffer.cache, [], nil, 0, nil, 0, 0, 0)

    :ets.insert(buffer.table, ets_rows)

    %{
      buffer
      | rows: buffer.rows + count,
        bytes: buffer.bytes + bytes,
        last_seq: last_seq,
        partitions: partitions
    }
  end

  @doc """
  Adds caller-fitted rows `{id, time, tags, fields}` in a single pass, assigning sequence numbers
  from `first_seq` upward. Avoids intermediate `{{t, s}, ...}` wrappers and redundant list walks.
  """
  def insert_fitted(buffer, [], _first_seq, _bytes), do: buffer

  def insert_fitted(buffer, rows, first_seq, bytes) do
    {ets_rows, partitions, count, last_seq} =
      prep_fitted(rows, first_seq, buffer.partitions, buffer.cache, [], nil, 0, nil, 0, 0)

    :ets.insert(buffer.table, ets_rows)

    %{
      buffer
      | rows: buffer.rows + count,
        bytes: buffer.bytes + bytes,
        last_seq: last_seq,
        partitions: partitions
    }
  end

  defp prep_insert([], parts, cache, ets_rows, day_run, day_n, b_run, b_seq, count, last_seq) do
    parts = flush_day(parts, day_run, day_n)
    flush_bucket(cache, b_run, b_seq)
    {ets_rows, parts, count, last_seq}
  end

  defp prep_insert(
         [{id, {{t, s}, tags, fields}} | rest],
         parts,
         cache,
         ets_rows,
         day_run,
         day_n,
         b_run,
         b_seq,
         count,
         _last_seq
       ) do
    {parts, day_run, day_n} = acc_day(id, t, parts, day_run, day_n)
    {b, b_run, b_seq} = acc_bucket(id, t, s, cache, b_run, b_seq)
    row = {{id, b, t, s}, tags, fields}
    prep_insert(rest, parts, cache, [row | ets_rows], day_run, day_n, b_run, b_seq, count + 1, s)
  end

  defp prep_fitted([], seq, parts, cache, ets_rows, day_run, day_n, b_run, b_seq, count) do
    parts = flush_day(parts, day_run, day_n)
    flush_bucket(cache, b_run, b_seq)
    {ets_rows, parts, count, seq - 1}
  end

  defp prep_fitted(
         [{id, t, tags, fields} | rest],
         seq,
         parts,
         cache,
         ets_rows,
         day_run,
         day_n,
         b_run,
         b_seq,
         count
       ) do
    {parts, day_run, day_n} = acc_day(id, t, parts, day_run, day_n)
    {b, b_run, b_seq} = acc_bucket(id, t, seq, cache, b_run, b_seq)
    row = {{id, b, t, seq}, tags, fields}

    prep_fitted(
      rest,
      seq + 1,
      parts,
      cache,
      [row | ets_rows],
      day_run,
      day_n,
      b_run,
      b_seq,
      count + 1
    )
  end

  defp acc_day(id, t, parts, {id, _, from, to} = run, n) when t >= from and t < to,
    do: {parts, run, n + 1}

  defp acc_day(id, t, parts, run, n) do
    parts = flush_day(parts, run, n)
    day = Segment.day(t)
    {from, to} = Segment.day_range(day)
    {parts, {id, day, from, to}, 1}
  end

  defp flush_day(parts, nil, 0), do: parts
  defp flush_day(parts, {id, day, _, _}, n), do: Map.update(parts, {id, day}, n, &(&1 + n))

  defp acc_bucket(id, t, s, _cache, {id, b, from, to} = run, _max_seq) when t >= from and t < to,
    do: {b, run, s}

  defp acc_bucket(id, t, s, cache, run, max_seq) do
    flush_bucket(cache, run, max_seq)
    b = Integer.floor_div(t, @bucket_us)
    from = b * @bucket_us
    {b, {id, b, from, from + @bucket_us}, s}
  end

  defp flush_bucket(nil, _, _), do: :ok
  defp flush_bucket(_, nil, _), do: :ok

  defp flush_bucket(cache, {id, b, _, _}, max_seq),
    do: :ets.insert(cache, {{:seq, id, b}, max_seq})

  defp key(id, time, seq), do: {id, Integer.floor_div(time, @bucket_us), time, seq}

  @doc """
  Returns up to `count` rows after a `{time, seq}`, with a time before `to` and a sequence of at
  most `last_seq`, and the place to go on from, or `:done`.
  """
  def rows(table, id, {time, seq}, to, last_seq, count),
    do: walk(table, key(id, time, seq), to, last_seq, count, [])

  defp walk(_table, {_, _, time, seq}, _to, _last_seq, 0, rows),
    do: {Enum.reverse(rows), {time, seq}}

  defp walk(table, {id, _, _, _} = key, to, last_seq, count, rows) do
    case :ets.next_lookup(table, key) do
      {{^id, _, time, seq} = key, [{_, tags, fields}]} when time < to ->
        # A later write may land in between. The view does not include it.
        if seq <= last_seq,
          do: walk(table, key, to, last_seq, count - 1, [{{time, seq}, tags, fields} | rows]),
          else: walk(table, key, to, last_seq, count, rows)

      _ ->
        {Enum.reverse(rows), :done}
    end
  end

  @doc """
  Returns some rows of a query and the place to go on from, or `:done`. There can be none in between.

  A query is `%{id, order, from, to, last_seq, wanted, count}`. `wanted` has the places and values of tags, and
  `count` is how many rows to return at most. The first place is `start/1`.

  It goes from row to row at first, which is best for few of them and for rows far apart. In a bucket with many
  rows, ETS searches for the wanted ones, which takes the lock once for many rows and copies no others.
  """
  def read(table, query, {:bucket, key}), do: search(table, query, key)

  def read(table, query, {:search, continuation, next}),
    do: continuation |> search_on(query.order) |> found(table, query, next)

  def read(table, query, {time, seq}),
    do: step(table, query, key(query.id, time, seq), 0, query.count, [])

  def start(%{order: :asc, from: from}), do: {from, 0}
  def start(%{order: :desc, to: to}), do: {to, 0}

  defp step(table, %{id: id} = query, {_, bucket, _, _} = key, steps, left, rows) do
    %{from: from, to: to} = query

    case neighbour(table, key, query.order) do
      {{^id, now, time, seq} = key, [{_, tags, fields}]} when time >= from and time < to ->
        steps = if now == bucket, do: steps + 1, else: 1
        wanted? = seq <= query.last_seq and wanted?(query.wanted, tags)
        rows = if wanted?, do: [{{time, seq}, tags, fields} | rows], else: rows
        left = if wanted?, do: left - 1, else: left

        cond do
          left == 0 ->
            {Enum.reverse(rows), {time, seq}}

          steps != @steps or not worth?(table, query, key) ->
            step(table, query, key, steps, left, rows)

          rows == [] ->
            search(table, query, key)

          true ->
            {Enum.reverse(rows), {:bucket, key}}
        end

      _ ->
        {Enum.reverse(rows), :done}
    end
  end

  defp neighbour(table, key, :asc), do: :ets.next_lookup(table, key)
  defp neighbour(table, key, :desc), do: :ets.prev_lookup(table, key)

  defp wanted?(wanted, tags),
    do: Enum.all?(wanted, fn {at, value} -> at < tuple_size(tags) and elem(tags, at) == value end)

  # ETS searches a bucket from one end to the other. That pays if a good part of its rows is still to come.
  defp worth?(table, %{id: id} = query, {id, bucket, time, _}) do
    {_, _, first, _} = :ets.next(table, {id, bucket, bucket * @bucket_us, 0})
    {_, _, last, _} = :ets.prev(table, {id, bucket + 1, (bucket + 1) * @bucket_us, 0})

    left =
      if query.order == :asc,
        do: min(query.to, last) - time,
        else: time - max(query.from, first)

    4 * left >= last - first
  end

  # The rest of a bucket, from a key on.
  defp search(table, query, {id, bucket, time, seq}) do
    {first, last} = {bucket * @bucket_us, (bucket + 1) * @bucket_us}

    # Every condition takes time for every row, so those that all rows meet are left out.
    {after?, next, ends} =
      if query.order == :asc,
        do: {:>, {last, 0}, if(query.to < last, do: [{:<, :"$1", query.to}], else: [])},
        else: {:<, {first, 0}, if(query.from > first, do: [{:>=, :"$1", query.from}], else: [])}

    place =
      {:orelse, {after?, :"$1", time}, {:andalso, {:==, :"$1", time}, {after?, :"$2", seq}}}

    guards = [place | ends] ++ guards(query.last_seq, query.wanted)

    spec = [
      {{{id, bucket, :"$1", :"$2"}, :"$3", :"$4"}, guards, [{{{{:"$1", :"$2"}}, :"$3", :"$4"}}]}
    ]

    result =
      if query.order == :asc,
        do: :ets.select(table, spec, query.count),
        else: :ets.select_reverse(table, spec, query.count)

    found(result, table, query, next)
  end

  # A row that is too short for a tag does not match.
  defp guards(last_seq, wanted) do
    tags = for {at, value} <- wanted, do: {:"=:=", {:element, at + 1, :"$3"}, value}
    [{:"=<", :"$2", last_seq} | tags]
  end

  defp search_on(continuation, :asc), do: :ets.select(continuation)
  defp search_on(continuation, :desc), do: :ets.select_reverse(continuation)

  defp found({[], continuation}, table, query, next),
    do: continuation |> search_on(query.order) |> found(table, query, next)

  defp found({rows, continuation}, _, _, next), do: {rows, {:search, continuation, next}}
  defp found(:"$end_of_table", table, query, next), do: read(table, query, next)

  @doc """
  Folds the rows with a time from `from` to before `to`, a sequence of at most `last_seq` and the wanted tags,
  in their order, with a function that gets the time, the tags, the fields and the accumulator.
  """
  def fold(table, id, from, to, last_seq, acc, fun, wanted \\ []) do
    case :ets.prev(table, key(id, from, 0)) do
      {^id, _, _, _} ->
        fold_range_buckets(table, id, from, to, last_seq, acc, fun, wanted)

      # All rows of the measurement in one go.
      _ ->
        guards = [{:<, :"$1", to} | guards(last_seq, wanted)]
        spec = [{{{id, :_, :"$1", :"$2"}, :"$3", :"$4"}, guards, [{{:"$1", :"$3", :"$4"}}]}]
        table |> :ets.select(spec, @chunk) |> fold_chunks(acc, fun)
    end
  end

  # Iterates only buckets that actually exist in `[from, to)` via direct `:ets.select`,
  # avoiding 32 single-row `:ets.next_lookup` locks per bucket.
  defp fold_range_buckets(table, id, from, to, last_seq, acc, fun, wanted) do
    case :ets.next(table, key(id, from, 0)) do
      {^id, b, time, _} when time < to ->
        acc = fold_bucket(table, id, b, from, to, last_seq, acc, fun, wanted)
        next_from = (b + 1) * @bucket_us

        if next_from < to,
          do: fold_range_buckets(table, id, next_from, to, last_seq, acc, fun, wanted),
          else: acc

      _ ->
        acc
    end
  end

  @doc """
  Folds all rows in a single bucket `b` within `[from, to)` and `seq <= last_seq`.
  """
  def fold_bucket(table, id, b, from, to, last_seq, acc, fun, wanted) do
    b_start = b * @bucket_us
    b_end = b_start + @bucket_us

    time_guards =
      if(from > b_start, do: [{:>=, :"$1", from}], else: []) ++
        if(to < b_end, do: [{:<, :"$1", to}], else: [])

    guards = time_guards ++ guards(last_seq, wanted)
    spec = [{{{id, b, :"$1", :"$2"}, :"$3", :"$4"}, guards, [{{:"$1", :"$3", :"$4"}}]}]
    table |> :ets.select(spec, @chunk) |> fold_chunks(acc, fun)
  end

  @doc """
  Lists the bucket IDs that contain at least one row for `id` in `[from, to)`.
  """
  def buckets_in(table, id, from, to), do: do_buckets_in(table, id, from, to, [])

  defp do_buckets_in(_table, _id, from, to, acc) when from >= to, do: Enum.reverse(acc)

  defp do_buckets_in(table, id, from, to, acc) do
    case :ets.next(table, key(id, from, 0)) do
      {^id, b, time, _} when time < to ->
        do_buckets_in(table, id, (b + 1) * @bucket_us, to, [b | acc])

      _ ->
        Enum.reverse(acc)
    end
  end

  @doc """
  Folds a single bucket projecting only one tag column (or `nil`) and one field column,
  avoiding copying full tuples out of ETS.
  """
  def fold_bucket_projected(table, id, b, from, to, last_seq, tag_at, field_at, wanted, acc, fun) do
    b_start = b * @bucket_us
    b_end = b_start + @bucket_us

    time_guards =
      if(from > b_start, do: [{:>=, :"$1", from}], else: []) ++
        if(to < b_end, do: [{:<, :"$1", to}], else: [])

    guards = time_guards ++ guards(last_seq, wanted)

    # Project only needed columns when tuple is wide enough; fall back to full tuple if schema grew.
    # For safety with schema evolution (rows shorter than tag_at/field_at), match raw tuple when
    # element access could fail, or guard tuple_size. Since all schemas in TempoDB only grow,
    # we use two match-spec clauses: fast projected when wide enough, fallback nil when shorter.
    specs = projected_specs(id, b, guards, tag_at, field_at)
    table |> :ets.select(specs, @chunk) |> fold_chunks(acc, fun)
  end

  defp projected_specs(id, b, guards, nil, field_at) do
    f_pos = field_at + 1
    head = {{id, b, :"$1", :"$2"}, :"$3", :"$4"}

    [
      {head, [{:>=, {:tuple_size, :"$4"}, f_pos} | guards],
       [{{:"$1", nil, {:element, f_pos, :"$4"}}}]},
      {head, [{:<, {:tuple_size, :"$4"}, f_pos} | guards], [{{:"$1", nil, nil}}]}
    ]
  end

  defp projected_specs(id, b, guards, tag_at, field_at) do
    t_pos = tag_at + 1
    f_pos = field_at + 1
    head = {{id, b, :"$1", :"$2"}, :"$3", :"$4"}

    [
      {head, [{:>=, {:tuple_size, :"$3"}, t_pos}, {:>=, {:tuple_size, :"$4"}, f_pos} | guards],
       [{{:"$1", {:element, t_pos, :"$3"}, {:element, f_pos, :"$4"}}}]},
      {head, [{:<, {:tuple_size, :"$3"}, t_pos}, {:>=, {:tuple_size, :"$4"}, f_pos} | guards],
       [{{:"$1", nil, {:element, f_pos, :"$4"}}}]},
      {head, [{:>=, {:tuple_size, :"$3"}, t_pos}, {:<, {:tuple_size, :"$4"}, f_pos} | guards],
       [{{:"$1", {:element, t_pos, :"$3"}, nil}}]},
      {head, [{:<, {:tuple_size, :"$3"}, t_pos}, {:<, {:tuple_size, :"$4"}, f_pos} | guards],
       [{{:"$1", nil, nil}}]}
    ]
  end

  defp fold_chunks({rows, next}, acc, fun),
    do: next |> :ets.select() |> fold_chunks(fold_rows(rows, acc, fun), fun)

  defp fold_chunks(:"$end_of_table", acc, _), do: acc

  defp fold_rows([{time, tags, fields} | rows], acc, fun),
    do: fold_rows(rows, fun.(time, tags, fields, acc), fun)

  defp fold_rows([], acc, _), do: acc

  @doc """
  The first and last time that a query could return, or `nil`. Later writes can make it larger, never smaller.
  """
  def span(table, id, from, to) do
    with {^id, _, first, _} when first < to <- :ets.next(table, key(id, from, 0)),
         {^id, _, last, _} when last >= from <- :ets.prev(table, key(id, to, 0)) do
      {first, last}
    else
      _ -> nil
    end
  end

  @doc "Streams the rows of one measurement and day in chunks that are bounded in rows and bytes."
  def chunks(table, id, day, max_rows, max_bytes) do
    {from, to} = Segment.day_range(day)
    first_b = Integer.floor_div(from, @bucket_us)
    last_b = Integer.floor_div(to - 1, @bucket_us)

    # Batched `:ets.select` instead of 50,000 single-row `:ets.next_lookup` calls.
    spec = [
      {{{id, :"$0", :"$1", :"$2"}, :"$3", :"$4"},
       [{:>=, :"$0", first_b}, {:"=<", :"$0", last_b}, {:>=, :"$1", from}, {:<, :"$1", to}],
       [{{{{:"$1", :"$2"}}, :"$3", :"$4"}}]}
    ]

    Stream.unfold({:start, spec}, fn
      :done ->
        nil

      {:start, spec} ->
        case :ets.select(table, spec, max_rows) do
          :"$end_of_table" -> nil
          {[], cont} -> {[], {:cont, cont}}
          {rows, cont} -> {rows, {:cont, cont}}
        end

      {:cont, cont} ->
        case :ets.select(cont) do
          :"$end_of_table" -> nil
          {[], next} -> {[], {:cont, next}}
          {rows, next} -> {rows, {:cont, next}}
        end
    end)
    |> Stream.reject(&(&1 == []))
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

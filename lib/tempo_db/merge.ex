defmodule TempoDB.Merge do
  @moduledoc false
  # Reads the rows of a snapshot in order of time and sequence, or backwards, in small steps.
  #
  # A file opens only when the merge reaches its first time, so files that follow each other are
  # open one at a time, and only overlapping ones together.
  #
  # A source is `{first possible time, files, open}`, where `files` is how many files it keeps
  # open: one for a segment and none for memory. `open` and every later step return
  # `{:ok, rows, next}` with at least one row, `:done`, or an error. Times and sequences are
  # negated in keys when reading backwards, so that the smallest key is always next.

  alias TempoDB.{Buffer, Schema, Snapshot}
  alias TempoDB.Storage.Vortex, as: Adapter

  @batch_rows 2048
  @memory_rows 512
  # So many rows of a file, or fewer, are read at once by their position.
  @part_rows 16_384
  # Without a wanted row among the last ones, more are read next.
  @most_rows 32_768
  # As columns, more rows are read and returned at once.
  @column_part 131_072
  @column_rows 65_536
  # Below every sequence, also the negated ones.
  @lowest -0x10000000000000000

  @doc """
  Prepares a merge. All files must have the tags of the filter, see `TempoDB.Segment.excludes?/3`.
  It reads the given files with the buffers of the snapshot.
  """
  def new(snapshot, segments, filter, view, order \\ :asc, limit \\ nil) do
    # With a filter on tags, a batch may hold few rows that count.
    batch = if limit && filter.tags == [], do: min(limit, @batch_rows), else: @batch_rows

    read = %{
      snapshot: snapshot,
      filter: filter,
      view: view,
      order: order,
      batch: batch,
      # How many wanted rows become terms at once.
      give: min(limit || @batch_rows, @batch_rows),
      last?: order == :desc and limit == 1 and is_map_key(snapshot, :last),
      part: @part_rows,
      slice: @batch_rows,
      most: @most_rows,
      columns?: false,
      limit: limit
    }

    files =
      for s <- segments, s.max_ts >= filter.from, s.min_ts < filter.to do
        first =
          if order == :asc, do: max(s.min_ts, filter.from), else: -min(s.max_ts, filter.to - 1)

        {first, 1, fn -> open_segment(read, s) end}
      end

    first = if order == :asc, do: filter.from, else: -filter.to

    memory =
      for table <- snapshot.tables, do: {first, 0, fn -> read_table(read, table) end}

    %{
      pending:
        if(filter.from < filter.to, do: Enum.sort_by(memory ++ files, &elem(&1, 0)), else: []),
      heap: :gb_trees.empty(),
      open: 0,
      max_open: snapshot.options.max_open_segments,
      order: order
    }
  end

  @doc """
  Reads one file as columns. Returns `{:ok, {count, times, seqs, tags, fields}, next}`, where `next` is a
  function that returns the same for what follows, `:done`, or an error.
  """
  def columns(snapshot, segment, filter, view, order, limit) do
    rows = min(limit || @column_rows, @column_rows)

    open_segment(
      %{
        snapshot: snapshot,
        filter: filter,
        view: view,
        order: order,
        batch: if(filter.tags == [], do: rows, else: @column_rows),
        give: rows,
        last?: false,
        part: @column_part,
        slice: if(limit, do: @column_rows, else: @column_part),
        most: @column_part,
        columns?: true,
        limit: limit
      },
      segment
    )
  end

  @doc "As `columns/6` for one buffer, `{table, last_seq}`."
  def memory_columns(snapshot, {table, _} = source, filter, view, order, limit) do
    query = columns_query(snapshot, source, filter, view, order)
    query = %{query | count: min(limit || @memory_rows, @memory_rows)}
    next_columns(&Buffer.columns(table, query, &1), Buffer.start(query))
  end

  @doc """
  As `memory_columns/6`, but only counts. Returns `{:ok, {count, bytes, {table, query, last}}, next}`, where the last is for
  `TempoDB.Buffer.prepend/4`. Each stands for all rows of the buffer up to there.
  """
  def memory_sizes(snapshot, {table, _} = source, filter, view, order, limit) do
    query = columns_query(snapshot, source, filter, view, order)
    next_sizes(table, query, Buffer.start(query), limit)
  end

  defp next_sizes(_, _, :done, _), do: :done

  defp next_sizes(table, query, place, left) do
    query = if left, do: %{query | count: min(left, @memory_rows)}, else: query

    case Buffer.sizes(table, query, place) do
      {{0, _}, next} ->
        next_sizes(table, query, next, left)

      {{count, bytes}, next} ->
        more = fn -> next_sizes(table, query, next, left && left - count) end
        {:ok, {count, bytes, {table, query, next}}, more}
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  @doc """
  The rows of a buffer as tables of Vortex with the columns of a schema, which are those of the view. Returns
  `{:ok, tables, rows, bytes}`, or `:too_large` for more than the limits.
  """
  def memory_tables(snapshot, {table, _} = source, filter, view, schema, rows, bytes) do
    query = columns_query(snapshot, source, filter, view, :asc)
    query = %{query | fields: Enum.zip(query.fields, view.types), count: rows + 1}
    memory_tables(table, query, Buffer.start(query), schema, {[], 0, 0}, {rows, bytes})
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  defp memory_tables(_, _, :done, _, {tables, rows, bytes}, _), do: {:ok, tables, rows, bytes}

  defp memory_tables(
         table,
         query,
         place,
         schema,
         {tables, rows, bytes} = done,
         {max, max_bytes} = most
       ) do
    case Buffer.table(table, query, place) do
      {{0, _, _, _}, next} ->
        memory_tables(table, query, next, schema, done, most)

      {{count, _, _, _} = packed, next} ->
        with {:ok, made} <- Adapter.from_packed(packed, schema) do
          bytes = bytes + Adapter.bytes(made)
          rows = rows + count

          if rows > max or bytes > max_bytes,
            do: :too_large,
            else: memory_tables(table, query, next, schema, {[made | tables], rows, bytes}, most)
        end
    end
  end

  # The places of all columns of the view too.
  defp columns_query(snapshot, {_, last_seq}, filter, view, order) do
    places = &Enum.map(&1, fn {_, place} -> place end)

    snapshot
    |> memory_query(filter, view, order, last_seq)
    |> Map.merge(%{tags: places.(view.tags), fields: places.(view.fields)})
  end

  defp next_columns(_, :done), do: :done

  defp next_columns(read, place) do
    case read.(place) do
      {{0, _, _, _, _}, next} -> next_columns(read, next)
      {columns, next} -> {:ok, columns, fn -> next_columns(read, next) end}
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  @doc "What `TempoDB.Buffer.read/3` needs for a filter. It leaves out no early sequences."
  def memory_query(snapshot, filter, view, order, last_seq) do
    %{
      id: snapshot.schema.id,
      order: order,
      from: filter.from,
      to: filter.to,
      last_seq: last_seq,
      wanted: Enum.map(filter.tags, fn {name, value} -> {view.tag_at[name], value} end),
      count: @memory_rows
    }
  end

  @doc "Returns `{:ok, rows, merge}` with the next rows, `:done`, or an error."
  def next(%{pending: [{time, files, open} | pending]} = m) do
    if :gb_trees.is_empty(m.heap) or time <= elem(smallest(m.heap), 0) do
      if m.open + files > m.max_open do
        {:error, {:too_many_open_segments, %{limit: m.max_open}}}
      else
        case open.() do
          {:ok, rows, next} ->
            next(push(%{m | pending: pending, open: m.open + files}, rows, next, files))

          :done ->
            next(%{m | pending: pending})

          error ->
            error
        end
      end
    else
      take(m)
    end
  end

  def next(m), do: if(:gb_trees.is_empty(m.heap), do: :done, else: take(m))

  defp take(m) do
    {_, {rows, next, files}, heap} = :gb_trees.take_smallest(m.heap)
    # The other runs start no earlier than this, so all rows before it can go at once.
    pending = with [{time, _, _} | _] <- m.pending, do: {time, @lowest}, else: (_ -> nil)
    other = if :gb_trees.is_empty(heap), do: nil, else: smallest(heap)

    case split(rows, lower(pending, other), m.order, []) do
      {ready, []} -> {:ok, ready, refill(%{m | heap: heap}, next, files)}
      {ready, rest} -> {:ok, ready, push(%{m | heap: heap}, rest, next, files)}
    end
  end

  # The next batch is read when it is needed, not before these rows are used.
  defp refill(m, next, files),
    do: %{m | pending: [{@lowest, files, next} | m.pending], open: m.open - files}

  defp lower(nil, other), do: other
  defp lower(pending, nil), do: pending
  defp lower(pending, other), do: min(pending, other)

  defp split(rows, nil, _order, []), do: {rows, []}

  defp split([row | rest] = rows, bound, order, ready) do
    if key(row, order) < bound,
      do: split(rest, bound, order, [row | ready]),
      else: {Enum.reverse(ready), rows}
  end

  defp split([], _bound, _order, ready), do: {Enum.reverse(ready), []}

  defp key({key, _, _}, :asc), do: key
  defp key({{time, seq}, _, _}, :desc), do: {-time, -seq}

  defp smallest(heap), do: heap |> :gb_trees.smallest() |> elem(0)

  # Sequence numbers are unique, so no two runs share a key.
  defp push(m, [row | _] = rows, next, files),
    do: %{m | heap: :gb_trees.insert(key(row, m.order), {rows, next, files}, m.heap)}

  @doc "The rows of a merge in chunks that are bounded in rows and bytes. Throws `{:merge, error}`."
  def chunks(merge, max_rows, max_bytes) do
    Stream.unfold({merge, []}, fn {merge, rest} ->
      fill(merge, rest, [], 0, 0, {max_rows, max_bytes})
    end)
  end

  defp fill(merge, [row | rest] = rows, chunk, count, bytes, {max_rows, max_bytes} = max) do
    size = Schema.row_bytes(row)

    if count == max_rows or (count > 0 and bytes + size > max_bytes),
      do: {Enum.reverse(chunk), {merge, rows}},
      else: fill(merge, rest, [row | chunk], count + 1, bytes + size, max)
  end

  defp fill(:done, [], [], _, _, _), do: nil
  defp fill(:done, [], chunk, _, _, _), do: {Enum.reverse(chunk), {:done, []}}

  defp fill(merge, [], chunk, count, bytes, max) do
    case next(merge) do
      {:ok, rows, merge} -> fill(merge, rows, chunk, count, bytes, max)
      :done -> fill(:done, [], chunk, count, bytes, max)
      error -> throw({:merge, error})
    end
  end

  ## Memory

  defp read_table(read, {table, last_seq}) do
    %{filter: filter, view: view} = read

    query = memory_query(read.snapshot, filter, view, read.order, last_seq)
    query = %{query | count: min(read.give, @memory_rows)}

    read_table(read, table, query, Buffer.start(query))
  end

  defp read_table(_, _, _, :done), do: :done

  defp read_table(read, table, query, place) do
    {rows, next} = Buffer.read(table, query, place)

    case project(rows, read.view, read.filter) do
      [] -> read_table(read, table, query, next)
      rows -> {:ok, rows, fn -> read_table(read, table, query, next) end}
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  # Rows in memory may be shorter than the newest schema, which only ever gets longer.
  defp project(rows, %{whole?: true, tags: v_tags, fields: v_fields}, %{after_seq: 0}) do
    t_len = length(v_tags)
    f_len = length(v_fields)

    for {key, tags, fields} <- rows do
      if tuple_size(tags) == t_len and tuple_size(fields) == f_len,
        do: {key, tags, fields},
        else: {key, pick(tags, v_tags), pick(fields, v_fields)}
    end
  end

  defp project(rows, view, filter) do
    for {{_, seq} = key, tags, fields} <- rows,
        seq > filter.after_seq,
        do: {key, pick(tags, view.tags), pick(fields, view.fields)}
  end

  defp pick(row, columns),
    do: columns |> Enum.map(fn {_, at} -> column(row, at) end) |> List.to_tuple()

  defp column(row, at) when at < tuple_size(row), do: elem(row, at)
  defp column(_, _), do: nil

  ## Files

  defp open_segment(%{order: :asc, filter: filter} = read, segment) do
    %{snapshot: snapshot} = read
    previous = {max(segment.min_ts, filter.from), 0}

    with {:ok, file} <- Snapshot.open(snapshot, segment) do
      run = %{file: file, segment: segment}

      case first_part(read, segment, file) do
        {:ok, part, rest} ->
          if rest == nil, do: Snapshot.close(snapshot, file)
          through(read, Map.merge(run, %{part: part, at: 0, rest: rest}), previous)

        {:too_large, rows} ->
          scan(read, run, rows, previous)

        error ->
          error
      end
    end
    |> Snapshot.in_segment(snapshot, segment)
  end

  # The last point of a file is often asked for again and again.
  defp open_segment(%{last?: true, filter: filter} = read, segment)
       when filter.from <= segment.min_ts and filter.to > segment.max_ts and filter.after_seq == 0 do
    question = {filter.tags, read.view.tags, read.view.fields}

    case Snapshot.recall(read.snapshot, segment, question) do
      {:ok, nil} ->
        :done

      # Nobody takes a second row.
      {:ok, row} ->
        {:ok, [row], fn -> :done end}

      :unknown ->
        result = open_segment(%{read | last?: false}, segment)

        case result do
          {:ok, [row | _], _} -> Snapshot.remember(read.snapshot, segment, question, row)
          :done -> Snapshot.remember(read.snapshot, segment, question, nil)
          _ -> :ok
        end

        result
    end
  end

  defp open_segment(%{order: :desc, filter: filter} = read, segment) do
    with {:ok, file} <- Snapshot.open(read.snapshot, segment),
         {:ok, {low, high}} <- between(read.snapshot, segment, file, filter) do
      previous = {-min(segment.max_ts, filter.to - 1), @lowest}
      # The last rows may be after the range.
      # As many as fit, when all are wanted.
      least = if filter.to > segment.max_ts and read.limit, do: read.batch, else: read.slice
      size = max(least, enough(read, segment, filter.to <= segment.max_ts) || 0)
      run = %{file: file, segment: segment, low: low, high: high, size: size, most: read.most}
      backwards(read, run, previous)
    end
    |> Snapshot.in_segment(read.snapshot, segment)
  end

  # The first rows of a file, or all if they are few, and where the others are. A limit is often reached with these,
  # while a scan would go on ahead of what is taken.
  defp first_part(%{filter: filter} = read, segment, file) do
    with {:ok, {low, high}} <-
           Snapshot.between(read.snapshot, segment, file, filter.from, filter.to) do
      few = enough(read, segment, filter.from > segment.min_ts)

      count =
        cond do
          few != nil and few < high - low -> few
          high - low <= read.part -> high - low
          true -> nil
        end

      with true <- count != nil,
           {:ok, part} <-
             Adapter.part(file, filter, read.view, low, count, whole_segment?(filter, segment)) do
        {:ok, part, if(low + count < high, do: {low + count, high})}
      else
        # Few rows can still be too large.
        none when none in [false, :too_large] -> {:too_large, {low, high}}
        error -> error
      end
    else
      :unknown -> {:too_large, nil}
      error -> error
    end
  end

  # In how many rows of a file the limit should be reached, as if each value of a tag had as many, and half as much
  # again. Nil if that is not known or not few, as a scan is faster then. `cut?` tells whether the first rows can be
  # outside of the range.
  defp enough(%{limit: nil}, _, _), do: nil

  defp enough(%{limit: limit, filter: %{tags: tags}, view: view}, segment, cut?) do
    sets = for {name, _} <- tags, do: Enum.at(segment.tag_sets, view.tag_at[name])

    if Enum.all?(sets, &is_list/1) do
      rows =
        if tags == [], do: limit, else: div(3 * limit * Enum.max(Enum.map(sets, &length/1)), 2)

      rows = if cut?, do: rows + @batch_rows, else: rows
      if rows <= @part_rows, do: max(rows, 1)
    end
  end

  defp whole_segment?(filter, segment) do
    filter.from <= segment.min_ts and filter.to > segment.max_ts and filter.tags == [] and
      filter.after_seq == 0 and not is_map_key(filter, :after)
  end

  defp between(snapshot, segment, file, filter) do
    with :unknown <- Snapshot.between(snapshot, segment, file, filter.from, filter.to),
         {:ok, low} <- Adapter.position(file, filter.from),
         {:ok, high} <- Adapter.position(file, filter.to),
         do: {:ok, {low, high}}
  end

  # The rows of a part that is in memory, a batch at a time.
  defp through(read, %{part: part, at: at} = run, previous) do
    case min(read.give, Adapter.size(part) - at) do
      0 when run.rest == nil ->
        :done

      0 ->
        scan(read, run, run.rest, previous)

      count ->
        with {:ok, rows} <- terms(read, Adapter.slice(part, at, count)),
             do: ready(read, run, rows, previous, &through(read, %{run | at: at + count}, &1))
    end
  end

  # Between two rows of a file, or in all of it with nil.
  defp scan(read, %{file: file, segment: segment}, rows, previous) do
    whole? = whole_segment?(read.filter, segment)

    with {:ok, cursor} <-
           file
           |> Adapter.cursor(read.filter, read.view, read.batch, whole?, rows)
           |> Snapshot.opened(read.snapshot),
         do: forwards(read, %{file: file, cursor: cursor, segment: segment}, previous)
  end

  defp forwards(read, run, previous) do
    case Adapter.next(run.cursor) do
      :too_large ->
        Snapshot.close(read.snapshot, run.cursor)
        filter = Map.put(read.filter, :after, previous)

        with {:ok, cursor} <-
               run.file
               |> Adapter.large_cursor(filter, read.view)
               |> Snapshot.opened(read.snapshot),
             do: forwards(read, %{run | cursor: cursor}, previous)

      {:ok, batch} ->
        if Adapter.size(batch) == 0 do
          forwards(read, run, previous)
        else
          with {:ok, rows} <- terms(read, {:ok, batch}),
               do: ready(read, run, rows, previous, &forwards(read, run, &1))
        end

      :eof ->
        Snapshot.close(read.snapshot, run.cursor)
        Snapshot.close(read.snapshot, run.file)
        :done

      error ->
        error
    end
  end

  # From one end of the range of rows to the other, a slice at a time.
  defp backwards(read, %{low: low, high: high} = run, _previous) when low >= high do
    Snapshot.close(read.snapshot, run.file)
    :done
  end

  defp backwards(read, run, previous) do
    start = max(run.low, run.high - run.size)
    count = run.high - start

    case Adapter.part(run.file, read.filter, read.view, start, count) do
      {:ok, part} ->
        wanted = Adapter.size(part)
        size = if wanted == 0, do: 4 * run.size, else: read.slice

        back_through(
          read,
          %{run | high: start, size: min(size, run.most)},
          part,
          wanted,
          previous
        )

      :too_large ->
        size = max(div(count, 8), 1)
        backwards(read, %{run | size: size, most: size}, previous)

      error ->
        error
    end
  end

  defp back_through(read, run, _part, 0, previous), do: backwards(read, run, previous)

  defp back_through(read, run, part, left, previous) do
    count = min(read.give, left)

    with {:ok, rows} <- terms(read, Adapter.slice(part, left - count, count)) do
      next = &back_through(read, run, part, left - count, &1)
      ready(read, run, backwards(rows), previous, next)
    end
  end

  defp terms(_, {:error, _} = error), do: error
  defp terms(%{columns?: true} = read, {:ok, table}), do: Adapter.columns(table, read.view)
  defp terms(read, {:ok, table}), do: Adapter.rows(table, read.view)

  @doc false
  def backwards(rows) when is_list(rows), do: Enum.reverse(rows)

  def backwards({count, times, seqs, tags, fields}) do
    back = &Enum.reverse/1
    {count, back.(times), back.(seqs), Enum.map(tags, back), Enum.map(fields, back)}
  end

  # The merge depends on the order of rows, which Vortex keeps but does not promise.
  defp ready(%{snapshot: snapshot} = read, %{segment: segment}, rows, previous, continue) do
    Snapshot.count(snapshot, :batches_read)
    Snapshot.count(snapshot, :rows_read, if(is_list(rows), do: length(rows), else: elem(rows, 0)))
    last = in_order(rows, previous, read.order)
    end_time = if read.order == :asc, do: segment.max_ts, else: -segment.min_ts

    if last != nil and elem(last, 0) <= end_time,
      do: {:ok, rows, fn -> last |> continue.() |> Snapshot.in_segment(snapshot, segment) end},
      else: Snapshot.corrupt(snapshot, segment, :order)
  end

  defp in_order({_, times, seqs, _, _}, {time, seq}, :asc), do: rising(times, seqs, time, seq)
  defp in_order({_, times, seqs, _, _}, {time, seq}, :desc), do: falling(times, seqs, -time, -seq)

  defp in_order([row | rows], previous, order) do
    key = key(row, order)
    if key > previous, do: in_order(rows, key, order)
  end

  defp in_order([], last, _), do: last

  defp rising([time | times], [seq | seqs], before, last)
       when time > before or (time == before and seq > last),
       do: rising(times, seqs, time, seq)

  defp rising([], [], time, seq), do: {time, seq}
  defp rising(_, _, _, _), do: nil

  defp falling([time | times], [seq | seqs], before, last)
       when time < before or (time == before and seq < last),
       do: falling(times, seqs, time, seq)

  defp falling([], [], time, seq), do: {-time, -seq}
  defp falling(_, _, _, _), do: nil
end

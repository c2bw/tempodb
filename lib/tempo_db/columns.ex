defmodule TempoDB.Columns do
  @moduledoc false
  # Points as columns. A file whose times no other file or buffer shares is read as columns, which are
  # what Vortex has, and so is a buffer on its own. Where times overlap, rows are merged and then turned into columns.
  #
  # To make lists twice, for a batch and for the result, takes most of the time for points in memory, for the garbage. So
  # `run/3` only counts them at first, for the limits. At the end they go right in front of the lists of the result.

  alias TempoDB.{Buffer, Merge, Plan, Point, Rollup, Room, Snapshot}
  alias TempoDB.Storage.Vortex, as: Adapter

  # From about so many rows on, it is worth to prepare for them.
  @many 2_000
  # So many rows that share times are sorted at once, in native memory.
  @sort_rows 500_000
  @sort_bytes 256 * 1024 * 1024
  # So many files are read at once ahead of the one whose lists are made, each up to these rows and bytes.
  @ahead 4
  @ahead_rows 131_072
  @ahead_bytes 16 * 1024 * 1024
  # Sorted rows that become lists at once.
  @batch 65_536

  @doc "Returns `{:ok, %{timestamps: times, tags: columns, fields: columns}}`."
  def run(snapshot, plan, view) do
    options = snapshot.options

    keep = fn batch, {batches, count, bytes} ->
      count = count + elem(batch, 0)
      bytes = bytes + bytes(batch, view)

      cond do
        count > options.max_result_points -> too_large(:max_result_points, options)
        bytes > options.max_result_bytes -> too_large(:max_result_bytes, options)
        true -> {:ok, {add(batch, batches), count, bytes}}
      end
    end

    plan = Plan.after_floor(plan, snapshot.floor)

    # An entry of a list for each value, and numbers. Twice that, as batches are copied into the result.
    words = 2 * (3 + 2 * length(view.tags) + 4 * length(view.fields))
    rows = expected(snapshot, plan, view)
    Room.with_room(rows * words, fn -> read_all(snapshot, plan, view, keep) end)
  end

  defp read_all(snapshot, plan, view, keep) do
    with {:ok, groups, filter} <- groups(snapshot, plan),
         how = {plan, filter, view, keep, &Merge.memory_sizes/6},
         {:ok, {_, {batches, _, _}}} <- read_groups(groups, snapshot, how, {0, {[], 0, 0}}),
         do: result(batches, view)
  end

  # What was counted of a buffer stands for all before it.
  defp add({_, _, {table, _, _}} = more, [{_, _, {table, _, _}} | batches]), do: [more | batches]
  defp add(batch, batches), do: [batch | batches]

  @doc "Whether so many rows are worth to prepare for them."
  def many?(rows), do: rows >= @many

  @doc "About how many rows a plan returns, one of `TempoDB.Plan.after_floor/2`. That is 0 if its limit allows only few."
  def expected(_, %{limit: limit}, _) when limit != nil and limit < @many, do: 0

  def expected(snapshot, plan, view) do
    filter = Plan.filter(plan)

    most =
      min(plan.limit || snapshot.options.max_result_points, snapshot.options.max_result_points)

    files =
      for s <- snapshot.segments, s.max_ts >= filter.from, s.min_ts < filter.to do
        rows_of(s, filter, view)
      end

    files = Enum.sum(files)
    if files >= most, do: most, else: min(files + in_memory(snapshot, filter, view), most)
  end

  # As if each value of a tag had as many rows.
  defp rows_of(segment, filter, view) do
    values = for {name, _} <- filter.tags, do: values(segment, view.tag_at[name])
    div(Rollup.rows_between(segment, filter.from, filter.to), Enum.max(values, fn -> 1 end))
  end

  defp values(segment, at) do
    case Enum.at(segment.tag_sets, at) do
      [_ | _] = set -> length(set)
      _ -> 1
    end
  end

  defp in_memory(snapshot, filter, view) do
    snapshot.tables
    |> Enum.map(fn {table, last_seq} ->
      Buffer.count(table, Merge.memory_query(snapshot, filter, view, :asc, last_seq))
    end)
    |> Enum.sum()
  rescue
    # The table goes when the instance stops. Whoever reads next finds out.
    ArgumentError -> 0
  end

  @doc "Groups sources into non-overlapping chronological runs for `run/3` and `Export.run/4`."
  def groups(snapshot, plan) do
    filter = Plan.filter(plan)
    with {:ok, groups} <- groups(snapshot, filter, plan.order), do: {:ok, groups, filter}
  end

  @doc "The same for a filter. A source is `{:file, segment}` or `{:memory, table}`."
  def groups(snapshot, filter, order) do
    with {:ok, sources} <- sources(snapshot, filter), do: {:ok, apart(sources, order)}
  end

  @doc "Folds a single group of sources from `groups/2`."
  def fold_group(sources, snapshot, plan, filter, view, acc, fun) do
    batch = open(sources, snapshot, {filter, view, plan.order, nil}, &Merge.memory_columns/6)
    with {:ok, {_, acc}} <- collect(batch, nil, fun, {0, acc}), do: {:ok, acc}
  end

  @doc """
  Gives the points of a plan, a batch `{count, times, seqs, tags, fields}` at a time, to a function that returns
  `{:ok, acc}` or an error. The plan is one of `TempoDB.Plan.after_floor/2`.
  """
  def fold(snapshot, plan, view, acc, fun) do
    with {:ok, groups, filter} <- groups(snapshot, plan),
         how = {plan, filter, view, fun, &Merge.memory_columns/6},
         {:ok, {_, acc}} <- read_groups(groups, snapshot, how, {0, acc}),
         do: {:ok, acc}
  end

  # With a filter on tags, Vortex takes about as long to find the rows of a file as it takes to make lists of them. So
  # it does the first for the next files meanwhile. Without a filter, the lists take nearly all of the time.
  defp read_groups(groups, snapshot, {plan, _, _, _, _} = how, done) do
    at_once = if plan.limit == nil and plan.tags != [], do: at_once(groups, snapshot), else: 1

    if at_once > 1,
      do: ahead(groups, at_once, snapshot, how, done),
      else: read(groups, snapshot, how, done)
  end

  # As for aggregates, many callers are not split further.
  defp at_once([_, _ | _], %{readers: readers} = snapshot) when readers < 4,
    do: @ahead |> min(Adapter.parallel(readers)) |> min(snapshot.options.max_open_segments)

  defp at_once(_, _), do: 1

  defp ahead([], _, _, _, done), do: {:ok, done}

  defp ahead(groups, at_once, snapshot, {_, filter, view, _, _} = how, done) do
    case Enum.split_while(groups, &ahead?(&1, filter, view)) do
      {[_, _ | _] = files, rest} ->
        case read_files(files, at_once, snapshot, how, done) do
          {:ok, done} -> ahead(rest, at_once, snapshot, how, done)
          # The estimate was wrong, and may be so for the others.
          {:too_large, files, done} -> read(files ++ rest, snapshot, how, done)
          error -> error
        end

      {files, rest} ->
        {next, rest} = Enum.split(rest, 1)

        with {:ok, done} <- read(files ++ next, snapshot, how, done),
             do: ahead(rest, at_once, snapshot, how, done)
    end
  end

  defp ahead?([{:file, segment}], filter, view), do: rows_of(segment, filter, view) <= @ahead_rows
  defp ahead?(_, _, _), do: false

  # Tables of Vortex go to this process without a copy.
  defp read_files(files, at_once, snapshot, {plan, filter, view, keep, _}, done) do
    schema = schema(snapshot, view)
    # Each process gets a copy of the snapshot, and needs no list of files.
    snapshot = %{snapshot | segments: []}
    find = fn [file] -> table(file, snapshot, schema, filter, view, @ahead_rows, @ahead_bytes) end

    snapshot
    |> Snapshot.read_all(files, at_once, find)
    |> Enum.reduce_while({files, done}, fn found, {[_ | left] = files, done} ->
      with {:ok, [table], _, _} <- found,
           {:ok, done} <- table |> slices(view, plan.order, 0) |> collect(nil, keep, done) do
        {:cont, {left, done}}
      else
        :too_large -> {:halt, {:too_large, files, done}}
        error -> {:halt, error}
      end
    end)
    |> case do
      {[], done} -> {:ok, done}
      other -> other
    end
  end

  defp read([], _, _, done), do: {:ok, done}
  defp read(_, _, {%{limit: count}, _, _, _, _}, {count, _} = done), do: {:ok, done}

  defp read([sources | groups], snapshot, how, {count, _} = done) do
    {plan, filter, view, keep, memory} = how
    left = plan.limit && plan.limit - count
    batch = open(sources, snapshot, {filter, view, plan.order, left}, memory)

    with {:ok, done} <- collect(batch, plan.limit, keep, done),
         do: read(groups, snapshot, how, done)
  end

  # `{first, last, source}`, for the times that each can have in the range.
  defp sources(snapshot, %{from: from, to: to}) do
    files =
      for s <- snapshot.segments, s.max_ts >= from, s.min_ts < to, from < to do
        {max(s.min_ts, from), min(s.max_ts, to - 1), {:file, s}}
      end

    memory =
      for {table, _} = source <- snapshot.tables,
          {first, last} <- List.wrap(Buffer.span(table, snapshot.schema.id, from, to)) do
        {first, last, {:memory, source}}
      end

    {:ok, files ++ memory}
  rescue
    # The tables go when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  # Groups of sources, so that the times of different groups do not overlap.
  defp apart(sources, order) do
    groups =
      sources
      |> Enum.sort_by(fn {first, _, _} -> first end)
      |> Enum.reduce([], fn
        {first, last, source}, [{end_time, group} | groups] when first <= end_time ->
          [{max(last, end_time), [source | group]} | groups]

        {_, last, source}, groups ->
          [{last, [source]} | groups]
      end)
      |> Enum.map(&elem(&1, 1))

    if order == :asc, do: Enum.reverse(groups), else: groups
  end

  defp open([{:file, segment}], snapshot, {filter, view, order, limit}, _),
    do: Merge.columns(snapshot, segment, filter, view, order, limit)

  defp open(
         [{:memory, source}],
         snapshot,
         {%{after_seq: 0} = filter, view, order, limit},
         memory
       ),
       do: memory.(snapshot, source, filter, view, order, limit)

  defp open(sources, snapshot, {filter, view, order, limit} = how, _) do
    with :no <- sorted(sources, snapshot, filter, view, limit) do
      open_merge(sources, snapshot, how)
    else
      {:ok, table} -> slices(table, view, order, 0)
      error -> error
    end
  end

  defp open_merge(sources, snapshot, {filter, view, order, limit}) do
    snapshot = %{snapshot | tables: for({:memory, table} <- sources, do: table)}
    segments = for {:file, segment} <- sources, do: segment
    snapshot |> Merge.new(segments, filter, view, order, limit) |> merged(view)
  end

  @doc "About how many rows of files are among sources of `groups/3`. Those in memory are not counted."
  def rows_in(sources, filter) do
    Enum.sum(for {:file, s} <- sources, do: Rollup.rows_between(s, filter.from, filter.to))
  end

  # Sources that share times as one sorted table, or `:no` if they are few or too many rows. It is all in native memory, so
  # that there are no rows on the way to columns.
  defp sorted(sources, snapshot, %{after_seq: 0} = filter, view, limit) do
    files = for {:file, segment} <- sources, do: segment
    rows = rows_in(sources, filter)
    tables = for {:memory, table} <- sources, do: table

    # With a limit, most of them could be read for nothing.
    if length(files) <= snapshot.options.max_open_segments and rows <= @sort_rows and
         (limit == nil or rows <= 2 * limit) do
      rows = rows + in_memory(%{snapshot | tables: tables}, filter, view)
      if many?(rows), do: sort(sources, snapshot, filter, view), else: :no
    else
      :no
    end
  end

  defp sorted(_, _, _, _, _), do: :no

  defp sort(sources, snapshot, filter, view) do
    schema = schema(snapshot, view)

    sources
    |> Enum.reduce_while({:ok, [], @sort_rows, @sort_bytes}, fn source,
                                                                {:ok, tables, rows, bytes} ->
      case table(source, snapshot, schema, filter, view, rows, bytes) do
        {:ok, more, count, size} -> {:cont, {:ok, more ++ tables, rows - count, bytes - size}}
        :too_large -> {:halt, :no}
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, [], _, _} -> :no
      {:ok, tables, _, _} -> Adapter.sort_together(tables)
      other -> other
    end
  end

  # With the columns of a view only.
  defp schema(snapshot, view) do
    names = &Enum.map(&1, fn {name, _} -> name end)
    fields = Enum.zip(names.(view.fields), view.types)
    %{snapshot.schema | tags: names.(view.tags), fields: fields}
  end

  defp table({:file, segment}, snapshot, schema, filter, _view, rows, bytes) do
    with {:ok, file} <- Snapshot.open(snapshot, segment) do
      range = {filter.from, filter.to}
      found = Adapter.table(file, schema, range, rows, bytes, filter.tags)
      Snapshot.close(snapshot, file)

      with {:ok, table, count, size} <- found,
           {:ok, true} <- Adapter.in_order?(table, segment.max_ts) do
        Snapshot.count(snapshot, :batches_read)
        Snapshot.count(snapshot, :rows_read, count)
        {:ok, [table], count, size}
      else
        # The merge depends on the order of rows, and so would whoever gets them.
        {:ok, false} -> Snapshot.corrupt(snapshot, segment, :order)
        other -> other
      end
    end
    |> Snapshot.in_segment(snapshot, segment)
  end

  defp table({:memory, source}, snapshot, schema, filter, view, rows, bytes),
    do: Merge.memory_tables(snapshot, source, filter, view, schema, rows, bytes)

  # From one end of a table to the other. `done` rows have been returned.
  defp slices(table, view, order, done) do
    count = min(Adapter.size(table) - done, @batch)
    start = if order == :asc, do: done, else: Adapter.size(table) - done - count

    if count == 0 do
      :done
    else
      with {:ok, slice} <- Adapter.slice(table, start, count),
           {:ok, columns} <- Adapter.columns(slice, view) do
        columns = if order == :asc, do: columns, else: Merge.backwards(columns)
        {:ok, columns, fn -> slices(table, view, order, done + count) end}
      end
    end
  end

  defp merged(merge, view) do
    case Merge.next(merge) do
      {:ok, rows, merge} -> {:ok, turn(rows, view), fn -> merged(merge, view) end}
      other -> other
    end
  end

  defp turn(rows, view) do
    column = fn part, n -> Enum.map(rows, &elem(elem(&1, part), n)) end

    {length(rows), column.(0, 0), column.(0, 1), places(view.tags, &column.(1, &1)),
     places(view.fields, &column.(2, &1))}
  end

  defp places(columns, fun), do: Enum.map(0..(length(columns) - 1)//1, fun)

  defp collect(:done, _, _, done), do: {:ok, done}
  defp collect({:error, _} = error, _, _, _), do: error

  defp collect({:ok, batch, next}, limit, fun, {count, acc}) do
    batch = if limit, do: take(batch, limit - count), else: batch
    count = count + elem(batch, 0)

    with {:ok, acc} <- fun.(batch, acc) do
      if count == limit,
        do: {:ok, {count, acc}},
        else: collect(next.(), limit, fun, {count, acc})
    end
  end

  defp take(batch, most) when elem(batch, 0) <= most, do: batch

  defp take({_, times, seqs, tags, fields}, most) do
    take = &Enum.take(&1, most)
    {most, take.(times), take.(seqs), Enum.map(tags, take), Enum.map(fields, take)}
  end

  @doc false
  # The same as `TempoDB.Schema.row_bytes/1` for each row.
  def bytes({count, bytes, _}, view),
    do: count * Point.overhead(length(view.tags) + length(view.fields)) + bytes

  def bytes({count, _, _, tags, fields}, view) do
    texts = for {column, :string} <- Enum.zip(fields, view.types), do: column

    rows = count * Point.overhead(length(tags) + length(fields))

    Enum.reduce(tags ++ texts, rows, fn column, sum ->
      Enum.reduce(column, sum, &if(is_binary(&1), do: &2 + byte_size(&1), else: &2))
    end)
  end

  defp too_large(option, options),
    do: {:error, {:result_too_large, %{option: option, limit: Map.fetch!(options, option)}}}

  defp result(batches, view) do
    empty = &Enum.map(&1, fn _ -> [] end)
    # The last batch is the first of the list.
    {times, tags, fields} =
      Enum.reduce(batches, {[], empty.(view.tags), empty.(view.fields)}, &prepend/2)

    named = &(Enum.zip_with(&1, &2, fn {name, _}, column -> {name, column} end) |> Map.new())
    tags = named.(view.tags, tags)
    {:ok, %{timestamps: times, tags: tags, fields: named.(view.fields, fields)}}
  rescue
    # The tables go when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  defp prepend({_, _, {table, query, last}}, lists), do: Buffer.prepend(table, query, last, lists)

  defp prepend({_, times, _, tags, fields}, {[], _, _}), do: {times, tags, fields}

  defp prepend({_, times, _, tags, fields}, {all_times, all_tags, all_fields}) do
    {times ++ all_times, Enum.zip_with(tags, all_tags, &++/2),
     Enum.zip_with(fields, all_fields, &++/2)}
  end
end

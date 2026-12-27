defmodule TempoDB.Columns do
  @moduledoc false
  # Points as columns. A file whose times no other file or buffer shares is read as columns, which are
  # what Vortex has, and so is a buffer on its own. Where times overlap, rows are merged and then turned into columns.
  #
  # To make lists twice, for a batch and for the result, takes most of the time for points in memory, for the garbage. So
  # `run/3` only counts them at first, for the limits. At the end they go right in front of the lists of the result.

  alias TempoDB.{Buffer, Merge, Plan, Point}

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

    with {:ok, groups, filter} <- groups(snapshot, plan),
         how = {plan, filter, view, keep, &Merge.memory_sizes/6},
         {:ok, {_, {batches, _, _}}} <- read(groups, snapshot, how, {0, {[], 0, 0}}),
         do: result(batches, view)
  end

  # What was counted of a buffer stands for all before it.
  defp add({_, _, {table, _, _}} = more, [{_, _, {table, _, _}} | batches]), do: [more | batches]
  defp add(batch, batches), do: [batch | batches]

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

  defp open(sources, snapshot, {filter, view, order, limit}, _) do
    snapshot = %{snapshot | tables: for({:memory, table} <- sources, do: table)}
    segments = for {:file, segment} <- sources, do: segment
    snapshot |> Merge.new(segments, filter, view, order, limit) |> merged(view)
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

  # The same as `TempoDB.Schema.row_bytes/1` for each row.
  defp bytes({count, bytes, _}, view),
    do: count * Point.overhead(length(view.tags) + length(view.fields)) + bytes

  defp bytes({count, _, _, tags, fields}, view) do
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

  defp prepend({_, times, _, tags, fields}, {all_times, all_tags, all_fields}) do
    {times ++ all_times, Enum.zip_with(tags, all_tags, &++/2),
     Enum.zip_with(fields, all_fields, &++/2)}
  end
end

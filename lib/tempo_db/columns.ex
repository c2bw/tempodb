defmodule TempoDB.Columns do
  @moduledoc false
  # Points as columns. A file whose times no other file or buffer shares is read as columns, which are
  # what Vortex has. Where times overlap, rows are merged and then turned into columns.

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
        true -> {:ok, {[batch | batches], count, bytes}}
      end
    end

    plan = Plan.after_floor(plan, snapshot.floor)

    with {:ok, {batches, _, _}} <- fold(snapshot, plan, view, {[], 0, 0}, keep),
         do: {:ok, result(batches, view)}
  end

  @doc "Groups sources into non-overlapping chronological runs for `fold/5` and `Export.run/4`."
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
    batch = open(sources, snapshot, {filter, view, plan.order, nil})
    with {:ok, {_, acc}} <- collect(batch, nil, fun, {0, acc}), do: {:ok, acc}
  end

  @doc """
  Gives the points of a plan, a batch `{count, times, seqs, tags, fields}` at a time, to a function that returns
  `{:ok, acc}` or an error. The plan is one of `TempoDB.Plan.after_floor/2`.
  """
  def fold(snapshot, plan, view, acc, fun) do
    with {:ok, groups, filter} <- groups(snapshot, plan),
         {:ok, {_, acc}} <- read(groups, snapshot, {plan, filter, view, fun}, {0, acc}),
         do: {:ok, acc}
  end

  defp read([], _, _, done), do: {:ok, done}
  defp read(_, _, {%{limit: count}, _, _, _}, {count, _} = done), do: {:ok, done}

  defp read([sources | groups], snapshot, {plan, filter, view, fun} = how, {count, _} = done) do
    left = plan.limit && plan.limit - count
    batch = open(sources, snapshot, {filter, view, plan.order, left})

    with {:ok, done} <- collect(batch, plan.limit, fun, done),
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

  defp open([{:file, segment}], snapshot, {filter, view, order, limit}),
    do: Merge.columns(snapshot, segment, filter, view, order, limit)

  defp open(sources, snapshot, {filter, view, order, limit}) do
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

  defp take({count, _, _, _, _} = batch, most) when count <= most, do: batch

  defp take({_, times, seqs, tags, fields}, most) do
    take = &Enum.take(&1, most)
    {most, take.(times), take.(seqs), Enum.map(tags, take), Enum.map(fields, take)}
  end

  # The same as `TempoDB.Schema.row_bytes/1` for each row.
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
    named = fn columns, part ->
      columns
      |> Enum.with_index()
      |> Map.new(fn {{name, _}, n} -> {name, join(batches, &Enum.at(elem(&1, part), n))} end)
    end

    %{
      timestamps: join(batches, &elem(&1, 1)),
      tags: named.(view.tags, 3),
      fields: named.(view.fields, 4)
    }
  end

  # The last batch is the first of the list.
  defp join(batches, column), do: Enum.reduce(batches, [], &(column.(&1) ++ &2))
end

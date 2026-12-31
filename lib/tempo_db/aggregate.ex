defmodule TempoDB.Aggregate do
  @moduledoc false
  # Aggregates by window and group. Vortex folds each file on its own, rows in memory are folded
  # here, and the parts are added up. A part is, for each field, the map
  # `%{count, sum, min, max, increase}` with the entries that are wanted.

  alias TempoDB.{Buffer, Columns, Merge, Plan, Rollup, Room, Schema, Snapshot}
  alias TempoDB.Storage.Vortex, as: Adapter

  # A part of a file that is read on its own has about this many points or more.
  @part_rows 20_000

  @doc "Returns `{:ok, rows}` with the public rows of a plan, or an error."
  def run(snapshot, plan, view) do
    rollup = Rollup.choose(snapshot.rollups, plan, view)

    with :more <- first_windows(snapshot, plan, view, rollup),
         do: range(snapshot, plan, view, rollup)
  catch
    {:aggregate, error} -> {:error, error}
  end

  # With a limit, the windows at the end that comes first may do. It is looked at twice at most, and then only at small
  # parts of the whole, as there may be few rows in many windows. A rollup is chosen for the whole, since one that begins
  # later could show other points. An increase needs the last point before a window, however old it is.
  defp first_windows(snapshot, %{limit: limit, interval: interval} = plan, view, rollup)
       when limit != nil and interval != nil do
    # Without anything there, no part is small.
    {first, last} = span(snapshot, plan, rollup) || {0, 0}
    enough = div(limit, series(snapshot, plan, view, rollup)) + 2

    if :increase in plan.aggregates do
      :more
    else
      Enum.find_value([enough, 16 * enough], :more, fn windows ->
        length = windows * interval

        part =
          if plan.order == :asc,
            do: %{plan | to: min(plan.to, Rollup.round_down(first, interval) + length)},
            else: %{plan | from: max(plan.from, Rollup.round_up(last + 1, interval) - length)}

        if 4 * length <= last - first do
          case range(snapshot, part, view, rollup) do
            {:ok, rows} when length(rows) < limit -> nil
            result -> result
          end
        end
      end)
    end
  end

  defp first_windows(_, _, _, _), do: :more

  defp range(snapshot, plan, view, rollup) do
    stats = stats(plan.aggregates)
    max = snapshot.options.max_result_points

    Room.with_room(words(snapshot, plan, view, rollup), fn ->
      case parts(snapshot, plan, view, rollup, stats, max, true) do
        {:ok, {:direct, chunks, parts}} -> {:ok, finish_direct(chunks, parts, plan, view)}
        {:ok, parts} -> {:ok, finish(parts, plan, view)}
        error -> error
      end
    end)
  end

  # Room for the rows and all that is made on the way to them: for each a map with a time and tags, and for each value its
  # place in some columns and maps. Only charts have so many rows.
  defp words(_, %{interval: nil}, _, _), do: 0

  defp words(snapshot, plan, view, rollup) do
    {first, last} = span(snapshot, plan, rollup) || {0, 0}
    # As if each series had a point in each window.
    rows = (div(last - first, plan.interval) + 1) * series(snapshot, plan, view, rollup)

    if Columns.many?(rows) do
      points = Columns.expected(snapshot, %{plan | limit: nil}, view)
      summed = for t <- tables(snapshot, rollup), t.max_ts >= first, t.min_ts <= last, do: t.rows
      rows = Enum.min([rows, points + Enum.sum(summed), snapshot.options.max_result_points])
      rows * 2 * (16 + length(view.fields) * (6 + 12 * length(plan.aggregates)))
    else
      0
    end
  end

  # Between which times a plan can find something, or nil.
  defp span(snapshot, plan, rollup) do
    files = for s <- snapshot.segments, do: {s.min_ts, s.max_ts}
    sums = for t <- tables(snapshot, rollup), do: {t.min_ts, t.max_ts + rollup.window - 1}

    memory =
      for {table, _} <- snapshot.tables,
          span = Buffer.span(table, snapshot.schema.id, plan.from, plan.to),
          do: span

    spans =
      for {first, last} <- files ++ sums ++ memory, first < plan.to, last >= plan.from do
        {max(first, plan.from), min(last, plan.to - 1)}
      end

    if spans != [] do
      {firsts, lasts} = Enum.unzip(spans)
      {Enum.min(firsts), Enum.max(lasts)}
    end
  rescue
    # The tables go when the instance stops. Whoever reads next finds out.
    ArgumentError -> nil
  end

  defp tables(_, nil), do: []
  defp tables(snapshot, rollup), do: snapshot |> index() |> Rollup.tables([rollup])

  defp index(snapshot),
    do: Map.get(snapshot, :rollup_index) || Rollup.index(snapshot.rollup_files)

  # At least how many groups there are, as far as the sets of tag values tell.
  defp series(snapshot, plan, view, rollup) do
    places = for name <- plan.group_by -- Enum.map(plan.tags, &elem(&1, 0)), do: view.tag_at[name]

    for s <- tables(snapshot, rollup) ++ snapshot.segments,
        at <- places,
        set = Enum.at(s.tag_sets, at),
        reduce: 1,
        do: (most -> max(most, length(set)))
  end

  # What has to be known of each window for the aggregates asked for.
  defp stats(aggregates) do
    aggregates
    |> Enum.flat_map(&if(&1 == :mean, do: [:sum], else: [&1]))
    |> then(&Enum.uniq([:count | &1]))
  end

  # Increases depend on the order of the points, over all files.
  defp parts(snapshot, plan, view, rollup, [_ | _] = stats, max, direct?) do
    visible = plan |> Plan.after_floor(snapshot.floor) |> Plan.filter()

    cond do
      :increase in stats ->
        with :unknown <- increases(snapshot, rollup, plan, view, stats, max, visible) do
          add_points(snapshot, visible, plan, view, stats, max, %{})
        end

      rollup ->
        Snapshot.note(snapshot, :rollup, rollup.window)
        with_rollup(snapshot, rollup, plan, view, stats, max, visible, direct?)

      true ->
        sources = [{snapshot.segments, visible}]
        sum_up(snapshot, sources, plan, view, stats, max, [visible], direct?)
    end
  end

  # Increases follow the points in their order. So whole windows come from the rollup up to the first point that it does
  # not have yet, and from there on all come from the points. Those are still there: a file stays as long as
  # an older point waits to be summed up. `:unknown` if the rollup does not know the increase of a window.
  defp increases(_, nil, _, _, _, _, _), do: :unknown

  defp increases(snapshot, rollup, plan, view, stats, max, visible) do
    %{window: window, floor: floor} = rollup
    index = index(snapshot)
    low = Rollup.round_up(Kernel.max(plan.from, floor), window)
    high = Rollup.round_down(plan.to, window)
    summed = min(high, Rollup.round_down(first_newer(snapshot, rollup, index, low, high), window))

    points = &add_points(snapshot, Map.merge(visible, &1), plan, view, stats, max, &2)

    tables =
      index
      |> Rollup.tables([rollup])
      |> Enum.filter(&(&1.max_ts >= low and &1.min_ts < summed))
      |> Enum.reject(&Snapshot.excludes?(snapshot, &1, plan.tags))

    # Only what is asked for, and what joins a window to the next one.
    read = Enum.filter([:count, :sum, :min, :max], &(&1 in stats)) ++ [:first, :last, :rise]
    names = Enum.map(view.fields, &elem(&1, 0))
    names = for columns <- Rollup.measures(names, read), {_, _, name} <- columns, do: name
    rows = Plan.view(Rollup.schema(snapshot.schema), Enum.map(view.tags, &elem(&1, 0)), names)
    filter = %{visible | from: low, to: summed}

    with {:ok, parts} <- points.(%{to: min(visible.to, low)}, %{}),
         {:ok, parts} <-
           %{snapshot | tables: []}
           |> Merge.new(tables, filter, rows)
           |> fold_merge(parts, fold_summed(plan, view, stats, max, read)),
         {:ok, parts} <- points.(%{from: summed, to: high}, parts),
         {:ok, parts} <- points.(%{from: Kernel.max(visible.from, high)}, parts) do
      Snapshot.note(snapshot, :rollup, window)
      {:ok, parts}
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  catch
    :unknown -> :unknown
  end

  # Adds the points of a filter in their order. Parts have the last values of each series, so this can go on from any others
  # that end before. Files and memory that share no times are added one after the other, in the native library if there are
  # many points, and else row by row.
  defp add_points(snapshot, filter, plan, view, stats, max, parts) do
    with {:ok, groups} <- Columns.groups(snapshot, filter, :asc) do
      Enum.reduce_while(groups, {:ok, parts}, fn sources, {:ok, parts} ->
        segments = for {:file, segment} <- sources, do: segment

        result =
          cond do
            match?([{:memory, _}], sources) and filter.after_seq == 0 ->
              [{:memory, source}] = sources
              follow_memory(snapshot, source, filter, plan, view, stats, max, parts)

            native?(snapshot, sources, segments, filter) ->
              follow_columns(snapshot, sources, filter, plan, view, stats, max, parts)

            true ->
              %{snapshot | tables: for({:memory, table} <- sources, do: table)}
              |> Merge.new(segments, filter, view)
              |> fold_merge(parts, fold(plan, view, stats, max))
          end

        if match?({:ok, _}, result), do: {:cont, result}, else: {:halt, result}
      end)
    end
  end

  # What `fold/4` makes of the rows of one table. They go on from the last values of each series and from the last window
  # of the parts, which are all before them.
  defp follow_memory(snapshot, source, filter, plan, view, stats, max, parts) do
    follow_rows(snapshot, source, filter, plan, view, stats, max, parts)
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  # The same for any sources with many rows, a batch of columns at a time.
  defp follow_columns(snapshot, sources, filter, plan, view, stats, max, parts) do
    in_batch = fn columns -> Enum.with_index(columns, fn {name, _}, n -> {name, n} end) end
    placed = %{view | tags: in_batch.(view.tags), fields: in_batch.(view.fields)}
    # The rows are those that the filter wants.
    all = %{filter | tags: []}

    Columns.fold_group(sources, snapshot, %{plan | order: :asc}, filter, view, parts, fn
      {0, _, _, _, _}, parts ->
        {:ok, parts}

      batch, parts ->
        Buffer.with_rows(batch, snapshot.schema.id, view.types, fn source ->
          follow_rows(snapshot, source, all, plan, placed, stats, max, parts)
        end)
    end)
  end

  # Fewer rows are as fast one by one.
  defp native?(snapshot, sources, segments, filter) do
    length(segments) <= snapshot.options.max_open_segments and
      Columns.many?(Columns.rows_in(sources, filter))
  end

  defp follow_rows(snapshot, source, filter, plan, view, stats, max, parts) do
    size = length(plan.group_by)
    series = Enum.map(view.tags, &elem(&1, 1))
    lasts = for {{:last, tags}, values} <- parts, do: {tags, values}

    latest =
      Enum.max(for({{window, _}, _} <- parts, is_integer(window), do: window), fn -> nil end)

    begun =
      for {{^latest, group}, fields} when is_integer(latest) <- parts do
        {latest, group,
         for(
           part <- fields,
           do: for(stat <- [:count, :sum, :min, :max, :increase], do: part[stat])
         )}
      end

    query = %{
      id: snapshot.schema.id,
      interval: plan.interval,
      tags: Enum.take(series, size),
      series: series,
      fields: Enum.zip_with(view.fields, view.types, fn {_, place}, type -> {place, type} end),
      wanted: for({name, value} <- filter.tags, do: {view.tag_at[name], value}),
      stats: stats
    }

    # These are in the parts already.
    most = max(2 * max - map_size(parts), 0) + length(lasts) + length(begun)

    case Buffer.increases(source, {filter.from, filter.to}, query, {lasts, begun}, most) do
      {{:ok, windows, groups, fields}, series, lasts} ->
        lasts =
          if lasts == [], do: List.duplicate([], length(series)), else: Enum.zip_with(lasts, & &1)

        sums = pairs(windows, groups, parts_of(fields, length(windows)))
        parts = Enum.zip_reduce(series, lasts, parts, &Map.put(&3, {:last, &1}, &2))

        {:ok,
         Enum.reduce(sums, parts, fn {key, values}, parts -> Map.put(parts, key, values) end)}

      :too_many ->
        too_many(2 * max)
    end
  end

  # The time of the first point between two that a rollup does not have, or of an older one in its file.
  defp first_newer(snapshot, rollup, index, low, high) do
    in_files =
      for s <- snapshot.segments,
          s.max_ts >= low and s.min_ts < high,
          s.max_seq > Rollup.covered(index, rollup.id, s.day),
          do: Kernel.max(s.min_ts, low)

    in_memory =
      for {table, _} <- snapshot.tables,
          {first, _} <- [Buffer.span(table, snapshot.schema.id, low, high)],
          do: first

    Enum.min(in_files ++ in_memory, fn -> high end)
  end

  # As `fold/4`, for rows of a rollup, which have the columns `read` of each field. The first is the count, and the last
  # three are the first value, the last one and the rise.
  defp fold_summed(plan, view, stats, max, read) do
    size = length(plan.group_by)
    width = length(read)
    places = Enum.map(0..(length(view.fields) - 1)//1, &(&1 * width))
    nothing = Map.new(stats, &{&1, if(&1 == :count, do: 0)})
    none = Enum.map(places, fn _ -> nil end)
    # What becomes a part as it is.
    kept = for {stat, n} <- Enum.with_index(read), stat in stats, do: {stat, n}

    fn rows, parts ->
      {parts, series} =
        Enum.reduce(rows, {parts, %{}}, fn {{time, _}, tags, row}, {parts, series} ->
          window = if plan.interval, do: Rollup.round_down(time, plan.interval), else: 0

          {group, last, parts} =
            case series do
              %{^tags => {group, last}} ->
                {group, last, parts}

              # The place of its last values counts for the limit from the start.
              _ ->
                parts = Map.put_new(parts, {:last, tags}, none)
                {group(tags, size), Map.fetch!(parts, {:last, tags}), parts}
            end

          {values, last} = summed(places, last, row, width, kept, nothing)

          {add_group({{window, group}, values}, parts, 2 * max),
           Map.put(series, tags, {group, last})}
        end)

      # Once for all rows of a series, not for each.
      Enum.reduce(series, parts, fn {tags, {_, last}}, parts ->
        %{parts | {:last, tags} => last}
      end)
    end
  end

  defp group(tags, size) when tuple_size(tags) == size, do: tags
  defp group(tags, size), do: tags |> Tuple.to_list() |> Enum.take(size) |> List.to_tuple()

  # The part of each field of a row, and the last values after it.
  defp summed([], [], _, _, _, _), do: {[], []}

  defp summed([at | places], [last | lasts], row, width, kept, nothing) do
    {parts, new} = summed(places, lasts, row, width, kept, nothing)
    first = elem(row, at + width - 3)
    latest = elem(row, at + width - 2)

    part =
      cond do
        elem(row, at) in [nil, 0] ->
          nothing

        first == nil ->
          throw(:unknown)

        true ->
          rise = add(increase(first, last), elem(row, at + width - 1))
          stats = for {stat, n} <- kept, do: {stat, elem(row, at + n)}
          :maps.from_list([{:increase, rise} | stats])
      end

    {[part | parts], [if(latest == nil, do: last, else: latest) | new]}
  end

  @doc false
  # Adds up increases, of which each can be nil.
  def add(nil, y), do: y
  def add(x, nil), do: x
  def add(x, y), do: plus(x, y)

  # Whole windows come from the rollup and the points that it does not have yet. That includes
  # points that have expired but still wait to be summed up. The rest of the range, at its ends,
  # comes from the points that are visible.
  defp with_rollup(snapshot, rollup, plan, view, stats, max, visible, direct?) do
    %{window: window, floor: floor} = rollup
    low = Rollup.round_up(Kernel.max(plan.from, floor), window)
    high = Rollup.round_down(plan.to, window)
    inside = %{visible | from: low, to: high}

    edges = [
      %{visible | to: min(visible.to, low)},
      %{visible | from: Kernel.max(visible.from, high)}
    ]

    index = index(snapshot)
    summed = index |> Rollup.tables([rollup]) |> Enum.sort_by(& &1.min_ts)

    newer =
      for s <- snapshot.segments,
          covered = Rollup.covered(index, rollup.id, s.day),
          s.max_seq > covered,
          do: {[s], %{inside | after_seq: covered}}

    sources = [{summed, inside} | newer] ++ Enum.map(edges, &{snapshot.segments, &1})

    # All points in memory are newer than any rollup.
    sum_up(snapshot, sources, plan, view, stats, max, [inside | edges], direct?)
  end

  @doc """
  Adds up the rows of files, given as `{files, filter}`, by window and group, after those in memory
  that the filters of `memory` want. Returns `{:ok, parts}`, where parts are a map or a list of
  `{{window, group}, part of each field}`, without two for the same window and group. With `direct?`, they can also be
  `{:direct, chunks, parts}` for `finish_direct/4`.
  """
  def sum_up(snapshot, sources, plan, view, stats, max, memory \\ [], direct? \\ false) do
    fold = fold(plan, view, stats, max)

    wanted =
      for {segments, filter} <- sources,
          segment <- segments,
          segment.max_ts >= filter.from and segment.min_ts < filter.to and filter.from < filter.to,
          not Snapshot.excludes?(snapshot, segment, filter.tags),
          do: {segment, filter}

    max_open = snapshot.options.max_open_segments
    threads = Adapter.parallel(snapshot.readers)
    at_once = if snapshot.readers >= 4, do: 1, else: min(max_open, threads)
    files = length(wanted)

    cut =
      if files == 0,
        do: [],
        else: Enum.flat_map(wanted, &cut(&1, plan.interval, div(at_once + files - 1, files)))

    # Memory needs no thread of Vortex.
    {work, at_once} =
      cond do
        memory == [] ->
          {cut, at_once}

        cut != [] and Snapshot.much_in_memory?(snapshot) ->
          {[:memory | cut], min(max_open, max(at_once, threads) + 1)}

        length(cut) < 2 ->
          {[:memory | cut], 1}

        true ->
          {[:memory | cut], at_once}
      end

    direct? =
      direct? and plan.order == :asc and plan.limit == nil and plan.interval != nil and cut != []

    read = fn
      :memory ->
        {:memory, add_memory(snapshot, memory, plan, view, stats, max)}

      {segment, filter, first?} ->
        {segment, filter,
         read_segment(snapshot, segment, filter, {first?, direct?}, plan, view, stats, max)}
    end

    # Memory first and then the files in their order, whichever is read first, so that sums of
    # floats are always the same.
    result =
      snapshot
      |> Snapshot.read_all(work, at_once, read)
      |> Enum.reduce_while({:ok, start(%{}, cut, plan.interval, direct?)}, fn
        {:memory, {:ok, parts}}, _ ->
          {:cont, {:ok, start(parts, cut, plan.interval, direct?)}}

        {:memory, error}, _ ->
          {:halt, error}

        {segment, filter, found}, {:ok, sum} ->
          case add_segment(found, snapshot, segment, filter, view, max, sum, fold) do
            {:ok, sum} -> {:cont, {:ok, sum}}
            error -> {:halt, error}
          end
      end)

    case result do
      {:ok, %{direct: chunks, parts: parts}} when is_list(chunks) ->
        {:ok, {:direct, chunks, parts}}

      {:ok, %{parts: parts, alone: alone}} ->
        {:ok, all(alone, parts)}

      error ->
        error
    end
  end

  defp all([], parts), do: parts
  defp all(alone, parts), do: Enum.concat(Enum.reverse([Map.to_list(parts) | alone]))

  # Most windows of a long chart are in one file only. Their rows need no map: they are collected in
  # `alone`, and only `parts` can get more from another file. `shared` has the ranges of windows that two
  # of the files and the memory may have, by the times that are known of them. For a chart in order of time, `direct`
  # has them in place of `alone`, still as columns.
  # Those of the memory, as a list. Without any files they are all.
  defp start(pairs, [], _, _) when is_list(pairs),
    do: %{parts: %{}, alone: [pairs], count: 0, shared: [], interval: nil, direct: nil}

  defp start(pairs, files, interval, direct?) when is_list(pairs),
    do: start(Map.new(pairs), files, interval, direct?)

  defp start(parts, _, nil, _),
    do: %{parts: parts, alone: [], count: 0, shared: :all, interval: nil, direct: nil}

  defp start(parts, files, interval, direct?) do
    in_memory =
      case Enum.min_max(Stream.map(parts, fn {{window, _}, _} -> window end), fn -> nil end) do
        nil -> []
        both -> [both]
      end

    ranges = Enum.map(files, fn {segment, filter, _} -> windows(segment, filter, interval) end)
    shared = shared(Enum.sort(in_memory ++ ranges))
    direct = if direct?, do: [], else: nil
    %{parts: parts, alone: [], count: 0, shared: shared, interval: interval, direct: direct}
  end

  # The first and the last window that a file can have.
  defp windows(segment, filter, interval) do
    {Rollup.round_down(max(filter.from, segment.min_ts), interval),
     Rollup.round_down(min(filter.to - 1, segment.max_ts), interval)}
  end

  @doc false
  # What at least two of some sorted ranges have, as ranges that do not touch.
  def shared([]), do: []

  def shared([{_, reach} | ranges]) do
    {_, shared} =
      Enum.reduce(ranges, {reach, []}, fn {from, to}, {reach, shared} ->
        shared =
          case shared do
            _ when from > reach ->
              shared

            [{first, last} | more] when from <= last ->
              [{first, max(last, min(reach, to))} | more]

            _ ->
              [{from, min(reach, to)} | shared]
          end

        {max(reach, to), shared}
      end)

    Enum.reverse(shared)
  end

  # Cuts what is wanted of a large file into ranges of time, to be read at once. A cut is always
  # between two windows, so that each window is still added up as a whole and in the same order.
  defp cut({segment, filter}, interval, parts) do
    from = max(filter.from, segment.min_ts)
    to = min(filter.to, segment.max_ts + 1)
    # As if the points were spread evenly.
    rows = div(segment.rows * (to - from), segment.max_ts + 1 - segment.min_ts)
    parts = min(parts, div(rows, @part_rows))

    if interval == nil or parts < 2 do
      [{segment, filter, true}]
    else
      cuts =
        for n <- 1..(parts - 1),
            at = Rollup.round_down(from + div((to - from) * n, parts), interval),
            at > from,
            uniq: true,
            do: at

      [filter.from | cuts]
      |> Enum.zip(cuts ++ [filter.to])
      |> Enum.map(fn {from, to} ->
        {segment, %{filter | from: from, to: to}, from == filter.from}
      end)
    end
  end

  defp fold_merge(merge, parts, fold) do
    case Merge.next(merge) do
      {:ok, rows, merge} -> fold_merge(merge, fold.(rows, parts), fold)
      :done -> {:ok, parts}
      error -> error
    end
  end

  defp read_segment(snapshot, segment, filter, {first?, direct?}, plan, view, stats, max) do
    # Windows are counted from the first row of the file.
    near = %{filter | from: max(filter.from, segment.min_ts)}
    names = Enum.map(view.fields, &elem(&1, 0))

    whole? =
      filter.from <= segment.min_ts and filter.to > segment.max_ts and filter.tags == [] and
        filter.after_seq == 0 and not is_map_key(filter, :after)

    measures =
      if segment.rollup_id > 0,
        do: Rollup.measures(names, stats),
        else: for(name <- names, do: for(stat <- stats, do: {stat, stat, name}))

    with {:ok, file} <- Snapshot.open(snapshot, segment, first?) do
      apart? = apart?(snapshot, segment, plan)

      # Rollups are written in the order of their tags.
      sorted? =
        direct? and not (apart? and Snapshot.schema(snapshot, segment).tags == plan.group_by)

      how = {apart?, whole?, sorted?}
      groups = Adapter.group(file, near, plan.interval, plan.group_by, measures, max, how)

      Snapshot.close(snapshot, file)
      groups
    end
  end

  # A rollup has one row for each window and series.
  defp apart?(_, %{rollup_id: 0}, _), do: false

  defp apart?(snapshot, segment, plan) do
    window = Enum.find_value(snapshot[:rollups] || [], &(&1.id == segment.rollup_id && &1.window))
    plan.interval == window and Snapshot.schema(snapshot, segment).tags -- plan.group_by == []
  end

  defp add_segment({:ok, raw_group}, snapshot, segment, filter, view, max, sum, fold) do
    case Adapter.decode_group(raw_group) do
      {:ok, {rows, _, _, fields} = groups} ->
        Snapshot.count(snapshot, :batches_read)
        Snapshot.count(snapshot, :rows_read, rows)

        cond do
          segment.rollup_id == 0 and Enum.any?(fields, &infinite?/1) ->
            by_rows(snapshot, segment, filter, view, sum, fold)

          is_list(sum.direct) ->
            {:ok, add_chunks(groups, segment, filter, max, sum)}

          true ->
            {:ok, add_groups(groups, segment, filter, max, sum)}
        end

      error ->
        add_segment(error, snapshot, segment, filter, view, max, sum, fold)
    end
  end

  defp add_segment(found, snapshot, segment, filter, view, max, sum, fold) do
    case found do
      # Sums of integers have no bound here, unlike those of Vortex.
      {:error, {:vortex, %{code: :overflow}}} ->
        by_rows(snapshot, segment, filter, view, sum, fold)

      {:error, {:vortex, %{code: :resource_limit}}} ->
        too_many(max)

      error ->
        Snapshot.in_segment(error, snapshot, segment)
    end
  end

  defp infinite?(stats),
    do: Enum.any?(stats[:sum] || [], &(&1 in [:infinity, :neg_infinity, :nan]))

  # What is in `alone` is of other windows than the rows of this file, or was found not to be shared.
  defp by_rows(snapshot, segment, filter, view, sum, fold) do
    merge = Merge.new(%{snapshot | tables: []}, [segment], filter, view)
    with {:ok, parts} <- fold_merge(merge, sum.parts, fold), do: {:ok, %{sum | parts: parts}}
  end

  defp add_groups({rows, windows, tags, fields}, segment, filter, max, sum) do
    groups = Adapter.zip(tags, rows)
    pairs = pairs(windows, groups, parts_of(fields, rows))

    {alone, pairs} =
      case near(sum.shared, segment, filter, sum.interval) do
        [] -> {pairs, []}
        :all -> {[], pairs}
        near -> Enum.split_with(pairs, fn {{window, _}, _} -> not within?(near, window) end)
      end

    count = sum.count + length(alone)
    parts = Enum.reduce(pairs, sum.parts, &add_group(&1, &2, max - count))
    if count + map_size(parts) > max, do: too_many(max)
    alone = if alone == [], do: sum.alone, else: [alone | sum.alone]
    %{sum | parts: parts, alone: alone, count: count}
  end

  # Only shared windows leave their columns.
  defp add_chunks({_, windows, _, _} = groups, segment, filter, max, sum) do
    near = near(sum.shared, segment, filter, sum.interval)

    {chunks, _, parts} =
      windows
      |> stretches(near, false, 0, [])
      |> Enum.reduce({sum.direct, groups, sum.parts}, fn {shared?, rows}, {chunks, rest, parts} ->
        {taken, rest} = split_groups(rest, rows)

        if shared?,
          do: {chunks, rest, add_shared(taken, parts, max)},
          else: {[taken | chunks], rest, parts}
      end)

    count = sum.count + rows_added(chunks, sum.direct)
    if count + map_size(parts) > max, do: too_many(max)
    %{sum | count: count, parts: parts, direct: chunks}
  end

  defp rows_added(chunks, chunks), do: 0
  defp rows_added([chunk | chunks], before), do: elem(chunk, 0) + rows_added(chunks, before)

  defp add_shared({rows, windows, tags, fields}, parts, max) do
    windows
    |> pairs(Adapter.zip(tags, rows), parts_of(fields, rows))
    |> Enum.reduce(parts, &add_group(&1, &2, max))
  end

  # How many of some sorted windows in a row are within the ranges, or are not, as `{shared?, count}`. A stretch ends at each
  # range, also if none of the windows is in it, as the rows of others come in between.
  defp stretches([window | _] = windows, [{_, last} | near], shared?, count, done)
       when window > last,
       do: stretches(windows, near, false, 0, ended(shared?, count, done))

  defp stretches([window | windows], [{first, _} | _] = near, false, count, done)
       when window >= first,
       do: stretches(windows, near, true, 1, ended(false, count, done))

  defp stretches([_ | windows], near, shared?, count, done),
    do: stretches(windows, near, shared?, count + 1, done)

  defp stretches([], _, shared?, count, done), do: Enum.reverse(ended(shared?, count, done))

  defp ended(_, 0, done), do: done
  defp ended(shared?, count, done), do: [{shared?, count} | done]

  defp split_groups({rows, _, _, _} = groups, rows), do: {groups, nil}

  defp split_groups({all, windows, tags, fields}, rows) do
    split = &Enum.split(&1, rows)
    {windows, more_windows} = split.(windows)
    {tags, more_tags} = tags |> Enum.map(split) |> Enum.unzip()

    {fields, more_fields} =
      fields
      |> Enum.map(fn stats ->
        {names, columns} = Enum.unzip(stats)
        {columns, more} = columns |> Enum.map(split) |> Enum.unzip()
        {Enum.zip(names, columns), Enum.zip(names, more)}
      end)
      |> Enum.unzip()

    {{rows, windows, tags, fields}, {all - rows, more_windows, more_tags, more_fields}}
  end

  # The ranges that a file can have a part in.
  defp near(:all, _, _, _), do: :all

  defp near(shared, segment, filter, interval) do
    {from, to} = windows(segment, filter, interval)
    Enum.filter(shared, fn {first, last} -> first <= to and last >= from end)
  end

  defp within?([{first, last} | _], window) when window >= first and window <= last, do: true
  defp within?([_ | ranges], window), do: within?(ranges, window)
  defp within?([], _), do: false

  defp pairs([window | windows], [group | groups], [part | parts]),
    do: [{{window, group}, part} | pairs(windows, groups, parts)]

  defp pairs([], [], []), do: []

  # A list with the part of each field, for each row. The general functions for any number of lists are
  # several times slower.
  defp parts_of([], rows), do: List.duplicate([], rows)
  defp parts_of([only], _), do: only |> maps() |> Enum.map(&[&1])
  defp parts_of(fields, _), do: fields |> Enum.map(&maps/1) |> Enum.zip_with(& &1)

  defp maps(count: counts, sum: sums), do: means(counts, sums)

  defp maps([{stat, column} | stats]) do
    Enum.reduce(stats, Enum.map(column, &%{stat => known(stat, &1)}), fn {stat, column}, maps ->
      put(maps, stat, column)
    end)
  end

  defp means([count | counts], [sum | sums]),
    do: [%{count: known(:count, count), sum: sum} | means(counts, sums)]

  defp means([], []), do: []

  defp put([map | maps], key, [value | values]),
    do: [Map.put(map, key, known(key, value)) | put(maps, key, values)]

  defp put([], _, []), do: []

  defp known(:count, nil), do: 0
  defp known(_, value), do: value

  defp add_group({key, values}, parts, max) do
    case parts do
      %{^key => old} -> %{parts | key => Enum.zip_with(old, values, &merge/2)}
      _ -> insert(parts, key, values, max)
    end
  end

  defp insert(parts, _, _, max) when map_size(parts) >= max, do: too_many(max)
  defp insert(parts, key, values, _), do: Map.put(parts, key, values)

  defp too_many(max), do: throw({:aggregate, too_large(max)})
  defp too_large(max), do: {:result_too_large, %{option: :max_result_points, limit: max}}

  @doc false
  # Adds up two parts of one field.
  def merge(a, b) do
    Map.merge(a, b, fn
      :count, x, y -> x + y
      _, nil, y -> y
      _, x, nil -> x
      :min, x, y -> min(x, y)
      :max, x, y -> max(x, y)
      _, x, y -> plus(x, y)
    end)
  end

  # Beyond the floats a sum is infinite, and stays so. That is an error only for who asks for it.
  defp plus(x, y) when is_atom(x) or is_atom(y), do: :infinity

  defp plus(x, y) do
    x + y
  rescue
    ArithmeticError -> :infinity
  end

  ## Memory

  # All filters want the same tags.
  defp add_memory(snapshot, [%{tags: tags} | _] = filters, plan, view, stats, max) do
    query = %{
      id: snapshot.schema.id,
      interval: plan.interval,
      tags: Enum.map(view.tags, &elem(&1, 1)),
      fields: Enum.map(view.fields, &elem(&1, 1)),
      wanted: Enum.map(tags, fn {name, value} -> {view.tag_at[name], value} end),
      stats: stats
    }

    ranges = Enum.map(filters, &{&1.from, &1.to})

    case Buffer.sums(snapshot.tables, ranges, query, max) do
      {:ok, windows, groups, fields} ->
        {:ok, pairs(windows, groups, parts_of(fields, length(windows)))}

      :too_many ->
        {:error, too_large(max)}
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  ## Rows

  # Returns a function that adds rows to parts. For increases, parts also have the last values of
  # each series, under a key of their own.
  defp fold(plan, view, stats, max) do
    size = length(plan.group_by)
    nothing = Map.new(stats, &{&1, if(&1 == :count, do: 0)})
    none = Enum.map(view.fields, fn _ -> nothing end)
    increase? = :increase in stats

    fn rows, parts ->
      Enum.reduce(rows, parts, fn {{time, _}, tags, fields}, parts ->
        window =
          if plan.interval, do: Integer.floor_div(time, plan.interval) * plan.interval, else: 0

        group = group(tags, size)
        fields = Tuple.to_list(fields)
        key = {window, group}
        old = Map.get(parts, key)

        {values, parts} =
          if increase? do
            last = Map.get(parts, {:last, tags}) || Enum.map(fields, fn _ -> nil end)
            values = Enum.zip_with(fields, last, &sample(stats, &1, &2))

            {values,
             Map.put(
               parts,
               {:last, tags},
               Enum.zip_with(fields, last, &if(&1 == nil, do: &2, else: &1))
             )}
          else
            {Enum.map(fields, &sample(stats, &1, nil)), parts}
          end

        if old,
          do: %{parts | key => Enum.zip_with(old, values, &merge/2)},
          else:
            insert(
              parts,
              key,
              Enum.zip_with(none, values, &merge/2),
              max + if(increase?, do: max, else: 0)
            )
      end)
    end
  end

  defp sample(_stats, nil, _), do: %{count: 0}

  defp sample(stats, value, last) do
    Map.new(stats, fn
      :count -> {:count, 1}
      :increase -> {:increase, increase(value, last)}
      stat -> {stat, value}
    end)
  end

  @doc false
  def increase(_, nil), do: nil
  def increase(value, last) when value >= last, do: minus(value, last)
  # The counter started again.
  def increase(value, _), do: value

  defp minus(x, y) do
    x - y
  rescue
    ArithmeticError -> :infinity
  end

  ## Results

  # Rows out of chunks of columns, each in order of windows and groups, and of the parts of all other windows. No part is
  # between two windows of a chunk. So only the parts need sorting, and most rows no map of their stats.
  defp finish_direct(chunks, parts, plan, view) do
    names = Enum.map(view.fields, &elem(&1, 0))
    chunks = Enum.sort_by(chunks, fn {_, [first | _], _, _} -> first end)
    parts = Enum.sort(for {{window, group}, values} <- parts, do: {window, group, values})

    {rows, parts, cache} =
      Enum.reduce(chunks, {[], parts, {nil, nil, %{}}}, fn chunk, {rows, parts, cache} ->
        {rows, parts, cache} = parts_before(parts, hd(elem(chunk, 1)), names, plan, rows, cache)
        {rows, cache} = chunk_rows(chunk, names, plan, rows, cache)
        {rows, parts, cache}
      end)

    # An atom is more than any window.
    {rows, [], _} = parts_before(parts, :end, names, plan, rows, cache)
    Enum.reverse(rows)
  end

  defp parts_before([{window, group, values} | parts], first, names, plan, rows, cache)
       when window < first do
    values = [values(names, values, plan)]
    {rows, cache} = direct_general([window], [group], values, plan, rows, cache)
    parts_before(parts, first, names, plan, rows, cache)
  end

  defp parts_before(parts, _, _, _, rows, cache), do: {rows, parts, cache}

  defp chunk_rows(
         {_, windows, [tags], [[count: counts, sum: sums]]},
         [name],
         %{single?: true, aggregates: [:mean], group_by: [tag]},
         rows,
         cache
       ),
       do: direct_mean_1tag(windows, tags, counts, sums, tag, name, rows, cache)

  defp chunk_rows({count, windows, tags, fields}, names, plan, rows, cache) do
    columns = Enum.map(fields, &results(&1, count, plan))
    values = Schema.field_maps(names, columns, count)
    direct_general(windows, Adapter.zip(tags, count), values, plan, rows, cache)
  end

  # `value/2` for each row of a chunk.
  defp results(stats, _, %{single?: true, aggregates: [aggregate]}),
    do: result_column(aggregate, stats)

  defp results(stats, count, %{aggregates: aggregates}) do
    columns = Enum.map(aggregates, &result_column(&1, stats))
    Schema.field_maps(aggregates, columns, count)
  end

  defp result_column(:mean, stats), do: mean_column(stats[:count], stats[:sum])
  defp result_column(:count, stats), do: Enum.map(stats[:count], &known(:count, &1))
  defp result_column(:sum, stats), do: Enum.map(stats[:sum], &result(:sum, %{sum: &1}))
  defp result_column(stat, stats), do: stats[stat]

  defp mean_column([count | counts], [sum | sums]),
    do: [mean(count, sum) | mean_column(counts, sums)]

  defp mean_column([], []), do: []

  defp mean(count, _) when count in [0, nil], do: nil
  defp mean(count, sum), do: result(:mean, %{count: count, sum: sum})

  defp direct_mean_1tag(
         [w | ws],
         [t | ts],
         [c | cs],
         [s | ss],
         tag_name,
         field_name,
         acc,
         {last, label, tags}
       ) do
    {label, last} = if w == last, do: {label, last}, else: {label(w), w}

    {tag_map, tags} =
      case tags do
        %{^t => found} ->
          {found, tags}

        _ ->
          new = %{tag_name => t}
          {new, Map.put(tags, t, new)}
      end

    row = %{timestamp: label, tags: tag_map, values: %{field_name => mean(c, s)}}
    direct_mean_1tag(ws, ts, cs, ss, tag_name, field_name, [row | acc], {last, label, tags})
  end

  defp direct_mean_1tag([], [], [], [], _, _, acc, cache), do: {acc, cache}

  defp direct_general([w | ws], [group | gs], [vals | vs], plan, acc, {last, label, tags}) do
    {label, last} = if w == last, do: {label, last}, else: {label(w), w}

    {names_of, tags} =
      case tags do
        %{^group => found} ->
          {found, tags}

        _ ->
          new = plan.group_by |> Enum.zip(Tuple.to_list(group)) |> Map.new()
          {new, Map.put(tags, group, new)}
      end

    row = %{timestamp: label, tags: names_of, values: vals}
    direct_general(ws, gs, vs, plan, [row | acc], {last, label, tags})
  end

  defp direct_general([], [], [], _, acc, cache), do: {acc, cache}

  defp finish(parts, plan, view) do
    sign = if plan.order == :asc, do: 1, else: -1

    # No two have the same window and group, so the order never depends on the values.
    rows =
      Enum.sort(
        for {{window, group}, values} <- parts,
            is_integer(window),
            do: {sign * window, group, values}
      )

    rows = if plan.limit, do: Enum.take(rows, plan.limit), else: rows
    names = Enum.map(view.fields, &elem(&1, 0))

    # A chart has many rows for each group and for each window, which share these.
    {rows, _} =
      Enum.map_reduce(rows, {nil, nil, %{}}, fn {window, group, values}, {last, label, tags} ->
        label =
          cond do
            window == last -> label
            plan.interval -> label(sign * window)
            true -> nil
          end

        {names_of, tags} =
          case tags do
            %{^group => found} ->
              {found, tags}

            _ ->
              new = plan.group_by |> Enum.zip(Tuple.to_list(group)) |> Map.new()
              {new, Map.put(tags, group, new)}
          end

        row = %{timestamp: label, tags: names_of, values: values(names, values, plan)}
        {row, {window, label, tags}}
      end)

    rows
  end

  defp values([name], [part], plan), do: %{name => value(plan, part)}

  defp values(names, parts, plan),
    do: names |> Enum.zip_with(parts, &{&1, value(plan, &2)}) |> Map.new()

  # A long window can start before the first year that a DateTime has.
  defp label(window),
    do: window |> max(Plan.first_time()) |> DateTime.from_unix!(:microsecond)

  defp value(%{single?: true, aggregates: [aggregate]}, part), do: result(aggregate, part)
  defp value(plan, part), do: Map.new(plan.aggregates, &{&1, result(&1, part)})

  defp result(:mean, %{count: 0}), do: nil

  defp result(aggregate, %{sum: sum})
       when aggregate in [:sum, :mean] and is_atom(sum) and sum != nil,
       do: throw({:aggregate, {:overflow, %{aggregate: aggregate}}})

  defp result(:mean, part), do: part.sum / part.count

  defp result(:increase, %{increase: :infinity}),
    do: throw({:aggregate, {:overflow, %{aggregate: :increase}}})

  defp result(aggregate, part), do: part[aggregate]
end

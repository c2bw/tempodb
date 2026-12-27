defmodule TempoDB.Aggregate do
  @moduledoc false
  # Aggregates by window and group. Vortex folds each file on its own, rows in memory are folded
  # here, and the parts are added up. A part is, for each field, the map
  # `%{count, sum, min, max, increase}` with the entries that are wanted.

  alias TempoDB.{Buffer, Columns, Merge, Plan, Rollup, Snapshot}
  alias TempoDB.Storage.Vortex, as: Adapter

  # A part of a file that is read on its own has about this many points or more.
  @part_rows 20_000
  # From about so many points on, increases are followed within Vortex.
  @follow_rows 10_000
  # Each window of a series is a term then, so with fewer points in it than this, rows are as fast or faster.
  @follow_each 4
  # So many values a tag is taken to have, if the manifest does not have them because they are many.
  @many_values 1_000
  # Without an interval, they are followed in windows of this length.
  @hour 3_600_000_000
  @minute 60_000_000

  @doc "Returns `{:ok, rows}` with the public rows of a plan, or an error."
  def run(snapshot, plan, view) do
    stats = stats(plan.aggregates)
    max = snapshot.options.max_result_points

    case parts(snapshot, plan, view, stats, max, true) do
      {:ok, {:direct, chunks}} -> {:ok, finish_direct(chunks, plan, view)}
      {:ok, parts} -> {:ok, finish(parts, plan, view)}
      error -> error
    end
  catch
    {:aggregate, error} -> {:error, error}
  end

  # What has to be known of each window for the aggregates asked for.
  defp stats(aggregates) do
    aggregates
    |> Enum.flat_map(&if(&1 == :mean, do: [:sum], else: [&1]))
    |> then(&Enum.uniq([:count | &1]))
  end

  # Increases depend on the order of the points, over all files.
  defp parts(snapshot, plan, view, [_ | _] = stats, max, direct?) do
    visible = plan |> Plan.after_floor(snapshot.floor) |> Plan.filter()

    cond do
      :increase in stats ->
        rollup = Rollup.choose(snapshot.rollups, plan, view)

        with :unknown <- increases(snapshot, rollup, plan, view, stats, max, visible) do
          add_points(snapshot, visible, plan, view, stats, max, %{})
        end

      rollup = Rollup.choose(snapshot.rollups, plan, view) ->
        Snapshot.note(snapshot, :rollup, rollup.window)
        with_rollup(snapshot, rollup, plan, view, stats, max, visible, direct?)

      true ->
        sum_up(snapshot, [{snapshot.segments, visible}], plan, view, stats, max, [visible])
    end
  end

  # Increases follow the points in their order. So whole windows come from the rollup up to the first point that it does
  # not have yet, and from there on all come from the points. Those are still there: a file stays as long as
  # an older point waits to be summed up. `:unknown` if the rollup does not know the increase of a window.
  defp increases(_, nil, _, _, _, _, _), do: :unknown

  defp increases(snapshot, rollup, plan, view, stats, max, visible) do
    %{window: window, floor: floor} = rollup
    index = Map.get(snapshot, :rollup_index) || Rollup.index(snapshot.rollup_files)
    low = Rollup.round_up(Kernel.max(plan.from, floor), window)
    high = Rollup.round_down(plan.to, window)
    summed = min(high, Rollup.round_down(first_newer(snapshot, rollup, index, low, high), window))

    points = &add_points(snapshot, Map.merge(visible, &1), plan, view, stats, max, &2)

    tables =
      index
      |> Rollup.tables([rollup])
      |> Enum.filter(&(&1.max_ts >= low and &1.min_ts < summed))
      |> Enum.reject(&Snapshot.excludes?(snapshot, &1, plan.tags))

    names = view.fields |> Enum.map(&elem(&1, 0)) |> Rollup.ordered()
    rows = Plan.view(Rollup.schema(snapshot.schema), Enum.map(view.tags, &elem(&1, 0)), names)
    filter = %{visible | from: low, to: summed}

    with {:ok, parts} <- points.(%{to: min(visible.to, low)}, %{}),
         {:ok, parts} <-
           %{snapshot | tables: []}
           |> Merge.new(tables, filter, rows)
           |> fold_merge(parts, fold_summed(plan, view, stats, max)),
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
  # that end before. Files and memory that share no times are added one after the other. Vortex follows the points
  # of files if they are many, and all else goes row by row.
  defp add_points(snapshot, filter, plan, view, stats, max, parts) do
    with {:ok, groups} <- Columns.groups(snapshot, filter, :asc) do
      Enum.reduce_while(groups, {:ok, parts}, fn sources, {:ok, parts} ->
        segments = for {:file, segment} <- sources, do: segment

        result =
          if followed?(snapshot, sources, segments, filter, plan, stats) do
            add_followed(snapshot, segments, filter, plan, view, stats, max, parts)
          else
            %{snapshot | tables: for({:memory, table} <- sources, do: table)}
            |> Merge.new(segments, filter, view)
            |> fold_merge(parts, fold(plan, view, stats, max))
          end

        if match?({:ok, _}, result), do: {:cont, result}, else: {:halt, result}
      end)
    end
  end

  # Other sums would need the points a second time. Too many files are an error of the merge.
  defp followed?(snapshot, sources, segments, filter, plan, stats) do
    if stats -- [:count, :increase] == [] and length(segments) == length(sources) and
         length(segments) <= snapshot.options.max_open_segments do
      rows =
        segments |> Enum.map(&Rollup.rows_between(&1, filter.from, filter.to)) |> Enum.sum()

      from = max(filter.from, segments |> Enum.map(& &1.min_ts) |> Enum.min())
      to = min(filter.to, (segments |> Enum.map(& &1.max_ts) |> Enum.max()) + 1)
      windows = div(to - from, plan.interval || @hour) + 1
      series = segments |> Enum.map(&series/1) |> Enum.max()
      rows >= @follow_rows and rows >= @follow_each * windows * series
    else
      false
    end
  end

  # At least so many series are in a file. A wanted tag leaves out as many of the points as of the series.
  defp series(%{tag_sets: sets}),
    do: sets |> Enum.map(&if(&1, do: length(&1), else: @many_values)) |> Enum.max(fn -> 1 end)

  # In another process, whose end frees the native memory of the points. The caller may live long after this.
  defp add_followed(snapshot, segments, filter, plan, view, stats, max, parts) do
    names = Enum.map(view.fields, &elem(&1, 0))

    how = %{
      schema: %{
        snapshot.schema
        | tags: Enum.map(view.tags, &elem(&1, 0)),
          fields: Enum.zip(names, view.types)
      },
      window: plan.interval || @hour,
      tags: filter.tags,
      after_seq: filter.after_seq
    }

    snapshot = %{snapshot | tables: []}

    {result, counters} =
      fn ->
        Snapshot.apart(snapshot, fn ->
          try do
            {:ok, Rollup.follow(snapshot, segments, how, filter.from, filter.to)}
          catch
            {:rollup, error} -> error
            {:merge, error} -> error
          end
        end)
      end
      |> Task.async()
      |> Task.await(:infinity)

    Snapshot.add_counters(snapshot, counters)

    with {:ok, found} <- result do
      add = add_summed(plan, view, stats, max)

      {:ok,
       found
       |> Enum.sort_by(fn {{window, _}, _} -> window end)
       |> Enum.reduce(parts, fn {{window, tags}, {_, _, ends}}, parts ->
         fields =
           for {count, first, last, rise} <- ends, do: [count, nil, nil, nil, first, last, rise]

         add.(window, tags, fields, parts)
       end)}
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

  # As `fold/4`, for rows of a rollup.
  defp fold_summed(plan, view, stats, max) do
    add = add_summed(plan, view, stats, max)

    fn rows, parts ->
      Enum.reduce(rows, parts, fn {{time, _}, tags, columns}, parts ->
        add.(time, tags, columns |> Tuple.to_list() |> Enum.chunk_every(7), parts)
      end)
    end
  end

  # Returns a function that adds what is known of a window of one series, `[count, sum, min, max, first, last, rise]` for
  # each field.
  defp add_summed(plan, view, stats, max) do
    size = length(plan.group_by)
    nothing = Map.new(stats, &{&1, if(&1 == :count, do: 0)})
    none = Enum.map(view.fields, fn _ -> nothing end)

    fn time, tags, fields, parts ->
      window = if plan.interval, do: Rollup.round_down(time, plan.interval), else: 0
      group = tags |> Tuple.to_list() |> Enum.take(size) |> List.to_tuple()
      last = Map.get(parts, {:last, tags}) || Enum.map(view.fields, fn _ -> nil end)
      values = Enum.zip_with(fields, last, &summed(stats, &1, &2))

      lasts =
        Enum.zip_with(fields, last, fn [_, _, _, _, _, new, _], old ->
          if new == nil, do: old, else: new
        end)

      parts = Map.put(parts, {:last, tags}, lasts)

      case parts do
        %{{^window, ^group} => old} ->
          %{parts | {window, group} => Enum.zip_with(old, values, &merge/2)}

        _ ->
          insert(parts, {window, group}, Enum.zip_with(none, values, &merge/2), 2 * max)
      end
    end
  end

  defp summed(_, [count | _], _) when count in [nil, 0], do: %{count: 0}
  defp summed(_, [_, _, _, _, nil, _, _], _), do: throw(:unknown)

  defp summed(stats, [count, sum, min, max, first, _, rise], last) do
    Map.new(stats, fn
      :count -> {:count, count}
      :sum -> {:sum, sum}
      :min -> {:min, min}
      :max -> {:max, max}
      :increase -> {:increase, add(increase(first, last), rise)}
    end)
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

    index = Map.get(snapshot, :rollup_index) || Rollup.index(snapshot.rollup_files)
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
  `{{window, group}, part of each field}`, without two for the same window and group.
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

    direct_ok? =
      direct? and plan.order == :asc and plan.limit == nil and plan.interval != nil and
        cut != [] and
        Enum.all?(cut, fn {seg, _, _} ->
          apart?(snapshot, seg, plan) and Snapshot.schema(snapshot, seg).tags == plan.group_by
        end)

    read = fn
      :memory ->
        {:memory, add_memory(snapshot, memory, plan, view, stats, max)}

      {segment, filter, first?} ->
        {segment, filter, read_segment(snapshot, segment, filter, first?, plan, view, stats, max)}
    end

    # Memory first and then the files in their order, whichever is read first, so that sums of
    # floats are always the same.
    result =
      snapshot
      |> Snapshot.read_all(work, at_once, read)
      |> Enum.reduce_while({:ok, start(%{}, cut, plan.interval, direct_ok?)}, fn
        {:memory, {:ok, parts}}, _ ->
          {:cont, {:ok, start(parts, cut, plan.interval, direct_ok?)}}

        {:memory, error}, _ ->
          {:halt, error}

        {segment, filter, found}, {:ok, sum} ->
          case add_segment(found, snapshot, segment, filter, view, max, sum, fold) do
            {:ok, sum} -> {:cont, {:ok, sum}}
            error -> {:halt, error}
          end
      end)

    case result do
      {:ok, %{direct: chunks}} when is_list(chunks) ->
        {:ok, {:direct, Enum.reverse(chunks)}}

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
  # of the files and the memory may have, by the times that are known of them.
  defp start(parts, _, nil, _),
    do: %{parts: parts, alone: [], count: 0, shared: :all, interval: nil, direct: nil}

  defp start(parts, files, interval, direct_ok?) do
    in_memory =
      case Enum.min_max(Stream.map(parts, fn {{window, _}, _} -> window end), fn -> nil end) do
        nil -> []
        both -> [both]
      end

    ranges = Enum.map(files, fn {segment, filter, _} -> windows(segment, filter, interval) end)
    shared = shared(Enum.sort(in_memory ++ ranges))
    direct = if direct_ok? and shared == [] and map_size(parts) == 0, do: [], else: nil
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

  defp read_segment(snapshot, segment, filter, first?, plan, view, stats, max) do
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

      groups =
        Adapter.group(file, near, plan.interval, plan.group_by, measures, max, {apart?, whole?})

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
            count = sum.count + rows
            if count > max, do: too_many(max)
            {:ok, %{sum | count: count, direct: [groups | sum.direct]}}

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

  defp too_many(max),
    do: throw({:aggregate, {:result_too_large, %{option: :max_result_points, limit: max}}})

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

  defp add_memory(snapshot, filters, plan, view, stats, max) do
    parts =
      Enum.reduce(filters, %{}, &add_memory(snapshot, &1, plan, view, stats, max, &2))

    {:ok, parts}
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  catch
    # This may be a process of its own.
    {:aggregate, error} -> {:error, error}
  end

  # Adds the points in memory to parts. If each window has whole buckets of 5 minutes, or each bucket whole windows
  # of a minute or more, quiescent 5-minute buckets and frozen buffers are memoized per bucket in the buffer's ETS cache,
  # avoiding re-scanning 25k-100k unchanged ETS rows on every live chart query.
  defp add_memory(snapshot, filter, plan, view, stats, max, parts) do
    interval = plan.interval
    columns = Enum.map(view.fields, &elem(&1, 1))
    wanted = Enum.map(filter.tags, fn {name, value} -> {view.tag_at[name], value} end)
    caches = Map.get(snapshot, :caches, %{})
    bucket_us = Buffer.bucket_us()
    wide? = interval != nil and rem(interval, bucket_us) == 0

    # What is kept for a bucket is small only if it has few windows.
    memoize? =
      wide? or (interval != nil and interval >= @minute and rem(bucket_us, interval) == 0)

    # It takes a bucket as a part of one window.
    fast? =
      wide? and stats == [:count, :sum] and length(columns) == 1 and
        length(view.tags) <= 1

    if memoize? do
      id = snapshot.schema.id
      cache_key = {interval, filter.tags, view.tags, columns, stats}

      Enum.reduce(snapshot.tables, parts, fn {table, last_seq}, parts ->
        cache = Map.get(caches, table)
        buckets = Buffer.buckets_in(table, id, filter.from, filter.to)

        Enum.reduce(buckets, parts, fn b, parts ->
          b_start = b * bucket_us
          b_end = b_start + bucket_us
          full? = filter.from <= b_start and filter.to >= b_end

          if full? and cache != nil do
            fold_memoized_bucket(
              table,
              cache,
              id,
              b,
              b_start,
              b_end,
              last_seq,
              cache_key,
              interval,
              view,
              columns,
              wanted,
              stats,
              max,
              fast?,
              parts
            )
          else
            fold_bucket_into(
              table,
              id,
              b,
              max(filter.from, b_start),
              min(filter.to, b_end),
              last_seq,
              interval,
              view,
              columns,
              wanted,
              stats,
              max,
              fast?,
              parts
            )
          end
        end)
      end)
    else
      add_memory_general(snapshot, filter, plan, view, stats, max, parts)
    end
  end

  @max_bucket_cache 4_096

  defp fold_memoized_bucket(
         table,
         cache,
         id,
         b,
         b_start,
         b_end,
         last_seq,
         cache_key,
         interval,
         view,
         columns,
         wanted,
         stats,
         max,
         fast?,
         parts
       ) do
    case :ets.lookup(cache, {:seq, id, b}) do
      [{_, b_seq}] when b_seq <= last_seq ->
        entry_key = {:agg, id, b, b_seq, cache_key}

        case :ets.lookup(cache, entry_key) do
          [{_, cached_parts}] ->
            merge_bucket_parts(cached_parts, parts, max)

          [] ->
            bucket_parts =
              fold_bucket_into(
                table,
                id,
                b,
                b_start,
                b_end,
                b_seq,
                interval,
                view,
                columns,
                wanted,
                stats,
                max,
                fast?,
                %{}
              )

            case :ets.lookup(cache, {:seq, id, b}) do
              [{_, ^b_seq}] ->
                if :ets.info(cache, :size) < @max_bucket_cache do
                  :ets.insert(cache, {entry_key, bucket_parts})
                end

              _ ->
                :ok
            end

            merge_bucket_parts(bucket_parts, parts, max)
        end

      _ ->
        fold_bucket_into(
          table,
          id,
          b,
          b_start,
          b_end,
          last_seq,
          interval,
          view,
          columns,
          wanted,
          stats,
          max,
          fast?,
          parts
        )
    end
  end

  defp merge_bucket_parts(bucket_parts, parts, _max) when map_size(bucket_parts) == 0, do: parts

  defp merge_bucket_parts(bucket_parts, parts, max) when map_size(parts) == 0 do
    if map_size(bucket_parts) > max, do: too_many(max)
    bucket_parts
  end

  defp merge_bucket_parts(bucket_parts, parts, max) do
    Enum.reduce(bucket_parts, parts, fn entry, acc -> add_group(entry, acc, max) end)
  end

  defp fold_bucket_into(
         table,
         id,
         b,
         from,
         to,
         last_seq,
         interval,
         view,
         [field_at],
         wanted,
         [:count, :sum],
         max,
         true,
         parts
       ) do
    tag_at =
      case view.tags do
        [{_, at}] -> at
        [] -> nil
      end

    window = Integer.floor_div(from, interval) * interval

    # Fast path: single projected ETS select, flat `{count, sum}` accumulators, no per-row rescue.
    try do
      acc =
        Buffer.fold_bucket_projected(
          table,
          id,
          b,
          from,
          to,
          last_seq,
          tag_at,
          field_at,
          wanted,
          %{},
          fn _time, tag, val, open ->
            case val do
              nil ->
                case open do
                  %{^tag => _} -> open
                  _ -> Map.put(open, tag, {0, nil})
                end

              v ->
                case open do
                  %{^tag => {n, nil}} -> %{open | tag => {n + 1, v}}
                  %{^tag => {n, sum}} -> %{open | tag => {n + 1, sum + v}}
                  _ -> Map.put(open, tag, {1, v})
                end
            end
          end
        )

      Enum.reduce(acc, parts, fn {tag, {n, sum}}, parts ->
        group = if tag_at == nil, do: {}, else: {tag}
        add_group({{window, group}, [%{count: n, sum: sum}]}, parts, max)
      end)
    rescue
      ArithmeticError ->
        # Overflow on float addition: fall back to safe `plus/2` path for this bucket.
        fold_bucket_general(
          table,
          id,
          b,
          from,
          to,
          last_seq,
          interval,
          view,
          [field_at],
          wanted,
          [:count, :sum],
          max,
          parts
        )
    end
  end

  defp fold_bucket_into(
         table,
         id,
         b,
         from,
         to,
         last_seq,
         interval,
         view,
         columns,
         wanted,
         stats,
         max,
         _fast?,
         parts
       ) do
    fold_bucket_general(
      table,
      id,
      b,
      from,
      to,
      last_seq,
      interval,
      view,
      columns,
      wanted,
      stats,
      max,
      parts
    )
  end

  defp fold_bucket_general(
         table,
         id,
         b,
         from,
         to,
         last_seq,
         interval,
         view,
         columns,
         wanted,
         stats,
         max,
         parts
       ) do
    group = picker(view.tags)
    zero = Enum.map(stats, &if(&1 == :count, do: 0))
    none = Enum.map(columns, fn _ -> zero end)
    step = make_step(interval, group, columns, none, stats, max)
    till = if interval, do: from, else: to
    state = {0, till, %{}, parts}
    state = Buffer.fold_bucket(table, id, b, from, to, last_seq, state, step, wanted)
    close(state, elem(state, 2), elem(state, 3), stats)
  end

  defp add_memory_general(snapshot, filter, plan, view, stats, max, parts) do
    interval = plan.interval
    group = picker(view.tags)
    columns = Enum.map(view.fields, &elem(&1, 1))
    wanted = Enum.map(filter.tags, fn {name, value} -> {view.tag_at[name], value} end)
    zero = Enum.map(stats, &if(&1 == :count, do: 0))
    none = Enum.map(columns, fn _ -> zero end)
    step = make_step(interval, group, columns, none, stats, max)

    # Without windows there is one, which has everything.
    till = if interval, do: filter.from, else: filter.to

    Enum.reduce(snapshot.tables, parts, fn {table, last_seq}, parts ->
      state = {0, till, %{}, parts}
      id = snapshot.schema.id
      state = Buffer.fold(table, id, filter.from, filter.to, last_seq, state, step, wanted)
      close(state, elem(state, 2), elem(state, 3), stats)
    end)
  end

  defp make_step(interval, group, columns, none, stats, max) do
    add = fn tags, fields, {window, till, open, parts} ->
      key = group.(tags)

      case open do
        %{^key => totals} ->
          {window, till, %{open | key => add_fields(columns, totals, fields, stats)}, parts}

        _ ->
          {old, parts} = Map.pop(parts, {window, key})
          if old == nil and map_size(parts) + map_size(open) >= max, do: too_many(max)
          totals = if old, do: Enum.map(old, &to_totals(&1, stats)), else: none
          open = Map.put(open, key, add_fields(columns, totals, fields, stats))
          {window, till, open, parts}
      end
    end

    fn time, tags, fields, {_, till, open, parts} = state ->
      if time < till do
        add.(tags, fields, state)
      else
        window = Integer.floor_div(time, interval) * interval
        add.(tags, fields, {window, window + interval, %{}, close(state, open, parts, stats)})
      end
    end
  end

  defp close({window, _, _, _}, open, parts, stats) do
    Enum.reduce(open, parts, fn {key, totals}, parts ->
      part = Enum.map(totals, &(stats |> Enum.zip(&1) |> Map.new()))
      Map.put(parts, {window, key}, part)
    end)
  end

  defp to_totals(part, stats), do: Enum.map(stats, &Map.fetch!(part, &1))

  defp picker([]), do: fn _ -> {} end
  defp picker([{_, at}]), do: fn tags -> {column(tags, at)} end

  defp picker(columns),
    do: fn tags -> columns |> Enum.map(fn {_, at} -> column(tags, at) end) |> List.to_tuple() end

  # Rows in memory may be shorter than the newest schema, which only ever gets longer.
  defp column(row, at) when at < tuple_size(row), do: elem(row, at)
  defp column(_, _), do: nil

  defp add_fields([at | columns], [totals | rest], fields, stats) do
    totals =
      case column(fields, at) do
        nil -> totals
        value -> add_value(stats, totals, value)
      end

    [totals | add_fields(columns, rest, fields, stats)]
  end

  defp add_fields([], [], _, _), do: []

  defp add_value([:count | stats], [n | rest], value),
    do: [n + 1 | add_value(stats, rest, value)]

  defp add_value([_ | stats], [nil | rest], value), do: [value | add_value(stats, rest, value)]

  defp add_value([:sum | stats], [sum | rest], value),
    do: [plus(sum, value) | add_value(stats, rest, value)]

  defp add_value([:min | stats], [low | rest], value),
    do: [min(low, value) | add_value(stats, rest, value)]

  defp add_value([:max | stats], [high | rest], value),
    do: [max(high, value) | add_value(stats, rest, value)]

  defp add_value([], [], _), do: []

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

        group =
          if tuple_size(tags) == size,
            do: tags,
            else: tags |> Tuple.to_list() |> Enum.take(size) |> List.to_tuple()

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

  # Single-pass columnar conversion for disjoint sorted `apart?` rollup tables: skips
  # intermediate tuple/map allocations and skips `Enum.sort`.
  defp finish_direct(
         chunks,
         %{single?: true, aggregates: [:mean], group_by: [tag_name]} = _plan,
         %{fields: [{field_name, _}]}
       ) do
    {rows, _} =
      Enum.reduce(chunks, {[], {nil, nil, %{}}}, fn {_count, windows, [tag_col],
                                                     [[count: counts, sum: sums]]},
                                                    {acc, cache} ->
        direct_mean_1tag(windows, tag_col, counts, sums, tag_name, field_name, acc, cache)
      end)

    Enum.reverse(rows)
  end

  defp finish_direct(chunks, plan, view) do
    names = Enum.map(view.fields, &elem(&1, 0))

    {rows, _} =
      Enum.reduce(chunks, {[], {nil, nil, %{}}}, fn {count, windows, tags, fields},
                                                    {acc, cache} ->
        groups = Adapter.zip(tags, count)
        parts_list = parts_of(fields, count)
        direct_general(windows, groups, parts_list, names, plan, acc, cache)
      end)

    Enum.reverse(rows)
  end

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

    val =
      cond do
        c == 0 or c == nil -> nil
        is_atom(s) and s != nil -> throw({:aggregate, {:overflow, %{aggregate: :mean}}})
        true -> s / c
      end

    row = %{timestamp: label, tags: tag_map, values: %{field_name => val}}
    direct_mean_1tag(ws, ts, cs, ss, tag_name, field_name, [row | acc], {last, label, tags})
  end

  defp direct_mean_1tag([], [], [], [], _, _, acc, cache), do: {acc, cache}

  defp direct_general([w | ws], [group | gs], [vals | vs], names, plan, acc, {last, label, tags}) do
    {label, last} = if w == last, do: {label, last}, else: {label(w), w}

    {names_of, tags} =
      case tags do
        %{^group => found} ->
          {found, tags}

        _ ->
          new = plan.group_by |> Enum.zip(Tuple.to_list(group)) |> Map.new()
          {new, Map.put(tags, group, new)}
      end

    row = %{timestamp: label, tags: names_of, values: values(names, vals, plan)}
    direct_general(ws, gs, vs, names, plan, [row | acc], {last, label, tags})
  end

  defp direct_general([], [], [], _, _, acc, cache), do: {acc, cache}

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

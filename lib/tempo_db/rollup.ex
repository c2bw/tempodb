defmodule TempoDB.Rollup do
  @moduledoc false
  # Summaries of a measurement: for each window and series, the count, sum, minimum and maximum of
  # every field that holds numbers.
  #
  # A table has one or more days in a row of one month. It has `covered`, a sequence number: the table
  # sums up exactly the points of all those days up to it. So the table and the points with higher numbers
  # always add up to the whole, also with late points, during flushes, and before a refresh. A refresh
  # adds those points to the old table. It never needs a point twice, and so none that has expired.
  #
  # The increase of a counter depends on the order of the points. For it a row has the first and the last value
  # of each field, how much it rose between them, and the time of the last point. Later points are added at the
  # end. Windows in which a late point came are followed anew from the points, see `follow/5`.
  #
  # A refresh makes a table for each new day. Later the days of a month are combined, as long as that is
  # a small table, because a chart takes about as long for a day as for a month in one table.

  alias TempoDB.{Aggregate, Merge, Pack, Plan, Schema, Segment, Snapshot}
  alias TempoDB.Storage.Tables
  alias TempoDB.Storage.Vortex, as: Adapter

  @enforce_keys [:id, :measurement_id, :window]
  # Windows that start before `floor` are not there.
  defstruct [:id, :measurement_id, :window, floor: -377_705_116_800_000_000]

  @type t :: %__MODULE__{}

  @day 86_400_000_000
  @stats [:count, :sum, :min, :max]
  @order [:first, :last, :rise]
  # Rows of points that are followed at once.
  @follow_rows 500_000
  @follow_bytes 256 * 1024 * 1024
  @days_per_job 31
  @files_per_job 128
  @chunk_rows 8192
  @chunk_bytes 4 * 1024 * 1024
  # So many are read at once where rows are very large.
  @large_rows 256
  @max_groups 1_000_000

  @doc "The columns of a rollup file, given the schema of the points. New ones go to the end."
  def schema(%Schema{} = schema) do
    # Files from before increases do not have what is in `@order`, and stay as they are.
    %{
      schema
      | fields: [{"last_us", :int64} | columns(schema, @stats ++ @order)],
        before: columns(schema, @stats)
    }
  end

  defp columns(schema, stats) do
    for {name, type} <- schema.fields, type in [:int64, :float64], stat <- stats do
      {column(name, stat),
       case {stat, type} do
         {:count, _} -> :int64
         # A sum of integers can need more than 64 bits.
         {stat, :int64} when stat in [:sum, :rise] -> :integer
         _ -> type
       end}
    end
  end

  defp column(field, stat), do: "#{field}.#{stat}"

  def numbers?(schema), do: Enum.any?(schema.fields, fn {_, t} -> t in [:int64, :float64] end)

  @doc "The aggregates that give the wanted ones when run over a rollup file."
  def measures(fields, stats) do
    for name <- fields do
      for stat <- stats, do: {stat, if(stat == :count, do: :sum, else: stat), column(name, stat)}
    end
  end

  @doc "The columns of a rollup file for the increases of some fields: `{count, sum, min, max, first, last, rise}` of each."
  def ordered(fields), do: for(name <- fields, stat <- @stats ++ @order, do: column(name, stat))

  def round_up(time, window), do: -Integer.floor_div(-time, window) * window
  def round_down(time, window), do: Integer.floor_div(time, window) * window

  @doc "The table for each day, by ID of the rollup. A day without points can have one too."
  def index(segments) do
    segments
    |> Enum.filter(&(&1.rollup_id > 0))
    |> Enum.group_by(& &1.rollup_id)
    |> Map.new(fn {id, tables} ->
      {id, for(table <- tables, day <- days_of(table), into: %{}, do: {day, table})}
    end)
  end

  @doc "The days that a table of a rollup sums up."
  def days_of(table), do: Segment.day(table.min_ts)..Segment.day(table.max_ts)

  @doc "The tables of some rollups in an index."
  def tables(index, rollups) do
    for %{id: id} <- rollups,
        {day, table} <- Map.get(index, id, %{}),
        Segment.day(table.min_ts) == day,
        do: table
  end

  @doc "Up to which sequence number a rollup sums up a day."
  def covered(index, rollup, day) do
    case index do
      %{^rollup => %{^day => table}} -> table.covered
      _ -> 0
    end
  end

  @doc """
  Chooses the rollup that answers an aggregate, or nil. One that goes back further is better, then
  one with longer windows.
  """
  def choose(_rollups, %{rollups: false}, _view), do: nil

  def choose(rollups, plan, view) do
    exact? = Enum.all?(view.types, &(&1 in [:int64, :float64]))

    rollups
    |> Enum.filter(fn r ->
      exact? and (plan.interval == nil or rem(plan.interval, r.window) == 0) and
        max(round_up(plan.from, r.window), r.floor) < round_down(plan.to, r.window)
    end)
    |> Enum.min_by(&{max(plan.from, &1.floor), -&1.window}, fn -> nil end)
  end

  @doc "Days of a rollup with points that its files do not have, oldest first."
  def stale(rollup, raw, index) do
    raw
    |> Enum.filter(
      &(&1.max_ts >= rollup.floor and &1.max_seq > covered(index, rollup.id, &1.day))
    )
    |> Enum.map(& &1.day)
    |> Enum.uniq()
    |> Enum.sort()
  end

  @doc """
  What one job should refresh: all rollups of some days, oldest first, as `{rollup, day}`. `raw` has the
  files of points by measurement.
  """
  def next(rollups, raw, index) do
    stale =
      for rollup <- rollups,
          day <- stale(rollup, Map.get(raw, rollup.measurement_id, []), index),
          do: {rollup, day}

    [first | rest] = stale |> Enum.group_by(&elem(&1, 1)) |> Enum.sort() |> days()

    rest
    |> Enum.take(@days_per_job - 1)
    |> Enum.reduce_while(first, fn day, taken ->
      if length(taken) + length(day) <= @files_per_job,
        do: {:cont, taken ++ day},
        else: {:halt, taken}
    end)
  end

  defp days([]), do: [[]]
  defp days(groups), do: Enum.map(groups, &elem(&1, 1))

  @doc """
  The work for `run/6` that refreshes what `next/3` returned. A table that is there is made anew with all
  of its days, as it has only one `covered`.
  """
  def work(stale, raw, index) do
    {existing, fresh} =
      Enum.split_with(stale, fn {%{id: id}, day} ->
        match?(%{^id => %{^day => _}}, index)
      end)

    existing_work =
      existing
      |> Enum.group_by(
        fn {%{id: id} = rollup, day} ->
          table = index[id][day]
          {rollup, [table], days_of(table)}
        end,
        fn _ -> nil end
      )
      |> Map.keys()
      |> Enum.map(fn {rollup, [table] = old, days} ->
        all = for s <- Map.fetch!(raw, rollup.measurement_id), s.day in days, do: s
        # With all points of these days, as a late one can need those around it.
        newer = for s <- all, s.max_seq > table.covered, uniq: true, do: s.day
        {rollup, old, Enum.filter(all, &(&1.day in newer))}
      end)

    fresh_work = fresh_work(fresh, raw, index)

    (existing_work ++ fresh_work)
    |> Enum.sort_by(fn {rollup, old, newer} ->
      first = (old ++ newer) |> Enum.map(& &1.min_ts) |> Enum.min() |> Segment.day()
      {first, rollup.id}
    end)
  end

  # Groups finished fresh days of a month into a single monthly table when the month has no
  # existing tables, all of its stale finished days are in this job, and the result fits a small
  # table. Avoids writing daily packs only to immediately rewrite them in `combine/3`.
  defp fresh_work([], _raw, _index), do: []

  defp fresh_work(fresh, raw, index) do
    fresh
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.flat_map(fn {rollup, days} ->
      raw_segs = Map.fetch!(raw, rollup.measurement_id)
      by_day = Enum.group_by(raw_segs, & &1.day)
      existing_days = Map.get(index, rollup.id, %{})

      newest =
        (Enum.map(raw_segs, & &1.day) ++ Map.keys(existing_days))
        |> Enum.max()

      existing_months =
        MapSet.new(Map.keys(existing_days), &Segment.month(&1 * @day))

      all_stale_finished =
        rollup
        |> stale(raw_segs, index)
        |> Enum.filter(&(&1 < newest - 1))
        |> Enum.group_by(&Segment.month(&1 * @day))

      {finished, recent} = Enum.split_with(days, &(&1 < newest - 1))

      finished_items =
        finished
        |> Enum.group_by(&Segment.month(&1 * @day))
        |> Enum.flat_map(fn {month, m_days} ->
          m_days = Enum.sort(m_days)
          segs = Enum.flat_map(m_days, &Map.fetch!(by_day, &1))

          complete_month? =
            length(m_days) >= 2 and
              not MapSet.member?(existing_months, month) and
              length(m_days) == length(Map.get(all_stale_finished, month, [])) and
              Pack.few?(est_rollup_rows(rollup, m_days, segs))

          if complete_month? do
            [{rollup, [], segs}]
          else
            for day <- m_days, do: {rollup, [], Map.fetch!(by_day, day)}
          end
        end)

      recent_items = for day <- recent, do: {rollup, [], Map.fetch!(by_day, day)}
      finished_items ++ recent_items
    end)
  end

  defp est_rollup_rows(rollup, days, segs) do
    raw_rows = segs |> Enum.map(& &1.rows) |> Enum.sum()

    series =
      case segs do
        [] ->
          1

        [first | _] ->
          if first.tag_sets == [] do
            :unknown
          else
            Enum.reduce_while(first.tag_sets, 1, fn
              nil, _ -> {:halt, :unknown}
              set, acc -> {:cont, acc * max(length(set), 1)}
            end)
          end
      end

    case series do
      :unknown -> raw_rows
      s -> min(raw_rows, div(@day, rollup.window) * length(days) * s)
    end
  end

  @doc """
  The work for `run/6` that combines days, if there are `enough` tables that make a small one. No rollup
  may be stale: only then do the new tables sum up everything up to the checkpoint, also of the days
  between the old ones.

  The two newest days of a rollup stay apart, since most points come there and each refresh writes
  a whole table.
  """
  def combine(rollups, segments, enough) do
    tables = segments |> Enum.filter(&(&1.rollup_id > 0)) |> Enum.group_by(& &1.rollup_id)

    rollups
    |> Stream.flat_map(fn rollup ->
      for run <- tables |> Map.get(rollup.id, []) |> runs(enough), do: {rollup, run, []}
    end)
    |> Enum.reduce_while({[], 0}, fn {_, run, _} = work, {taken, count} ->
      count = count + length(run)

      if taken == [] or count <= @files_per_job,
        do: {:cont, {[work | taken], count}},
        else: {:halt, {taken, count}}
    end)
    |> elem(0)
    |> Enum.reverse()
  end

  defp runs(tables, enough) when length(tables) < enough + 1, do: []

  defp runs(tables, enough) do
    newest = tables |> Enum.map(& &1.max_ts) |> Enum.max() |> Segment.day()

    tables
    |> Enum.filter(&(Segment.day(&1.max_ts) < newest - 1))
    |> Enum.sort_by(& &1.min_ts)
    |> Enum.chunk_while(
      {[], 0, 0},
      fn table, {run, rows, bytes} ->
        rows = rows + table.rows
        bytes = bytes + table.bytes

        if run == [] or (hd(run).day == table.day and Pack.few?(rows) and Pack.small?(bytes)),
          do: {:cont, {[table | run], rows, bytes}},
          else: {:cont, Enum.reverse(run), {[table], table.rows, table.bytes}}
      end,
      fn {run, _, _} -> {:cont, Enum.reverse(run), nil} end
    )
    |> Enum.filter(&(length(&1) >= enough))
  end

  @doc """
  Writes tables anew, see `TempoDB.Storage.Tables`. Runs in a worker.

  `work` has `{rollup, old_tables, points}` with all files of the days that have newer points, and `covered` is the checkpoint of the
  manifest that they are from. `source` and `current` are as for `TempoDB.Compaction.run/5`.
  """
  def run(to, source, work, current, covered, keep) do
    hook? = to.disk.hook != nil

    tables =
      for {rollup, old, raw} <- work do
        id = rollup.measurement_id
        schema = Map.fetch!(current, id)
        size = size(old, raw)

        source =
          %{source | schemas: Map.fetch!(source.schemas, id)}
          |> Map.merge(%{tables: [], columns?: size != :unknown})

        month = Segment.month(hd(old ++ raw).min_ts)

        %{
          key: {month, true, keep.(%{measurement_id: id, rollup_id: rollup.id})},
          schema: schema(schema),
          day: month,
          rollup: {rollup, covered},
          size: size,
          check: &check(&1, old, raw),
          read: &rows(source, rollup, old, raw, schema, hook?, &1)
        }
      end

    Tables.write(to, tables)
  end

  # A new row has at least one point, so often it is certain that there are few. If not, `TempoDB.Storage.Tables` counts
  # them, and needs them as lists.
  defp size(old, raw) do
    [rows, bytes, points] =
      for {tables, key} <- [{old, :rows}, {old, :bytes}, {raw, :rows}],
          do: tables |> Enum.map(&Map.fetch!(&1, key)) |> Enum.sum()

    cond do
      not (Pack.few?(rows) and Pack.small?(bytes)) -> :large
      Pack.few?(rows + points) -> :small
      true -> :unknown
    end
  end

  # Combining loses nothing. What a refresh makes of late points is not known before.
  defp check(table, old, []) do
    expected = {old |> Enum.map(& &1.rows) |> Enum.sum(), hd(old).min_ts, List.last(old).max_ts}
    written = {table.rows, table.min_ts, table.max_ts}

    if written == expected,
      do: :ok,
      else: {:error, {:segment_mismatch, %{expected: expected, written: written}}}
  end

  defp check(_, _, _), do: :ok

  # Days with newer points are summed up, and those between them are copied.
  defp rows(source, rollup, old, raw, schema, one_by_one?, write) do
    days = raw |> Enum.map(& &1.day) |> Enum.uniq() |> Enum.sort()

    if old == [] and length(days) > 1 and not one_by_one? do
      source |> days_at_once(rollup, days, raw, schema) |> numbered() |> write.()
    else
      Snapshot.with_local(source, 1, fn snapshot ->
        {parts, last} =
          Enum.map_reduce(days, Plan.first_time(), fn day, copied ->
            {from, to} = Segment.day_range(day)
            {[{:copy, copied, from}, {:sum, day}], to}
          end)

        (Enum.concat(parts) ++ [{:copy, last, Plan.after_last()}])
        |> Stream.flat_map(fn
          {:copy, from, to} -> copy(snapshot, old, from, to, schema)
          {:sum, day} -> sum_day(snapshot, rollup, day, List.first(old), raw, schema)
        end)
        |> numbered()
        |> write.()
      end)
    end
  end

  defp days_at_once(source, rollup, days, raw, schema) do
    by_day = Enum.group_by(raw, & &1.day)
    concurrency = min(length(days), Adapter.parallel(1))

    days
    |> Task.async_stream(
      fn day ->
        try do
          Snapshot.with_local(source, concurrency, fn snapshot ->
            {:ok, sum_day(snapshot, rollup, day, nil, Map.fetch!(by_day, day), schema)}
          end)
        catch
          {:rollup, error} -> {:error, error}
        end
      end,
      max_concurrency: concurrency,
      ordered: true,
      timeout: :infinity
    )
    |> Stream.flat_map(fn
      {:ok, {:ok, day_rows}} -> day_rows
      {:ok, {:error, error}} -> throw({:rollup, error})
    end)
  end

  # Rows and `{:table, table, tag_sets}` in their order, as chunks with `seq` counted through all of them.
  defp numbered(parts) do
    chunk = fn rows -> [Enum.reverse(rows)] end

    Stream.transform(
      parts,
      fn -> {[], 0, 1} end,
      fn
        {:table, table, sets}, {rows, count, next} ->
          table = table |> Adapter.renumber(next) |> ok!()
          before = if count > 0, do: chunk.(rows), else: []
          {before ++ [{:table, table, sets}], {[], 0, next + Adapter.size(table)}}

        {window, tags, values}, {rows, count, next} ->
          rows = [{{window, next}, tags, values} | rows]

          if count + 1 == @chunk_rows,
            do: {chunk.(rows), {[], 0, next + 1}},
            else: {[], {rows, count + 1, next + 1}}
      end,
      fn {rows, count, _} = left -> {if(count > 0, do: chunk.(rows), else: []), left} end,
      fn _ -> :ok end
    )
  end

  defp ok!({:ok, value}), do: value
  defp ok!(error), do: throw({:rollup, error})

  # The windows of old tables that start in a range. Those of tables that follow each other are in order.
  defp copy(snapshot, old, from, to, schema) do
    old = Enum.filter(old, &(&1.max_ts >= from and &1.min_ts < to))

    cond do
      from >= to or old == [] ->
        []

      snapshot.columns? ->
        Stream.flat_map(old, &copy_columns(snapshot, &1, from, to, schema(schema)))

      true ->
        copy_rows(snapshot, old, from, to, schema(schema))
    end
  end

  defp copy_rows(snapshot, old, from, to, schema) do
    filter = %{from: from, to: to, tags: [], after_seq: 0}

    snapshot
    |> put_in([:options, :max_open_segments], length(old))
    |> Merge.new(old, filter, Plan.whole_view(schema))
    |> Merge.chunks(@chunk_rows, @chunk_bytes)
    |> Stream.concat()
    |> Stream.map(fn {{window, _}, tags, values} -> {window, tags, values} end)
  end

  # No value of these becomes a term, except for the different ones of each tag. That is faster from some hundred rows
  # on, and not slower for fewer.
  defp copy_columns(snapshot, table, from, to, schema) do
    check = &(&1 |> Snapshot.in_segment(snapshot, table) |> ok!())

    Stream.resource(
      fn ->
        file = check.(Snapshot.open(snapshot, table))
        first = if from <= table.min_ts, do: 0, else: check.(Adapter.position(file, from))
        last = if to > table.max_ts, do: table.rows, else: check.(Adapter.position(file, to))
        {file, first, last, @chunk_rows}
      end,
      fn
        {_, last, last, _} = done ->
          {:halt, done}

        {file, first, last, most} ->
          # Vortex reads whole blocks of so many rows.
          count = min(most - rem(first, most), last - first)

          case Adapter.table_at(file, schema, first, count) do
            :too_large ->
              {[], {file, first, last, @large_rows}}

            result ->
              found = check.(result)
              ^count = Adapter.size(found)
              sets = check.(Adapter.values_of(found, schema.tags))
              {[{:table, found, sets}], {file, first + count, last, most}}
          end
      end,
      fn {file, _, _, _} -> Snapshot.close(snapshot, file) end
    )
  end

  # Windows before the first new point and behind the last one stay as they are.
  defp sum_day(snapshot, rollup, day, old, raw, schema) do
    {from, to} = Segment.day_range(day)
    start = max(from, rollup.floor)
    raw = Enum.filter(raw, &(&1.day == day))
    newer = if old, do: Enum.filter(raw, &(&1.max_seq > old.covered)), else: raw

    cond do
      start >= to ->
        []

      # A table from before there were increases gets them for all windows that still have points.
      old == nil or newer == [] or not ordered?(snapshot, old) ->
        sum_windows(snapshot, rollup, old, raw, schema, start, to)

      true ->
        {first, last} = {Enum.min_by(newer, & &1.min_ts), Enum.max_by(newer, & &1.max_ts)}
        low = first.min_ts |> round_down(rollup.window) |> max(start) |> min(to)
        high = (last.max_ts + 1) |> round_up(rollup.window) |> max(low) |> min(to)
        copy = &copy(snapshot, [old], &1, &2, schema)
        sums = sum_windows(snapshot, rollup, old, raw, schema, low, high)
        [copy.(start, low), sums, copy.(high, to)] |> Stream.concat()
    end
  end

  defp ordered?(snapshot, table) do
    with {:ok, file} <- Snapshot.open(snapshot, table) do
      try do
        Adapter.has_field?(file, "last_us")
      after
        Snapshot.close(snapshot, file)
      end
    else
      error -> throw({:rollup, error})
    end
  end

  # All in one aggregation call, falling back to halving only if groups exceed @max_groups.
  defp sum_windows(snapshot, rollup, old, raw, schema, start, to) do
    if start >= to do
      []
    else
      fields = for {name, type} <- schema.fields, type in [:int64, :float64], do: name

      plan = %Plan{
        measurement: schema.measurement,
        interval: rollup.window,
        group_by: schema.tags,
        aggregates: @stats
      }

      view = Plan.view(schema, schema.tags, fields)
      after_seq = if old, do: old.covered, else: 0
      newer = Enum.filter(raw, &(&1.max_seq > after_seq))
      sums = sum_range(snapshot, old, newer, plan, view, after_seq, start, to)
      order = order(snapshot, rollup, old, raw, schema, fields, sums, start, to)

      Enum.map(sums, fn {{window, tags} = key, values} ->
        {last_us, ends} = Map.fetch!(order, key)

        stats =
          Enum.zip_with(values, ends, fn part, {first, last, rise} ->
            Enum.map(@stats, &part[&1]) ++ [first, last, rise]
          end)

        {window, tags, List.to_tuple([last_us | Enum.concat(stats)])}
      end)
    end
  end

  # For each window of a series the time of its last point, and `{first, last, rise}` of each field. All are nil
  # if they are not known, because the table is from before there were increases and its points have expired.
  defp order(snapshot, rollup, old, raw, schema, fields, sums, from, to) do
    after_seq = if old, do: old.covered, else: 0
    narrow = %{schema | fields: Enum.filter(schema.fields, fn {name, _} -> name in fields end)}
    how = %{schema: narrow, window: rollup.window, tags: []}
    follow = &follow(snapshot, &1, Map.put(how, :after_seq, &2), &3, &4)
    newer = follow.(Enum.filter(raw, &(&1.max_seq > after_seq)), after_seq, from, to)
    known = if old, do: known(snapshot, old, schema, fields, from, to), else: %{}

    {done, late} =
      Enum.reduce(sums, {%{}, []}, fn {key, _}, {done, late} ->
        case {known, newer} do
          {%{^key => {_, last, ends}}, %{^key => {first, new_last, more}}}
          when last != nil and first >= last ->
            {Map.put(done, key, {new_last, Enum.zip_with(ends, more, &join/2)}), late}

          {%{^key => {_, last, ends}}, newer} when last != nil and not is_map_key(newer, key) ->
            {Map.put(done, key, {last, ends}), late}

          {known, %{^key => {_, last, ends}}} when not is_map_key(known, key) ->
            {Map.put(done, key, {last, ends}), late}

          _ ->
            {done, [key | late]}
        end
      end)

    again =
      late
      |> Enum.map(&elem(&1, 0))
      |> Enum.uniq()
      |> Enum.sort()
      |> runs_of(rollup.window)
      |> Enum.reduce(%{}, fn {first, last}, found ->
        Map.merge(found, follow.(raw, 0, first, last + rollup.window))
      end)

    counts = Map.new(sums)

    late
    |> Enum.reduce(done, fn key, done ->
      found =
        with %{^key => {_, last, ends}} <- again,
             true <- Enum.map(ends, &elem(&1, 0)) == Enum.map(counts[key], & &1.count),
             do: {last, ends},
             else: (_ -> {nil, Enum.map(fields, fn _ -> {0, nil, nil, nil} end)})

      Map.put(done, key, found)
    end)
    |> Map.new(fn {key, {last, ends}} ->
      {key, {last, Enum.map(ends, fn {_, first, last, rise} -> {first, last, rise} end)}}
    end)
  end

  # Windows that follow each other, as the first and the last one.
  defp runs_of(windows, length) do
    windows
    |> Enum.reduce([], fn
      window, [{first, last} | runs] when window == last + length -> [{first, window} | runs]
      window, runs -> [{window, window} | runs]
    end)
    |> Enum.reverse()
  end

  defp join({0, _, _, _}, more), do: more
  defp join(ends, {0, _, _, _}), do: ends

  defp join({n, first, last, rise}, {m, next, new_last, more}) do
    between = Aggregate.increase(next, last)
    {n + m, first, new_last, Enum.reduce([between, more], rise, &Aggregate.add/2)}
  end

  # What the table has already, as `follow/5` returns it.
  defp known(snapshot, old, schema, fields, from, to) do
    whole = schema(schema)
    view = Plan.view(whole, schema.tags, ["last_us" | ordered(fields)])
    filter = %{from: from, to: to, tags: [], after_seq: 0}

    snapshot
    |> put_in([:options, :max_open_segments], 1)
    |> Merge.new([old], filter, view)
    |> Merge.chunks(@chunk_rows, @chunk_bytes)
    |> Stream.concat()
    |> Map.new(fn {{window, _}, tags, values} ->
      [last | stats] = Tuple.to_list(values)

      ends =
        for [count, _, _, _, first, last, rise] <- Enum.chunk_every(stats, 7),
            do: {count || 0, first, last, rise}

      {{window, tags}, {nil, last, ends}}
    end)
  end

  @doc """
  Follows the points of some files from one to the next, in ranges that fit in memory. Returns what
  `TempoDB.Storage.Vortex.follow/6` does, or throws `{:rollup, error}`.

  `how` has the `schema` with the wanted columns, the `window`, the `tags` that points must have, as in a filter, and
  `after_seq`. The range may begin and end within a window.
  """
  def follow(_, [], _, _, _), do: %{}

  def follow(snapshot, segments, %{window: window} = how, from, to) do
    segments = Enum.filter(segments, &(&1.max_ts >= from and &1.min_ts < to))

    if segments == [] do
      %{}
    else
      from = max(from, round_down(segments |> Enum.map(& &1.min_ts) |> Enum.min(), window))
      to = min(to, round_down(segments |> Enum.map(& &1.max_ts) |> Enum.max(), window) + window)
      rows = segments |> Enum.map(&rows_between(&1, from, to)) |> Enum.sum()

      files =
        for segment <- segments do
          case Snapshot.open(snapshot, segment) do
            {:ok, file} -> {segment, file}
            error -> throw({:rollup, Snapshot.in_segment(error, snapshot, segment)})
          end
        end

      try do
        {first, windows} = windows(from, to, window)
        parts = min(windows, div(rows, @follow_rows) + 1)
        cuts = for n <- 1..(parts - 1)//1, do: first + div(windows * n, parts) * window

        [from | cuts]
        |> Enum.zip(cuts ++ [to])
        |> Enum.reduce(%{}, fn {from, to}, found ->
          # The tables of the part before are small terms that hold much native memory.
          if found != %{}, do: :erlang.garbage_collect()
          Map.merge(found, follow_part(snapshot, files, how, from, to))
        end)
      after
        Enum.each(files, fn {_, file} -> Snapshot.close(snapshot, file) end)
      end
    end
  end

  @doc "About how many points of a file are in a range that it reaches into, as if they were spread evenly."
  def rows_between(segment, from, to) do
    div(
      segment.rows * (min(to, segment.max_ts + 1) - max(from, segment.min_ts)),
      segment.max_ts + 1 - segment.min_ts
    )
  end

  # The start of the first window of a range, and how many there are.
  defp windows(from, to, window) do
    first = round_down(from, window)
    {first, div(round_up(to, window) - first, window)}
  end

  defp follow_part(snapshot, files, how, from, to) do
    %{schema: schema, window: window, after_seq: after_seq} = how
    {first, windows} = windows(from, to, window)

    tables =
      Enum.reduce_while(files, {[], 2 * @follow_rows, @follow_bytes}, fn {segment, file},
                                                                         {tables, rows, bytes} ->
        case Adapter.table(file, schema, {from, to}, rows, bytes, how.tags) do
          {:ok, _, 0, _} -> {:cont, {tables, rows, bytes}}
          {:ok, table, count, size} -> {:cont, {[table | tables], rows - count, bytes - size}}
          :too_large -> {:halt, :too_large}
          error -> throw({:rollup, Snapshot.in_segment(error, snapshot, segment)})
        end
      end)

    case tables do
      {[], _, _} ->
        %{}

      :too_large when windows > 1 ->
        middle = first + div(windows, 2) * window
        found = follow_part(snapshot, files, how, from, middle)
        :erlang.garbage_collect()
        Map.merge(found, follow_part(snapshot, files, how, middle, to))

      :too_large ->
        by_rows(snapshot, segments(files), schema, window, after_seq, from, to, how.tags)

      {tables, left, _} ->
        fields = Enum.map(schema.fields, &elem(&1, 0))

        case Adapter.follow(tables, schema.tags, fields, first, window, after_seq) do
          {:ok, found} ->
            Snapshot.count(snapshot, :batches_read, length(tables))
            Snapshot.count(snapshot, :rows_read, 2 * @follow_rows - left)
            found

          # Differences of integers have no bound here, unlike those of Vortex.
          {:error, {:vortex, %{code: :overflow}}} ->
            by_rows(snapshot, segments(files), schema, window, after_seq, from, to, how.tags)

          error ->
            throw({:rollup, error})
        end
    end
  end

  defp segments(files), do: Enum.map(files, &elem(&1, 0))

  @doc false
  # The same as `TempoDB.Storage.Vortex.follow/6`, one row after the other.
  def by_rows(snapshot, raw, schema, window, after_seq, from, to, tags \\ []) do
    fields = Enum.map(schema.fields, &elem(&1, 0))
    full = Map.fetch!(snapshot.schemas, schema.version)
    filter = %{from: from, to: to, tags: tags, after_seq: after_seq}

    snapshot
    |> Merge.new(raw, filter, Plan.view(full, schema.tags, fields))
    |> Merge.chunks(@chunk_rows, @chunk_bytes)
    |> Stream.concat()
    |> Enum.reduce(%{}, fn {{time, _}, tags, values}, found ->
      new =
        for value <- Tuple.to_list(values),
            do: {if(value == nil, do: 0, else: 1), value, value, nil}

      Map.update(found, {round_down(time, window), tags}, {time, time, new}, fn {first, _, ends} ->
        {first, time, Enum.zip_with(ends, new, &join/2)}
      end)
    end)
  end

  defp sum_range(snapshot, old, raw, plan, view, after_seq, from, to) do
    filter = %{from: from, to: to, tags: [], after_seq: 0}

    sources =
      if(old, do: [{[old], filter}], else: []) ++ [{raw, %{filter | after_seq: after_seq}}]

    case Aggregate.sum_up(snapshot, sources, plan, view, @stats, @max_groups) do
      {:ok, parts} ->
        Enum.sort_by(parts, &elem(&1, 0))

      {:error, {:result_too_large, _}} when to - from > plan.interval ->
        windows = div(to - from, plan.interval)
        mid = from + max(1, div(windows, 2)) * plan.interval

        sum_range(snapshot, old, raw, plan, view, after_seq, from, mid) ++
          sum_range(snapshot, old, raw, plan, view, after_seq, mid, to)

      error ->
        throw({:rollup, error})
    end
  end

  @doc "Checks `{measurement, interval}` or `{measurement, interval, retention: duration}`."
  def option({name, interval}), do: option({name, interval, []})

  def option({name, interval, opts}) do
    with {:ok, name} <- TempoDB.Point.name(name, :measurement, %{max_name_bytes: 65_535}),
         {:ok, window} when rem(@day, window) == 0 <- Plan.duration(interval, :rollups),
         true <- Keyword.keyword?(opts) and Keyword.keys(opts) in [[], [:retention]],
         {:ok, retention} <- retention(opts[:retention]) do
      {:ok, %{measurement: name, window: window, retention: retention}}
    else
      _ -> :error
    end
  end

  def option(_), do: :error

  defp retention(none) when none in [nil, :infinity], do: {:ok, :infinity}
  defp retention(duration), do: Plan.duration(duration, :rollups)
end

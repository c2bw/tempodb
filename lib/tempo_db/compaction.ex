defmodule TempoDB.Compaction do
  @moduledoc false
  # Merges files of one day. Tables of one measurement become one, and a small table that is alone or
  # of a rollup is copied. TempoDB.Rollup combines those. Points stay as they are, with their sequence numbers, duplicates and nils.

  alias TempoDB.{Merge, Pack, Plan, Segment, Snapshot}
  alias TempoDB.Storage.{Disk, Tables}
  alias TempoDB.Storage.Vortex, as: Adapter

  @chunk_rows 8192
  @chunk_bytes 4 * 1024 * 1024
  # How many points and bytes are sorted at once. A file is written from any number of such parts.
  @part_rows 1_000_000
  @part_bytes 16 * 1024 * 1024
  # Files of a day beyond which sizes no longer matter.
  @crowded 16

  @doc """
  Chooses one or more disjoint days of tables to rewrite in a single job, or nil. Batching
  independent days lets `Tables.write/2` run them in parallel with a single manifest commit.
  """
  def pick_batch(segments, packs, options, keep, force?) do
    days = days(segments, packs, options, keep, force?)

    if MapSet.size(days) > 0 do
      segs = Enum.filter(segments, &(&1.day in days))
      pks = Enum.filter(packs, &(&1.day in days))
      max_days = if force?, do: 32, else: 4

      max_bytes =
        if force?, do: max(options.compact_bytes, 64 * 1024 * 1024), else: options.compact_bytes

      do_pick_batch(segs, pks, options, keep, force?, max_days, max_bytes, [], 0, 0)
    end
  end

  defp do_pick_batch(_segs, _pks, _opts, _keep, _force?, max_days, _max_bytes, acc, days, _bytes)
       when days >= max_days,
       do: if(acc == [], do: nil, else: acc)

  defp do_pick_batch(segs, pks, options, keep, force?, max_days, max_bytes, acc, days, bytes) do
    case pick_from(segs, pks, options, keep, force?) do
      nil ->
        if acc == [], do: nil, else: acc

      picked ->
        picked_bytes = picked |> Enum.map(& &1.bytes) |> Enum.sum()

        if acc != [] and bytes + picked_bytes > max_bytes do
          acc
        else
          picked_days = MapSet.new(picked, & &1.day)
          rest_segs = Enum.reject(segs, &(&1.day in picked_days))
          rest_pks = Enum.reject(pks, &(&1.day in picked_days))

          do_pick_batch(
            rest_segs,
            rest_pks,
            options,
            keep,
            force?,
            max_days,
            max_bytes,
            acc ++ picked,
            days + MapSet.size(picked_days),
            bytes + picked_bytes
          )
        end
    end
  end

  @doc """
  Chooses tables to rewrite in one job, or nil. By itself it merges files of about the same size, so
  that a point is rewritten only a few times. They follow each other in time, so that a query for a short range
  reads few files. With `force?` two are enough, and in the end there is
  one table for each measurement and day.

  Small tables are chosen as whole packs, or as small files of their own, among those of one day for
  which `keep` returns the same. Large ones are chosen by measurement and day.
  """
  def pick(segments, packs, options, keep, force?) do
    days = days(segments, packs, options, keep, force?)

    if MapSet.size(days) > 0 do
      segments
      |> Enum.filter(&(&1.day in days))
      |> pick_from(Enum.filter(packs, &(&1.day in days)), options, keep, force?)
    end
  end

  # Days that may need work. This runs after each flush, in the process that takes all writes, and most
  # days of a long history are done. A day has at most as many tables of a measurement as files.
  defp days(segments, packs, options, keep, force?) do
    alone = for %{pack: nil, day: day} <- segments, do: day
    files = Enum.frequencies(alone ++ Enum.map(packs, & &1.day))
    enough = if force?, do: 2, else: min(options.compact_files, @crowded)

    crowded = for {day, count} <- files, count >= enough, do: day
    dropped = for %{dropped: [_ | _], day: day} <- packs, do: day
    mixed = if force?, do: mixed(segments, keep), else: []
    MapSet.new(crowded ++ dropped ++ mixed)
  end

  # Days of packs with tables that are kept for different times.
  defp mixed(segments, keep) do
    {_, days} =
      Enum.reduce(segments, {%{}, []}, fn
        %{pack: nil}, found ->
          found

        %{pack: pack, day: day} = table, {keeps, days} ->
          kept = keep.(table)

          case keeps do
            %{^pack => ^kept} -> {keeps, days}
            %{^pack => _} -> {keeps, [day | days]}
            _ -> {Map.put(keeps, pack, kept), days}
          end
      end)

    days
  end

  defp pick_from(segments, packs, options, keep, force?) do
    files = segments |> small(packs, keep) |> grouped(& &1.key)

    tables =
      segments |> Enum.filter(&(&1.rollup_id == 0)) |> grouped(&{&1.measurement_id, &1.day})

    if force?,
      do: grown(tables, options) || files(files, options, true) || rewrite(files, true),
      else:
        files(files, options, false) || large(tables, options) || crowded(tables, options) ||
          rewrite(files, false)
  end

  defp grouped(items, key) do
    items
    |> Enum.group_by(key)
    |> Enum.sort_by(fn {key, items} -> {-length(items), key} end)
    |> Enum.map(&elem(&1, 1))
  end

  # Packs and small files, with the bytes of what counts in them.
  defp small(segments, packs, keep) do
    {packed, alone} = Enum.split_with(segments, & &1.pack)
    packed = Enum.group_by(packed, & &1.pack)

    from_packs =
      for pack <- packs, tables = packed[pack.id] do
        size = tables |> Enum.map(& &1.bytes) |> Enum.sum()
        {first, last} = {Enum.min_by(tables, & &1.min_ts), Enum.max_by(tables, & &1.max_ts)}

        %{id: pack.id, bytes: size, tables: tables, key: key(tables, keep), pack: pack}
        |> Map.merge(%{min_ts: first.min_ts, max_ts: last.max_ts})
      end

    from_files =
      for %{id: id, bytes: size} = table <- alone, Pack.small?(size) do
        %{id: id, bytes: size, tables: [table], key: key([table], keep), pack: nil}
        |> Map.merge(Map.take(table, [:min_ts, :max_ts]))
      end

    from_packs ++ from_files
  end

  # A pack from before a change of retention can have several.
  defp key([first | _] = tables, keep),
    do: {first.day, first.rollup_id > 0, tables |> Enum.map(keep) |> Enum.uniq() |> Enum.sort()}

  defp files(groups, options, force?) do
    with [_ | _] = files <- Enum.find_value(groups, &pick_files(&1, options, force?)),
         do: Enum.flat_map(files, & &1.tables)
  end

  # Measurements with a large table and others.
  defp grown(groups, options) do
    Enum.find_value(groups, fn tables ->
      if Enum.any?(tables, &large?/1), do: pick_files(tables, options, true)
    end)
  end

  defp large(groups, options),
    do:
      Enum.find_value(
        groups,
        &(&1 |> Enum.filter(fn t -> large?(t) end) |> pick_files(options, false))
      )

  defp crowded(groups, options) do
    Enum.find_value(groups, &if(length(&1) >= @crowded, do: pick_files(&1, options, false)))
  end

  defp large?(table), do: table.pack == nil and not Pack.small?(table.bytes)

  # Packs with much that was dropped, or with tables that are kept for different times.
  defp rewrite(groups, force?) do
    Enum.find_value(groups, fn files ->
      Enum.find_value(files, fn
        %{pack: nil} ->
          nil

        %{pack: pack, key: {_, _, keeps}, bytes: size, tables: tables} ->
          if (force? and (pack.dropped != [] or length(keeps) > 1)) or
               2 * size < pack.index_offset,
             do: tables
      end)
    end)
  end

  defp pick_files(files, _, _) when length(files) < 2, do: nil

  defp pick_files(files, options, force?) do
    cond do
      # In as few jobs as possible.
      force? ->
        files |> in_time() |> neighbours(2, options, fn count, bytes -> {-count, bytes} end)

      # Large files are not written again for each small one.
      length(files) >= @crowded ->
        files |> in_time() |> neighbours(2, options, &{&2 / (&1 - 1), -&1})

      length(files) < options.compact_files ->
        nil

      true ->
        same_size(files, options)
    end
  end

  # Each class of size is eight times the one before. Files of one class with others between them wait until
  # the day is crowded, as what they are merged into would overlap with those.
  defp same_size(files, options) do
    files
    |> in_time()
    |> Enum.chunk_by(&class/1)
    |> Enum.sort_by(&class(hd(&1)))
    |> Enum.find_value(&neighbours(&1, options.compact_files, options, fn _, bytes -> bytes end))
  end

  defp class(file), do: trunc(:math.log2(max(file.bytes, 4096)) / 3)

  # By the last time, as a few late points move only the first one.
  defp in_time(files), do: Enum.sort_by(files, &{&1.max_ts, &1.min_ts, &1.bytes, &1.id})

  # Files that follow each other, so that a time is in few files after merging: of all such runs of at least
  # `least` files the one with the lowest cost, which is told how many files and bytes it has. Or nil.
  defp neighbours(files, least, options, cost) do
    runs =
      for {count, bytes, run} <- runs(files, options),
          count >= least,
          do: {cost.(count, bytes), run}

    if runs != [], do: runs |> Enum.min_by(&elem(&1, 0)) |> elem(1)
  end

  # All runs that fit, as `{count, bytes, files}`.
  defp runs([], _), do: []
  defp runs([_ | rest] = files, options), do: runs_from(files, options) ++ runs(rest, options)

  defp runs_from(files, options) do
    files
    |> Enum.take(options.compact_files)
    |> Enum.scan({0, 0, []}, fn file, {count, bytes, taken} ->
      {count + 1, bytes + file.bytes, [file | taken]}
    end)
    |> Enum.take_while(fn {_, bytes, _} -> bytes <= options.compact_bytes end)
  end

  @doc """
  Writes the new tables to the staging directory of a job, see `TempoDB.Storage.Tables`. Runs in a worker.

  `source` has the `root`, the `verified` table and the `schemas` by measurement and version, and
  `current` the newest schema of each measurement.
  """
  def run(to, source, inputs, current, keep) do
    need = 2 * (inputs |> Enum.map(& &1.bytes) |> Enum.sum())

    with :ok <- enough_space(source.root, need) do
      tables =
        for {_, tables} <-
              inputs |> Enum.group_by(&{&1.day, Segment.subject(&1)}) |> Enum.sort() do
          key = {hd(tables).day, hd(tables).rollup_id > 0, keep.(hd(tables))}

          case tables do
            [table] -> %{key: key, copy: table}
            _ -> merged(source, tables, key, Map.fetch!(current, hd(tables).measurement_id))
          end
        end

      Tables.write(to, tables)
    end
  end

  defp merged(source, [%{rollup_id: 0, day: day} | _] = inputs, key, schema) do
    source = %{source | schemas: Map.fetch!(source.schemas, schema.id)} |> Map.put(:tables, [])
    size = inputs |> Enum.map(& &1.bytes) |> Enum.sum()

    %{
      key: key,
      schema: schema,
      day: day,
      rollup: nil,
      size: if(Pack.small?(size), do: :small, else: :large),
      check: &same(&1, inputs),
      read: fn write ->
        Snapshot.with_local(source, length(inputs), fn snapshot ->
          snapshot
          |> chunks(inputs, schema, limits(schema))
          |> write.()
        end)
      end
    }
  end

  # The bytes that are read are compressed. Sorted, a value takes up to 16 of them, and texts that are the
  # same in many points still count once.
  defp limits(schema) do
    columns = 2 + length(schema.tags) + length(schema.fields)
    {min(@part_rows, div(@part_bytes, 16 * columns)), @part_bytes}
  end

  @doc """
  The points of some tables in order, as chunks for `TempoDB.Segment.stage/8`. Vortex joins and sorts whole
  tables without making terms of their values, for one range of time after another. `limits` are the most
  rows and bytes of one. A range is cut in halves until it fits, and what cannot be cut, as it has a single
  time, is merged row by row. Throws `{:merge, error}`.
  """
  def chunks(snapshot, inputs, schema, {max_rows, _} = limits) do
    inputs = Enum.sort_by(inputs, &{&1.min_ts, &1.min_seq})
    disjoint? = disjoint?(inputs)
    from = inputs |> Enum.map(& &1.min_ts) |> Enum.min()
    to = (inputs |> Enum.map(& &1.max_ts) |> Enum.max()) + 1
    rows = inputs |> Enum.map(& &1.rows) |> Enum.sum()
    # As if the points were spread evenly, with some room for those that are not.
    parts = min(div(5 * rows, 4 * max_rows) + 1, to - from)
    cuts = for n <- 0..parts, do: from + div((to - from) * n, parts)
    ranges = Enum.zip(cuts, tl(cuts))
    sets = tag_sets(snapshot, inputs, schema)

    files =
      Stream.map([nil], fn nil ->
        for input <- inputs, do: {input, ok!(Snapshot.open(snapshot, input))}
      end)

    Stream.flat_map(files, fn files ->
      Stream.unfold(ranges, &next_part(&1, snapshot, files, schema, limits, disjoint?))
      |> Stream.concat()
      |> Stream.map(&if(is_list(&1), do: &1, else: {:table, &1, sets}))
    end)
  end

  defp disjoint?([a, b | rest]) do
    (a.max_ts < b.min_ts or (a.max_ts == b.min_ts and a.max_seq < b.min_seq)) and
      disjoint?([b | rest])
  end

  defp disjoint?(_), do: true

  defp next_part([], _, _, _, _, _), do: nil

  defp next_part([{from, to} | rest], snapshot, files, schema, {rows, bytes} = limits, disjoint?) do
    # The tables of the part before are small terms that hold much native memory.
    :erlang.garbage_collect()

    case read_part(files, snapshot, schema, from, to, rows, bytes, []) do
      {:ok, []} ->
        {[], rest}

      {:ok, tables} ->
        {[tables |> Adapter.sort_together(ordered?: disjoint?) |> ok!()], rest}

      :too_large when to - from > 1 ->
        middle = from + div(to - from, 2)

        next_part(
          [{from, middle}, {middle, to} | rest],
          snapshot,
          files,
          schema,
          limits,
          disjoint?
        )

      :too_large ->
        filter = %{from: from, to: to, tags: [], after_seq: 0}
        inputs = Enum.map(files, &elem(&1, 0))
        merge = Merge.new(snapshot, inputs, filter, Plan.whole_view(schema))
        {Merge.chunks(merge, @chunk_rows, @chunk_bytes), rest}
    end
  end

  defp read_part([], _, _, _, _, _, _, tables), do: {:ok, Enum.reverse(tables)}

  defp read_part([{%{min_ts: first, max_ts: last}, _} | files], s, schema, from, to, r, b, tables)
       when last < from or first >= to,
       do: read_part(files, s, schema, from, to, r, b, tables)

  defp read_part([{input, file} | files], snapshot, schema, from, to, rows, bytes, tables) do
    whole? = from <= input.min_ts and to > input.max_ts
    range = if whole?, do: nil, else: {from, to}

    case Adapter.table(file, schema, range, rows, bytes) do
      {:ok, table, count, size} ->
        tables = if count > 0, do: [table | tables], else: tables
        read_part(files, snapshot, schema, from, to, rows - count, bytes - size, tables)

      :too_large ->
        :too_large

      error ->
        error |> Snapshot.in_segment(snapshot, input) |> ok!()
    end
  end

  defp ok!({:ok, value}), do: value
  defp ok!(error), do: throw({:merge, error})

  # No point is lost, so the merged table has the values of all.
  defp tag_sets(snapshot, inputs, schema) do
    sets =
      for input <- inputs do
        known = Snapshot.schema(snapshot, input).tags

        # A table from before there were sets has an empty list.
        sets =
          if length(input.tag_sets) == length(known),
            do: input.tag_sets,
            else: Enum.map(known, fn _ -> nil end)

        # Without a value of the tags that came later.
        sets ++ Enum.map(Enum.drop(schema.tags, length(known)), fn _ -> [] end)
      end

    Enum.zip_with(sets, fn sets ->
      Enum.reduce(sets, [], &if(&1 && &2, do: Adapter.add_values(&1, &2)))
    end)
  end

  defp same(segment, inputs) do
    expected = %{
      rows: inputs |> Enum.map(& &1.rows) |> Enum.sum(),
      min_ts: inputs |> Enum.map(& &1.min_ts) |> Enum.min(),
      max_ts: inputs |> Enum.map(& &1.max_ts) |> Enum.max(),
      min_seq: inputs |> Enum.map(& &1.min_seq) |> Enum.min(),
      max_seq: inputs |> Enum.map(& &1.max_seq) |> Enum.max()
    }

    written = Map.take(segment, Map.keys(expected))

    if written == expected,
      do: :ok,
      else: {:error, {:segment_mismatch, %{expected: expected, written: written}}}
  end

  @doc "Refuses work that would fill the disk. Without an answer from the system it goes ahead."
  def enough_space(root, need) do
    case Disk.free_bytes(root) do
      {:ok, free} when free < need -> {:error, {:no_space, %{needed: need, free: free}}}
      _ -> :ok
    end
  end
end

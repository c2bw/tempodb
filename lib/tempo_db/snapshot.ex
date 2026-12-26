defmodule TempoDB.Snapshot do
  @moduledoc false
  # A consistent view of one instance, lent to the calling process: files, and buffers with the
  # highest sequence that counts. The coordinator keeps both until the lease ends.
  #
  # Native handles and counters are kept in the process dictionary under the lease, so that they
  # close whatever way a query ends, and so that queries of one process can overlap.

  alias TempoDB.{Client, Options, Plan, Rollup, Schema, Segment}
  alias TempoDB.Storage.Layout
  alias TempoDB.Storage.Vortex, as: Adapter

  @counters %{segments_opened: 0, batches_read: 0, rows_read: 0, rollup: nil}
  @first_time Plan.first_time()
  @max_cached_handles 128

  @doc "Runs a function with a snapshot, and gives it back afterwards."
  def with_lease(context, request, fun) do
    with {:ok, snapshot} <- take(context, request) do
      try do
        fun.(snapshot)
      after
        release(snapshot)
      end
    end
  end

  @doc "The same for a worker of the instance, whose files nobody deletes meanwhile."
  def with_local(source, max_open, fun) do
    lease = make_ref()
    Process.put(key(lease), {[], @counters})

    try do
      fun.(
        Map.merge(source, %{lease: lease, readers: 1, options: %{max_open_segments: max_open}})
      )
    after
      close_all(lease)
    end
  end

  def take(%{epoch: epoch_table, seq_ref: seq_ref, lent: lent} = context, {:snapshot, plan}) do
    lease = make_ref()
    take_lock_free(context, epoch_table, seq_ref, lent, plan, lease)
  end

  def take(context, request) do
    lease = make_ref()

    case Client.call(context, {request, lease}) do
      {:ok, snapshot} ->
        Process.put(key(lease), {[], @counters})
        {:ok, Map.merge(snapshot, %{options: context.options, lease: lease, owner: context.pid})}

      {:error, {:unknown_outcome, _}} = error ->
        # The lease may come after we stopped waiting for it.
        GenServer.cast(context.pid, {:release, lease})
        error

      error ->
        error
    end
  end

  defp take_lock_free(context, epoch_table, seq_ref, lent, plan, lease) do
    if :atomics.get(seq_ref, 2) == 1 do
      {:error, :closed}
    else
      readers = :atomics.add_get(seq_ref, 3, 1)

      if readers > context.options.max_readers do
        :atomics.sub(seq_ref, 3, 1)
        {:error, :busy}
      else
        case seqlock_read(context, epoch_table, seq_ref, lent, plan, lease, readers) do
          {:ok, snapshot} ->
            Process.put(key(lease), {[], @counters})
            {:ok, snapshot}

          error ->
            error
        end
      end
    end
  rescue
    ArgumentError -> {:error, :closed}
  end

  defp seqlock_read(context, epoch_table, seq_ref, lent, plan, lease, readers) do
    case :ets.lookup(epoch_table, :current) do
      [{:current, e1}] ->
        if :atomics.get(seq_ref, 2) == 1 do
          drop_lock_free_lease(lent, seq_ref, lease)
          {:error, :closed}
        else
          tables_pinned =
            if e1.frozen, do: [e1.active_table, elem(e1.frozen, 0)], else: [e1.active_table]

          deadline =
            case context.options.max_read_time do
              :infinity -> :infinity
              ms -> System.monotonic_time(:millisecond) + ms
            end

          :ets.insert(lent, {lease, self(), e1.generation, tables_pinned, deadline})
          seq = :atomics.get(seq_ref, 1)

          case :ets.lookup(epoch_table, :current) do
            [{:current, %{epoch: epoch}}] when epoch == e1.epoch ->
              if :atomics.get(seq_ref, 2) == 1 do
                drop_lock_free_lease(lent, seq_ref, lease)
                {:error, :closed}
              else
                build_lock_free_snapshot(context, seq_ref, lent, e1, seq, plan, lease, readers)
              end

            [{:current, _}] ->
              seqlock_read(context, epoch_table, seq_ref, lent, plan, lease, readers)

            [] ->
              drop_lock_free_lease(lent, seq_ref, lease)
              {:error, :closed}
          end
        end

      [] ->
        :atomics.sub(seq_ref, 3, 1)
        {:error, :closed}
    end
  end

  defp drop_lock_free_lease(lent, seq_ref, lease) do
    if :ets.take(lent, lease) != [] do
      :atomics.sub(seq_ref, 3, 1)
    else
      :atomics.sub(seq_ref, 3, 1)
    end
  rescue
    ArgumentError -> :ok
  end

  defp build_lock_free_snapshot(context, seq_ref, lent, e, seq, plan, lease, readers) do
    case Map.fetch(e.ids, plan.measurement) do
      {:ok, id} ->
        options = context.options
        floor = local_floor(e.floors[id], options, plan.measurement)

        rollups =
          if plan.aggregates do
            e.rollups_by_id
            |> Map.get(id, [])
            |> Enum.map(&local_rollup_floor(&1, e.rollup_options, options, plan.measurement))
          else
            []
          end

        from = if rollups == [], do: max(plan.from, floor), else: plan.from
        all = Map.get(e.segments, id, [])
        schemas = Map.fetch!(e.versions_by_id, id)

        segments =
          Enum.filter(all, fn s ->
            s.max_ts >= from and s.min_ts < plan.to and
              not Segment.excludes?(s, Map.fetch!(schemas, s.schema_version).tags, plan.tags)
          end)

        {tables, caches} =
          case e.frozen do
            nil ->
              {[{e.active_table, seq}], %{e.active_table => e.active_cache}}

            {f_table, f_cache, f_seq} ->
              {[{e.active_table, seq}, {f_table, f_seq}],
               %{e.active_table => e.active_cache, f_table => f_cache}}
          end

        {:ok,
         %{
           schema: Map.fetch!(e.schemas, id),
           schemas: schemas,
           floor: floor,
           rollups: rollups,
           rollup_files: Rollup.tables(e.rollup_files, rollups),
           rollup_index: e.rollup_files,
           considered: length(all),
           segments: segments,
           root: e.root,
           verified: e.verified,
           last: e.last,
           handles: e.handles,
           lent: lent,
           tables: tables,
           caches: caches,
           readers: readers,
           options: options,
           lease: lease,
           owner: context.pid,
           seq_ref: seq_ref,
           lock_free?: true
         }}

      :error ->
        if :ets.take(lent, lease) != [], do: :atomics.sub(seq_ref, 3, 1)
        {:error, :unknown_measurement}
    end
  end

  defp local_floor(known, options, measurement) do
    known = known || @first_time

    case Options.retention(options, measurement) do
      :infinity -> known
      length -> max(known, options.clock.() - length)
    end
  end

  defp local_rollup_floor(rollup, rollup_options, options, measurement) do
    case Map.get(rollup_options, {measurement, rollup.window}) do
      %{retention: length} when is_integer(length) ->
        floor = Rollup.round_up(options.clock.() - length, rollup.window)
        %{rollup | floor: max(rollup.floor, floor)}

      _ ->
        rollup
    end
  end

  def release(%{lease: lease, owner: owner, lock_free?: true, lent: lent, seq_ref: seq_ref}) do
    close_all(lease)

    try do
      if :ets.take(lent, lease) != [] do
        :atomics.sub(seq_ref, 3, 1)
      end

      if :atomics.get(seq_ref, 4) == 1 do
        GenServer.cast(owner, :reclaim)
      end
    rescue
      ArgumentError -> :ok
    end

    :ok
  end

  def release(%{lease: lease, owner: owner}) do
    close_all(lease)
    GenServer.cast(owner, {:release, lease})
  end

  defp close_all(lease) do
    {handles, _} = Process.delete(key(lease)) || {[], nil}
    Enum.each(handles, &Adapter.close/1)
  end

  @doc """
  Explains an error. When the instance took the snapshot back, tables and files may be gone, and
  that is no damage.
  """
  def explain({:error, _} = error, snapshot) do
    if :ets.member(snapshot.lent, snapshot.lease), do: error, else: {:error, :snapshot_expired}
  rescue
    ArgumentError -> {:error, :closed}
  end

  def explain(result, _), do: result

  @doc "Remembers a native handle, given as the result that brought it."
  def opened({:ok, handle} = result, %{lease: lease}) do
    {handles, counters} = Process.get(key(lease))
    Process.put(key(lease), {[handle | handles], counters})
    result
  end

  def opened(error, _), do: error

  def close(%{lease: lease}, handle) do
    {handles, counters} = Process.get(key(lease))

    if handle in handles do
      Process.put(key(lease), {List.delete(handles, handle), counters})
      Adapter.close(handle)
    else
      :ok
    end
  end

  def count(%{lease: lease}, counter, by \\ 1) do
    {handles, counters} = Process.get(key(lease))
    Process.put(key(lease), {handles, Map.update!(counters, counter, &(&1 + by))})
  end

  @doc """
  Runs a function in another process than the one with the snapshot. It gets handles and counters
  of its own. Returns `{result, counters}`, for `add_counters/2` in the first process.
  """
  def apart(%{lease: lease} = snapshot, fun) do
    Process.put(key(lease), {[], @counters})

    try do
      result = fun.()
      {result, counters(snapshot)}
    after
      close_all(lease)
    end
  end

  @doc """
  Returns a stream with the results of a function for each of `wanted`, in their order. Up to `at_once`
  run at the same time, each in a process that is linked to this one, see `apart/2`.
  """
  def read_all(snapshot, wanted, at_once, read) do
    if at_once == 1 or match?([_], wanted) do
      Stream.map(wanted, read)
    else
      wanted
      |> Task.async_stream(&apart(snapshot, fn -> read.(&1) end),
        max_concurrency: at_once,
        timeout: :infinity
      )
      |> Stream.map(fn {:ok, {result, counters}} ->
        add_counters(snapshot, counters)
        result
      end)
    end
  end

  # So many points in memory are worth another process.
  @apart_rows 1_000

  def much_in_memory?(snapshot) do
    Enum.any?(snapshot.tables, fn {table, _} ->
      size = :ets.info(table, :size)
      is_integer(size) and size >= @apart_rows
    end)
  end

  def add_counters(snapshot, counters) do
    for {name, by} when is_integer(by) and by > 0 <- counters, do: count(snapshot, name, by)
    :ok
  end

  @doc "Sets a value among the counters."
  def note(%{lease: lease}, name, value) do
    {handles, counters} = Process.get(key(lease))
    Process.put(key(lease), {handles, Map.put(counters, name, value)})
  end

  def counters(%{lease: lease}), do: lease |> key() |> Process.get() |> elem(1)

  defp key(lease), do: {__MODULE__, lease}

  @doc """
  Opens a table of the snapshot, after comparing it with its checksum if nobody has. One that is
  read in parts counts once, with `first?`.
  """
  def open(snapshot, segment, first? \\ true) do
    if first?, do: count(snapshot, :segments_opened)

    # Cache in-memory packed Vortex.File handles (e.g. rollup tables) — zero OS file descriptors.
    if segment.pack != nil do
      case cached_handle(snapshot, segment.id) do
        {:ok, file} ->
          {:ok, file}

        :miss ->
          with {:ok, source} <- source(snapshot, segment) do
            case Adapter.open(source, schema(snapshot, segment)) do
              {:error, {:corrupt_segment, %{reason: reason}}} ->
                corrupt(snapshot, segment, reason)

              {:ok, file} ->
                cache_or_track(snapshot, segment.id, file)

              error ->
                error
            end
          end
      end
    else
      with {:ok, source} <- source(snapshot, segment) do
        case Adapter.open(source, schema(snapshot, segment)) do
          {:error, {:corrupt_segment, %{reason: reason}}} -> corrupt(snapshot, segment, reason)
          result -> opened(result, snapshot)
        end
      end
    end
  end

  defp cached_handle(%{handles: table}, id) when table != nil do
    case :ets.lookup(table, id) do
      [{_, file}] -> {:ok, file}
      [] -> :miss
    end
  rescue
    ArgumentError -> :miss
  end

  defp cached_handle(_, _), do: :miss

  defp cache_or_track(%{handles: table} = snapshot, id, file) when table != nil do
    try do
      if :ets.info(table, :size) >= @max_cached_handles do
        :ets.delete_all_objects(table)
      end

      if :ets.insert_new(table, {id, file}) do
        {:ok, file}
      else
        case :ets.lookup(table, id) do
          [{_, existing}] ->
            Adapter.close(file)
            {:ok, existing}

          [] ->
            opened({:ok, file}, snapshot)
        end
      end
    rescue
      ArgumentError -> opened({:ok, file}, snapshot)
    end
  end

  defp cache_or_track(snapshot, _id, file), do: opened({:ok, file}, snapshot)

  @doc "The schema that a file was written with."
  def schema(snapshot, %{rollup_id: 0} = segment),
    do: Map.fetch!(snapshot.schemas, segment.schema_version)

  def schema(snapshot, segment),
    do: Rollup.schema(Map.fetch!(snapshot.schemas, segment.schema_version))

  def excludes?(snapshot, segment, tags),
    do: Segment.excludes?(segment, schema(snapshot, segment).tags, tags)

  # The checksum of a table is compared once per instance, before the first use of its data.
  defp source(snapshot, segment) do
    known? = :ets.member(snapshot.verified, segment.id)

    with {:ok, source} <- Segment.source(snapshot.root, segment, not known?) do
      if not known?, do: :ets.insert(snapshot.verified, {segment.id})
      {:ok, source}
    end
  rescue
    ArgumentError -> {:error, :closed}
  end

  # Every so many rows of a file, the time of one is kept in memory.
  @step 2048
  # Larger files have none, so that it takes little time and at most 64 KiB.
  @indexed 16_000_000

  @doc """
  Between which rows of an open file the times of a range are, as `{:ok, {first, last + 1}}`. There can be up to
  #{@step} others at each end. For very large files it is `:unknown`.
  """
  def between(_, segment, _, from, to) when from <= segment.min_ts and to > segment.max_ts,
    do: {:ok, {0, segment.rows}}

  def between(_, %{rows: rows}, _, _, _) when rows <= @step, do: {:ok, {0, rows}}
  def between(_, %{rows: rows}, _, _, _) when rows > @indexed, do: :unknown

  def between(snapshot, segment, file, from, to) do
    with {:ok, times} <- times(snapshot, segment, file) do
      low = max(before(times, from, 0, tuple_size(times)) - 1, 0)
      high = before(times, to, 0, tuple_size(times))
      {:ok, {low * @step, min(high * @step, segment.rows)}}
    end
  end

  # How many of some ordered times are before another one.
  defp before(_, _, low, low), do: low

  defp before(times, time, low, high) do
    middle = div(low + high, 2)

    if elem(times, middle) < time,
      do: before(times, time, middle + 1, high),
      else: before(times, time, low, middle)
  end

  defp times(%{verified: table}, segment, file) do
    key = {:times, segment.id}

    case :ets.lookup(table, key) do
      [{_, times}] ->
        {:ok, times}

      [] ->
        with {:ok, times} <- Adapter.times(file, segment.rows, @step) do
          times = List.to_tuple(times)
          :ets.insert(table, {key, times})
          {:ok, times}
        end
    end
  rescue
    ArgumentError -> {:error, :closed}
  end

  # For the last points that were asked for. They are few and small, so this is 5 MiB at most.
  @remembered 4096
  @remembered_bytes 1024

  @doc """
  The last row of a file that a question wants, if it was asked before: `{:ok, row}`, `{:ok, nil}` if there is
  none, or `:unknown`. Files do not change, so this holds as long as the file counts.
  """
  def recall(%{last: table}, segment, question) do
    case :ets.lookup(table, {segment.id, question}) do
      [{_, row}] -> {:ok, row}
      [] -> :unknown
    end
  rescue
    ArgumentError -> :unknown
  end

  def remember(%{last: table}, segment, question, row) do
    if row == nil or Schema.row_bytes(row) <= @remembered_bytes do
      if :ets.info(table, :size) >= @remembered, do: :ets.delete_all_objects(table)
      :ets.insert(table, {{segment.id, question}, own(row)})
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  # Texts can be parts of a larger binary, which would stay in memory with them.
  defp own(nil), do: nil
  defp own({key, tags, fields}), do: {key, own_values(tags), own_values(fields)}

  defp own_values(values) do
    values
    |> Tuple.to_list()
    |> Enum.map(&if(is_binary(&1), do: :binary.copy(&1), else: &1))
    |> List.to_tuple()
  end

  @doc "Names the file in an error of Vortex."
  def in_segment({:error, {:vortex, details}}, snapshot, segment) do
    path = Layout.segment(snapshot.root, segment)
    Segment.corrupt(segment, path, {:vortex, Map.take(details, [:code, :operation])})
  end

  def in_segment(result, _, _), do: result

  def corrupt(snapshot, segment, reason),
    do: Segment.corrupt(segment, Layout.segment(snapshot.root, segment), reason)
end

defmodule TempoDB.Coordinator do
  @moduledoc false
  # The one process that owns an instance: the lock, the log, the buffers and the manifest. It
  # alone accepts points and commits checkpoints. Workers write files that nobody sees yet, and
  # queries read in the processes that ask.

  use GenServer
  require Logger

  alias TempoDB.{
    Buffer,
    Catalog,
    Compaction,
    Native,
    OpenFiles,
    Options,
    Plan,
    Rollup,
    Schema,
    Segment,
    Telemetry
  }

  alias TempoDB.Storage.{Checkpoint, Codec, Disk, Layout, Lock, Manifest, Recovery, Tables, WAL}
  alias TempoDB.Storage.Vortex, as: Adapter

  @max_backoff 30_000
  @sweep 5_000
  # A group of writes takes no more along once its frames have this size.
  @group_bytes 1024 * 1024
  @first_time Plan.first_time()
  # A supervisor waits 5 seconds for this process.
  @end_commit 4_000
  # In words. Below twice of this it is not worth a collection.
  @small_heap 1024 * 1024
  # Where the rows begin in a payload with no new schemas.
  @no_schemas 2

  def start_link({options, kind}) do
    name = if options.name, do: [name: options.name], else: []

    case GenServer.start_link(__MODULE__, {options, kind}, name) do
      {:error, {:shutdown, reason}} -> {:error, reason}
      result -> result
    end
  end

  ## Start

  @impl true
  def init({options, kind}) do
    Process.flag(:trap_exit, true)
    disk = %Disk{hook: options.fault_hook}

    with {:ok, _version} <- Adapter.available(),
         :ok <- Native.available(),
         {:ok, root} <- Layout.real_path(options.path),
         :ok <- Layout.create_root(disk, root),
         {:ok, filesystem} <- Layout.filesystem(root),
         # Before the lock, so that a directory that is not ours gets no LOCK file.
         {:ok, _} <- Layout.classify(root),
         {:ok, lock} <- Lock.acquire(Layout.lock(root), options.lock_timeout) do
      case recover(disk, root, options) do
        {:ok, recovered} ->
          {:ok, started(recovered, disk, root, options, kind, lock, filesystem)}

        {:error, reason} ->
          Lock.release(lock)
          {:stop, {:shutdown, reason}}
      end
    else
      {:error, reason} -> {:stop, {:shutdown, reason}}
    end
  end

  defp recover(disk, root, options) do
    started = System.monotonic_time()

    with {:ok, kind} <- Layout.classify(root),
         :ok <- if(kind == :empty, do: Recovery.create(disk, root), else: :ok),
         {:ok, %{report: report}} = recovered <- Recovery.run(disk, root, options) do
      counts = Map.take(report, [:replayed_points, :replayed_batches])
      discarded = if report.discarded_tail, do: report.discarded_tail.bytes, else: 0
      more = %{duration: Telemetry.since(started), discarded_bytes: discarded}
      Telemetry.emit(options, [:recovery, :stop], Map.merge(counts, more))
      recovered
    end
  end

  defp started(recovered, disk, root, options, kind, lock, filesystem) do
    {:ok, workers} = Task.Supervisor.start_link()
    slots = :ets.new(:slots, [:set, :public])
    verified = :ets.new(:verified, [:set, :public, read_concurrency: true])
    # The last points that were asked for, see TempoDB.Snapshot.
    last = :ets.new(:last, [:set, :public, read_concurrency: true])

    # Open handles of tables in packs, closed when obsolete and unpinned, and of files that nobody reads.
    handles = :ets.new(:handles, [:set, :public, read_concurrency: true])
    open_files = OpenFiles.new()
    # Published immutable view for lock-free reader snapshots.
    epoch = Catalog.new()
    # The leases that count, for readers that want to know why something is gone.
    lent = :ets.new(:lent, [:set, :public, read_concurrency: true, write_concurrency: true])
    buffered = :atomics.new(1, [])
    # 1: committed_seq, 2: closing (0/1), 3: active_readers, 4: needs_reclaim (0/1)
    seq_ref = :atomics.new(4, signed: false)
    :atomics.put(seq_ref, 1, recovered.last_seq)

    context = %{
      pid: self(),
      options: options,
      slots: slots,
      buffered: buffered,
      epoch: epoch,
      seq_ref: seq_ref,
      lent: lent
    }

    {:ok, _} = Registry.register(TempoDB.Registry, self(), context)
    Process.send_after(self(), :sweep, @sweep)
    send(self(), :maintenance_due)

    tail = recovered.report.discarded_tail
    if tail, do: Logger.warning("TempoDB discarded an unfinished write: #{inspect(tail)}")

    %{
      options: options,
      kind: kind,
      disk: disk,
      root: root,
      filesystem: filesystem,
      lock: lock,
      workers: workers,
      slots: slots,
      verified: verified,
      last: last,
      handles: handles,
      open_files: open_files,
      epoch_table: epoch,
      epoch: 0,
      # The rows of the last publication, see TempoDB.Catalog.
      published: %{},
      live_heap: 0,
      lent: lent,
      buffered: buffered,
      seq_ref: seq_ref,
      manifest: recovered.manifest,
      # Files with points by measurement ID, the same as in the manifest.
      segments: raw_segments(recovered.manifest),
      # Rollups with their floors, and their files by rollup and day.
      rollups: recovered.manifest.rollups,
      rollup_files: Rollup.index(recovered.manifest.segments),
      drops: [],
      # The newest schemas by ID, all by ID and version, and IDs by measurement. They include
      # what is only in the log yet.
      schemas: recovered.schemas,
      versions: recovered.versions,
      ids: Map.new(recovered.schemas, fn {id, schema} -> {schema.measurement, id} end),
      last_seq: recovered.last_seq,
      active: recovered.buffer,
      # The sealed buffer with its job, while a flush is under way or waits for its next try.
      frozen: nil,
      # Buffers that are in segments by now, and that queries still read.
      retired: [],
      floors: recovered.manifest.floors,
      # Files that no manifest names, each with the first generation without it.
      obsolete: [],
      retired_handles: [],
      synced_dirs: MapSet.new(),
      # The commit that is under way, and the flush or job that waits for its end.
      commit: nil,
      queue: [],
      # The maintenance that is under way, who waits for its end, and whether it failed lately.
      job: nil,
      maintainers: [],
      expirers: [],
      paused: false,
      wal: recovered.wal,
      broken_wal: nil,
      wal_attempt: 0,
      logs: recovered.logs,
      waiters: [],
      flush_due: false,
      leases: %{},
      problems: %{},
      closing: nil,
      recovery: recovered.report
    }
    |> reclaim_logs()
    |> arm_timer(0)
    |> maybe_flush()
    |> publish_epoch()
    |> publish_usage()
  end

  ## Requests

  @impl true
  def handle_call({:request, key, request}, from, state) do
    :ets.delete(state.slots, key)

    if state.closing do
      {:reply, {:error, :closed}, state}
    else
      state |> request(request, from) |> after_request()
    end
  end

  defp after_request({:reply, reply, state}), do: {:reply, reply, publish_usage(state)}
  defp after_request({:noreply, state}), do: noreply(state)

  defp request(%{wal: nil} = state, {:write, _, _}, _from),
    do: {:reply, unavailable(state.problems[:log]), state}

  defp request(%{wal: nil} = state, {:write_fitted, _, _, _, _, _}, _from),
    do: {:reply, unavailable(state.problems[:log]), state}

  defp request(state, {:write, points, bytes}, from),
    do: {:noreply, state |> gather({:normal, from, points, bytes}) |> commit_group(state)}

  defp request(state, {:write_fitted, versions, count, bytes, payload, min_ts}, from) do
    write = {:fitted, from, versions, count, bytes, payload, min_ts}
    {:noreply, state |> gather(write) |> commit_group(state)}
  end

  defp request(state, {{:snapshot, plan}, lease}, {pid, _}) do
    case Map.fetch(state.ids, plan.measurement) do
      {:ok, id} ->
        state = state |> advance_floor(plan.measurement, id) |> advance_rollups(id)
        floor = state.floors[id] || @first_time

        rollups =
          if plan.aggregates, do: Enum.filter(state.rollups, &(&1.measurement_id == id)), else: []

        # A rollup may still lack points that have expired.
        from = if rollups == [], do: max(plan.from, floor), else: plan.from
        all = Map.get(state.segments, id, [])

        snapshot = %{
          schema: state.schemas[id],
          schemas: versions(state.versions, id),
          floor: floor,
          rollups: rollups,
          rollup_files: Rollup.tables(state.rollup_files, rollups),
          considered: length(all),
          segments:
            Enum.filter(all, fn s ->
              s.max_ts >= from and s.min_ts < plan.to and
                not Segment.excludes?(s, state.versions[{id, s.schema_version}].tags, plan.tags)
            end)
        }

        grant(state, lease, pid, snapshot, state.options.max_read_time)

      :error ->
        {:reply, {:error, :unknown_measurement}, state}
    end
  end

  defp request(state, {:verify, lease}, {pid, _}),
    do:
      grant(
        state,
        lease,
        pid,
        %{schemas: state.versions, segments: state.manifest.segments},
        :infinity
      )

  defp request(state, {:backup, lease}, {pid, _}),
    do: grant(state, lease, pid, %{manifest: state.manifest}, :infinity)

  defp request(state, {:drop_rollup, name, window}, from) do
    id = state.ids[name]

    cond do
      Enum.any?(state.options.rollups, &(&1.measurement == name and &1.window == window)) ->
        {:reply, Options.invalid(:rollups, "no such rollup, before it can be dropped"), state}

      rollup = Enum.find(state.rollups, &(&1.measurement_id == id and &1.window == window)) ->
        send(self(), :maintain)
        {:noreply, %{state | drops: [{from, rollup.id} | state.drops]}}

      true ->
        {:reply, {:error, :unknown_rollup}, state}
    end
  end

  defp request(state, :maintain, from) do
    send(self(), :maintain)
    {:noreply, %{state | maintainers: [from | state.maintainers]}}
  end

  defp request(state, :expire, from) do
    send(self(), :maintain)
    {:noreply, %{state | expirers: [from | state.expirers]}}
  end

  defp request(state, :flush, from) do
    cond do
      state.last_seq == state.manifest.checkpoint ->
        {:reply, :ok, state}

      state.wal == nil ->
        {:reply, unavailable(state.problems[:log]), state}

      true ->
        waiters = [{from, state.last_seq} | state.waiters]
        {:noreply, start_flush(%{state | waiters: waiters})}
    end
  end

  defp request(state, :info, _from), do: {:reply, {:ok, describe(state)}, state}

  defp request(%{kind: :supervised} = state, :close, _from),
    do: {:reply, {:error, :supervised}, state}

  defp request(state, :close, from) do
    :atomics.put(state.seq_ref, 2, 1)
    :atomics.put(state.seq_ref, 4, 1)
    timer = Process.send_after(self(), :drain_timeout, state.options.close_timeout)
    closing = %{from: from, timer: timer, drained: :waiting, flushed: :waiting}
    waiting = state.maintainers ++ state.expirers ++ Enum.map(state.drops, &elem(&1, 0))
    Enum.each(waiting, &GenServer.reply(&1, {:error, :closed}))
    state = sweep_lent(state)
    if active_lease_count(state) > 0, do: Process.send_after(self(), :reclaim_tick, 50)
    {:noreply, close_step(%{state | closing: closing, maintainers: [], expirers: [], drops: []})}
  end

  ## Writes

  # The writes that wait already share one append and one sync with the first. Nothing of the state
  # changes, and nobody gets an answer, before that sync. `state` in a group is what would hold
  # after it, so that each write builds on the ones before.
  defp gather(state, write) do
    group = %{state: state, frames: [], size: 0, rows: [], bytes: 0, taken: [], refused: []}
    write |> join(group) |> more(state.options.max_pending_requests)
  end

  defp more(%{size: size} = group, left) when size >= @group_bytes or left <= 1, do: group

  defp more(group, left) do
    # A GenServer has no call of its own for this. The first pattern is what GenServer.call sends.
    receive do
      {:"$gen_call", from, {:request, key, {:write, points, bytes}}} ->
        :ets.delete(group.state.slots, key)
        {:normal, from, points, bytes} |> join(group) |> more(left - 1)

      {:"$gen_call", from,
       {:request, key, {:write_fitted, versions, count, bytes, payload, min_ts}}} ->
        :ets.delete(group.state.slots, key)

        {:fitted, from, versions, count, bytes, payload, min_ts}
        |> join(group)
        |> more(left - 1)
    after
      0 -> group
    end
  end

  defp join({:normal, from, points, bytes}, %{state: state} = group) do
    with {:ok, batch} <- prepare(points, state),
         {payload, at} = WAL.payload(batch.new, batch.rows),
         first_seq = state.last_seq + 1,
         size = WAL.overhead() + byte_size(payload),
         :ok <- check_frame_size(size, state.options),
         :ok <- room(batch.count, bytes, state) do
      state = accept(state, batch, bytes)
      # `floors` has the IDs of all measurements in the batch.
      schemas = Map.take(state.schemas, Map.keys(batch.floors))

      %{
        group
        | state: state,
          frames: [WAL.seal_payload(first_seq, batch.count, payload) | group.frames],
          size: group.size + size,
          rows: [{rows_of(payload, at), batch.count, first_seq, schemas, bytes} | group.rows],
          bytes: group.bytes + bytes,
          taken: [from | group.taken]
      }
    else
      error -> %{group | refused: [{from, error} | group.refused]}
    end
  end

  defp join(
         {:fitted, from, versions, count, bytes, payload, min_ts},
         %{state: state} = group
       ) do
    with :ok <- check_fitted_fresh(min_ts, versions, count, payload, state),
         {payload, at} = newest(versions, count, payload, state),
         first_seq = state.last_seq + 1,
         size = WAL.overhead() + byte_size(payload),
         :ok <- check_frame_size(size, state.options),
         :ok <- room(count, bytes, state) do
      schemas = Map.take(state.schemas, Map.keys(versions))

      next_state = %{
        state
        | last_seq: state.last_seq + count,
          active: %{
            state.active
            | rows: state.active.rows + count,
              bytes: state.active.bytes + bytes
          }
      }

      %{
        group
        | state: next_state,
          frames: [WAL.seal_payload(first_seq, count, payload) | group.frames],
          size: group.size + size,
          rows: [{rows_of(payload, at), count, first_seq, schemas, bytes} | group.rows],
          bytes: group.bytes + bytes,
          taken: [from | group.taken]
      }
    else
      error -> %{group | refused: [{from, error} | group.refused]}
    end
  end

  defp check_fitted_fresh(min_ts, versions, count, payload, state) do
    Enum.reduce_while(min_ts, :ok, fn {id, min_time}, :ok ->
      schema = Map.fetch!(state.schemas, id)
      floor = floor(state, schema.measurement, id)

      if min_time >= floor do
        {:cont, :ok}
      else
        index =
          versions
          |> decode(count, payload, state)
          |> Enum.find_index(fn {of, {{time, _}, _, _}} -> of == id and time < floor end)

        {:halt,
         {:error,
          {:expired,
           %{
             measurement: schema.measurement,
             before: DateTime.from_unix!(floor, :microsecond),
             index: index
           }}}}
      end
    end)
  end

  # The payload with all columns that its measurements have by now, and at which byte its rows begin. Mostly that is what
  # the caller made. But a schema can have got more columns since the caller looked at it.
  defp newest(versions, count, payload, state) do
    if Enum.all?(versions, fn {id, version} -> state.schemas[id].version == version end) do
      {payload, @no_schemas}
    else
      rows =
        for {id, row} <- decode(versions, count, payload, state),
            do: {id, Schema.pad(row, Map.fetch!(state.schemas, id))}

      WAL.payload([], rows)
    end
  end

  # The rows of a payload that a caller made with these versions of the schemas.
  defp decode(versions, count, payload, state) do
    schemas = Map.new(versions, fn {id, _} = key -> {id, Map.fetch!(state.versions, key)} end)
    rows = rows_of(payload, @no_schemas)
    {:ok, rows} = Codec.run(fn -> Codec.take_rows(rows, state.last_seq + 1, count, schemas) end)
    rows
  end

  defp rows_of(payload, at), do: binary_part(payload, at, byte_size(payload) - at)

  defp check_frame_size(size, options) do
    if size <= options.max_batch_bytes,
      do: :ok,
      else: too_large(:max_batch_bytes, options.max_batch_bytes)
  end

  defp accept(state, batch, bytes) do
    %{
      state
      | last_seq: batch.seq,
        schemas: Map.merge(state.schemas, Map.new(batch.new, &{&1.id, &1})),
        versions: Map.merge(state.versions, Map.new(batch.new, &{{&1.id, &1.version}, &1})),
        ids: Map.merge(state.ids, Map.new(batch.new, &{&1.measurement, &1.id})),
        # Only the counts. The table gets its rows after the sync.
        active: %{
          state.active
          | rows: state.active.rows + batch.count,
            bytes: state.active.bytes + bytes
        }
    }
  end

  # Works out schemas, sequence numbers and rows without changing the state.
  defp prepare(points, state) do
    start = %{changed: %{}, ids: %{}, floors: %{}, rows: [], count: 0, seq: state.last_seq}

    points
    |> Enum.reduce_while(start, fn {measurement, time, _, _} = point, batch ->
      with {:ok, schema, batch} <- schema(measurement, point, batch, state),
           {:ok, batch} <- fresh(measurement, schema.id, time, batch, state),
           {:ok, fitted, tags, fields} <- Schema.fit(schema, point, state.options) do
        batch = change(batch, schema, fitted)
        seq = batch.seq + 1
        row = {schema.id, {{time, seq}, tags, fields}}
        {:cont, %{batch | rows: [row | batch.rows], count: batch.count + 1, seq: seq}}
      else
        {:error, {code, context}} ->
          {:halt, {:error, {code, Map.put(context, :index, batch.count)}}}
      end
    end)
    |> case do
      {:error, _} = error ->
        error

      batch ->
        {:ok, batch |> Map.put(:new, changes(batch)) |> Map.update!(:rows, &Enum.reverse/1)}
    end
  end

  defp changes(batch), do: batch.changed |> Map.values() |> Enum.sort_by(& &1.id)

  defp change(batch, schema, schema), do: batch

  # One batch makes at most one new version of a schema.
  defp change(batch, old, new) do
    version = if is_map_key(batch.changed, old.id), do: old.version, else: new.version
    %{batch | changed: Map.put(batch.changed, old.id, %{new | version: version})}
  end

  # Refuses points that would have expired already.
  defp fresh(measurement, id, time, batch, state) do
    {floor, batch} =
      case batch.floors do
        %{^id => floor} ->
          {floor, batch}

        floors ->
          floor = floor(state, measurement, id)
          {floor, %{batch | floors: Map.put(floors, id, floor)}}
      end

    if time >= floor,
      do: {:ok, batch},
      else:
        {:error,
         {:expired, %{measurement: measurement, before: DateTime.from_unix!(floor, :microsecond)}}}
  end

  defp schema(measurement, point, batch, state) do
    case {state.ids, batch.ids} do
      {%{^measurement => id}, _} ->
        {:ok, batch.changed[id] || Map.fetch!(state.schemas, id), batch}

      {_, %{^measurement => id}} ->
        {:ok, Map.fetch!(batch.changed, id), batch}

      _ ->
        count = map_size(state.schemas) + map_size(batch.ids)

        if count >= state.options.max_measurements do
          {:error, {:limit_exceeded, %{option: :max_measurements, limit: count}}}
        else
          # IDs are never reused, so the number of schemas is also the last ID.
          with {:ok, schema} <- Schema.infer(count + 1, point) do
            ids = Map.put(batch.ids, measurement, schema.id)
            {:ok, schema, %{batch | changed: Map.put(batch.changed, schema.id, schema), ids: ids}}
          end
        end
    end
  end

  defp too_large(option, limit),
    do: {:error, {:batch_too_large, %{option: option, limit: limit}}}

  # What the points of a group take besides the estimate is known only once they are in the buffer. So one group can go
  # beyond the limit by that.
  defp room(rows, bytes, state) do
    {used_rows, used_bytes} = usage(state, &Buffer.memory/1)

    cond do
      # It would not fit even with nothing else in memory.
      bytes > state.options.max_buffer_bytes ->
        too_large(:max_buffer_bytes, state.options.max_buffer_bytes)

      used_rows + rows > state.options.max_buffer_rows ->
        {:error, :busy}

      used_bytes + bytes > state.options.max_buffer_bytes ->
        {:error, :busy}

      true ->
        :ok
    end
  end

  defp commit_group(%{frames: []} = group, state), do: answer(state, group)

  defp commit_group(group, state) do
    started = System.monotonic_time()
    result = WAL.append(state.disk, state.wal, Enum.reverse(group.frames), group.size)

    Telemetry.emit(
      state.options,
      [:wal, :sync],
      %{duration: Telemetry.since(started), bytes: group.size, writes: length(group.taken)},
      %{result: Telemetry.result(result)}
    )

    case result do
      {:ok, wal} ->
        active = group.rows |> runs() |> Enum.reduce(state.active, &insert/2)

        schema_changed? =
          group.state.schemas != state.schemas or group.state.floors != state.floors

        next = %{group.state | wal: wal, active: active}
        next = if schema_changed?, do: publish_epoch(next), else: next
        :atomics.put(next.seq_ref, 1, next.last_seq)

        next
        |> arm_timer(state.active.rows)
        |> maybe_flush()
        |> answer(group)

      {:error, reason} ->
        # The refused ones were compared with writes that may not exist. They are not stored.
        refused = for {from, _} <- group.refused, do: {from, unavailable(reason)}
        unknown = {:error, {:unknown_outcome, %{reason: reason}}}
        taken = for from <- group.taken, do: {from, unknown}
        state = state |> break_log(reason) |> publish_usage()
        reply_all(taken ++ refused)
        state
    end
  end

  # The rows of a group, in one piece where it is possible, as every insert has a cost of its own. They were collected from
  # the last write to the first, and their sequences follow each other.
  defp runs([last | before]) do
    {run, runs} =
      Enum.reduce(before, {[last], []}, fn {_, _, _, schemas, _} = write, {run, runs} ->
        {_, _, _, next, _} = hd(run)

        if same_versions?(schemas, next),
          do: {[put_elem(write, 3, Map.merge(next, schemas)) | run], runs},
          else: {[write], [join_rows(run) | runs]}
      end)

    [join_rows(run) | runs]
  end

  # Rows of different versions have different numbers of columns, and an insert knows only one version.
  defp same_versions?(some, others) do
    Enum.all?(some, fn {id, %{version: version}} ->
      case others do
        %{^id => %{version: other}} -> other == version
        _ -> true
      end
    end)
  end

  # The first write has the schemas of the whole run.
  defp join_rows([write]), do: write

  defp join_rows([{_, _, first_seq, schemas, _} | _] = run) do
    rows = run |> Enum.map(&elem(&1, 0)) |> IO.iodata_to_binary()
    count = run |> Enum.map(&elem(&1, 1)) |> Enum.sum()
    bytes = run |> Enum.map(&elem(&1, 4)) |> Enum.sum()
    {rows, count, first_seq, schemas, bytes}
  end

  # The payload is ours. Should the buffer still refuse it, then this ends the instance, whose log has the points.
  defp insert({rows, count, first_seq, schemas, bytes}, active) do
    {:ok, next} = Buffer.insert(active, rows, count, first_seq, schemas)

    # Callers count a point without the columns that it lacks. That is what the limits always went by.
    %{next | bytes: active.bytes + bytes}
  end

  defp answer(state, group) do
    busy? = Enum.any?(group.refused, &(elem(&1, 1) == {:error, :busy}))
    state = if(busy?, do: start_flush(state), else: state) |> publish_usage()
    reply_all(group.refused ++ for(from <- group.taken, do: {from, :ok}))
    state
  end

  # They were collected from the last to the first.
  defp reply_all(replies),
    do:
      replies |> Enum.reverse() |> Enum.each(fn {from, reply} -> GenServer.reply(from, reply) end)

  defp unavailable(reason), do: {:error, {:unavailable, %{reason: reason}}}

  # After a failed append or sync the end of the log is unknown. No write goes on until the log
  # has been cut back to its last acknowledged frame and a new one has been started.
  defp break_log(state, reason) do
    WAL.close(state.wal)
    Process.send_after(self(), :repair_log, backoff(state.wal_attempt))

    problem(
      %{state | wal: nil, broken_wal: state.wal, wal_attempt: state.wal_attempt + 1},
      :log,
      reason
    )
  end

  defp repair_log(%{broken_wal: broken} = state) do
    next = state.last_seq + 1

    with :ok <- Disk.truncate(state.disk, broken.path, broken.size),
         {:ok, wal} <- WAL.create(state.disk, state.root, state.manifest.database_id, next) do
      logs = Enum.uniq(state.logs ++ [{next, wal.path}])
      state = %{state | wal: wal, broken_wal: nil, wal_attempt: 0, logs: logs}
      state |> solved(:log) |> maybe_flush()
    else
      {:error, reason} ->
        Process.send_after(self(), :repair_log, backoff(state.wal_attempt))
        problem(%{state | wal_attempt: state.wal_attempt + 1}, :log, reason)
    end
  end

  ## Flushing

  defp arm_timer(%{options: %{flush_interval: :infinity}} = state, _before), do: state

  defp arm_timer(state, 0) when state.active.rows > 0 do
    Process.send_after(self(), {:flush_due, state.active.table}, state.options.flush_interval)
    state
  end

  defp arm_timer(state, _before), do: state

  defp maybe_flush(%{active: active, options: options} = state) do
    # Few points in each bucket take far more than the estimate. Then the limit would be reached before a flush begins.
    much? = Buffer.memory(active) >= max(options.flush_bytes, div(options.max_buffer_bytes, 2))

    if active.rows >= options.flush_rows or active.bytes >= options.flush_bytes or much? or
         state.flush_due or state.waiters != [],
       do: start_flush(state),
       else: state
  end

  # Makes sure that a flush is under way, if there is anything to flush.
  defp start_flush(%{frozen: %{task: nil}} = state), do: start_job(state)
  defp start_flush(%{frozen: %{}} = state), do: state
  defp start_flush(%{active: %{rows: 0}} = state), do: state
  defp start_flush(%{wal: nil} = state), do: state

  defp start_flush(state) do
    case next_log(state) do
      {:ok, state} ->
        frozen = %{
          buffer: state.active,
          # Later measurements are in the new log, and must not be in this checkpoint.
          schemas: state.schemas,
          versions: state.versions,
          job: nil,
          task: nil,
          started: nil,
          attempt: 0
        }

        %{state | active: Buffer.new(), frozen: frozen, flush_due: false}
        |> publish_epoch()
        |> start_job()

      {:error, reason} ->
        # The new log may exist. Points in the old one from here on would clash with it.
        state |> fail_waiters(reason) |> break_log(reason)
    end
  end

  # After a crash during a flush, recovery finds the empty log that the flush had begun. That one
  # is the next log already. Creating it again would put it in the list twice, and the first of
  # two is an old log that can be deleted.
  defp next_log(%{wal: %{first_seq: first}, last_seq: last} = state) when first == last + 1,
    do: {:ok, state}

  defp next_log(state) do
    first = state.last_seq + 1

    with {:ok, wal} <-
           WAL.create(state.disk, state.root, state.manifest.database_id, first) do
      WAL.close(state.wal)
      {:ok, %{state | wal: wal, logs: state.logs ++ [{first, wal.path}]}}
    end
  end

  defp start_job(%{frozen: frozen, disk: disk, root: root} = state) do
    job = Layout.new_id()
    database_id = state.manifest.database_id
    %{buffer: buffer, schemas: schemas} = frozen
    options = state.options
    retention = &Options.retention(options, &1)

    task =
      Task.Supervisor.async_nolink(state.workers, fn ->
        Checkpoint.stage(disk, root, job, database_id, buffer, schemas, retention)
      end)

    started = System.monotonic_time()
    frozen = %{frozen | job: job, task: task.ref, attempt: frozen.attempt + 1, started: started}
    %{state | frozen: frozen}
  end

  # Commits go one after another, in a process of their own, and writes go on meanwhile. What waits for its turn is a
  # flush with its files, or a job with those of its own.
  defp publish_next(%{commit: nil, queue: [next | rest]} = state) do
    state = %{state | queue: rest}

    case next do
      {:flush, staged} -> publish(state, staged)
      {:job, staged} -> publish_job(state, staged)
    end
  end

  defp publish_next(state), do: state

  defp publish(state, staged) do
    %{buffer: buffer, versions: versions, job: job} = state.frozen
    state = advance_floors(state)
    next = Checkpoint.next(state.manifest, staged, versions, buffer.last_seq, state.floors)
    next = %{next | rollups: state.rollups}

    {next, expired} =
      if state.job == nil and state.options.maintenance == :auto and not state.paused do
        case Enum.split_with(next.segments, &expired?(&1, state)) do
          {[], _} -> {next, []}
          {gone, kept} -> {%{next | segments: kept}, gone}
        end
      else
        {next, []}
      end

    # Readers see the new files and the end of the buffer at once, or they would find its points twice.
    settle = &%{&1 | frozen: nil, retired: [buffer | &1.retired]}

    commit(state, next, staged, settle, fn
      {:ok, before}, state ->
        flush_event(before, length(Tables.segments(staged)), :ok)
        if expired != [], do: emit_retention(state, expired)

        state = state |> solved(:flush) |> drop_retired()

        {done, waiting} =
          Enum.split_with(state.waiters, fn {_, seq} -> seq <= next.checkpoint end)

        Enum.each(done, fn {from, _} -> GenServer.reply(from, :ok) end)
        Checkpoint.clean(state.disk, state.root, job)
        %{state | waiters: waiting} |> reclaim_logs() |> collect() |> maybe_flush()

      {:error, reason}, state ->
        flush_failed(state, reason, staged)
    end)
  end

  # No write goes on during a full collection, which takes longer the more files there are. So there is none until the
  # heap has grown to twice of what the last one left. Points are not on it, see `Buffer.delete/1`.
  defp collect(state) do
    if heap() > 2 * max(state.live_heap, @small_heap) do
      :erlang.garbage_collect()
      %{state | live_heap: heap()}
    else
      state
    end
  end

  defp heap, do: self() |> Process.info(:total_heap_size) |> elem(1)

  # Makes a manifest the current one, on disk and then for new readers. `settle` changes the state in the same step as
  # the latter. Then `done` gets `{:ok, state before it}` or `{:error, reason}`, and the state.
  #
  # Between the two the state goes on with writes, so both must change what it is by then. Files, rollups and the manifest
  # change only by commits, of which there is one at a time.
  defp commit(%{commit: nil} = state, next, staged, settle, done) do
    # Only measurements that the manifest knows can have a floor there.
    known = Map.new(next.schemas, &{&1.id, true})
    floors = Map.filter(state.floors, fn {id, _} -> is_map_key(known, id) end)
    {next, gone, empty} = Manifest.settle(state.manifest, %{next | floors: floors})
    %{disk: disk, root: root} = state
    work = Checkpoint.prepare(disk, root, next, staged, state.synced_dirs)

    # Linked to this process, so that it cannot go on for long without the lock.
    task = Task.async(fn -> Checkpoint.publish_prepared(disk, root, work) end)
    change = %{next: next, staged: staged, gone: gone, empty: empty, settle: settle}
    %{state | commit: %{task: task, change: change, done: done}}
  end

  defp committed(%{commit: %{change: change, done: done}} = state, result) do
    state = %{state | commit: nil}

    case result do
      :ok ->
        {:ok, {:ok, state} |> done.(settled(state, change)) |> go_on()}

      {:error, :before_commit, reason} ->
        {:ok, {:error, reason} |> done.(reclaim_files(state)) |> go_on()}

      {:error, :uncertain, reason} ->
        # Disk may hold either generation. Only a recovery can tell.
        unknown = {:error, {:unknown_outcome, %{reason: reason}}}
        Enum.each(state.waiters, fn {from, _} -> GenServer.reply(from, unknown) end)
        waiting = state.maintainers ++ state.expirers ++ Enum.map(state.drops, &elem(&1, 0))
        Enum.each(waiting, &GenServer.reply(&1, unknown))

        {:stop, {:uncertain_publication, reason},
         %{state | waiters: [], maintainers: [], expirers: [], drops: []}}
    end
  end

  # Maintenance does nothing during a commit, so it has to look again.
  defp go_on(state) do
    send(self(), :maintain)
    publish_next(state)
  end

  defp settled(state, %{next: manifest, staged: staged, gone: gone} = change) do
    added = Tables.segments(staged)
    # These files were just read back and compared.
    :ets.insert(state.verified, Enum.map(added, &{&1.id}))
    for %{id: id} <- gone, key <- [id, {:times, id}], do: :ets.delete(state.verified, key)

    evicted_handles =
      for %{id: id} <- gone,
          [{_, file}] <- [:ets.take(state.handles, id)],
          do: {manifest.generation, file}

    for %{id: id, pack: nil} <- gone, do: OpenFiles.close(state.open_files, id)
    if gone != [], do: :ets.delete_all_objects(state.last)
    # A pack is a file of its own, and stays while one of its tables counts.
    files = Enum.filter(gone, &(&1.pack == nil)) ++ change.empty
    obsolete = Enum.map(files, &{manifest.generation, &1})
    old = Layout.manifest(state.root, manifest.generation - 2)
    Disk.delete(state.disk, old)

    synced_dirs =
      Enum.reduce(staged, state.synced_dirs, fn item, acc ->
        day_dir = Layout.file_dir(state.root, elem(item, 0))
        acc |> MapSet.put(day_dir) |> MapSet.put(Path.dirname(day_dir))
      end)

    rollup_files =
      if Enum.any?(gone, &(&1.rollup_id > 0)) or Enum.any?(added, &(&1.rollup_id > 0)),
        do: Rollup.index(manifest.segments),
        else: state.rollup_files

    %{
      state
      | manifest: manifest,
        segments: replace(state.segments, gone, added),
        rollup_files: rollup_files,
        obsolete: obsolete ++ state.obsolete,
        retired_handles: evicted_handles ++ state.retired_handles,
        synced_dirs: synced_dirs
    }
    |> change.settle.()
    |> publish_epoch()
    |> reclaim_files()
  end

  # Deletes files that no manifest names any more, once no reader has a snapshot from before.
  # What cannot be deleted stays in the list for the next time.
  defp reclaim_files(%{obsolete: [], retired_handles: []} = state), do: update_reclaim_flag(state)

  # A commit may be about to put files into a directory that would go with its last one.
  defp reclaim_files(%{commit: %{}} = state), do: update_reclaim_flag(state)

  defp reclaim_files(state) do
    state = sweep_lent(state)
    oldest = oldest_generation(state)

    retired_handles =
      Enum.reject(state.retired_handles, fn {generation, file} ->
        if generation <= oldest do
          Adapter.close(file)
          true
        else
          false
        end
      end)

    obsolete =
      Enum.reject(state.obsolete, fn {generation, file} ->
        # A number is less than any atom.
        # A reader may have put a handle back since the commit.
        generation <= oldest and close_files(state, file) and
          Disk.delete(state.disk, Layout.file(state.root, file)) == :ok
      end)

    state =
      if obsolete != state.obsolete do
        dirs =
          (state.obsolete -- obsolete)
          |> Enum.map(fn {_, file} -> Layout.file_dir(state.root, file) end)
          |> Enum.uniq()

        Enum.each(dirs, &Disk.remove_empty(state.disk, &1))
        _ = Disk.barrier(state.disk, :files_reclaimed)

        %{
          state
          | obsolete: obsolete,
            retired_handles: retired_handles,
            synced_dirs: MapSet.difference(state.synced_dirs, MapSet.new(dirs))
        }
      else
        %{state | obsolete: obsolete, retired_handles: retired_handles}
      end

    update_reclaim_flag(state)
  end

  defp close_files(state, file), do: OpenFiles.close(state.open_files, file.id) == :ok

  # Points stay in memory and in the log, so nothing is lost.
  defp flush_failed(%{frozen: frozen} = state, reason, staged \\ []) do
    flush_event(state, 0, Telemetry.result({:error, reason}))
    Checkpoint.clean(state.disk, state.root, frozen.job, staged)
    Process.send_after(self(), {:retry_flush, frozen.job}, backoff(frozen.attempt))

    %{state | frozen: %{frozen | task: nil}}
    |> fail_waiters(reason)
    |> problem(:flush, reason)
  end

  defp flush_event(%{frozen: frozen} = state, segments, result) do
    duration = Telemetry.since(frozen.started)
    measurements = %{duration: duration, points: frozen.buffer.rows, segments: segments}
    Telemetry.emit(state.options, [:flush, :stop], measurements, %{result: result})
  end

  defp fail_waiters(state, reason) do
    Enum.each(state.waiters, fn {from, _} ->
      GenServer.reply(from, {:error, {:flush_failed, %{reason: reason}}})
    end)

    closing =
      if state.closing && state.closing.flushed == :waiting,
        do: %{state.closing | flushed: {:error, {:flush_failed, %{reason: reason}}}},
        else: state.closing

    %{state | waiters: [], closing: closing}
  end

  # A log can go when the next one begins at or before the first point that is not in a segment.
  # What cannot be deleted stays in the list for the next time.
  defp reclaim_logs(state) do
    {old, needed} = split_logs(state.logs, state.manifest.checkpoint, [])
    kept = Enum.reject(old, fn {_, path} -> Disk.delete(state.disk, path) == :ok end)
    _ = Disk.barrier(state.disk, :logs_reclaimed)
    %{state | logs: kept ++ needed}
  end

  defp split_logs([log, {next, _} = second | rest], checkpoint, old) when next <= checkpoint + 1,
    do: split_logs([second | rest], checkpoint, [log | old])

  defp split_logs(logs, _checkpoint, old), do: {Enum.reverse(old), logs}

  defp raw_segments(manifest) do
    manifest.segments |> Enum.filter(&(&1.rollup_id == 0)) |> Enum.group_by(& &1.measurement_id)
  end

  # The same as `raw_segments/1` of the next manifest, without going through all of it.
  defp replace(segments, gone, added) do
    gone =
      gone |> Enum.filter(&(&1.rollup_id == 0)) |> Enum.group_by(& &1.measurement_id, & &1.id)

    segments =
      for {id, ids} <- gone, reduce: segments do
        segments ->
          ids = MapSet.new(ids)
          Map.update!(segments, id, fn all -> Enum.reject(all, &(&1.id in ids)) end)
      end

    for %{rollup_id: 0, measurement_id: id} = table <- added, reduce: segments do
      segments -> Map.update(segments, id, [table], &(&1 ++ [table]))
    end
  end

  ## Maintenance

  # One job at a time, so the files that it reads stay in the manifest until it is done. Flushes
  # go on beside it: they only add files.
  # It takes one step at a time: after a commit it looks again, see `go_on/1`.
  defp maintain(%{job: %{}} = state), do: state
  defp maintain(%{commit: %{}} = state), do: state
  defp maintain(%{closing: %{}} = state), do: state

  defp maintain(state) do
    force? = state.maintainers != []

    work? = force? or (state.options.maintenance == :auto and not state.paused)

    if work? or state.drops != [] or state.expirers != [] do
      with :nothing <- drop_rollups(state),
           state = advance_floors(state),
           :nothing <- if(work?, do: new_rollups(state), else: :nothing),
           :nothing <- expire(state) do
        Enum.each(state.expirers, &GenServer.reply(&1, :ok))
        state = %{state | expirers: []}
        if work?, do: next_job(state, force?), else: state
      end
    else
      state
    end
  end

  defp amend(state, changes, settle, done) do
    next = Map.merge(state.manifest, Map.new(changes))

    commit(state, %{next | generation: next.generation + 1}, [], settle, fn
      {:ok, _}, state -> done.(state)
      {:error, reason}, state -> maintenance_failed(state, reason)
    end)
  end

  defp drop_rollups(%{drops: []}), do: :nothing

  defp drop_rollups(%{drops: drops} = state) do
    ids = Enum.map(drops, &elem(&1, 1))
    without = fn state -> Enum.reject(state.rollups, &(&1.id in ids)) end
    kept = Enum.reject(state.manifest.segments, &(&1.rollup_id in ids))

    amend(
      state,
      [segments: kept, rollups: without.(state)],
      &%{&1 | rollups: without.(&1)},
      fn state ->
        # More can have been asked for by now.
        {done, left} = Enum.split_with(state.drops, fn {_, id} -> id in ids end)
        Enum.each(done, fn {from, _} -> GenServer.reply(from, :ok) end)
        %{state | drops: left}
      end
    )
  end

  # A rollup begins once its measurement has numbers in files. If points have expired already, it
  # begins with the first window that still has all of its points.
  defp new_rollups(%{manifest: manifest} = state) do
    schemas = manifest |> Manifest.current_schemas() |> Map.values()

    missing =
      for %{measurement: name, window: window} <- state.options.rollups,
          schema = Enum.find(schemas, &(&1.measurement == name)),
          Rollup.numbers?(schema),
          not Enum.any?(state.rollups, &(&1.measurement_id == schema.id and &1.window == window)),
          do: {schema.id, window}

    new =
      for {{id, window}, n} <- Enum.with_index(missing, manifest.next_rollup_id) do
        floor =
          case state.floors[id] do
            nil -> @first_time
            floor -> Rollup.round_up(floor, window)
          end

        %Rollup{id: n, measurement_id: id, window: window, floor: floor}
      end

    if new == [] do
      :nothing
    else
      amend(
        state,
        [rollups: state.rollups ++ new, next_rollup_id: manifest.next_rollup_id + length(new)],
        &%{&1 | rollups: &1.rollups ++ new},
        & &1
      )
    end
  end

  # Files without a single point or window that is still wanted.
  defp expire(state) do
    case Enum.split_with(state.manifest.segments, &expired?(&1, state)) do
      {[], _} ->
        :nothing

      {gone, kept} ->
        amend(state, [segments: kept, rollups: state.rollups], & &1, fn state ->
          emit_retention(state, gone)
          state
        end)
    end
  end

  defp emit_retention(state, gone) do
    points = gone |> Enum.filter(&(&1.rollup_id == 0)) |> Enum.map(& &1.rows) |> Enum.sum()

    Telemetry.emit(state.options, [:retention, :stop], %{
      files: length(gone),
      points: points
    })
  end

  # Points stay until every rollup has them, and no other can come between them any more. To follow a counter
  # past a late point, a refresh needs all points of its window, and a query all that come after it.
  defp expired?(%{rollup_id: 0} = segment, state) do
    floor = state.floors[segment.measurement_id]

    floor != nil and segment.max_ts < floor and
      Enum.all?(state.rollups, fn rollup ->
        rollup.measurement_id != segment.measurement_id or segment.max_ts < rollup.floor or
          (has?(state, rollup, segment) and
             closed?(state, rollup, floor, Rollup.round_up(segment.max_ts + 1, rollup.window)))
      end)
  end

  defp expired?(segment, state),
    do: segment.max_ts < Enum.find(state.rollups, &(&1.id == segment.rollup_id)).floor

  defp has?(state, rollup, segment),
    do: Rollup.covered(state.rollup_files, rollup.id, segment.day) >= segment.max_seq

  defp closed?(state, rollup, floor, to) do
    id = rollup.measurement_id
    buffers = [state.active | if(state.frozen, do: [state.frozen.buffer], else: [])]

    to <= floor and
      Enum.all?(buffers, &(Buffer.span(&1.table, id, rollup.floor, to) == nil)) and
      Enum.all?(Map.get(state.segments, id, []), fn s ->
        s.min_ts >= to or s.max_ts < rollup.floor or has?(state, rollup, s)
      end)
  end

  defp next_job(%{manifest: manifest, options: options} = state, force?) do
    stale = Rollup.next(state.rollups, state.segments, state.rollup_files)
    keep = keep(state)
    enough = if force?, do: 2, else: options.compact_files

    cond do
      stale != [] ->
        stale |> Rollup.work(state.segments, state.rollup_files) |> sum_up(state, keep)

      (work = Rollup.combine(state.rollups, manifest.segments, enough)) != [] ->
        sum_up(work, state, keep)

      inputs = Compaction.pick_batch(manifest.segments, manifest.packs, options, keep, force?) ->
        start_work(state, :compaction, inputs, inputs, fn to, source, current ->
          Compaction.run(to, source, inputs, current, keep)
        end)

      true ->
        Enum.each(state.maintainers, &GenServer.reply(&1, :ok))
        solved(%{state | maintainers: []}, :maintenance)
    end
  end

  # Returns how long the points or summaries of a table are kept. It goes to a worker, so it must
  # not hold the state.
  defp keep(state) do
    options = state.options
    wanted = rollup_options(state)

    points =
      Map.new(state.schemas, fn {id, s} -> {id, Options.retention(options, s.measurement)} end)

    rollups =
      Map.new(state.rollups, fn %{id: id} = rollup ->
        found = wanted[key(state, rollup)]
        {id, if(found, do: found.retention, else: :infinity)}
      end)

    fn
      %{rollup_id: 0, measurement_id: id} -> Map.fetch!(points, id)
      %{rollup_id: id} -> Map.fetch!(rollups, id)
    end
  end

  defp sum_up(work, state, keep) do
    replaced = Enum.flat_map(work, &elem(&1, 1))
    read = replaced ++ Enum.flat_map(work, &elem(&1, 2))
    checkpoint = state.manifest.checkpoint

    start_work(state, :rollup, replaced, read, fn to, source, current ->
      Rollup.run(to, source, work, current, checkpoint, keep)
    end)
  end

  defp start_work(state, kind, replaced, read, fun) do
    %{disk: disk, manifest: manifest, versions: versions} = state
    to = %{disk: disk, root: state.root, job: Layout.new_id(), database_id: manifest.database_id}
    source = %{root: state.root, verified: state.verified}
    current = Manifest.current_schemas(manifest)

    task =
      Task.Supervisor.async_nolink(state.workers, fn ->
        with :ok <- Disk.mkdir(disk, Layout.job(to.root, to.job)),
             do: fun.(to, Map.put(source, :schemas, by_measurement(versions)), current)
      end)

    job = %{
      id: to.job,
      kind: kind,
      task: task.ref,
      inputs: replaced,
      read: read |> Enum.uniq_by(&(&1.pack || &1.id)) |> length(),
      started: System.monotonic_time()
    }

    %{state | job: job}
  end

  defp by_measurement(versions) do
    versions
    |> Enum.group_by(fn {{id, _}, _} -> id end, fn {{_, version}, s} -> {version, s} end)
    |> Map.new(fn {id, schemas} -> {id, Map.new(schemas)} end)
  end

  # All versions of one schema.
  defp versions(versions, id),
    do: for({{^id, version}, schema} <- versions, into: %{}, do: {version, schema})

  defp job_event(state, job, written, result) do
    measurements = %{
      duration: Telemetry.since(job.started),
      files_read: job.read,
      files_written: written
    }

    Telemetry.emit(state.options, [:maintenance, :stop], measurements, %{
      kind: job.kind,
      result: result
    })
  end

  defp publish_job(%{job: job} = state, staged) do
    ids = MapSet.new(job.inputs, & &1.id)
    manifest = state.manifest

    next = %{
      manifest
      | generation: manifest.generation + 1,
        segments: Enum.reject(manifest.segments, &(&1.id in ids)) ++ Tables.segments(staged),
        packs: manifest.packs ++ Tables.packs(staged),
        rollups: state.rollups
    }

    commit(state, next, staged, &%{&1 | job: nil}, fn
      {:ok, _}, state ->
        job_event(state, job, length(staged), :ok)
        Checkpoint.clean(state.disk, state.root, job.id)
        state

      {:error, reason}, state ->
        Checkpoint.clean(state.disk, state.root, job.id, staged)
        maintenance_failed(%{state | job: nil}, reason)
    end)
  end

  defp job_failed(%{job: job} = state, reason) do
    job_event(state, job, 0, Telemetry.result({:error, reason}))
    Checkpoint.clean(state.disk, state.root, job.id)
    maintenance_failed(%{state | job: nil}, reason)
  end

  # The old files are all still there. The next check tries again.
  defp maintenance_failed(state, reason) do
    error = {:error, {:maintenance_failed, %{reason: reason}}}
    waiting = state.maintainers ++ state.expirers ++ Enum.map(state.drops, &elem(&1, 0))
    Enum.each(waiting, &GenServer.reply(&1, error))

    problem(
      %{state | maintainers: [], expirers: [], drops: [], paused: true},
      :maintenance,
      reason
    )
  end

  ## Retention

  # Points before the floor of their measurement have expired. It never goes down, whatever the
  # clock does.
  defp floor(state, name, id) do
    known = state.floors[id] || Plan.first_time()

    case Options.retention(state.options, name) do
      :infinity -> known
      length -> max(known, state.options.clock.() - length)
    end
  end

  defp advance_floor(state, name, id) do
    case floor(state, name, id) do
      floor when is_integer(floor) and floor > @first_time ->
        %{state | floors: Map.put(state.floors, id, floor)}

      _ ->
        state
    end
  end

  defp advance_floors(state) do
    Enum.reduce(state.schemas, advance_rollups(state), fn {id, schema}, state ->
      advance_floor(state, schema.measurement, id)
    end)
  end

  # Those of one measurement, or all. A query needs only its own, and there can be many.
  defp advance_rollups(state, id \\ nil) do
    options = if state.rollups != [], do: rollup_options(state)

    rollups =
      Enum.map(state.rollups, fn rollup ->
        if id in [nil, rollup.measurement_id],
          do: advance_rollup(rollup, state, options),
          else: rollup
      end)

    %{state | rollups: rollups}
  end

  defp advance_rollup(rollup, state, options) do
    case options[key(state, rollup)] do
      %{retention: length} when is_integer(length) ->
        floor = Rollup.round_up(state.options.clock.() - length, rollup.window)
        %{rollup | floor: max(rollup.floor, floor)}

      _ ->
        rollup
    end
  end

  # A rollup can be there without being in the options.
  defp rollup_options(state),
    do: Map.new(state.options.rollups, &{{&1.measurement, &1.window}, &1})

  defp key(state, rollup), do: {state.schemas[rollup.measurement_id].measurement, rollup.window}

  defp backoff(attempt), do: min(100 * Integer.pow(2, min(attempt, 10)), @max_backoff)

  ## Readers

  defp publish_epoch(state) do
    epoch_id = state.epoch + 1

    frozen =
      if state.frozen do
        %{table: table, last_seq: last_seq} = state.frozen.buffer
        {table, last_seq}
      end

    header = %{
      generation: state.manifest.generation,
      root: state.root,
      verified: state.verified,
      last: state.last,
      handles: state.handles,
      open_files: state.open_files,
      active_table: state.active.table,
      frozen: frozen
    }

    versions = by_measurement(state.versions)
    rollups = Enum.group_by(state.rollups, & &1.measurement_id)

    measurements =
      for {id, schema} <- state.schemas do
        rollups = Map.get(rollups, id, [])

        %{
          schema: schema,
          segments: Map.get(state.segments, id, []),
          rollup_files: Map.take(state.rollup_files, Enum.map(rollups, & &1.id)),
          view: %{schemas: Map.fetch!(versions, id), floor: state.floors[id], rollups: rollups}
        }
      end

    published =
      Catalog.publish(state.epoch_table, epoch_id, header, measurements, state.published)

    %{state | epoch: epoch_id, published: published}
  end

  defp update_reclaim_flag(state) do
    need? =
      state.closing != nil or state.obsolete != [] or state.retired != [] or
        state.retired_handles != []

    :atomics.put(state.seq_ref, 4, if(need?, do: 1, else: 0))
    state
  end

  defp sweep_lent(state) do
    now = System.monotonic_time(:millisecond)

    for {lease, pid, _gen, _tables, deadline} <- :ets.tab2list(state.lent) do
      if not Process.alive?(pid) or (deadline != :infinity and deadline <= now) do
        if :ets.take(state.lent, lease) != [] do
          :atomics.sub(state.seq_ref, 3, 1)
        end
      end
    end

    state
  end

  defp oldest_generation(state) do
    legacy = Enum.map(state.leases, fn {_, held} -> held.generation end)

    lock_free =
      for {_lease, _pid, gen, _tables, _deadline} <- :ets.tab2list(state.lent), do: gen

    Enum.min(legacy ++ lock_free, fn -> :infinity end)
  end

  defp active_lease_count(state) do
    lock_free =
      Enum.count(:ets.tab2list(state.lent), fn
        {_lease, _pid, _gen, _tables, _deadline} -> true
        _ -> false
      end)

    map_size(state.leases) + lock_free
  end

  defp grant(state, lease, pid, snapshot, time) do
    if active_lease_count(sweep_lent(state)) >= state.options.max_readers do
      {:reply, {:error, :busy}, state}
    else
      frozen =
        if state.frozen, do: [{state.frozen.buffer.table, state.frozen.buffer.last_seq}], else: []

      tables = [{state.active.table, state.last_seq} | frozen]
      timer = if time != :infinity, do: Process.send_after(self(), {:read_timeout, lease}, time)

      held = %{
        monitor: Process.monitor(pid),
        tables: Enum.map(tables, &elem(&1, 0)),
        generation: state.manifest.generation,
        timer: timer
      }

      :ets.insert(state.lent, {lease})
      readers = :atomics.add_get(state.seq_ref, 3, 1)
      from_state = Map.take(state, [:root, :verified, :last, :handles, :open_files, :lent])

      snapshot =
        snapshot |> Map.merge(from_state) |> Map.merge(%{tables: tables, readers: readers})

      {:reply, {:ok, snapshot}, %{state | leases: Map.put(state.leases, lease, held)}}
    end
  end

  defp release(state, lease) do
    case Map.pop(state.leases, lease) do
      {nil, _} ->
        state |> drop_retired() |> reclaim_files() |> close_step()

      {%{monitor: monitor, timer: timer}, leases} ->
        Process.demonitor(monitor, [:flush])
        if timer, do: Process.cancel_timer(timer)
        # First the lease, then what it held. A reader can then tell why something is gone.
        :ets.delete(state.lent, lease)
        :atomics.sub(state.seq_ref, 3, 1)
        %{state | leases: leases} |> drop_retired() |> reclaim_files() |> close_step()
    end
  end

  defp drop_retired(%{retired: []} = state), do: update_reclaim_flag(state)

  defp drop_retired(state) do
    state = sweep_lent(state)
    legacy_used = Enum.flat_map(state.leases, fn {_, lease} -> lease.tables end)

    lock_free_used =
      for {_lease, _pid, _gen, tables, _deadline} <- :ets.tab2list(state.lent),
          t <- tables,
          do: t

    used = MapSet.new(legacy_used ++ lock_free_used)
    {kept, free} = Enum.split_with(state.retired, &MapSet.member?(used, &1.table))
    Enum.each(free, &Buffer.delete/1)
    update_reclaim_flag(%{state | retired: kept})
  end

  ## Closing

  # First running queries end, or their time does. Then everything is flushed.
  defp close_step(%{closing: nil} = state), do: state

  defp close_step(%{closing: %{drained: :waiting}} = state) do
    state = sweep_lent(state)

    if active_lease_count(state) == 0 do
      close_step(put_in(state.closing.drained, :ok))
    else
      state
    end
  end

  defp close_step(%{closing: %{flushed: :waiting}} = state) do
    cond do
      state.last_seq == state.manifest.checkpoint ->
        put_in(state.closing.flushed, :ok)

      state.wal == nil ->
        put_in(state.closing.flushed, unavailable(state.problems[:log]))

      true ->
        start_flush(state)
    end
  end

  defp close_step(state), do: state

  defp noreply(state) do
    state = state |> close_step() |> publish_usage()

    case state.closing do
      %{drained: drained, flushed: flushed}
      when drained != :waiting and flushed != :waiting and state.commit == nil ->
        {:stop, :normal, state}

      _ ->
        {:noreply, state}
    end
  end

  @impl true
  def handle_cast({:release, lease}, state), do: state |> release(lease) |> noreply()

  def handle_cast(:reclaim, state),
    do: state |> drop_retired() |> reclaim_files() |> close_step() |> noreply()

  @impl true
  def handle_info({ref, result}, %{frozen: %{task: ref}} = state) when is_reference(ref) do
    Process.demonitor(ref, [:flush])

    case result do
      {:ok, staged} -> state |> staged(:flush, staged) |> noreply()
      {:error, reason} -> state |> flush_failed(reason) |> noreply()
    end
  end

  # The reason may hold points, so it is not passed on.
  def handle_info({:DOWN, ref, _, _, _}, %{frozen: %{task: ref}} = state) when is_reference(ref),
    do: state |> flush_failed(:worker_crashed) |> noreply()

  def handle_info({ref, result}, %{job: %{task: ref}} = state) when is_reference(ref) do
    Process.demonitor(ref, [:flush])

    case result do
      {:ok, staged} -> state |> staged(:job, staged) |> noreply()
      {:error, reason} -> state |> job_failed(reason) |> noreply()
    end
  end

  def handle_info({:DOWN, ref, _, _, _}, %{job: %{task: ref}} = state) when is_reference(ref),
    do: state |> job_failed(:worker_crashed) |> noreply()

  def handle_info({ref, result}, %{commit: %{task: %{ref: ref}}} = state) do
    Process.demonitor(ref, [:flush])
    state |> committed(result) |> went()
  end

  # Nobody knows how far it came.
  def handle_info({:DOWN, ref, _, _, _}, %{commit: %{task: %{ref: ref}}} = state),
    do: state |> committed({:error, :uncertain, :worker_crashed}) |> went()

  def handle_info(:maintain, state), do: state |> maintain() |> noreply()

  def handle_info(:maintenance_due, state) do
    Process.send_after(self(), :maintenance_due, state.options.maintenance_interval)
    %{state | paused: false} |> maintain() |> noreply()
  end

  def handle_info({:read_timeout, lease}, state), do: state |> release(lease) |> noreply()

  def handle_info({:DOWN, monitor, _, _, _}, state) do
    case Enum.find(state.leases, fn {_, held} -> held.monitor == monitor end) do
      {lease, _} -> state |> release(lease) |> noreply()
      nil -> {:noreply, state}
    end
  end

  def handle_info({:flush_due, table}, %{active: %{table: table}} = state),
    do: %{state | flush_due: true} |> maybe_flush() |> noreply()

  def handle_info({:retry_flush, job}, %{frozen: %{job: job, task: nil}} = state),
    do: state |> start_job() |> noreply()

  def handle_info(:repair_log, %{wal: nil} = state), do: state |> repair_log() |> noreply()

  def handle_info(:drain_timeout, %{closing: %{drained: :waiting}} = state) do
    state = sweep_lent(state)
    error = {:error, {:readers_active, %{count: active_lease_count(state)}}}
    noreply(put_in(state.closing.drained, error))
  end

  def handle_info(:reclaim_tick, state) do
    state = state |> drop_retired() |> reclaim_files() |> close_step()

    if state.closing != nil and state.closing.drained == :waiting do
      Process.send_after(self(), :reclaim_tick, 50)
    end

    noreply(state)
  end

  def handle_info(:sweep, state) do
    for {key, pid, _} <- :ets.tab2list(state.slots),
        not Process.alive?(pid),
        do: :ets.delete(state.slots, key)

    state = state |> drop_retired() |> reclaim_files()
    Process.send_after(self(), :sweep, @sweep)
    {:noreply, state}
  end

  # Without its helper this instance no longer excludes others, so it must not write again.
  def handle_info({port, {:exit_status, _}}, %{lock: %{port: port}} = state),
    do: stop(:lock_lost, state)

  def handle_info({:EXIT, workers, _}, %{workers: workers} = state),
    do: stop(:workers_stopped, state)

  def handle_info(_, state), do: {:noreply, state}

  # The files of a flush or a job are there. Neither has a task from here on.
  defp staged(state, :flush, staged),
    do: queue(%{state | frozen: %{state.frozen | task: :staged}}, {:flush, staged})

  defp staged(state, :job, staged),
    do: queue(%{state | job: %{state.job | task: :staged}}, {:job, staged})

  # A flush goes first: it frees memory and logs.
  defp queue(state, {:flush, _} = flush),
    do: publish_next(%{state | queue: [flush | state.queue]})

  defp queue(state, {:job, _} = job), do: publish_next(%{state | queue: state.queue ++ [job]})

  defp went({:ok, state}), do: noreply(state)
  defp went({:stop, reason, state}), do: stop(reason, state)

  defp stop(reason, state) do
    Logger.error("TempoDB stops: #{inspect(reason)}")
    {:stop, {:shutdown, reason}, state}
  end

  @impl true
  def terminate(reason, state) do
    end_commit(state.commit, reason)
    # Workers first: nothing of this instance may touch the directory without the lock.
    if Process.alive?(state.workers), do: Supervisor.stop(state.workers, :shutdown)
    if state.job, do: Checkpoint.clean(state.disk, state.root, state.job.id)
    if state.wal, do: WAL.close(state.wal)

    # From here on, readers close what they have.
    :ets.delete(state.lent)
    OpenFiles.close_all(state.open_files)
    for {_, file} <- :ets.tab2list(state.handles), do: Adapter.close(file)
    for {_, file} <- state.retired_handles, do: Adapter.close(file)

    Lock.release(state.lock)

    # The end of this process would free them too, but on a scheduler that others need.
    buffers = [state.active | if(state.frozen, do: [state.frozen.buffer], else: [])]
    Enum.each(buffers ++ state.retired, &Buffer.delete/1)

    if state.closing do
      errors =
        for {:error, _} = error <- [state.closing.flushed, state.closing.drained], do: error

      GenServer.reply(state.closing.from, List.first(errors, :ok))
    end
  end

  # What it is about to do would come after the lock is gone. So it may finish, unless the lock is gone already.
  defp end_commit(nil, _), do: :ok
  defp end_commit(%{task: task}, {:shutdown, :lock_lost}), do: Task.shutdown(task, :brutal_kill)

  defp end_commit(%{task: task}, _),
    do: Task.yield(task, @end_commit) || Task.shutdown(task, :brutal_kill)

  # Crash reports would otherwise print messages with points in them.
  @impl true
  def format_status(status) do
    Map.new(status, fn
      {:state, %{root: root, last_seq: last_seq}} ->
        {:state, %{path: root, last_sequence: last_seq}}

      {:message, _} ->
        {:message, :hidden}

      {:log, _} ->
        {:log, []}

      other ->
        other
    end)
  end

  ## State

  # Rows and bytes in memory, as the estimate or as `Buffer.memory/1`.
  defp usage(%{active: active, frozen: frozen}, bytes) do
    all = if frozen, do: [active, frozen.buffer], else: [active]
    {all |> Enum.map(& &1.rows) |> Enum.sum(), all |> Enum.map(bytes) |> Enum.sum()}
  end

  defp publish_usage(state) do
    :atomics.put(state.buffered, 1, elem(usage(state, &Buffer.memory/1), 1))
    state
  end

  defp problem(state, part, reason) do
    if state.problems[part] != reason,
      do: Logger.warning("TempoDB #{part} problem: #{inspect(reason)}")

    %{state | problems: Map.put(state.problems, part, reason)}
  end

  defp solved(state, part), do: %{state | problems: Map.delete(state.problems, part)}

  defp describe(state) do
    {rows, bytes} = usage(state, & &1.bytes)

    measurements =
      Map.new(state.schemas, fn {id, schema} ->
        segments = Map.get(state.segments, id, [])

        rollups =
          for %{measurement_id: ^id} = rollup <- state.rollups do
            %{
              interval_us: rollup.window,
              from:
                if(rollup.floor > @first_time,
                  do: DateTime.from_unix!(rollup.floor, :microsecond)
                ),
              days: state.rollup_files |> Map.get(rollup.id, %{}) |> map_size(),
              stale?: Rollup.stale(rollup, segments, state.rollup_files) != []
            }
          end

        {schema.measurement,
         %{
           version: schema.version,
           expired_before:
             with(
               floor when floor != nil <- state.floors[id],
               do: DateTime.from_unix!(floor, :microsecond)
             ),
           tags: schema.tags,
           fields: Map.new(schema.fields),
           rollups: rollups,
           segments: length(segments),
           flushed_points: segments |> Enum.map(& &1.rows) |> Enum.sum()
         }}
      end)

    %{
      path: state.root,
      filesystem: state.filesystem,
      storage_version: Layout.version(),
      database_id: Base.encode16(state.manifest.database_id, case: :lower),
      generation: state.manifest.generation,
      checkpoint: state.manifest.checkpoint,
      last_sequence: state.last_seq,
      measurements: measurements,
      buffered_points: rows,
      buffered_bytes: bytes,
      segments: state.segments |> Enum.map(&length(elem(&1, 1))) |> Enum.sum(),
      rollup_files: state.rollup_files |> Rollup.tables(state.rollups) |> length(),
      packs: length(state.manifest.packs),
      segment_bytes: Manifest.bytes(state.manifest),
      log_files: length(state.logs),
      active_readers: active_lease_count(sweep_lent(state)),
      flushing: state.frozen != nil,
      maintaining: state.job != nil,
      obsolete_files: length(state.obsolete),
      health: if(state.problems == %{}, do: :ok, else: {:degraded, state.problems}),
      recovery: state.recovery
    }
  end
end

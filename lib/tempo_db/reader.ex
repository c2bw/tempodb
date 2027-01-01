defmodule TempoDB.Reader do
  @moduledoc false
  # Runs queries in the calling process, over a snapshot that the coordinator lends to it.

  alias TempoDB.{
    Aggregate,
    Client,
    Columns,
    Downsample,
    Export,
    Merge,
    Parallel,
    Plan,
    Points,
    Query,
    Rollup,
    Schema,
    Segment,
    Snapshot
  }

  alias TempoDB.Storage.Vortex, as: Adapter
  alias TempoDB.Telemetry

  @doc "Runs a query to its end. Returns `{:ok, result, stats}`."
  def all(server, %Query{} = query) do
    with {:ok, context} <- Client.context(server),
         {:ok, plan} <- Plan.new(query, context.options),
         do: run(context, plan, &rows/3)
  end

  def all(server, measurement, opts) do
    with {:ok, context} <- Client.context(server),
         {:ok, plan} <- Plan.new(measurement, opts, context.options),
         do: run(context, plan, &rows/3)
  end

  @doc "Finds the last point. Returns `{:ok, point | nil, stats}`."
  def latest(server, measurement, opts) do
    with {:ok, context} <- Client.context(server),
         {:ok, plan} <- Plan.new(measurement, opts, context.options, [:range, :tags, :select]),
         {:ok, points, stats} <- run(context, %{plan | order: :desc, limit: 1}, &rows/3, :latest),
         do: {:ok, List.first(points), stats}
  end

  @doc "Finds points and returns them as columns. Returns `{:ok, columns, stats}`."
  def columns(server, measurement, opts) do
    with {:ok, context} <- Client.context(server),
         {:ok, plan} <-
           Plan.new(measurement, opts, context.options, [:range, :tags, :select, :order, :limit]),
         do: run(context, plan, &Columns.run/3, :columns)
  end

  @doc "Writes points to a file. Returns `{:ok, summary, stats}`."
  def export(server, measurement, path, opts) do
    with {:ok, context} <- Client.context(server),
         {:ok, plan} <- Plan.new(measurement, opts, context.options, [:range, :tags, :select]),
         {:ok, path} <- Export.destination(context.options.path, path),
         do: run(context, plan, &Export.run(&1, &2, &3, path), :export)
  end

  defp run(context, plan, fun, kind \\ nil) do
    started = System.monotonic_time()

    context
    |> Snapshot.with_lease({:snapshot, plan}, fn snapshot ->
      with {:ok, view} <- Plan.resolve(plan, snapshot.schema),
           {:ok, result} <- snapshot |> fun.(plan, view) |> Snapshot.explain(snapshot) do
        stats =
          snapshot
          |> Snapshot.counters()
          |> Map.merge(%{
            rows_returned: count(result, plan),
            segments_considered: snapshot.considered,
            segments_pruned: snapshot.considered - length(snapshot.segments)
          })

        {:ok, result, stats}
      end
    end)
    |> report(context, plan, started, kind || kind(plan))
  end

  defp kind(%{downsample: nil, aggregates: nil}), do: :points
  defp kind(%{downsample: nil}), do: :aggregate
  defp kind(_), do: :downsample

  defp count([%{select: _} | _] = charts, _), do: charts |> Enum.map(&points_of/1) |> Enum.sum()
  defp count(segments, %{segments?: true}), do: segments |> Enum.map(&length/1) |> Enum.sum()
  defp count(%{timestamps: times}, _), do: length(times)
  defp count(%{points: count}, _), do: count
  defp count(rows, _), do: length(rows)

  defp report(result, context, plan, started, kind) do
    stats = if elem(result, 0) == :ok, do: elem(result, 2), else: %{}
    {rollup, stats} = Map.pop(stats, :rollup)
    measurements = Map.put(stats, :duration, Telemetry.since(started))
    about = %{measurement: plan.measurement, kind: kind, rollup: rollup}

    Telemetry.emit(
      context.options,
      [:query, :stop],
      measurements,
      Map.put(about, :result, Telemetry.result(result))
    )

    result
  end

  defp rows(snapshot, %{downsample: algorithm} = plan, view) when algorithm != nil do
    with {:ok, charts} <- Downsample.run(snapshot, plan, view) do
      cond do
        plan.group_by == [] and plan.charts == nil ->
          {:ok, charts |> segments() |> line(plan)}

        Enum.sum(Enum.map(charts, &points_of/1)) > snapshot.options.max_result_points ->
          too_large(:max_result_points, snapshot.options)

        true ->
          {:ok, Enum.map(charts, &chart(&1, plan))}
      end
    end
  end

  defp rows(snapshot, %{aggregates: nil} = plan, view) do
    with :few <- Points.run(snapshot, plan, view), do: few_rows(snapshot, plan, view)
  end

  defp rows(snapshot, plan, view), do: Aggregate.run(snapshot, plan, view)

  defp segments([]), do: []
  defp segments([%{segments: segments}]), do: segments

  defp chart(%{segments: segments} = chart, plan) do
    chart
    |> Map.delete(:segments)
    |> Map.put(if(plan.segments?, do: :segments, else: :points), line(segments, plan))
  end

  defp line(segments, plan) do
    segments =
      if plan.order == :desc,
        do: Enum.reduce(segments, [], &[Enum.reverse(&1) | &2]),
        else: segments

    if plan.segments?, do: segments, else: Enum.concat(segments)
  end

  defp points_of(%{segments: segments}), do: segments |> Enum.map(&length/1) |> Enum.sum()
  defp points_of(%{points: points}), do: length(points)

  defp few_rows(snapshot, plan, view) do
    plan = Plan.after_floor(plan, snapshot.floor)

    merge =
      Merge.new(snapshot, snapshot.segments, Plan.filter(plan), view, plan.order, plan.limit)

    collect(merge, plan, snapshot.options, {[], 0, 0, Schema.known(view)})
  end

  defp collect(merge, plan, options, acc) do
    case Merge.next(merge) do
      {:ok, rows, merge} ->
        case add(rows, options, plan.limit, acc) do
          {:cont, acc} -> collect(merge, plan, options, acc)
          {:halt, result} -> result
        end

      :done ->
        {:ok, Enum.reverse(elem(acc, 0))}

      error ->
        error
    end
  end

  defp add([], _, _, acc), do: {:cont, acc}

  defp add([row | rows], options, limit, {points, count, bytes, known}) do
    bytes = bytes + Schema.row_bytes(row)

    cond do
      limit == nil and count == options.max_result_points ->
        {:halt, too_large(:max_result_points, options)}

      bytes > options.max_result_bytes ->
        {:halt, too_large(:max_result_bytes, options)}

      true ->
        {point, known} = Schema.point(row, known)
        points = [point | points]

        if count + 1 == limit,
          do: {:halt, {:ok, Enum.reverse(points)}},
          else: add(rows, options, limit, {points, count + 1, bytes, known})
    end
  end

  defp too_large(option, options),
    do: {:error, {:result_too_large, %{option: option, limit: Map.fetch!(options, option)}}}

  @doc "Runs a query step by step, see `TempoDB.stream/2`."
  def stream(query, server) do
    Stream.resource(fn -> start(query, server) end, &step/1, fn state ->
      report_stream(state)
      Snapshot.release(state.snapshot)
    end)
  end

  defp report_stream(%{context: context, snapshot: snapshot} = state) do
    stats =
      snapshot
      |> Snapshot.counters()
      |> Map.merge(%{
        rows_returned: state.returned,
        segments_considered: snapshot.considered,
        segments_pruned: snapshot.considered - length(snapshot.segments)
      })

    {failure, stats} = Map.pop(stats, :failure)
    report(failure || {:ok, nil, stats}, context, state.plan, state.started, :stream)
  end

  defp start(query, server) do
    started = System.monotonic_time()

    with {:ok, context} <- Client.context(server),
         {:ok, plan} <- Plan.new(query, context.options),
         {:ok, snapshot} <- Snapshot.take(context, {:snapshot, plan}) do
      state = %{context: context, plan: plan, snapshot: snapshot, started: started, returned: 0}

      try do
        case Plan.resolve(plan, snapshot.schema) do
          {:ok, view} when plan.aggregates == nil and plan.downsample == nil ->
            filter = plan |> Plan.after_floor(snapshot.floor) |> Plan.filter()
            merge = Merge.new(snapshot, snapshot.segments, filter, view, plan.order, plan.limit)
            Map.merge(state, %{known: Schema.known(view), left: plan.limit, merge: merge})

          {:ok, view} ->
            rows = snapshot |> rows(plan, view) |> Snapshot.explain(snapshot) |> ok!()
            Map.put(state, :ready, rows)

          error ->
            ok!(error)
        end
      catch
        kind, reason ->
          Snapshot.release(snapshot)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    else
      error -> ok!(error)
    end
  end

  defp step(%{left: 0} = state), do: {:halt, state}

  defp step(%{merge: merge} = state) do
    case Merge.next(merge) do
      {:ok, rows, merge} ->
        rows = if state.left, do: Enum.take(rows, state.left), else: rows
        left = state.left && state.left - length(rows)
        {points, known} = Enum.map_reduce(rows, state.known, &Schema.point/2)
        returned = state.returned + length(rows)
        {points, %{state | merge: merge, left: left, returned: returned, known: known}}

      :done ->
        {:halt, state}

      error ->
        error = Snapshot.explain(error, state.snapshot)
        Snapshot.note(state.snapshot, :failure, error)
        ok!(error)
    end
  end

  defp step(%{ready: []} = state), do: {:halt, state}

  defp step(%{ready: rows} = state),
    do: {rows, %{state | ready: [], returned: count(rows, state.plan)}}

  defp ok!({:ok, value}), do: value
  defp ok!({:error, reason}), do: raise(TempoDB.Error, reason: reason)

  @doc "Checks every segment against the manifest."
  def verify(server) do
    with {:ok, context} <- Client.context(server) do
      Snapshot.with_lease(context, :verify, fn snapshot ->
        %{root: root, schemas: schemas, readers: readers} = snapshot
        empty = %{segments: 0, points: 0, rollup_files: 0}

        # Queries go on beside it.
        snapshot.segments
        |> Stream.map(&{&1, Map.fetch!(schemas, {&1.measurement_id, &1.schema_version})})
        |> Parallel.map(Adapter.parallel(readers + 1), fn {s, schema} ->
          schema = if s.rollup_id == 0, do: schema, else: Rollup.schema(schema)
          {s, Segment.check_fully(root, s, schema)}
        end)
        |> Enum.reduce_while({:ok, empty}, fn
          {%{rollup_id: 0, rows: rows}, :ok}, {:ok, sum} ->
            {:cont, {:ok, %{sum | segments: sum.segments + 1, points: sum.points + rows}}}

          {_, :ok}, {:ok, sum} ->
            {:cont, {:ok, %{sum | rollup_files: sum.rollup_files + 1}}}

          {_, error}, _ ->
            {:halt, error}
        end)
      end)
    end
  end
end

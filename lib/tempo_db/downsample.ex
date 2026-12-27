defmodule TempoDB.Downsample do
  @moduledoc false
  # Selects the points of one series that matter for a chart, with the library Downsampler.
  #
  # Files are read as packed columns, several at once, and the selection runs in the native library, so
  # only the selected points become terms. It is always the native library: without one for this
  # system the query is an error, as the same in Elixir would be many times slower.
  #
  # A part is `{rows, series, columns}` as in `next_packed/2` of the storage. Each is in order of time and
  # sequence. Mostly the parts follow each other and are joined. Otherwise they are sorted as a whole.

  alias Downsampler.Binary
  alias TempoDB.{Buffer, Merge, Plan, Point, Snapshot}
  alias TempoDB.Storage.Vortex, as: Adapter

  @doc "Returns `{:ok, segments}`, a list of points for each stretch without a gap, or an error."
  def run(snapshot, plan, view) do
    filter = plan |> Plan.after_floor(snapshot.floor) |> Plan.filter()

    # A time, a sequence, and for each field a number and its validity. Integers are needed as floats too.
    width =
      view.types |> Enum.map(&if(&1 == :int64, do: 17, else: 9)) |> Enum.sum() |> Kernel.+(16)

    limit = snapshot.options.max_result_bytes

    with :ok <- native(),
         {:ok, parts, tags} <- read(snapshot, filter, view, div(limit, width)),
         {:ok, columns} <- join(parts, view) do
      select(columns, tags, plan, view)
    else
      :too_many -> {:error, {:result_too_large, %{option: :max_result_bytes, limit: limit}}}
      error -> error
    end
  end

  defp native do
    if Downsampler.native_available?(),
      do: :ok,
      else: {:error, {:native_unavailable, %{library: :downsampler}}}
  end

  ## Reading

  defp read(snapshot, filter, view, max_rows) do
    files =
      for s <- snapshot.segments,
          s.max_ts >= filter.from and s.min_ts < filter.to and filter.from < filter.to,
          do: s

    max_open = snapshot.options.max_open_segments
    threads = Adapter.parallel(snapshot.readers)
    # Memory needs no thread of Vortex.
    threads = if Snapshot.much_in_memory?(snapshot), do: threads + 1, else: threads

    read = fn
      :memory -> read_memory(snapshot, filter, view, max_rows)
      segment -> read_file(snapshot, segment, filter, view, max_rows)
    end

    snapshot
    |> Snapshot.read_all([:memory | files], min(max_open, threads), read)
    |> Enum.reduce_while({:ok, [], nil, 0}, fn found, {:ok, parts, tags, count} ->
      with {:ok, more} <- found,
           {:ok, tags} <- same_series(Enum.flat_map(more, &elem(&1, 1)), tags, view),
           count = count + rows(more),
           true <- count <= max_rows || :too_many do
        {:cont, {:ok, more ++ parts, tags, count}}
      else
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, parts, tags, _} -> {:ok, parts, tags}
      error -> error
    end
  end

  defp rows(parts), do: parts |> Enum.map(&elem(&1, 0)) |> Enum.sum()

  defp read_file(snapshot, segment, filter, view, max_rows) do
    fixed = fixed_series(filter, view)

    with {:ok, file} <- Snapshot.open(snapshot, segment),
         {:ok, cursor} <-
           file |> Adapter.packed_cursor(filter, view) |> Snapshot.opened(snapshot),
         {:ok, parts} <-
           drain(fn -> Adapter.next_packed(cursor, view, fixed) end, snapshot, max_rows) do
      Snapshot.close(snapshot, cursor)
      Snapshot.close(snapshot, file)
      {:ok, parts}
    end
    |> Snapshot.in_segment(snapshot, segment)
  end

  # When every tag of the view is already fixed by `filter.tags`, every returned row belongs to
  # that single series, so `Array.group_by` per batch is unnecessary.
  defp fixed_series(filter, view) do
    by_name = Map.new(filter.tags)

    if Enum.all?(view.tags, fn {name, _} -> is_map_key(by_name, name) end) do
      view.tags |> Enum.map(fn {name, _} -> Map.fetch!(by_name, name) end) |> List.to_tuple()
    end
  end

  defp drain(next, snapshot, left, parts \\ []) do
    case next.() do
      {:ok, {0, _, _}} ->
        drain(next, snapshot, left, parts)

      {:ok, {rows, _, _} = part} ->
        Snapshot.count(snapshot, :batches_read)
        Snapshot.count(snapshot, :rows_read, rows)

        if rows > left,
          do: :too_many,
          else: drain(next, snapshot, left - rows, [part | parts])

      :eof ->
        {:ok, parts}

      error ->
        error
    end
  end

  # Buffers can share times. Then their parts are sorted later, as those of files.
  defp read_memory(snapshot, filter, view, max_rows) do
    fields = Enum.zip_with(view.fields, view.types, fn {_, place}, type -> {place, type} end)
    columns = %{tags: Enum.map(view.tags, &elem(&1, 1)), fields: fields}

    Enum.reduce_while(snapshot.tables, {:ok, []}, fn {table, last_seq}, {:ok, parts} ->
      query = snapshot |> Merge.memory_query(filter, view, :asc, last_seq) |> Map.merge(columns)
      left = max_rows - rows(parts)

      case pack_memory(table, query, Buffer.start(query), left, parts) do
        {:ok, parts} -> {:cont, {:ok, parts}}
        :too_many -> {:halt, :too_many}
      end
    end)
  rescue
    # The table goes when the instance stops.
    ArgumentError -> {:error, :closed}
  end

  defp pack_memory(_, _, :done, _, parts), do: {:ok, parts}

  defp pack_memory(table, query, place, left, parts) do
    case Buffer.packed(table, query, place) do
      {{0, _, _, _}, next} ->
        pack_memory(table, query, next, left, parts)

      {{rows, _, _, _}, _} when rows > left ->
        :too_many

      {{rows, series, {times, seqs}, fields}, next} ->
        part = {rows, series, [times, seqs | fields]}
        pack_memory(table, query, next, left - rows, [part | parts])
    end
  end

  defp same_series([tags | series], nil, view), do: same_series(series, tags, view)
  defp same_series([tags | series], tags, view), do: same_series(series, tags, view)
  defp same_series([], tags, _), do: {:ok, tags}

  defp same_series([other | _], tags, view),
    do: {:error, {:several_series, %{tags: [names(view, tags), names(view, other)]}}}

  defp names(view, tags) do
    for {{name, _}, value} <- Enum.zip(view.tags, Tuple.to_list(tags)),
        value != nil,
        into: %{},
        do: {name, value}
  end

  ## Joining

  defp join([], _), do: {:ok, nil}

  defp join(parts, view) do
    parts = for {_, _, [times, seqs | _] = columns} <- parts, do: {ends(times, seqs), columns}
    parts = Enum.sort_by(parts, &elem(&1, 0))

    columns =
      parts |> Enum.map(&elem(&1, 1)) |> Enum.zip_with(&joined/1)

    if in_order?(parts), do: {:ok, columns}, else: Adapter.sort_packed(columns, view)
  end

  defp joined([{_, _} | _] = parts) do
    {numbers, valid} = Enum.unzip(parts)
    {joined(numbers), joined(valid)}
  end

  defp joined(parts), do: IO.iodata_to_binary(parts)

  defp ends(times, seqs) do
    last = byte_size(times) - 8
    {{number(times, 0), number(seqs, 0)}, {number(times, last), number(seqs, last)}}
  end

  defp number(packed, at) do
    <<_::binary-size(^at), number::little-signed-64, _::binary>> = packed
    number
  end

  defp in_order?([{{_, last}, _} | [{{first, _}, _} | _] = parts]),
    do: last < first and in_order?(parts)

  defp in_order?([_]), do: true

  ## Selecting

  defp select(nil, _, _, _), do: {:ok, []}

  defp select([times, _ | fields], tags, plan, view) do
    columns =
      for {{numbers, valid}, type} <- Enum.zip(fields, view.types) do
        # A field that this series never had would make every point one with a missing value.
        if :binary.match(valid, <<1>>) != :nomatch, do: {numbers, valid, type}
      end

    case Enum.reject(columns, &is_nil/1) do
      [] ->
        {:ok, []}

      used ->
        with {:ok, used} <- floats(used),
             {:ok, {indices, offsets}} <- indices(times, used, plan),
             do: {:ok, points(times, columns, indices, offsets, names(view, tags), view)}
    end
  end

  defp floats(columns) do
    Enum.reduce_while(Enum.reverse(columns), {:ok, []}, fn
      {numbers, valid, :float64}, {:ok, done} ->
        {:cont, {:ok, [{numbers, valid} | done]}}

      {numbers, valid, :int64}, {:ok, done} ->
        case Adapter.packed_floats(numbers) do
          {:ok, floats} -> {:cont, {:ok, [{floats, valid} | done]}}
          error -> {:halt, error}
        end
    end)
  end

  defp indices(times, columns, plan) do
    options = [backend: :blood, max_gap: plan.max_gap, gap_policy: plan.gap_policy]
    ys = Enum.map(columns, &elem(&1, 0))
    valid = Enum.map(columns, &elem(&1, 1))

    {:ok,
     case {plan.downsample, ys, valid} do
       {:multivariate, _, _} ->
         Binary.multivariate_segments(times, ys, plan.resolution, [validity: valid] ++ options)

       {algorithm, [y], [valid]} ->
         options = [algorithm: algorithm, validity: valid] ++ options
         Binary.segments(times, y, plan.resolution, options)
     end}
  rescue
    error in ArgumentError ->
      # The one thing about the data that can be wrong.
      minimum = if plan.gap_policy == :strict, do: minimum(times, columns, plan), else: 0

      if minimum > plan.resolution,
        do: {:error, {:resolution_too_low, %{points: plan.resolution, minimum: minimum}}},
        else: reraise(error, __STACKTRACE__)
  end

  # Several fields are selected as LTTB does it for one, of the points that have them all.
  defp minimum(times, [{y, _} | _] = columns, plan) do
    valid =
      columns
      |> Enum.map(&:binary.bin_to_list(elem(&1, 1)))
      |> Enum.zip_with(&Enum.min/1)
      |> :binary.list_to_bin()

    algorithm = if plan.downsample == :multivariate, do: :lttb, else: plan.downsample
    options = [algorithm: algorithm, validity: valid, max_gap: plan.max_gap, backend: :blood]
    Binary.minimum_target(times, y, options)
  end

  defp points(times, columns, indices, offsets, tags, view) do
    names = Enum.map(view.fields, &elem(&1, 0))
    times = for <<time::little-signed-64 <- gather(times, indices, :i64)>>, do: time

    values =
      for column <- columns do
        case column do
          nil -> Enum.map(times, fn _ -> nil end)
          {all, _, :int64} -> for <<v::little-signed-64 <- gather(all, indices, :i64)>>, do: v
          {all, _, :float64} -> for <<v::float-little-64 <- gather(all, indices, :f64)>>, do: v
        end
      end

    points =
      Enum.zip_with([times | values], fn [time | values] ->
        %Point{
          timestamp: DateTime.from_unix!(time, :microsecond),
          tags: tags,
          fields: names |> Enum.zip(values) |> Map.new()
        }
      end)

    offsets = Binary.to_list(offsets)
    counts = Enum.zip_with(tl(offsets), offsets, &-/2)
    {segments, []} = Enum.map_reduce(counts, points, &Enum.split(&2, &1))
    segments
  end

  defp gather(values, indices, type),
    do: Binary.gather(values, indices, type: type, backend: :blood)
end

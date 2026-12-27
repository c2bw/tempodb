defmodule TempoDB.Import do
  @moduledoc false
  # Writes the rows of a Vortex file as points, in the order of the file.
  #
  # Points cannot be deleted one by one, so half a file would be hard to get rid of. The file is therefore read
  # twice: first every row is checked, and only then the first one is written. The file stays open in between.
  #
  # Checking takes several processes. While one batch is written, four others read what comes next. They also fit the
  # points to the schema and encode them for the log, which would otherwise take most of the time of the instance.

  alias TempoDB.{Client, Options, Point, Schema, Telemetry}
  alias TempoDB.Storage.Codec
  alias TempoDB.Storage.Vortex, as: Adapter

  @check_rows 65_536
  @batch_rows 8192
  # Fewer rows are read at once if they are larger than this together.
  @batch_bytes 16 * 1024 * 1024
  @ahead 4
  # A busy instance is asked again after so many milliseconds, for so long.
  @pause 5
  @patience 60_000
  @integers ~w(i8 i16 i32 i64 u8 u16 u32 u64)a
  @floats ~w(f16 f32 f64)a

  def run(server, measurement, path, opts) do
    with {:ok, context} <- Client.context(server),
         limits = context.options,
         {:ok, measurement} <- measurement(measurement, limits),
         :ok <- Options.known(opts, [:time, :tags]),
         {:ok, time} <- name(opts[:time] || "time", :time),
         {:ok, tags} <- tags(opts[:tags]),
         :ok <- if(is_binary(path), do: :ok, else: Options.invalid(:path, "the path of a file")) do
      Adapter.with_source(path, fn file, columns, metadata ->
        with {:ok, plan} <- plan(columns, time, tags || known_tags(metadata), limits, path),
             plan = Map.merge(plan, %{file: file, path: path, limits: limits}),
             {:ok, bytes} <- check(plan),
             {:ok, count} <- write_all(plan, bytes, context, measurement),
             do: {:ok, %{points: count}}
      end)
    end
  end

  defp measurement(name, limits) do
    with {:error, {_, context}} <- Point.name(name, :measurement, limits),
         do: {:error, {:invalid_measurement, Map.delete(context, :part)}}
  end

  defp name(name, _) when is_binary(name), do: {:ok, name}

  defp name(name, _) when is_atom(name) and name not in [nil, true, false],
    do: {:ok, Atom.to_string(name)}

  defp name(_, option), do: Options.invalid(option, "names of columns, as strings or atoms")

  defp tags(nil), do: {:ok, nil}

  defp tags(names) when is_list(names) do
    Enum.reduce_while(names, {:ok, []}, fn name, {:ok, done} ->
      case name(name, :tags) do
        {:ok, name} -> {:cont, {:ok, [name | done]}}
        error -> {:halt, error}
      end
    end)
  end

  defp tags(_), do: Options.invalid(:tags, "a list of names of columns")

  # An exported file says which columns are tags. Other programs do not keep that.
  defp known_tags(%{"tempodb.tags" => names}), do: {:file, String.split(names, "\n", trim: true)}
  defp known_tags(_), do: nil

  ## Columns

  # Works out what each column is, and refuses those that cannot be part of a point.
  defp plan(columns, time, tags, limits, path) do
    {named, tags} =
      case tags do
        {:file, tags} -> {tags, tags}
        tags -> {tags || [], tags}
      end

    others = for {name, type} <- columns, name != time, do: {name, plain(type)}
    missing = is_list(tags) && Enum.find(named, &(not List.keymember?(others, &1, 0)))
    unclear = Enum.find(others, fn {name, type} -> type == :utf8 and kind(name) == nil end)

    with {:ok, unit} <- unit(List.keyfind(columns, time, 0), time, path),
         :ok <- if(missing, do: no_column(missing), else: :ok),
         :ok <- if(tags == nil and unclear != nil, do: unclear(elem(unclear, 0)), else: :ok),
         {:ok, columns} <- describe(others, named, limits, path),
         :ok <- unique(columns, path) do
      # Their order in a point is that of their names.
      {tags, fields} =
        columns |> Enum.sort_by(& &1.name) |> Enum.split_with(&(&1.kind == :tag))

      cond do
        fields == [] ->
          invalid(path, %{reason: "has no column for a field"})

        length(fields) > limits.max_fields ->
          {:error, {:limit_exceeded, %{option: :max_fields, limit: limits.max_fields}}}

        length(tags) > limits.max_tags ->
          {:error, {:limit_exceeded, %{option: :max_tags, limit: limits.max_tags}}}

        true ->
          {:ok, %{time: time, unit: unit, tags: tags, fields: fields}}
      end
    end
  end

  defp no_column(name),
    do: Options.invalid(:tags, "names of columns in the file, which has no #{inspect(name)}")

  defp unclear(name) do
    Options.invalid(
      :tags,
      "a list of the columns that are tags, because #{inspect(name)} could be one"
    )
  end

  defp plain({:nullable, type}), do: type
  defp plain(type), do: type

  defp kind("tag:" <> name), do: {:tag, name}
  defp kind("field:" <> name), do: {:field, name}
  defp kind(_), do: nil

  # How many microseconds one unit has, or how many units one microsecond.
  defp unit(nil, time, path), do: invalid(path, %{column: time, reason: "is not in the file"})

  defp unit({_, type}, time, path) do
    case plain(type) do
      :i64 -> {:ok, {:times, 1}}
      {:timestamp, :us, _} -> {:ok, {:times, 1}}
      {:timestamp, :ms, _} -> {:ok, {:times, 1_000}}
      {:timestamp, :seconds, _} -> {:ok, {:times, 1_000_000}}
      {:timestamp, :ns, _} -> {:ok, {:over, 1_000}}
      _ -> invalid(path, %{column: time, reason: "is no timestamp or integer of 64 bits"})
    end
  end

  defp describe(columns, tags, limits, path) do
    Enum.reduce_while(columns, {:ok, []}, fn {column, type}, {:ok, done} ->
      {kind, name} = kind(column) || {if(column in tags, do: :tag, else: :field), column}
      # The option may say that a column with another kind in its name is a tag.
      kind = if column in tags, do: :tag, else: kind

      with {:ok, type} <- type(kind, type),
           {:ok, name} <- Point.name(name, :fields, limits) do
        {:cont, {:ok, [%{column: column, kind: kind, name: name, type: type} | done]}}
      else
        {:error, {_, %{reason: reason}}} ->
          {:halt, invalid(path, %{column: column, reason: reason})}
      end
    end)
  end

  defp type(_, :utf8), do: {:ok, :string}
  defp type(:tag, _), do: unsupported("is a tag, but has no text")
  defp type(_, :bool), do: {:ok, :boolean}
  defp type(_, type) when type in @integers, do: {:ok, :int64}
  defp type(_, type) when type in @floats, do: {:ok, :float64}
  # Whole numbers.
  defp type(_, {:decimal, _, 0}), do: {:ok, :int64}

  defp type(_, _),
    do: unsupported("has a type that fields cannot have: cast it to a number, text or boolean")

  defp unsupported(reason), do: {:error, {:invalid_file, %{reason: reason}}}

  defp unique(columns, path) do
    keys = Enum.map(columns, &{&1.kind, &1.name})

    case keys -- Enum.uniq(keys) do
      [] ->
        :ok

      [key | _] ->
        # The one with its kind in front.
        same = for c <- columns, {c.kind, c.name} == key, do: c.column
        column = Enum.find(same, &(kind(&1) != nil))
        invalid(path, %{column: column, reason: "has the same name as another column"})
    end
  end

  defp invalid(path, details), do: {:error, {:invalid_file, Map.put(details, :path, path)}}

  ## Rows

  # Returns the bytes that all points take in memory.
  defp check(plan) do
    size = fn points, sum -> Enum.reduce(points, sum, &(elem(&1, 3) + &2)) end

    plan
    |> read_ranges(@check_rows, Adapter.parallel(1), &read(&1, plan, 0, size))
    |> reduce(0, fn
      {:ok, bytes}, sum -> {:ok, sum + bytes}
      error, _ -> error
    end)
  end

  defp write_all(plan, bytes, context, measurement) do
    average = div(bytes, max(Adapter.count(plan.file), 1)) + 1
    rows = @batch_bytes |> div(average) |> min(@batch_rows) |> max(1)
    # The first batch is the last one of the list.
    keep = fn points, batches ->
      points
      |> batches(plan.limits)
      |> Enum.reduce(batches, &[request(&1, context, measurement) | &2])
    end

    plan
    |> read_ranges(rows, @ahead, &read(&1, plan, [], keep))
    |> reduce(0, fn
      {:ok, batches}, count -> batches |> Enum.reverse() |> reduce(count, &store(&1, &2, context))
      error, _ -> error
    end)
  end

  # The results of a function for each range of rows, in their order.
  defp read_ranges(plan, size, at_once, fun) do
    count = Adapter.count(plan.file)

    0..(count - 1)//size
    |> Task.async_stream(&fun.({&1, min(size, count - &1)}),
      max_concurrency: at_once,
      timeout: :infinity
    )
    |> Stream.map(fn {:ok, result} -> result end)
  end

  defp read({_, 0}, _, acc, _), do: {:ok, acc}

  defp read({start, left}, plan, acc, fun) do
    count = min(left, @batch_rows)

    result =
      case Adapter.rows_at(plan.file, start, count) do
        {:ok, table} -> add(table, plan, start, acc, fun)
        :too_large -> read_large({start, count}, plan, acc, fun)
        error -> error
      end

    with {:ok, acc} <- result, do: read({start + count, left - count}, plan, acc, fun)
  end

  defp add(table, plan, row, acc, fun) do
    with {:ok, columns} <- Adapter.lists(table),
         {:ok, points} <- points(columns, plan, row),
         do: {:ok, fun.(points, acc)}
  end

  defp read_large({start, count}, plan, acc, fun) do
    with {:ok, cursor} <- Adapter.large_rows_at(plan.file, start, count) do
      try do
        steps(cursor, plan, start, acc, fun)
      after
        Adapter.close(cursor)
      end
    end
  end

  defp steps(cursor, plan, row, acc, fun) do
    with {:ok, table} <- Adapter.next(cursor),
         {:ok, acc} <- add(table, plan, row, acc, fun) do
      steps(cursor, plan, row + Adapter.size(table), acc, fun)
    else
      :eof -> {:ok, acc}
      error -> error
    end
  end

  defp reduce(items, acc, fun) do
    Enum.reduce_while(items, {:ok, acc}, fn item, {:ok, acc} ->
      case fun.(item, acc) do
        {:ok, acc} -> {:cont, {:ok, acc}}
        error -> {:halt, error}
      end
    end)
  end

  # Points with the bytes that they take in memory, as `TempoDB.Point.normalize/5` returns them.
  defp points(columns, plan, row) do
    all = plan.tags ++ plan.fields
    values = [columns[plan.time] | Enum.map(all, &columns[&1.column])]
    fixed = Point.overhead(length(all))

    {:ok,
     values
     |> Enum.zip_with(& &1)
     |> Enum.with_index(row)
     |> Enum.map(fn {[time | values], row} ->
       time = time(time, plan.unit) || bad(plan, plan.time, row, "is no time in microseconds")
       {tags, values, bytes} = tags(plan.tags, values, [], fixed, plan, row)
       {fields, bytes} = fields(plan.fields, values, [], bytes, plan, row)
       {time, tags, fields, bytes}
     end)}
  catch
    {:bad, error} -> error
  end

  defp bad(plan, column, row, reason),
    do: throw({:bad, invalid(plan.path, %{column: column, row: row, reason: reason})})

  defp time(nil, _), do: nil

  defp time(time, {:times, factor}), do: valid(time * factor)
  defp time(time, {:over, count}), do: if(rem(time, count) == 0, do: valid(div(time, count)))

  defp valid(time), do: with({:ok, time} <- Point.time(time), do: time, else: (_ -> nil))

  defp tags([], values, done, bytes, _, _), do: {Enum.reverse(done), values, bytes}

  # Named all the same, so that all points have the same columns, which is the short way for the schema.
  defp tags([tag | tags], [nil | values], done, bytes, plan, row),
    do: tags(tags, values, [{tag.name, nil} | done], bytes, plan, row)

  defp tags([tag | tags], [value | values], done, bytes, plan, row) do
    bytes = bytes + text(value, tag, plan, row)
    tags(tags, values, [{tag.name, value} | done], bytes, plan, row)
  end

  defp fields([], [], done, bytes, _, _), do: {Enum.reverse(done), bytes}

  defp fields([field | fields], [value | values], done, bytes, plan, row) do
    more =
      case field.type do
        _ when value == nil ->
          0

        :string ->
          text(value, field, plan, row)

        :int64 when value not in -0x8000000000000000..0x7FFFFFFFFFFFFFFF//1 ->
          bad(plan, field.column, row, "is an integer beyond 64 bits")

        :float64 when not is_float(value) ->
          bad(plan, field.column, row, "is not a finite number")

        _ ->
          0
      end

    # With its type also when it is nil, so that a column without values is known.
    fields(fields, values, [{field.name, field.type, value} | done], bytes + more, plan, row)
  end

  defp text(value, column, plan, row) do
    cond do
      byte_size(value) > plan.limits.max_string_bytes ->
        bad(plan, column.column, row, "is longer than :max_string_bytes")

      not String.valid?(value, :fast_ascii) ->
        bad(plan, column.column, row, "is not UTF-8")

      true ->
        byte_size(value)
    end
  end

  # Their estimate in memory is above what they take in the log.
  defp batches(points, limits) do
    Enum.chunk_while(
      points,
      {[], 0, 0},
      fn {_, _, _, size} = point, {chunk, count, bytes} ->
        if count == limits.max_batch_points or
             (count > 0 and bytes + size > limits.max_batch_bytes),
           do: {:cont, {Enum.reverse(chunk), count, bytes}, {[point], 1, size}},
           else: {:cont, {[point | chunk], count + 1, bytes + size}}
      end,
      fn
        {_, 0, _} -> {:cont, nil}
        {chunk, count, bytes} -> {:cont, {Enum.reverse(chunk), count, bytes}, nil}
      end
    )
  end

  # What the instance is asked for a batch. If the measurement has all of its columns, only the log and the memory are left
  # to it. If not, or if a type differs, it works out the schema or the error. Should the schema get more columns until
  # then, the instance sees that by its version.
  defp request({points, count, bytes}, context, measurement) do
    points = for {time, tags, fields, _} <- points, do: {measurement, time, tags, fields}

    request =
      with %Schema{} = schema <- known(context, measurement),
           {payload, first, rows} <- fit(points, schema, context.options, <<0::16>>, nil, []) do
        %{id: id, version: version} = schema
        {:write_fitted, %{id => version}, count, bytes, payload, %{id => first}, rows}
      else
        _ -> {:write, points, bytes}
      end

    {request, count, bytes}
  end

  defp known(%{epoch: table}, measurement) do
    case :ets.lookup(table, :current) do
      [{:current, %{ids: %{^measurement => id}, schemas: schemas}}] -> Map.fetch!(schemas, id)
      _ -> nil
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> nil
  end

  # The payload of a frame without new schemas, the lowest time, and the rows.
  defp fit([], _, _, payload, first, rows), do: {payload, first, Enum.reverse(rows)}

  defp fit([{_, time, _, _} = point | points], %{id: id} = schema, options, payload, first, rows) do
    case Schema.fit(schema, point, options) do
      {:ok, ^schema, tags, fields} ->
        payload = Codec.row(payload, id, {{time, nil}, tags, fields})
        first = if first == nil or time < first, do: time, else: first
        fit(points, schema, options, payload, first, [{id, time, tags, fields} | rows])

      _ ->
        nil
    end
  end

  defp store({request, count, bytes}, stored, context) do
    until = System.monotonic_time(:millisecond) + @patience

    case write(context, request, count, bytes, until) do
      :ok ->
        {:ok, stored + count}

      {:error, _} = error when stored == 0 ->
        error

      {:error, reason} ->
        {:error, {:import_stopped, %{points: stored, reason: reason}}}
    end
  end

  defp write(context, request, count, bytes, until) do
    started = System.monotonic_time()
    result = Client.call(context, request, bytes)
    Telemetry.write(context.options, started, count, bytes, result)

    if result == {:error, :busy} and System.monotonic_time(:millisecond) < until do
      Process.sleep(@pause)
      write(context, request, count, bytes, until)
    else
      result
    end
  end
end

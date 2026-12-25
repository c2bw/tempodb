defmodule TempoDB do
  @moduledoc """
  An embedded time-series database that keeps its data as Vortex files in a local directory.

      {:ok, db} = TempoDB.open("./metrics")
      :ok = TempoDB.write(db, "cpu", %{usage: 42.5}, tags: %{host: "server-01"})
      {:ok, [point]} = TempoDB.query(db, "cpu")
      point.fields["usage"]
      #=> 42.5
      :ok = TempoDB.close(db)

  Or under a supervisor:

      children = [{TempoDB, name: MyApp.Metrics, path: "./data/metrics"}]

  ## Points

  A point belongs to a measurement and has a time, tags and fields. Tags are strings that say
  where it comes from. Fields hold integers of 64 bits, floats, strings, booleans or `nil`. Names
  may be given as atoms and are always returned as strings.

  The first value of a field fixes its type. An integer is not a float, so write `1.0` where a
  float is meant. A field may be `nil` once its type is known.

  Later points may bring new tags and fields, and may leave out known ones. A field that a point
  does not have reads as `nil`, and a tag that it does not have is not among its tags. The option
  `:schema_changes` can forbid all of this.

  Points may arrive late and may share a time: all are kept. Queries return them by time, and in
  the order of writing within one time.

  ## Durability

  `write/4` and `write_batch/3` return `:ok` after the points are in a log and `fsync` on that log
  has succeeded. Later, points move from the log to Vortex files. A crash of the process or VM at
  any moment loses no acknowledged point. See the architecture notes for what this assumes of the
  system below.

  ## Errors

  Functions return `{:error, reason}`. The reason is an atom, or `{atom, context}` with a map that
  never contains values of points:

    * `:closed` - the instance is not running;
    * `:busy` - a limit on memory, requests or readers is reached, and nothing was written. Try
      again later;
    * `:already_open` - another process has the directory open, on this machine;
    * `:unknown_measurement` - nothing has been written to it;
    * `{:unknown_column, _}` - a query names a tag or field that the measurement does not have;
    * `:unknown_rollup` - from `drop_rollup/3`;
    * `{:is_backup, _}`, `{:not_a_backup, _}`, `{:invalid_destination, _}` - about the directories
      of `backup/2`, `restore/2`, `export/4` and `TempoDB.Offline`;
    * `{:damaged, _}` - from `TempoDB.Offline.verify/1`, with all problems;
    * `:snapshot_expired` - a query or stream took longer than `:max_read_time`;
    * `{:expired, _}` - a point is older than the retention of its measurement;
    * `{:maintenance_failed, _}` - from `maintain/1`. No point is lost, and it is tried again later;
    * `{:overflow, _}` - a sum of floats is beyond their range;
    * `:supervised` - `close/1` is for instances from `open/2`;
    * `{:invalid_option, _}`, `{:invalid_measurement, _}`, `{:invalid_point, _}`,
      `{:schema_conflict, _}`, `{:batch_too_large, _}`, `{:limit_exceeded, _}` - the request is
      at fault, and had no effect. `:index` is the position in a batch;
    * `{:invalid_file, _}` - `import/4` cannot make points of the file. `:column` and `:row`, from 0, say where.
      Nothing was written;
    * `{:import_stopped, _}` - from `import/4`, with the number of `:points` stored before, and the `:reason`;
    * `{:unknown_outcome, _}` - the write **may** have been stored. Writing it again can store it
      twice;
    * `{:unavailable, _}` - the log failed and is being repaired. Nothing was written;
    * `{:flush_failed, _}` - points remain in memory and in the log, and the flush is tried again;
    * `{:result_too_large, _}`, `{:too_many_open_segments, _}` - narrow the range, or set a limit;
    * `{:several_series, _}`, `{:resolution_too_low, _}` - of `:downsample` in `TempoDB.Query`;
    * `{:readers_active, _}` - from `close/1`: queries ran longer than `:close_timeout`. The
      instance is closed all the same;
    * `{:corrupt_segment, _}`, `{:corrupt_wal, _}`, `{:corrupt_root, _}` - damaged files. Nothing
      is repaired or left out silently;
    * `{:not_a_database, _}`, `{:unsupported_version, _}`, `{:unsupported_filesystem, _}`,
      `{:unsupported_platform, _}`, `{:lock_unavailable, _}`, `{:native_unavailable, _}`,
      `{:io, _}` - the directory cannot be opened.
  """

  alias TempoDB.{
    Backup,
    Client,
    Coordinator,
    Import,
    Options,
    Plan,
    Point,
    Query,
    Reader,
    Schema,
    Telemetry
  }

  @min_i64 -0x8000000000000000
  @max_i64 0x7FFFFFFFFFFFFFFF
  @first_time Plan.first_time()
  @last_time DateTime.to_unix(~U[9999-12-31 23:59:59.999999Z], :microsecond)

  @typedoc "What `open/2` returns, or the name of an instance."
  @type db :: pid() | GenServer.name()

  @type reason :: atom() | {atom(), map()}

  @typedoc "Unix microseconds, or a UTC `DateTime`."
  @type time :: DateTime.t() | integer()

  @type fields :: %{(String.t() | atom()) => Point.value()}

  @typedoc "One window and group of an aggregate, see `TempoDB.Query`."
  @type bucket :: %{
          timestamp: DateTime.t() | nil,
          tags: %{String.t() => String.t() | nil},
          values: %{String.t() => number() | nil | %{Query.aggregate() => number() | nil}}
        }

  @typedoc "Points as columns, all of the same length, see `columns/3`."
  @type columns :: %{
          timestamps: [integer()],
          tags: %{String.t() => [String.t() | nil]},
          fields: %{String.t() => [Point.value() | nil]}
        }

  @typedoc "`{measurement, fields}` or `{measurement, fields, options}`, as for `write/4`."
  @type entry ::
          {String.t() | atom(), fields()} | {String.t() | atom(), fields(), keyword()}

  @doc """
  Opens the database in a directory, and creates it when the directory is missing or empty.

  Returns after recovery. The instance does not depend on the calling process: it runs until
  `close/1` or the end of the application. Options are those of `TempoDB.Options`.
  """
  @spec open(Path.t(), keyword()) :: {:ok, db()} | {:error, reason()}
  def open(path, opts \\ []) do
    opts = if Keyword.keyword?(opts), do: Keyword.put(opts, :path, path), else: opts

    with {:ok, options} <- Options.new(opts) do
      spec = %{
        id: Coordinator,
        start: {Coordinator, :start_link, [{options, :standalone}]},
        restart: :temporary,
        shutdown: 30_000
      }

      supervisor = {:via, PartitionSupervisor, {TempoDB.Instances, self()}}
      DynamicSupervisor.start_child(supervisor, spec)
    end
  end

  @doc """
  Starts an instance that is linked to the caller, for use in a supervisor.

  Takes the options of `TempoDB.Options`, of which `:path` is required. When its supervisor stops
  it, the log is closed without a flush, and the next start replays it.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    with {:ok, options} <- Options.new(opts),
         do: Coordinator.start_link({options, :supervised})
  end

  @doc "A child specification with an ID from the name or path."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: {__MODULE__, opts[:name] || opts[:path]},
      start: {__MODULE__, :start_link, [opts]},
      shutdown: 30_000
    }
  end

  @doc """
  Writes one point.

  Options:

    * `:tags` - a map of names to strings. None by default.
    * `:timestamp` - a UTC `DateTime` or integer Unix microseconds. By default now.
    * `:timeout` - milliseconds to wait for the answer (60,000).

      :ok = TempoDB.write(db, "cpu", %{usage: 42.5}, tags: %{host: "server-01"})
  """
  @spec write(db(), String.t() | atom(), fields(), keyword()) :: :ok | {:error, reason()}
  def write(db, measurement, fields, opts \\ []) do
    if Keyword.keyword?(opts) do
      {timeout, opts} = Keyword.split(opts, [:timeout])

      with {:error, {code, %{index: 0} = context}} <-
             write_batch(db, [{measurement, fields, opts}], timeout),
           do: {:error, {code, Map.delete(context, :index)}}
    else
      Options.known(opts, [])
    end
  end

  @doc """
  Writes many points of one measurement given as columns, mirroring `columns/3`.

      :ok =
        TempoDB.write_columns(db, "cpu", %{
          timestamps: [t1, t2],
          tags: %{"host" => ["h1", "h2"]},
          fields: %{"usage" => [42.5, 43.0]}
        })

  Accepts `:timeout` as `write_batch/3` does.
  """
  @spec write_columns(db(), String.t() | atom(), map(), keyword()) :: :ok | {:error, reason()}
  def write_columns(db, measurement, columns, opts \\ []) do
    with :ok <- Options.known(opts, [:timeout]),
         {:ok, timeout} <- timeout(opts),
         {:ok, context} <- Client.context(db) do
      started = System.monotonic_time()

      case prepare_columns(measurement, columns, context) do
        {:ok, 0, _, _} ->
          :ok

        {:fitted, count, bytes, versions, payload, min_ts, rows} ->
          req = {:write_fitted, versions, count, bytes, payload, min_ts, rows}
          result = Client.call(context, req, bytes, timeout)
          wrote(context, started, count, bytes, result)

        {:ok, count, points, bytes} ->
          result = Client.call(context, {:write, points, bytes}, bytes, timeout)
          wrote(context, started, count, bytes, result)

        error ->
          wrote(context, started, 0, 0, error)
      end
    end
  end

  defp prepare_columns(measurement, %{timestamps: timestamps, fields: fields} = cols, context)
       when is_list(timestamps) and is_map(fields) and not is_struct(fields) do
    tags = Map.get(cols, :tags, %{})
    options = context.options

    cond do
      not is_map(tags) or is_struct(tags) ->
        {:error, {:invalid_point, %{part: :tags, reason: "must be a map"}}}

      timestamps == [] ->
        {:ok, 0, [], 0}

      true ->
        case fit_columns_fast(measurement, timestamps, tags, fields, context) do
          {:fitted, _, _, _, _, _, _} = fitted ->
            fitted

          :fallback ->
            columns_to_entries(measurement, timestamps, tags, fields, options)
        end
    end
  end

  defp prepare_columns(_, _, _) do
    {:error,
     {:invalid_point, %{part: :batch, reason: "must be a map with :timestamps and :fields"}}}
  end

  defp fit_columns_fast(measurement, timestamps, tags_map, fields_map, %{
         epoch: epoch_table,
         options: limits
       })
       when is_binary(measurement) do
    case :ets.lookup(epoch_table, :current) do
      [{:current, %{ids: %{^measurement => id}, schemas: schemas}}] ->
        schema = Map.fetch!(schemas, id)

        if map_size(tags_map) == length(schema.tags) and
             map_size(fields_map) == length(schema.fields) do
          with {:ok, tag_lists} <- fetch_column_lists(schema.tags, tags_map),
               {:ok, field_lists} <- fetch_field_column_lists(schema.fields, fields_map) do
            pack_columns_loop(
              schema,
              timestamps,
              tag_lists,
              field_lists,
              limits,
              0,
              0,
              <<0::16>>,
              nil,
              []
            )
          else
            _ -> :fallback
          end
        else
          :fallback
        end

      _ ->
        :fallback
    end
  rescue
    ArgumentError -> :fallback
  end

  defp fit_columns_fast(_, _, _, _, _), do: :fallback

  defp fetch_column_lists(names, map) do
    Enum.reduce_while(names, {:ok, []}, fn name, {:ok, acc} ->
      case map do
        %{^name => list} when is_list(list) -> {:cont, {:ok, [list | acc]}}
        _ -> {:halt, :fallback}
      end
    end)
    |> case do
      {:ok, lists} -> {:ok, Enum.reverse(lists)}
      other -> other
    end
  end

  defp fetch_field_column_lists(fields, map) do
    Enum.reduce_while(fields, {:ok, []}, fn {name, type}, {:ok, acc} ->
      case map do
        %{^name => list} when is_list(list) -> {:cont, {:ok, [{type, list} | acc]}}
        _ -> {:halt, :fallback}
      end
    end)
    |> case do
      {:ok, lists} -> {:ok, Enum.reverse(lists)}
      other -> other
    end
  end

  # Ultra-fast loop for 1 tag + 1 float64 field columnar write.
  defp pack_columns_loop(
         %Schema{id: id, version: ver, tags: [_], fields: [{_, :float64}]},
         ts,
         [tag_col],
         [{:float64, field_col}],
         limits,
         0,
         0,
         payload,
         nil,
         []
       ) do
    pack_1t1f(
      id,
      ver,
      ts,
      tag_col,
      field_col,
      limits.max_batch_points,
      limits.max_string_bytes,
      Point.overhead(2),
      0,
      0,
      payload,
      nil,
      []
    )
  end

  defp pack_columns_loop(
         %Schema{id: id, version: ver},
         [],
         tag_cols,
         field_cols,
         _limits,
         count,
         bytes,
         payload,
         min_ts,
         rows
       ) do
    if Enum.all?(tag_cols, &(&1 == [])) and Enum.all?(field_cols, fn {_, l} -> l == [] end) do
      {:fitted, count, bytes, %{id => ver}, payload, %{id => min_ts}, Enum.reverse(rows)}
    else
      :fallback
    end
  end

  defp pack_columns_loop(
         %Schema{id: id} = schema,
         [t | ts],
         tag_cols,
         field_cols,
         limits,
         count,
         bytes,
         payload,
         min_ts,
         rows
       )
       when is_integer(t) and t >= @first_time and t <= @last_time do
    if count >= limits.max_batch_points do
      :fallback
    else
      with {:ok, tags_t, next_tags, payload, str_bytes} <-
             take_col_tags(
               tag_cols,
               limits.max_string_bytes,
               <<payload::binary, id::32, t::signed-64>>,
               [],
               [],
               0
             ),
           {:ok, fields_t, next_fields, payload, str_bytes} <-
             take_col_fields(field_cols, limits.max_string_bytes, payload, [], [], str_bytes) do
        min_ts = if min_ts == nil or t < min_ts, do: t, else: min_ts
        row_bytes = Point.overhead(tuple_size(tags_t) + tuple_size(fields_t)) + str_bytes

        pack_columns_loop(
          schema,
          ts,
          next_tags,
          next_fields,
          limits,
          count + 1,
          bytes + row_bytes,
          payload,
          min_ts,
          [{id, t, tags_t, fields_t} | rows]
        )
      else
        _ -> :fallback
      end
    end
  end

  defp pack_columns_loop(_, _, _, _, _, _, _, _, _, _), do: :fallback

  defp pack_1t1f(id, ver, [], [], [], _max_p, _max_s, _oh, count, bytes, payload, min_ts, rows) do
    {:fitted, count, bytes, %{id => ver}, payload, %{id => min_ts}, Enum.reverse(rows)}
  end

  defp pack_1t1f(
         id,
         ver,
         [t | ts],
         [tv | tvs],
         [fv | fvs],
         max_p,
         max_s,
         oh,
         count,
         bytes,
         payload,
         min_ts,
         rows
       )
       when count < max_p and is_integer(t) and t >= @first_time and t <= @last_time and
              is_binary(tv) do
    t_len = byte_size(tv)

    if t_len <= max_s and String.valid?(tv, :fast_ascii) do
      min_ts = if min_ts == nil or t < min_ts, do: t, else: min_ts

      cond do
        is_float(fv) ->
          payload =
            <<payload::binary, id::32, t::signed-64, t_len::32, tv::binary, 1, fv::float-64>>

          pack_1t1f(
            id,
            ver,
            ts,
            tvs,
            fvs,
            max_p,
            max_s,
            oh,
            count + 1,
            bytes + oh + t_len,
            payload,
            min_ts,
            [{id, t, {tv}, {fv}} | rows]
          )

        is_nil(fv) ->
          payload = <<payload::binary, id::32, t::signed-64, t_len::32, tv::binary, 0>>

          pack_1t1f(
            id,
            ver,
            ts,
            tvs,
            fvs,
            max_p,
            max_s,
            oh,
            count + 1,
            bytes + oh + t_len,
            payload,
            min_ts,
            [{id, t, {tv}, {nil}} | rows]
          )

        true ->
          :fallback
      end
    else
      :fallback
    end
  end

  defp pack_1t1f(_, _, _, _, _, _, _, _, _, _, _, _, _), do: :fallback

  defp take_col_tags([], _max_s, payload, vals, rest_cols, bytes),
    do: {:ok, vals |> Enum.reverse() |> List.to_tuple(), Enum.reverse(rest_cols), payload, bytes}

  defp take_col_tags([[v | rest] | cols], max_s, payload, vals, rest_cols, bytes)
       when is_binary(v) do
    len = byte_size(v)

    if len <= max_s and String.valid?(v, :fast_ascii) do
      take_col_tags(
        cols,
        max_s,
        <<payload::binary, len::32, v::binary>>,
        [v | vals],
        [rest | rest_cols],
        bytes + len
      )
    else
      :fallback
    end
  end

  defp take_col_tags(_, _, _, _, _, _), do: :fallback

  defp take_col_fields([], _max_s, payload, vals, rest_cols, bytes),
    do: {:ok, vals |> Enum.reverse() |> List.to_tuple(), Enum.reverse(rest_cols), payload, bytes}

  defp take_col_fields([{type, [v | rest]} | cols], max_s, payload, vals, rest_cols, bytes) do
    case {type, v} do
      {_, nil} ->
        take_col_fields(
          cols,
          max_s,
          <<payload::binary, 0>>,
          [nil | vals],
          [{type, rest} | rest_cols],
          bytes
        )

      {:float64, f} when is_float(f) ->
        take_col_fields(
          cols,
          max_s,
          <<payload::binary, 1, f::float-64>>,
          [f | vals],
          [{type, rest} | rest_cols],
          bytes
        )

      {:int64, i} when is_integer(i) and i >= @min_i64 and i <= @max_i64 ->
        take_col_fields(
          cols,
          max_s,
          <<payload::binary, 1, i::signed-64>>,
          [i | vals],
          [{type, rest} | rest_cols],
          bytes
        )

      {:boolean, true} ->
        take_col_fields(
          cols,
          max_s,
          <<payload::binary, 1, 1>>,
          [true | vals],
          [{type, rest} | rest_cols],
          bytes
        )

      {:boolean, false} ->
        take_col_fields(
          cols,
          max_s,
          <<payload::binary, 1, 0>>,
          [false | vals],
          [{type, rest} | rest_cols],
          bytes
        )

      {:string, s} when is_binary(s) ->
        len = byte_size(s)

        if len <= max_s and String.valid?(s, :fast_ascii) do
          take_col_fields(
            cols,
            max_s,
            <<payload::binary, 1, len::32, s::binary>>,
            [s | vals],
            [{type, rest} | rest_cols],
            bytes + len
          )
        else
          :fallback
        end

      _ ->
        :fallback
    end
  end

  defp take_col_fields(_, _, _, _, _, _), do: :fallback

  defp columns_to_entries(measurement, timestamps, tags_map, fields_map, options) do
    n = length(timestamps)
    tag_pairs = Enum.to_list(tags_map)
    field_pairs = Enum.to_list(fields_map)

    valid_lists? =
      Enum.all?(tag_pairs, fn {_, v} -> is_list(v) and length(v) == n end) and
        Enum.all?(field_pairs, fn {_, v} -> is_list(v) and length(v) == n end)

    if not valid_lists? do
      {:error,
       {:invalid_point, %{part: :batch, reason: "all columns must be lists of equal length"}}}
    else
      entries = build_entries_from_columns(measurement, timestamps, tag_pairs, field_pairs, [])
      prepare(entries, options, nil)
    end
  end

  defp build_entries_from_columns(_m, [], _tags, _fields, acc), do: Enum.reverse(acc)

  defp build_entries_from_columns(m, [t | ts], tag_pairs, field_pairs, acc) do
    {tags, next_tags} = pop_tag_map(tag_pairs, %{}, [])
    {fields, next_fields} = pop_field_map(field_pairs, %{}, [])
    opts = if map_size(tags) == 0, do: [timestamp: t], else: [tags: tags, timestamp: t]
    build_entries_from_columns(m, ts, next_tags, next_fields, [{m, fields, opts} | acc])
  end

  defp pop_tag_map([], map, rest), do: {map, Enum.reverse(rest)}

  defp pop_tag_map([{k, [nil | vs]} | pairs], map, rest),
    do: pop_tag_map(pairs, map, [{k, vs} | rest])

  defp pop_tag_map([{k, [v | vs]} | pairs], map, rest),
    do: pop_tag_map(pairs, Map.put(map, k, v), [{k, vs} | rest])

  defp pop_field_map([], map, rest), do: {map, Enum.reverse(rest)}

  defp pop_field_map([{k, [v | vs]} | pairs], map, rest),
    do: pop_field_map(pairs, Map.put(map, k, v), [{k, vs} | rest])

  @doc """
  Writes several points, of any measurements, together: all are stored or none.

  Points without a `:timestamp` share one. Takes `:timeout` as `write/4` does.

      :ok =
        TempoDB.write_batch(db, [
          {"cpu", %{usage: 42.5}, tags: %{host: "server-01"}},
          {"memory", %{used_bytes: 8192}, tags: %{host: "server-01"}}
        ])
  """
  @spec write_batch(db(), [entry()], keyword()) :: :ok | {:error, reason()}
  def write_batch(db, entries, opts \\ []) do
    with :ok <- Options.known(opts, [:timeout]),
         {:ok, timeout} <- timeout(opts),
         {:ok, context} <- Client.context(db) do
      started = System.monotonic_time()

      case prepare_batch(entries, context) do
        {:ok, 0, _, _} ->
          :ok

        {:fitted, count, bytes, versions, payload, min_ts, rows} ->
          req = {:write_fitted, versions, count, bytes, payload, min_ts, rows}
          result = Client.call(context, req, bytes, timeout)
          wrote(context, started, count, bytes, result)

        {:ok, count, points, bytes} ->
          result = Client.call(context, {:write, points, bytes}, bytes, timeout)
          wrote(context, started, count, bytes, result)

        error ->
          wrote(context, started, 0, 0, error)
      end
    end
  end

  defp prepare_batch([], _context), do: {:ok, 0, [], 0}

  defp prepare_batch(entries, %{epoch: epoch_table, options: options}) when is_list(entries) do
    case :ets.lookup(epoch_table, :current) do
      [{:current, %{ids: ids, schemas: schemas}}] when map_size(ids) > 0 ->
        case fit_batch(entries, ids, schemas, options, nil, nil, 0, 0, <<0::16>>, %{}, %{}, []) do
          {:fitted, _, _, _, _, _, _} = fitted ->
            fitted

          {:fallback, now} ->
            prepare(entries, options, now)
        end

      _ ->
        prepare(entries, options, nil)
    end
  rescue
    ArgumentError -> prepare(entries, options, nil)
  end

  defp prepare_batch(entries, %{options: options}), do: prepare(entries, options, nil)

  # Single-pass caller-side normalization, schema fitting, and WAL payload binary encoding for
  # entries matching an already-known schema. Falls back seamlessly on any new column/measurement
  # or error so error shapes and messages remain identical.
  defp fit_batch(
         [],
         _ids,
         _schemas,
         _opts,
         _now,
         _last,
         count,
         bytes,
         payload,
         versions,
         min_ts,
         rows
       ) do
    {:fitted, count, bytes, versions, payload, min_ts, Enum.reverse(rows)}
  end

  defp fit_batch(
         [entry | rest],
         ids,
         schemas,
         opts,
         now,
         last,
         count,
         bytes,
         payload,
         versions,
         min_ts,
         rows
       ) do
    if count >= opts.max_batch_points do
      {:fallback, now}
    else
      case resolve_schema(entry, last, ids, schemas) do
        {:ok, schema} ->
          case fit_entry(entry, schema, now, opts, payload) do
            {:ok, time, tags_t, fields_t, row_bytes, payload, now} ->
              id = schema.id

              versions =
                if is_map_key(versions, id),
                  do: versions,
                  else: Map.put(versions, id, schema.version)

              min_ts =
                case min_ts do
                  %{^id => prev} when prev <= time -> min_ts
                  _ -> Map.put(min_ts, id, time)
                end

              fit_batch(
                rest,
                ids,
                schemas,
                opts,
                now,
                schema,
                count + 1,
                bytes + row_bytes,
                payload,
                versions,
                min_ts,
                [{id, time, tags_t, fields_t} | rows]
              )

            {:fallback, now} ->
              {:fallback, now}
          end

        :fallback ->
          {:fallback, now}
      end
    end
  end

  defp fit_batch(_, _, _, _, now, _, _, _, _, _, _, _), do: {:fallback, now}

  defp resolve_schema({m, _, _}, %Schema{measurement: m} = s, _, _), do: {:ok, s}
  defp resolve_schema({m, _}, %Schema{measurement: m} = s, _, _), do: {:ok, s}

  defp resolve_schema({m, _, _}, _, ids, schemas) when is_binary(m) do
    case ids do
      %{^m => id} -> {:ok, Map.fetch!(schemas, id)}
      _ -> :fallback
    end
  end

  defp resolve_schema({m, _}, _, ids, schemas) when is_binary(m) do
    case ids do
      %{^m => id} -> {:ok, Map.fetch!(schemas, id)}
      _ -> :fallback
    end
  end

  defp resolve_schema(_, _, _, _), do: :fallback

  # Fast specialized path: 1 string tag + 1 float64 field (the dominant time-series shape).
  defp fit_entry(
         {_, fields_map, opts},
         %Schema{id: id, tags: [tk], fields: [{fk, :float64}]},
         now,
         limits,
         payload
       )
       when is_map(fields_map) and not is_struct(fields_map) and map_size(fields_map) == 1 do
    with {:ok, tags_map, time, now} <- fast_opts(opts, now, limits),
         true <- is_map(tags_map) and not is_struct(tags_map) and map_size(tags_map) == 1,
         %{^tk => tv} <- tags_map,
         true <-
           is_binary(tv) and byte_size(tv) <= limits.max_string_bytes and
             String.valid?(tv, :fast_ascii),
         %{^fk => fv} <- fields_map do
      cond do
        is_float(fv) ->
          t_len = byte_size(tv)

          payload =
            <<payload::binary, id::32, time::signed-64, t_len::32, tv::binary, 1, fv::float-64>>

          {:ok, time, {tv}, {fv}, Point.overhead(2) + t_len, payload, now}

        is_nil(fv) ->
          t_len = byte_size(tv)
          payload = <<payload::binary, id::32, time::signed-64, t_len::32, tv::binary, 0>>
          {:ok, time, {tv}, {nil}, Point.overhead(2) + t_len, payload, now}

        true ->
          {:fallback, now}
      end
    else
      _ -> {:fallback, now}
    end
  end

  # General known-schema fast path for any tag/field arity and types.
  defp fit_entry(entry, %Schema{id: id, tags: s_tags, fields: s_fields}, now, limits, payload) do
    {fields_map, opts} =
      case entry do
        {_, f, o} -> {f, o}
        {_, f} -> {f, []}
      end

    t_count = length(s_tags)
    f_count = length(s_fields)

    with true <-
           is_map(fields_map) and not is_struct(fields_map) and map_size(fields_map) == f_count,
         {:ok, tags_map, time, now} <- fast_opts(opts, now, limits),
         true <- is_map(tags_map) and not is_struct(tags_map) and map_size(tags_map) == t_count,
         {:ok, tags_t, payload, str_bytes} <-
           fit_known_tags(
             s_tags,
             tags_map,
             limits,
             <<payload::binary, id::32, time::signed-64>>,
             [],
             0
           ),
         {:ok, fields_t, payload, str_bytes} <-
           fit_known_fields(s_fields, fields_map, limits, payload, [], str_bytes) do
      {:ok, time, tags_t, fields_t, Point.overhead(t_count + f_count) + str_bytes, payload, now}
    else
      _ -> {:fallback, now}
    end
  end

  defp fast_opts([], now, limits) do
    now = now || limits.clock.()
    if valid_time?(now), do: {:ok, %{}, now, now}, else: :fallback
  end

  defp fast_opts([tags: tags], now, limits) do
    now = now || limits.clock.()
    if valid_time?(now), do: {:ok, tags, now, now}, else: :fallback
  end

  defp fast_opts([timestamp: t], now, _limits) when is_integer(t) do
    if valid_time?(t), do: {:ok, %{}, t, now}, else: :fallback
  end

  defp fast_opts([tags: tags, timestamp: t], now, _limits) when is_integer(t) do
    if valid_time?(t), do: {:ok, tags, t, now}, else: :fallback
  end

  defp fast_opts([timestamp: t, tags: tags], now, _limits) when is_integer(t) do
    if valid_time?(t), do: {:ok, tags, t, now}, else: :fallback
  end

  defp fast_opts(_, _, _), do: :fallback

  defp valid_time?(t), do: t >= @first_time and t <= @last_time

  defp fit_known_tags([], _map, _limits, payload, acc, bytes),
    do: {:ok, acc |> Enum.reverse() |> List.to_tuple(), payload, bytes}

  defp fit_known_tags([k | ks], map, limits, payload, acc, bytes) do
    case map do
      %{^k => v} when is_binary(v) ->
        len = byte_size(v)

        if len <= limits.max_string_bytes and String.valid?(v, :fast_ascii) do
          fit_known_tags(
            ks,
            map,
            limits,
            <<payload::binary, len::32, v::binary>>,
            [v | acc],
            bytes + len
          )
        else
          :fallback
        end

      _ ->
        :fallback
    end
  end

  defp fit_known_fields([], _map, _limits, payload, acc, bytes),
    do: {:ok, acc |> Enum.reverse() |> List.to_tuple(), payload, bytes}

  defp fit_known_fields([{k, type} | fs], map, limits, payload, acc, bytes) do
    case map do
      %{^k => nil} ->
        fit_known_fields(fs, map, limits, <<payload::binary, 0>>, [nil | acc], bytes)

      %{^k => v} when type == :float64 and is_float(v) ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, v::float-64>>, [v | acc], bytes)

      %{^k => v} when type == :int64 and is_integer(v) and v >= @min_i64 and v <= @max_i64 ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, v::signed-64>>, [v | acc], bytes)

      %{^k => true} when type == :boolean ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, 1>>, [true | acc], bytes)

      %{^k => false} when type == :boolean ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, 0>>, [false | acc], bytes)

      %{^k => v} when type == :string and is_binary(v) ->
        len = byte_size(v)

        if len <= limits.max_string_bytes and String.valid?(v, :fast_ascii) do
          fit_known_fields(
            fs,
            map,
            limits,
            <<payload::binary, 1, len::32, v::binary>>,
            [v | acc],
            bytes + len
          )
        else
          :fallback
        end

      _ ->
        :fallback
    end
  end

  defp prepare(entries, options, now) do
    with {:ok, count} <- count(entries, options.max_batch_points),
         {:ok, points, bytes} <- normalize(entries, options, now),
         do: {:ok, count, points, bytes}
  end

  defp wrote(context, started, count, bytes, result) do
    Telemetry.write(context.options, started, count, bytes, result)
    result
  end

  defp timeout(opts) do
    case Keyword.get(opts, :timeout, 60_000) do
      timeout when is_integer(timeout) and timeout in 0..0xFFFFFFFF -> {:ok, timeout}
      :infinity -> {:ok, :infinity}
      _ -> Options.invalid(:timeout, "milliseconds or :infinity")
    end
  end

  # Stops at the limit, however long the list is.
  defp count(entries, max), do: count(entries, max, 0)
  defp count([], _max, count), do: {:ok, count}
  defp count([_ | rest], max, count) when count < max, do: count(rest, max, count + 1)

  defp count([_ | _], max, _),
    do: {:error, {:batch_too_large, %{option: :max_batch_points, limit: max}}}

  defp count(_, _, count),
    do: {:error, {:invalid_point, %{index: count, part: :batch, reason: "must be a list"}}}

  defp normalize(entries, options, now) do
    now = now || options.clock.()

    entries
    |> Enum.reduce_while({[], 0, 0}, fn entry, {points, bytes, index} ->
      case entry(entry, now, options) do
        {:ok, point, size} ->
          {:cont, {[point | points], bytes + size, index + 1}}

        {:error, {code, context}} ->
          {:halt, {:error, {code, Map.put(context, :index, index)}}}
      end
    end)
    |> case do
      {:error, _} = error -> error
      {points, bytes, _} -> {:ok, Enum.reverse(points), bytes}
    end
  end

  defp entry({measurement, fields}, now, options),
    do: Point.normalize(measurement, fields, [], now, options)

  defp entry({measurement, fields, opts}, now, options),
    do: Point.normalize(measurement, fields, opts, now, options)

  defp entry(_, _, _) do
    reason = "must be {measurement, fields} or {measurement, fields, options}"
    {:error, {:invalid_point, %{part: :entry, reason: reason}}}
  end

  @doc """
  Returns the points of a measurement in order of time, or aggregates of them.

  The options are those of `TempoDB.Query`, which has the same as a pipeline:

      {:ok, points} = TempoDB.query(db, "cpu", range: {from, DateTime.add(from, 1, :hour)})

      {:ok, windows} =
        TempoDB.query(db, "cpu",
          range: {:last, 24, :hours},
          tags: %{host: "server-01"},
          select: [:usage],
          interval: {:minutes, 5},
          aggregate: :mean
        )

  Without `:limit`, a result with more rows than the instance allows is an error, never cut
  short. The query sees every write that was acknowledged before it, and none of a later one
  partly.
  """
  @spec query(db(), Query.name(), keyword()) ::
          {:ok, [Point.t()] | [[Point.t()]] | [bucket()]} | {:error, reason()}
  def query(db, measurement, opts \\ []) do
    with {:ok, rows, _stats} <- Reader.all(db, measurement, opts), do: {:ok, rows}
  end

  @doc """
  Returns the points of a measurement as columns, for calculations, charts and exports.

      {:ok, %{timestamps: times, tags: %{"host" => hosts}, fields: %{"usage" => usage}}} =
        TempoDB.columns(db, "cpu", range: {:last, 12, :hours}, select: [:usage])

  These are the points of `query/3` in the same order, without a `TempoDB.Point` for each of them, and many points
  arrive in a fraction of the time. Every column is a list as long as `timestamps`, whose times are integers of Unix
  microseconds. A tag or field that a point does not have is `nil`.

  Takes `:range`, `:tags`, `:select`, `:order` and `:limit`, as in `TempoDB.Query`. The limits on the size of a
  result are the same as for `query/3`.
  """
  @spec columns(db(), Query.name(), keyword()) :: {:ok, columns()} | {:error, reason()}
  def columns(db, measurement, opts \\ []) do
    with {:ok, columns, _stats} <- Reader.columns(db, measurement, opts), do: {:ok, columns}
  end

  @doc """
  Writes the points of a measurement to a new Vortex file, for other programs such as DuckDB.

      {:ok, %{points: _}} = TempoDB.export(db, "cpu", "/exports/cpu.vortex", range: {from, to})

  In DuckDB:

      SELECT time_bucket(INTERVAL 1 HOUR, time) AS hour, host, avg(usage)
      FROM read_vortex('/exports/cpu.vortex') GROUP BY ALL ORDER BY hour;

  The points are those of `query/3`, in order of time, without the limits on the size of a result. Takes `:range`,
  `:tags` and `:select`, as in `TempoDB.Query`. It must be done within `:max_read_time`.

  The file has a column `time`, a timestamp in UTC without a zone, and one with its own name for each tag and field.
  If a tag, a field or `time` share a name, also with other capital letters, those columns are called
  `tag:<name>` and `field:<name>`.

  The directory must exist and be outside of the database. A file that is there already is not replaced, and the
  new one appears only when it is complete. `import/4` reads it again. It has no summaries of rollups, and is no
  replacement for `backup/2`.
  """
  @spec export(db(), Query.name(), Path.t(), keyword()) ::
          {:ok, %{path: Path.t(), points: non_neg_integer(), bytes: non_neg_integer()}}
          | {:error, reason()}
  def export(db, measurement, path, opts \\ []) do
    with {:ok, summary, _stats} <- Reader.export(db, measurement, path, opts), do: {:ok, summary}
  end

  @doc """
  Writes the rows of a Vortex file as points of a measurement, for example from `export/4` or DuckDB.

      {:ok, %{points: _}} = TempoDB.import(db, "cpu", "/exports/cpu.vortex", tags: ["host"])

  DuckDB writes such a file with `COPY (SELECT ...) TO 'cpu.vortex' (FORMAT vortex)`. It needs `::BIGINT` after
  sums of integers, whose type Vortex does not have.

  Options:

    * `:time` - the column with the times (`"time"`). A timestamp, or integers of Unix microseconds. A timestamp
      without a zone is in UTC.
    * `:tags` - the columns that are tags. All others are fields. A file from `export/4` knows its tags, and they
      are needed for any other with text, as text could be both. `[]` means none.

  A column called `tag:<name>` or `field:<name>` is that tag or field. Integers of all sizes become `:int64`, and
  floats `:float64`. A null is a missing tag or `nil`.

  The points are added to those that are there, so importing a file twice stores its points twice. To change points
  that are stored already, export them, change the file, and import it into a new database.

  Every row is checked before the first one is written. After that the file is written in batches, which others can
  see as they come. If that has to stop, the error is `{:import_stopped, %{points: count, reason: reason}}`. It waits
  when the instance is busy, for up to a minute for each batch.
  """
  @spec import(db(), String.t() | atom(), Path.t(), keyword()) ::
          {:ok, %{points: non_neg_integer()}} | {:error, reason()}
  def import(db, measurement, path, opts \\ []), do: Import.run(db, measurement, path, opts)

  @doc "Runs a `TempoDB.Query`, with the result of `query/3`."
  @spec all(Query.t(), db()) ::
          {:ok, [Point.t()] | [[Point.t()]] | [bucket()]} | {:error, reason()}
  def all(%Query{} = query, db) do
    with {:ok, rows, _stats} <- Reader.all(db, query), do: {:ok, rows}
  end

  @doc """
  Runs a `TempoDB.Query` step by step, for results of any size.

      TempoDB.Query.new("cpu") |> TempoDB.stream(db) |> Enum.each(&export/1)

  Points are read as they are taken, at most some thousands ahead for each open file. The limits
  on the size of a result do not apply. An aggregate is computed as a whole before its first
  row, and its limits do apply.

  The snapshot is taken when the enumeration starts, and each enumeration takes its own. Errors
  raise `TempoDB.Error`, also after some points were given out. Files and memory of the snapshot
  are freed when the enumeration ends, is halted or fails, and when its process dies. Enumerate
  in one process, without passing the state on.
  """
  @spec stream(Query.t(), db()) :: Enumerable.t()
  def stream(%Query{} = query, db), do: Reader.stream(query, db)

  @doc """
  Returns the point with the highest time, or `nil` when there is none. Of several with that time,
  it is the one written last. Takes `:range`, `:tags` and `:select`, as in `TempoDB.Query`.
  """
  @spec latest(db(), Query.name(), keyword()) :: {:ok, Point.t() | nil} | {:error, reason()}
  def latest(db, measurement, opts \\ []) do
    with {:ok, point, _stats} <- Reader.latest(db, measurement, opts), do: {:ok, point}
  end

  @doc """
  Moves all points written so far to Vortex files, and returns when that is durable.

  This also happens on its own, see `TempoDB.Options`. It is not needed for durability.
  """
  @spec flush(db()) :: :ok | {:error, reason()}
  def flush(db) do
    with {:ok, context} <- Client.context(db), do: Client.call(context, :flush, 0, :infinity)
  end

  @doc """
  Does all maintenance that there is to do, and returns when that is durable: flushes, refreshes
  rollups, deletes files whose points have all expired, and merges the small files of each day. It also
  rewrites files that hold expired points of some measurements beside points of others.

  This also happens on its own, unless `:maintenance` is `:manual`, but then it leaves files alone
  until merging them is worth it. Reads and writes go on meanwhile.
  """
  @spec maintain(db()) :: :ok | {:error, reason()}
  def maintain(db) do
    with :ok <- flush(db),
         {:ok, context} <- Client.context(db),
         do: Client.call(context, :maintain, 0, :infinity)
  end

  @doc """
  Deletes files whose points or summaries have all expired, without flushing points in memory or
  running compaction.
  """
  @spec expire(db()) :: :ok | {:error, reason()}
  def expire(db) do
    with {:ok, context} <- Client.context(db),
         do: Client.call(context, :expire, 0, :infinity)
  end

  @doc """
  Deletes a rollup with all its summaries, also those of points that have expired.

      :ok = TempoDB.drop_rollup(db, "cpu", {:minutes, 5})

  Leave it out of the option `:rollups` before, or it would come back.
  """
  @spec drop_rollup(db(), Query.name(), {Query.unit(), pos_integer()}) :: :ok | {:error, reason()}
  def drop_rollup(db, measurement, interval) do
    with {:ok, context} <- Client.context(db),
         {:ok, plan} <- Plan.new(measurement, [], context.options),
         {:ok, window} <- Plan.duration(interval, :interval),
         do: Client.call(context, {:drop_rollup, plan.measurement, window}, 0, :infinity)
  end

  @doc """
  Describes an instance: measurements with their columns, points in memory, the checkpoint, files,
  health, and what the last recovery did.
  """
  @spec info(db()) :: {:ok, map()} | {:error, reason()}
  def info(db) do
    with {:ok, context} <- Client.context(db), do: Client.call(context, :info)
  end

  @doc """
  Reads every committed Vortex file and compares it with its checksum and statistics.

  Queries do this on their own for each file before its first use, except for the statistics.
  """
  @spec verify(db()) ::
          {:ok,
           %{
             segments: non_neg_integer(),
             points: non_neg_integer(),
             rollup_files: non_neg_integer()
           }}
          | {:error, reason()}
  def verify(db), do: Reader.verify(db)

  @typedoc """
  A copy of a database. It has all points up to the sequence number, in the order of writing.
  """
  @type copy :: %{
          path: Path.t(),
          sequence: non_neg_integer(),
          points: non_neg_integer(),
          segments: non_neg_integer(),
          rollup_files: non_neg_integer(),
          bytes: non_neg_integer()
        }

  @doc """
  Makes a backup of an open database in a new directory, while writes and queries go on.

      {:ok, backup} = TempoDB.backup(db, "/backups/metrics-2026-12-24")

  The backup has every write that was confirmed before the call, and maybe later ones, as a whole
  number of batches. `:sequence` says how far it goes. The directory must be missing or empty, and
  appears only once all files have been synced, read back and compared. After a crash a directory
  with `.partial-` in its name may be left beside it, which can be deleted.

  A backup cannot be opened, so that nothing changes it by mistake. Use `restore/2`, and
  `TempoDB.Offline.verify/1` to check it from time to time. A backup on the same disk does not
  help when that disk fails.

  Do not copy the directory of an open database by other means.
  """
  @spec backup(db(), Path.t()) :: {:ok, copy()} | {:error, reason()}
  def backup(db, path), do: Backup.create(db, path)

  @doc """
  Makes a database from a backup, in a directory that is missing or empty.

      {:ok, _} = TempoDB.restore("/backups/metrics-2026-12-24", "./data/metrics")
      {:ok, db} = TempoDB.open("./data/metrics")

  Checks every file while copying and after. The backup stays as it is, and the database appears
  only when it is complete.
  """
  @spec restore(Path.t(), Path.t()) :: {:ok, copy()} | {:error, reason()}
  def restore(backup, path), do: Backup.restore(backup, path)

  @doc """
  Closes an instance from `open/2`: refuses new calls, waits for running queries, flushes, and
  frees the directory.

  Whatever it returns, the instance is closed afterwards. After `{:error, {:flush_failed, _}}` the
  points are in the log and return with the next `open/2`.
  """
  @spec close(db()) :: :ok | {:error, reason()}
  def close(db) do
    with {:ok, context} <- Client.context(db) do
      monitor = Process.monitor(context.pid)
      result = Client.call(context, :close, 0, :infinity)

      # The name of the instance is free once its process has ended.
      if result != {:error, :supervised} do
        receive do
          {:DOWN, ^monitor, _, _, _} -> :ok
        after
          30_000 -> :ok
        end
      end

      Process.demonitor(monitor, [:flush])
      result
    end
  end
end

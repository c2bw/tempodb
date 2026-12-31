defmodule TempoDB.Fit do
  @moduledoc false
  # Checks the entries of a batch, puts them in the order of their schemas, and encodes them for the log. This is for
  # points whose measurements have all of their columns, in the process that writes. A point may lack some of those of its
  # measurement, if the options allow that. Everything else is left to the slower way, `:fallback`, which also makes all
  # errors.
  #
  # `TempoDB.Native` does the same for larger batches, and must give the same. See test/unit/fit_test.exs.

  alias TempoDB.{Native, Plan, Point, Schema}

  @min_i64 -0x8000000000000000
  @max_i64 0x7FFFFFFFFFFFFFFF
  @first_time Plan.first_time()
  @last_time DateTime.to_unix(~U[9999-12-31 23:59:59.999999Z], :microsecond)

  # The length of a tag that is absent, see `TempoDB.Storage.Codec`.
  @absent 0xFFFFFFFF

  # For fewer points Elixir is as fast, as another scheduler has to take over for the library.
  @native_points 100

  @type fitted ::
          {:fitted, non_neg_integer(), non_neg_integer(), map(), binary(), map()}

  @doc "Returns the fitted batch, or `:fallback` with the time of the clock if that was asked."
  @spec batch(term(), map(), map(), TempoDB.Options.t()) ::
          fitted() | {:fallback, integer() | nil}
  def batch(entries, ids, schemas, options) do
    if many?(entries, @native_points),
      do: native(entries, ids, schemas, options),
      else: elixir(entries, ids, schemas, options)
  end

  defp many?(_, 0), do: true
  defp many?([_ | rest], n), do: many?(rest, n - 1)
  defp many?(_, _), do: false

  @doc false
  def native(entries, ids, schemas, options) do
    limits =
      {options.max_batch_points, options.max_string_bytes, @first_time, @last_time,
       Point.overhead(0), Point.overhead(1) - Point.overhead(0), lacking(options)}

    case Native.fit_batch(entries, ids, schemas, limits, nil) do
      # A point has no time. The clock may be a function of the user, so it is asked here, and once for a batch.
      :clock ->
        now = options.clock.()

        case Native.fit_batch(entries, ids, schemas, limits, now) do
          {:fitted, _, _, _, _, _} = done -> done
          _ -> {:fallback, now}
        end

      :fallback ->
        {:fallback, nil}

      done ->
        done
    end
  end

  # Points can lack columns only in schemas of at most so many tags and fields. Larger ones, from before the options had
  # these limits, are an error then.
  defp lacking(%{schema_changes: :additive, max_tags: tags, max_fields: fields}),
    do: {tags, fields}

  defp lacking(_), do: nil

  defp lacking?(limits, t_count, f_count) do
    case lacking(limits) do
      {max_tags, max_fields} -> t_count <= max_tags and f_count <= max_fields
      nil -> false
    end
  end

  @doc false
  def elixir(entries, ids, schemas, options),
    do: fit_batch(entries, ids, schemas, options, nil, nil, 0, 0, <<0::16>>, %{}, %{})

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
         min_ts
       ) do
    {:fitted, count, bytes, versions, payload, min_ts}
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
         min_ts
       ) do
    if count >= opts.max_batch_points do
      {:fallback, now}
    else
      case resolve_schema(entry, last, ids, schemas) do
        {:ok, schema} ->
          case fit_entry(entry, schema, now, opts, payload) do
            {:ok, time, row_bytes, payload, now} ->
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
                min_ts
              )

            {:fallback, now} ->
              {:fallback, now}
          end

        :fallback ->
          {:fallback, now}
      end
    end
  end

  defp fit_batch(_, _, _, _, now, _, _, _, _, _, _), do: {:fallback, now}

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

  defp resolve_schema(entry, last, ids, schemas)
       when is_tuple(entry) and tuple_size(entry) in 2..3 do
    case elem(entry, 0) do
      name when is_atom(name) and name not in [nil, true, false] ->
        entry |> put_elem(0, Atom.to_string(name)) |> resolve_schema(last, ids, schemas)

      _ ->
        :fallback
    end
  end

  defp resolve_schema(_, _, _, _), do: :fallback

  @doc "The value of a column in a map. Its name can also be an atom there."
  def value(map, name) do
    case map do
      %{^name => value} -> {:ok, value}
      _ when name in ["nil", "true", "false"] -> :error
      _ -> Map.fetch(map, String.to_existing_atom(name))
    end
  rescue
    ArgumentError -> :error
  end

  # Fast specialized path: 1 string tag + 1 float64 field (the dominant time-series shape).
  defp fit_entry(
         {_, fields_map, opts} = entry,
         %Schema{id: id, tags: [tk], fields: [{fk, :float64}]} = schema,
         now,
         limits,
         payload
       )
       when is_map(fields_map) and not is_struct(fields_map) and map_size(fields_map) == 1 do
    with {:ok, tags_map, time, now} <- fast_opts(opts, now, limits),
         true <- (is_map(tags_map) and map_size(tags_map) == 1) || {:general, now},
         {:ok, tv} <- value(tags_map, tk),
         true <-
           is_binary(tv) and byte_size(tv) <= limits.max_string_bytes and
             String.valid?(tv, :fast_ascii),
         {:ok, fv} <- value(fields_map, fk) do
      cond do
        is_float(fv) ->
          t_len = byte_size(tv)

          payload =
            <<payload::binary, id::32, time::signed-64, t_len::32, tv::binary, 1, fv::float-64>>

          {:ok, time, Point.overhead(2) + t_len, payload, now}

        is_nil(fv) ->
          t_len = byte_size(tv)
          payload = <<payload::binary, id::32, time::signed-64, t_len::32, tv::binary, 0>>
          {:ok, time, Point.overhead(2) + t_len, payload, now}

        true ->
          {:fallback, now}
      end
    else
      # It may lack its tag.
      {:general, now} -> fit_general(entry, schema, now, limits, payload)
      _ -> {:fallback, now}
    end
  end

  defp fit_entry(entry, schema, now, limits, payload),
    do: fit_general(entry, schema, now, limits, payload)

  # General known-schema fast path for any tag/field arity and types.
  defp fit_general(entry, %Schema{id: id, tags: s_tags, fields: s_fields}, now, limits, payload) do
    {fields_map, opts} =
      case entry do
        {_, f, o} -> {f, o}
        {_, f} -> {f, []}
      end

    t_count = length(s_tags)
    f_count = length(s_fields)

    with true <- is_map(fields_map) and not is_struct(fields_map) and map_size(fields_map) > 0,
         no_fields = f_count - map_size(fields_map),
         true <- no_fields == 0 or (no_fields > 0 and lacking?(limits, t_count, f_count)),
         {:ok, tags_map, time, now} <- fast_opts(opts, now, limits),
         true <- is_map(tags_map) and not is_struct(tags_map),
         no_tags = t_count - map_size(tags_map),
         true <- no_tags == 0 or (no_tags > 0 and lacking?(limits, t_count, f_count)),
         {:ok, payload, str_bytes} <-
           fit_known_tags(
             s_tags,
             tags_map,
             limits,
             <<payload::binary, id::32, time::signed-64>>,
             0,
             no_tags
           ),
         {:ok, payload, str_bytes} <-
           fit_known_fields(s_fields, fields_map, limits, payload, str_bytes, no_fields) do
      columns = map_size(tags_map) + map_size(fields_map)
      {:ok, time, Point.overhead(columns) + str_bytes, payload, now}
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

  defp fast_opts([timestamp: t], now, _), do: at(%{}, t, now)
  defp fast_opts([tags: tags, timestamp: t], now, _), do: at(tags, t, now)
  defp fast_opts([timestamp: t, tags: tags], now, _), do: at(tags, t, now)
  defp fast_opts(_, _, _), do: :fallback

  defp at(tags, %DateTime{} = time, now) do
    with {:ok, time} <- Point.time(time), do: at(tags, time, now), else: (_ -> :fallback)
  end

  defp at(tags, time, now) when is_integer(time),
    do: if(valid_time?(time), do: {:ok, tags, time, now}, else: :fallback)

  defp at(_, _, _), do: :fallback

  defp valid_time?(t), do: t >= @first_time and t <= @last_time

  # `lacks` is how many names fewer than the schema the map has. If just so many are not found, then it has no others, and
  # none twice.
  defp fit_known_tags([], _map, _limits, payload, bytes, 0),
    do: {:ok, payload, bytes}

  defp fit_known_tags([k | ks], map, limits, payload, bytes, lacks) do
    case value(map, k) do
      {:ok, v} when is_binary(v) ->
        len = byte_size(v)

        if len <= limits.max_string_bytes and String.valid?(v, :fast_ascii) do
          fit_known_tags(
            ks,
            map,
            limits,
            <<payload::binary, len::32, v::binary>>,
            bytes + len,
            lacks
          )
        else
          :fallback
        end

      :error when lacks > 0 ->
        fit_known_tags(ks, map, limits, <<payload::binary, @absent::32>>, bytes, lacks - 1)

      _ ->
        :fallback
    end
  end

  defp fit_known_tags(_, _, _, _, _, _), do: :fallback

  defp fit_known_fields([], _map, _limits, payload, bytes, 0),
    do: {:ok, payload, bytes}

  defp fit_known_fields([{k, type} | fs], map, limits, payload, bytes, lacks) do
    case value(map, k) do
      {:ok, nil} ->
        fit_known_fields(fs, map, limits, <<payload::binary, 0>>, bytes, lacks)

      {:ok, v} when type == :float64 and is_float(v) ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, v::float-64>>, bytes, lacks)

      {:ok, v} when type == :int64 and is_integer(v) and v >= @min_i64 and v <= @max_i64 ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, v::signed-64>>, bytes, lacks)

      {:ok, true} when type == :boolean ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, 1>>, bytes, lacks)

      {:ok, false} when type == :boolean ->
        fit_known_fields(fs, map, limits, <<payload::binary, 1, 0>>, bytes, lacks)

      {:ok, v} when type == :string and is_binary(v) ->
        len = byte_size(v)

        if len <= limits.max_string_bytes and String.valid?(v, :fast_ascii) do
          fit_known_fields(
            fs,
            map,
            limits,
            <<payload::binary, 1, len::32, v::binary>>,
            bytes + len,
            lacks
          )
        else
          :fallback
        end

      :error when lacks > 0 ->
        fit_known_fields(fs, map, limits, <<payload::binary, 0>>, bytes, lacks - 1)

      _ ->
        :fallback
    end
  end

  defp fit_known_fields(_, _, _, _, _, _), do: :fallback
end

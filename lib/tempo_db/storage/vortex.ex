defmodule TempoDB.Storage.Vortex do
  @moduledoc false
  # The only module that calls Vortex. Checked against release 0.1.10 by
  # test/spikes/vortex_contract_test.exs.
  #
  # Columns are `ts_us` and `seq`, then `tag:<name>` and `field:<name>`. The prefixes are the whole
  # mapping, so names can neither collide nor need escaping.

  alias Vortex.{Array, Cursor, Expr, Scan, Writer}

  # Fixed here, so that an upgrade of Vortex does not change what old readers can open.
  @edition "core2026.08.3"
  @timeout 60_000
  @call [max_rows: 1_000_000, max_bytes: 512 * 1024 * 1024]
  @cursor_bytes 8 * 1024 * 1024
  @packed_rows 32_768
  @large_rows 256
  # Whoever reads packed columns counts their rows.
  @unbounded [max_rows: 0xFFFFFFFFFFFFFFFF, max_bytes: 0xFFFFFFFFFFFFFFFF]
  @types %{int64: :i64, float64: :f64, string: :utf8, boolean: :bool, integer: {:decimal, 38, 0}}

  @statistics [
    rows: :count,
    min_ts: {:min, "ts_us"},
    max_ts: {:max, "ts_us"},
    min_seq: {:min, "seq"},
    max_seq: {:max, "seq"}
  ]

  @doc "Tells whether the native library is there."
  def available do
    {:ok, Vortex.version()}
  rescue
    error -> {:error, {:native_unavailable, %{reason: Exception.message(error)}}}
  end

  @doc """
  How many files one of `readers` queries should read at once. They share the threads of Vortex, of
  which there are 2 to 8 unless the application configures its `:worker_threads`. More would only
  wait for each other.
  """
  def parallel(readers), do: max(1, div(Vortex.Runtime.stats().worker_threads, readers))

  @doc "The columns of a file, as Vortex types."
  def columns(schema) do
    [{"ts_us", :i64}, {"seq", :i64}] ++
      Enum.map(schema.tags, &{"tag:" <> &1, {:nullable, :utf8}}) ++
      Enum.map(schema.fields, fn {name, type} -> {"field:" <> name, {:nullable, @types[type]}} end)
  end

  @doc "What a file says about itself, for reading it without its database."
  def metadata(database_id, segment_id, schema, day, rollup \\ nil) do
    # Names have no control characters, so tabs and newlines can separate them.
    columns =
      Enum.map_join(schema.tags, &"tag:#{&1}\ttag\tstring\t#{&1}\n") <>
        Enum.map_join(schema.fields, fn {name, type} ->
          "field:#{name}\tfield\t#{type}\t#{name}\n"
        end)

    [
      {"tempodb.format", "2"},
      {"tempodb.database_id", Base.encode16(database_id, case: :lower)},
      {"tempodb.segment_id", segment_id},
      {"tempodb.measurement", schema.measurement},
      {"tempodb.measurement_id", Integer.to_string(schema.id)},
      {"tempodb.schema_version", Integer.to_string(schema.version)},
      {"tempodb.utc_day", ~D[1970-01-01] |> Date.add(day) |> Date.to_iso8601()},
      {"tempodb.columns", columns}
    ] ++
      case rollup do
        {%{window: window}, covered} ->
          [
            {"tempodb.rollup_window_us", Integer.to_string(window)},
            {"tempodb.rollup_covered", Integer.to_string(covered)}
          ]

        nil ->
          []
      end
  end

  @doc "The database that a file belongs to, as far as the file can tell."
  def owner(path) do
    with_file(path, fn file ->
      with {:ok, metadata} <- translate(Vortex.metadata(file, max_bytes: 1024 * 1024), path),
           do: {:ok, {metadata["tempodb.database_id"], metadata["tempodb.segment_id"]}}
    end)
  end

  @doc """
  Opens a file of any program for a function, which gets it with its columns and their types, and its metadata.
  """
  def with_source(path, fun) do
    with_file(path, fn file ->
      # More than this is not from TempoDB.
      metadata =
        case Vortex.metadata(file, max_bytes: 1024 * 1024) do
          {:ok, metadata} -> metadata
          _ -> %{}
        end

      case Vortex.schema(file) do
        [_ | _] = columns -> fun.(file, columns, metadata)
        _ -> {:error, {:invalid_file, %{path: path, reason: "is not a table"}}}
      end
    end)
  end

  @doc "How many rows a file has."
  def count(file), do: Vortex.row_count(file)

  @doc "Some rows of a file, with all columns, for `lists/1`, or `:too_large`."
  def rows_at(file, start, count), do: file |> Vortex.row_range(start, count) |> few(count)

  @doc "The same after `:too_large`, as a cursor. Not more than some thousand rows."
  def large_rows_at(file, start, count), do: file |> Vortex.row_range(start, count) |> large()

  # The limit is for whole blocks of the file, of up to 8,192 rows, however few are wanted. So it does not
  # help to read less and less.
  defp few(plan, count) do
    bytes = if count <= @large_rows, do: @unbounded[:max_bytes], else: @cursor_bytes

    case Vortex.collect(plan, timeout: @timeout, max_rows: count, max_bytes: bytes) do
      {:error, %Vortex.Error{code: :resource_limit}} when count > @large_rows -> :too_large
      result -> translate(result, nil)
    end
  end

  # Up to Vortex 0.1.6, some hundred batches in one block ended the VM with a stack overflow when their values were
  # read, so batches could not be much smaller. These are 32 for a block. Vortex 0.1.7 fixed that.
  defp large(plan) do
    options = [batch_size: @large_rows, max_bytes: @unbounded[:max_bytes]]
    translate(Scan.cursor(plan, options), nil)
  end

  @doc "The columns of a table as a map of lists. Times are integers in their unit."
  def lists(table), do: translate(Array.to_columns(table, [structs: false] ++ @unbounded), nil)

  # Sets of tag values for the manifest, up to a size that does not matter there.
  @set_values 32
  @set_bytes 512

  @doc "How many values of a tag, and bytes of them, are kept to tell what is in a file."
  def set_limits, do: {@set_values, @set_bytes}

  @doc """
  Writes and syncs a new file from chunks, which are lists of rows, those of `TempoDB.Buffer.chunks/5`, or
  `{:table, array, tag_sets}` with a table of `sort_together/1`. Returns their statistics, and the values of each tag, or nil for a tag
  with many.
  """
  def write(path, schema, metadata, chunks) do
    with {:ok, stats, sets, _bytes} <- write_staged(path, schema, metadata, chunks, []),
         do: {:ok, stats, sets}
  end

  def write_staged(path, schema, metadata, chunks, opts \\ []) do
    columns = columns(schema)

    options =
      [edition: @edition, metadata: metadata, durability: :none, overwrite: false] ++
        Keyword.take(opts, [:compression, :chunk_rows, :chunk_bytes])

    with {:ok, writer} <- translate(Writer.open(path, columns, options), path) do
      try do
        append = fn array, nil ->
          with :ok <- translate(Writer.append(writer, array, timeout: @timeout), path),
               do: {:ok, nil}
        end

        with {:ok, stats, sets, nil} <- each_chunk(schema, columns, chunks, path, nil, append),
             {:ok, %{bytes: bytes}} <- translate(Writer.finish(writer, timeout: @timeout), path),
             :ok <- sync_file(path) do
          {:ok, stats, sets, bytes}
        end
      after
        # Does nothing to a finished file.
        Writer.abort(writer)
      end
    end
  end

  defp sync_file(path) do
    case :file.open(path, [:read, :raw, :binary]) do
      {:ok, io} ->
        try do
          case :file.sync(io) do
            :ok -> :ok
            {:error, reason} -> {:error, {:io, %{operation: :sync, path: path, reason: reason}}}
          end
        after
          :file.close(io)
        end

      {:error, reason} ->
        {:error, {:io, %{operation: :open, path: path, reason: reason}}}
    end
  end

  @doc """
  Writes and syncs a new file for other programs, with a column `time` and then `columns`, which are names with
  types. `fun` gets a function that appends lists of values for them, and returns `{:ok, _}` or an error. The
  file has its name only once it is complete.
  """
  def export(path, columns, metadata, fun) do
    schema = [
      {"time", {:timestamp, :us, nil}}
      | Enum.map(columns, fn {name, type} -> {name, {:nullable, @types[type]}} end)
    ]

    names = Enum.map(schema, &elem(&1, 0))
    options = [edition: @edition, metadata: metadata, durability: :sync, overwrite: false]

    with {:ok, writer} <- translate(Writer.open(path, schema, options), path) do
      append = fn
        {:array, array} ->
          with :ok <- translate(Writer.append(writer, array, timeout: @timeout), path),
               do: {:ok, nil}

        values ->
          with {:ok, array} <-
                 translate(Array.from_columns(Enum.zip(names, values), schema: schema), path),
               :ok <- translate(Writer.append(writer, array, timeout: @timeout), path),
               do: {:ok, nil}
      end

      try do
        with {:ok, _} <- fun.(append),
             do: translate(Writer.finish(writer, timeout: @timeout), path)
      after
        # Does nothing to a finished file.
        Writer.abort(writer)
      end
    end
  end

  @doc """
  Streams native `%Vortex.Array{}` batches shaped for `export/4` directly from a segment file,
  avoiding Elixir list decoding and re-encoding.
  """
  def export_cursor(file, filter, view, whole?, batch_size \\ 32_768) do
    plan = if whole?, do: file, else: Vortex.filter(file, condition(filter))
    plan = Vortex.select(plan, ["ts_us" | present(file, view)])
    translate(Scan.cursor(plan, batch_size: batch_size, max_bytes: @cursor_bytes), nil)
  end

  def large_export_cursor(file, filter, view, whole?) do
    plan = if whole?, do: file, else: Vortex.filter(file, condition(filter))
    plan = Vortex.select(plan, ["ts_us" | present(file, view)])
    large(plan)
  end

  def to_export_array(batch, view, tag_names, field_names) do
    rows = Array.length(batch)
    found = MapSet.new(names(batch))

    schema =
      [{"time", {:timestamp, :us, nil}}] ++
        Enum.map(tag_names, &{&1, {:nullable, :utf8}}) ++
        Enum.zip_with(field_names, view.types, fn name, type ->
          {name, {:nullable, @types[type]}}
        end)

    with {:ok, ts_child} <- translate(Array.child(batch, "ts_us"), nil),
         {:ok, {ts_bin, nil}} <- translate(Array.to_buffer(ts_child, @unbounded), nil),
         {:ok, ts_arr} <- translate(Array.from_buffer(ts_bin, {:timestamp, :us, nil}), nil),
         {:ok, tag_cols} <- export_children(batch, found, rows, view.tags, tag_names, "tag:"),
         {:ok, field_cols} <-
           export_children(batch, found, rows, view.fields, field_names, "field:") do
      translate(
        Array.from_columns([{"time", ts_arr} | tag_cols ++ field_cols], schema: schema),
        nil
      )
    end
  end

  defp export_children(batch, found, rows, view_cols, export_names, prefix) do
    Enum.zip(view_cols, export_names)
    |> Enum.reduce_while({:ok, []}, fn {{name, _}, out_name}, {:ok, acc} ->
      src = prefix <> name

      if src in found do
        case translate(Array.child(batch, src), nil) do
          {:ok, arr} -> {:cont, {:ok, [{out_name, arr} | acc]}}
          error -> {:halt, error}
        end
      else
        {:cont, {:ok, [{out_name, List.duplicate(nil, rows)} | acc]}}
      end
    end)
    |> case do
      {:ok, cols} -> {:ok, Enum.reverse(cols)}
      error -> error
    end
  end

  @doc """
  The same in memory, without metadata: returns `{:ok, bytes, statistics, tag_sets}`. All of the table
  is in memory at once.
  """
  def build(schema, chunks) do
    keep = &{:ok, [&1 | &2]}

    with {:ok, stats, sets, arrays} <-
           each_chunk(schema, columns(schema), chunks, nil, [], keep),
         {:ok, table} <- translate(Array.concat(Enum.reverse(arrays), @call), nil),
         {:ok, bytes} <-
           translate(Array.to_binary(table, edition: @edition, timeout: @timeout), nil),
         do: {:ok, bytes, stats, sets}
  end

  # Gives each chunk as an array to a function, with what it returned for the one before.
  defp each_chunk(schema, columns, chunks, path, acc, fun) do
    empty = %{rows: 0, min_ts: nil, max_ts: nil, min_seq: nil, max_seq: nil}
    sets = Enum.map(schema.tags, fn _ -> [] end)

    Enum.reduce_while(chunks, {:ok, empty, sets, acc}, fn
      {:table, array, found}, {:ok, stats, sets, acc} ->
        with {:ok, more} <- table_stats(array, path),
             {:ok, acc} <- fun.(array, acc) do
          {:cont, {:ok, join_stats(stats, more), join_sets(found, sets), acc}}
        else
          error -> {:halt, error}
        end

      {:packed, _, _, _, _, found} = packed, {:ok, stats, sets, acc} ->
        with {:ok, array, more} <- packed_table(packed, columns, path),
             {:ok, acc} <- fun.(array, acc) do
          {:cont, {:ok, join_stats(stats, more), join_sets(found, sets), acc}}
        else
          error -> {:halt, error}
        end

      rows, {:ok, stats, sets, acc} ->
        with {:ok, array, tag_cols, chunk_stats} <- pack_rows(rows, schema, columns, path),
             {:ok, acc} <- fun.(array, acc) do
          sets = Enum.zip_with(tag_cols, sets, &add_values/2)
          {:cont, {:ok, join_stats(stats, chunk_stats), sets, acc}}
        else
          error -> {:halt, error}
        end
    end)
    |> case do
      {:ok, stats, sets, acc} -> {:ok, stats, Enum.map(sets, &(&1 && Enum.sort(&1))), acc}
      error -> error
    end
  end

  # A set is nil for a tag with many values.
  defp join_sets(found, sets), do: Enum.zip_with(found, sets, &(&1 && add_values(&1, &2)))

  @doc "A table with the columns of a schema from `{count, {times, seqs}, tags, fields}` of `TempoDB.Buffer.table/3`."
  def from_packed({count, keys, tags, fields}, schema) do
    packed = {:packed, {count, nil, nil, nil, nil}, keys, tags, fields, nil}
    with {:ok, table, _} <- packed_table(packed, columns(schema), nil), do: {:ok, table}
  end

  defp packed_table({:packed, stats, {times, seqs}, tags, fields, _}, columns, path) do
    {rows, min_ts, max_ts, min_seq, max_seq} = stats

    arrays =
      Enum.zip_with(columns, [{times, nil, nil}, {seqs, nil, nil} | tags ++ fields], fn
        {name, type}, {data, offsets, valid} ->
          {name, Array.from_buffer(data, type, offsets: offsets, validity: valid)}
      end)

    with nil <-
           Enum.find_value(arrays, fn {_, made} -> if match?({:error, _}, made), do: made end),
         table = for({name, {:ok, array}} <- arrays, do: {name, array}),
         {:ok, array} <- Array.from_columns(table, schema: columns) do
      more = %{rows: rows, min_ts: min_ts, max_ts: max_ts, min_seq: min_seq, max_seq: max_seq}
      {:ok, array, more}
    else
      error -> translate(error, path)
    end
  end

  # Packs rows into Vortex columns using native-endian binary buffers (`Array.from_buffer/3`) for
  # `ts_us`, `seq`, and fixed-width fields (`int64`, `float64`, `boolean`), avoiding Elixir
  # `Enum.zip_with` list transposition and per-term NIF list decoding.
  defp pack_rows([], _schema, columns, path) do
    empty_table = Enum.map(columns, fn {name, _} -> {name, []} end)

    with {:ok, array} <- translate(Array.from_columns(empty_table, schema: columns), path) do
      {:ok, array, Enum.map(Enum.drop(columns, 2), fn _ -> [] end),
       %{rows: 0, min_ts: nil, max_ts: nil, min_seq: nil, max_seq: nil}}
    end
  end

  defp pack_rows(rows, schema, columns, path) do
    {ts_bin, seq_bin, stats} = pack_time_seq(rows, <<>>, <<>>, 0, nil, nil, nil, nil)
    tag_count = length(schema.tags)
    tag_cols = for i <- 0..(tag_count - 1)//1, do: extract_col(rows, 1, i)

    with {:ok, ts_arr} <- translate(Array.from_buffer(ts_bin, :i64), path),
         {:ok, seq_arr} <- translate(Array.from_buffer(seq_bin, :i64), path),
         {:ok, field_pairs} <- pack_fields(rows, schema.fields, 0, path, []) do
      tag_pairs =
        schema.tags
        |> Enum.zip(tag_cols)
        |> Enum.map(fn {name, vals} -> {"tag:" <> name, vals} end)

      table = [{"ts_us", ts_arr}, {"seq", seq_arr} | tag_pairs ++ field_pairs]

      with {:ok, array} <- translate(Array.from_columns(table, schema: columns), path) do
        {:ok, array, tag_cols, stats}
      end
    end
  end

  defp pack_time_seq([], ts_bin, seq_bin, count, min_ts, max_ts, min_seq, max_seq) do
    {ts_bin, seq_bin,
     %{rows: count, min_ts: min_ts, max_ts: max_ts, min_seq: min_seq, max_seq: max_seq}}
  end

  defp pack_time_seq([{{t, s}, _, _} | rest], ts_bin, seq_bin, 0, _, _, _, _) do
    pack_time_seq(
      rest,
      <<ts_bin::binary, t::signed-64-native>>,
      <<seq_bin::binary, s::signed-64-native>>,
      1,
      t,
      t,
      s,
      s
    )
  end

  defp pack_time_seq(
         [{{t, s}, _, _} | rest],
         ts_bin,
         seq_bin,
         count,
         min_ts,
         max_ts,
         min_seq,
         max_seq
       ) do
    pack_time_seq(
      rest,
      <<ts_bin::binary, t::signed-64-native>>,
      <<seq_bin::binary, s::signed-64-native>>,
      count + 1,
      min(min_ts, t),
      max(max_ts, t),
      min(min_seq, s),
      max(max_seq, s)
    )
  end

  defp extract_col(rows, part, idx) do
    for row <- rows do
      tuple = elem(row, part)
      if idx < tuple_size(tuple), do: elem(tuple, idx), else: nil
    end
  end

  defp pack_fields(_rows, [], _idx, _path, done), do: {:ok, Enum.reverse(done)}

  defp pack_fields(rows, [{name, :float64} | rest], idx, path, done) do
    case pack_f64(rows, idx, <<>>, <<>>, false) do
      {:ok, data, valid, nulls?} ->
        opts = if nulls?, do: [validity: valid], else: []

        with {:ok, arr} <- translate(Array.from_buffer(data, {:nullable, :f64}, opts), path) do
          pack_fields(rows, rest, idx + 1, path, [{"field:" <> name, arr} | done])
        end

      :fallback_list ->
        vals = extract_col(rows, 2, idx)
        pack_fields(rows, rest, idx + 1, path, [{"field:" <> name, vals} | done])
    end
  end

  defp pack_fields(rows, [{name, :int64} | rest], idx, path, done) do
    {data, valid, nulls?} = pack_i64(rows, idx, <<>>, <<>>, false)
    opts = if nulls?, do: [validity: valid], else: []

    with {:ok, arr} <- translate(Array.from_buffer(data, {:nullable, :i64}, opts), path) do
      pack_fields(rows, rest, idx + 1, path, [{"field:" <> name, arr} | done])
    end
  end

  defp pack_fields(rows, [{name, :boolean} | rest], idx, path, done) do
    {data, valid, nulls?} = pack_bool(rows, idx, <<>>, <<>>, false)
    opts = if nulls?, do: [validity: valid], else: []

    with {:ok, arr} <- translate(Array.from_buffer(data, {:nullable, :bool}, opts), path) do
      pack_fields(rows, rest, idx + 1, path, [{"field:" <> name, arr} | done])
    end
  end

  defp pack_fields(rows, [{name, _other} | rest], idx, path, done) do
    vals = extract_col(rows, 2, idx)
    pack_fields(rows, rest, idx + 1, path, [{"field:" <> name, vals} | done])
  end

  defp pack_f64([], _idx, data, valid, nulls?), do: {:ok, data, valid, nulls?}

  defp pack_f64([{_, _, fields} | rest], idx, data, valid, nulls?) do
    case if idx < tuple_size(fields), do: elem(fields, idx), else: nil do
      nil ->
        pack_f64(rest, idx, <<data::binary, 0.0::float-64-native>>, <<valid::binary, 0>>, true)

      v when is_number(v) ->
        pack_f64(rest, idx, <<data::binary, v::float-64-native>>, <<valid::binary, 1>>, nulls?)

      _ ->
        :fallback_list
    end
  end

  defp pack_i64([], _idx, data, valid, nulls?), do: {data, valid, nulls?}

  defp pack_i64([{_, _, fields} | rest], idx, data, valid, nulls?) do
    case if idx < tuple_size(fields), do: elem(fields, idx), else: nil do
      nil ->
        pack_i64(rest, idx, <<data::binary, 0::signed-64-native>>, <<valid::binary, 0>>, true)

      v ->
        pack_i64(rest, idx, <<data::binary, v::signed-64-native>>, <<valid::binary, 1>>, nulls?)
    end
  end

  defp pack_bool([], _idx, data, valid, nulls?), do: {data, valid, nulls?}

  defp pack_bool([{_, _, fields} | rest], idx, data, valid, nulls?) do
    case if idx < tuple_size(fields), do: elem(fields, idx), else: nil do
      nil -> pack_bool(rest, idx, <<data::binary, 0>>, <<valid::binary, 0>>, true)
      true -> pack_bool(rest, idx, <<data::binary, 1>>, <<valid::binary, 1>>, nulls?)
      false -> pack_bool(rest, idx, <<data::binary, 0>>, <<valid::binary, 1>>, nulls?)
    end
  end

  @doc "Adds the values of a column to a set, or gives up with nil."
  def add_values(_, nil), do: nil

  def add_values(column, set) do
    set = Enum.uniq(set ++ (column |> Enum.uniq() |> List.delete(nil)))
    bytes = set |> Enum.map(&byte_size/1) |> Enum.sum()
    if length(set) <= @set_values and bytes <= @set_bytes, do: set
  end

  @doc "The values of some tags in a file, for those with few. More than that is an error."
  def tag_sets(_, []), do: {:ok, []}

  def tag_sets(path, tags) do
    with_file(path, fn file ->
      Enum.reduce_while(tags, {:ok, []}, fn tag, {:ok, done} ->
        keys = [{"value", Expr.col("tag:" <> tag)}]
        options = [timeout: @timeout, max_rows: 1000, max_bytes: @call[:max_bytes]]

        with {:ok, table} <-
               translate(Vortex.group_by(file, keys, [{"n", :count}], options), path),
             {:ok, columns} <- translate(Array.to_columns(table, [structs: false] ++ @call), path) do
          {:cont, {:ok, done ++ [columns["value"] |> List.delete(nil) |> Enum.sort()]}}
        else
          error -> {:halt, error}
        end
      end)
    end)
  end

  defp table_stats(array, path) do
    rows = Array.length(array)

    if rows == 0 do
      {:ok, %{rows: 0, min_ts: nil, max_ts: nil, min_seq: nil, max_seq: nil}}
    else
      with {:ok, times} <- translate(Array.child(array, "ts_us"), path),
           {:ok, first} <- translate(Array.slice(times, 0, 1), path),
           {:ok, last} <- translate(Array.slice(times, rows - 1, 1), path),
           {:ok, [min_ts]} <- translate(Array.to_list(first, structs: false), path),
           {:ok, [max_ts]} <- translate(Array.to_list(last, structs: false), path),
           {:ok, %{min_seq: min_seq, max_seq: max_seq}} <-
             translate(
               Array.aggregate(array, min_seq: {:min, "seq"}, max_seq: {:max, "seq"}),
               path
             ) do
        {:ok, %{rows: rows, min_ts: min_ts, max_ts: max_ts, min_seq: min_seq, max_seq: max_seq}}
      end
    end
  end

  defp join_stats(%{rows: 0}, more), do: more

  defp join_stats(stats, more) do
    %{
      rows: stats.rows + more.rows,
      min_ts: min(stats.min_ts, more.min_ts),
      max_ts: max(stats.max_ts, more.max_ts),
      min_seq: min(stats.min_seq, more.min_seq),
      max_seq: max(stats.max_seq, more.max_seq)
    }
  end

  @doc """
  All columns of a schema of the rows in a range of time, or of all with nil, as a table. With a range,
  `tags` can have wanted values, as in a filter. Columns that the file does not have are nil. Returns
  `{:ok, table, rows, bytes}`, or `:too_large` for more than the limits.
  """
  def table(file, schema, range, max_rows, max_bytes, tags \\ []) do
    columns = whole(file, schema)

    plan =
      case range do
        nil ->
          file

        {from, to} ->
          Vortex.filter(file, condition(%{from: from, to: to, tags: tags, after_seq: 0}))
      end

    options = [timeout: @timeout, max_rows: max_rows, max_bytes: max_bytes]

    case plan |> Vortex.select(columns) |> Vortex.collect(options) do
      {:ok, table} -> {:ok, table, Array.length(table), Array.nbytes(table)}
      {:error, %Vortex.Error{code: :resource_limit}} -> :too_large
      error -> translate(error, nil)
    end
  end

  # All columns of a schema, with nil for those that the file does not have.
  defp whole(file, schema) do
    names = MapSet.new(Vortex.schema(file), &elem(&1, 0))

    for {name, type} <- columns(schema),
        do: {name, if(name in names, do: Expr.col(name), else: Expr.lit(nil, type))}
  end

  @doc """
  All columns of a schema of some rows of a file, as a table for `write/4`, or `:too_large`. Up to 256 rows never are.
  """
  def table_at(file, schema, start, count) do
    file |> Vortex.select(whole(file, schema)) |> Vortex.row_range(start, count) |> few(count)
  end

  @doc "A table with its `seq` counted from `first` on."
  def renumber(table, first) do
    numbers =
      for n <- first..(first + Array.length(table) - 1)//1, into: <<>>, do: <<n::64-native>>

    with {:ok, seqs} <- Array.from_buffer(numbers, :i64),
         {:ok, table} <- Array.with_columns(table, [{"seq", seqs}]) do
      {:ok, table}
    end
    |> translate(nil)
  end

  @doc "The values of some tags in a table, each as from `add_values/2`."
  def values_of(table, tags) do
    Enum.reduce_while(tags, {:ok, []}, fn tag, {:ok, done} ->
      with {:ok, groups} <- Array.group_by(table, ["tag:" <> tag], [], @unbounded),
           {:ok, values} <- Array.child(groups, "tag:" <> tag),
           {:ok, values} <- Array.to_list(values, @unbounded) do
        {:cont, {:ok, [add_values(values, []) | done]}}
      else
        error -> {:halt, translate(error, nil)}
      end
    end)
    |> case do
      {:ok, sets} -> {:ok, Enum.reverse(sets)}
      error -> error
    end
  end

  @doc """
  Joins tables with the same columns, and sorts them by time and sequence unless they are in order already,
  as files are that were written one after another. After sorting, the order is checked again, and the number of
  values and the smallest and largest one of each column are compared with those before.
  """
  def sort_together(tables, opts \\ [])

  def sort_together([single], opts) do
    if opts[:ordered?], do: {:ok, single}, else: sort_together_many([single], opts)
  end

  def sort_together(tables, opts), do: sort_together_many(tables, opts)

  defp sort_together_many(tables, opts) do
    with {:ok, joined} <- Array.concat(tables, @unbounded),
         {:ok, ordered?} <- if(opts[:ordered?], do: {:ok, true}, else: ordered?(joined)) do
      if ordered?, do: {:ok, joined}, else: sort(joined)
    end
    |> translate(nil)
  end

  defp sort(joined) do
    with {:ok, before} <- extent(joined),
         {:ok, sorted} <- Array.sort(joined, ["ts_us", "seq"]) do
      verify_sorted(sorted, before)
    end
  end

  defp verify_sorted(sorted, before) do
    with {:ok, ordered?} <- ordered?(sorted),
         {:ok, now} <- extent(sorted) do
      # Not a match, for which a zero with a sign is another one.
      if ordered? and before == now,
        do: {:ok, sorted},
        else: {:error, {:merge_mismatch, %{ordered: ordered?}}}
    end
  end

  defp extent(%Array{dtype: {:struct, columns}} = table) do
    wanted =
      for {{name, _}, n} <- Enum.with_index(columns),
          function <- [:count, :min, :max],
          do: {"#{function}#{n}", {function, name}}

    Array.aggregate(table, wanted)
  end

  @doc "Whether the rows of a table are in order of time and sequence, and none is after a time."
  def in_order?(table, last) do
    with {:ok, true} <- ordered?(table),
         {:ok, %{last: found}} <- Array.aggregate(table, last: {:max, "ts_us"}) do
      {:ok, found == nil or found <= last}
    end
    |> translate(nil)
  end

  # Compares each row with the next one.
  defp ordered?(table) do
    count = Array.length(table) - 1

    with {:ok, times} <- Array.child(table, "ts_us"),
         {:ok, seqs} <- Array.child(table, "seq"),
         {:ok, time} <- Array.slice(times, 0, max(count, 0)),
         {:ok, seq} <- Array.slice(seqs, 0, max(count, 0)),
         {:ok, next_time} <- Array.slice(times, min(1, count + 1), max(count, 0)),
         {:ok, next_seq} <- Array.slice(seqs, min(1, count + 1), max(count, 0)),
         {:ok, pairs} <-
           Array.from_columns([{"a", time}, {"b", seq}, {"c", next_time}, {"d", next_seq}]),
         {:ok, wrong} <- Array.filter(pairs, wrong_order()),
         do: {:ok, Array.length(wrong) == 0}
  end

  defp wrong_order do
    [time, seq, next_time, next_seq] = Enum.map(["a", "b", "c", "d"], &Expr.col/1)

    Expr.any_of([
      Expr.gt(time, next_time),
      Expr.all_of([Expr.eq(time, next_time), Expr.gte(seq, next_seq)])
    ])
  end

  @doc "Reads the statistics of a file, or of `{:binary, bytes}`, after checking its columns."
  def describe(path, schema) do
    with_file(path, fn file ->
      with :ok <- check(file, schema, path),
           do: translate(Vortex.aggregate(file, @statistics, timeout: @timeout), path)
    end)
  end

  @doc """
  Reads exact statistics from the Vortex footer without decompressing segment payloads, falling
  back to `Vortex.aggregate/3` if any required statistic is missing or inexact.
  """
  def describe_fast(path, schema) do
    with_file(path, fn file ->
      with :ok <- check(file, schema, path) do
        case footer_stats(file) do
          {:ok, stats} -> {:ok, stats}
          :fallback -> translate(Vortex.aggregate(file, @statistics, timeout: @timeout), path)
        end
      end
    end)
  end

  defp footer_stats(file) do
    case Vortex.layout(file) do
      {:ok, %{rows: 0}} ->
        {:ok, %{rows: 0, min_ts: nil, max_ts: nil, min_seq: nil, max_seq: nil}}

      {:ok, %{rows: rows, statistics: statistics}} ->
        stats = Map.new(statistics)

        with {:ok, min_ts} <- exact_stat(stats, "$ts_us", "vortex.min()"),
             {:ok, max_ts} <- exact_stat(stats, "$ts_us", "vortex.max()"),
             {:ok, min_seq} <- exact_stat(stats, "$seq", "vortex.min()"),
             {:ok, max_seq} <- exact_stat(stats, "$seq", "vortex.max()") do
          {:ok, %{rows: rows, min_ts: min_ts, max_ts: max_ts, min_seq: min_seq, max_seq: max_seq}}
        else
          _ -> :fallback
        end

      _ ->
        :fallback
    end
  end

  defp exact_stat(stats, field, agg) do
    case Map.get(stats, field) do
      list when is_list(list) ->
        case List.keyfind(list, agg, 0) do
          {^agg, :exact, value} -> {:ok, value}
          _ -> :error
        end

      _ ->
        :error
    end
  end

  @doc "Opens a file or `{:binary, bytes}` and checks that it has the columns of a schema. Close it with `close/1`."
  def open(path, schema) do
    with {:ok, file} <- translate(Vortex.open(path, timeout: @timeout), path) do
      case check(file, schema, path) do
        :ok ->
          {:ok, file}

        error ->
          Vortex.close(file)
          error
      end
    end
  end

  defp check(file, schema, path) do
    found = Vortex.schema(file)

    if found == columns(schema) or
         (schema.before != nil and found == columns(%{schema | fields: schema.before})),
       do: :ok,
       else: {:error, {:corrupt_segment, about(path, %{reason: :schema})}}
  end

  @doc """
  Starts to read the rows that a filter wants, in file order. The cursor belongs to the calling
  process. Close it with `close/1`, before its file.

  A filter is `%{from, to, tags: [{name, value}], after_seq}`. The file must have those tags. With
  `after: {time, seq}` it wants only rows behind that one. `rows` is `{first, last + 1}`, if it is known that
  no wanted row is outside of these, or nil.
  """
  def cursor(file, filter, view, batch_size, whole? \\ false, rows \\ nil) do
    plan = scan(file, filter, view, whole?)

    plan =
      with {low, high} <- rows, do: Vortex.row_range(plan, low, high - low), else: (_ -> plan)

    translate(Scan.cursor(plan, batch_size: batch_size, max_bytes: @cursor_bytes), nil)
  end

  @doc "Like `cursor/4`, for rows that are too large for it."
  def large_cursor(file, filter, view, whole? \\ false),
    do: file |> scan(filter, view, whole?) |> large()

  @doc """
  Like `cursor/4`, for `next_packed/2`. Its batches are larger, as none of their values become terms, but not
  with many columns.
  """
  def packed_cursor(file, filter, view) do
    # Numbers have a size that is known. Tags do not, so they only have the last limit.
    width = 8 * (2 + length(view.tags) + length(view.fields))
    rows = min(@packed_rows, div(@cursor_bytes, width))
    options = [batch_size: rows, max_bytes: @call[:max_bytes]]
    translate(Scan.cursor(scan(file, filter, view), options), nil)
  end

  @doc """
  Reads the next batch as packed columns of little-endian numbers, or returns `:eof` or an error.

  Returns `{:ok, {rows, series, columns}}`. `series` has the different tags in the batch, each as a tuple
  in the order of the view. `columns` has the times, the sequences and then `{numbers, validity}` for each
  field, all of them binaries.
  """
  def next_packed(cursor, view, fixed_tags \\ nil) do
    with {:ok, batch} <- Cursor.next(cursor, timeout: @timeout),
         {:ok, series} <- if(fixed_tags, do: {:ok, [fixed_tags]}, else: series(batch, view)),
         {:ok, columns} <- pack(batch, view) do
      {:ok, {Array.length(batch), series, columns}}
    else
      :eof -> :eof
      error -> translate(error, nil)
    end
  end

  @doc """
  Reads the next batch as `next_packed/2` does, but with a part for each series in it. `fixed` has the values of tags
  that the filter of the cursor asks for.
  """
  def next_apart(cursor, view, fixed) do
    case Cursor.next(cursor, timeout: @timeout) do
      {:ok, batch} -> apart(batch, view, fixed)
      :eof -> :eof
      error -> translate(error, nil)
    end
  end

  @doc "The parts of a table, one for each series in it."
  def apart(table, view, fixed) do
    open = Enum.reject(view.tags, fn {name, _} -> is_map_key(fixed, name) end)

    with {:ok, found} <- if(open == [], do: {:ok, [{}]}, else: series(table, %{tags: open})) do
      found
      |> Enum.reduce_while([], fn values, parts ->
        own = open |> Enum.map(&elem(&1, 0)) |> Enum.zip(Tuple.to_list(values))

        with {:ok, rows} <- if(match?([_], found), do: {:ok, table}, else: only(table, own)),
             {:ok, columns} <- pack(rows, view) do
          tags = Map.merge(fixed, Map.new(own))
          series = view.tags |> Enum.map(&tags[elem(&1, 0)]) |> List.to_tuple()
          {:cont, [{Array.length(rows), [series], columns} | parts]}
        else
          error -> {:halt, error}
        end
      end)
      |> case do
        parts when is_list(parts) -> {:ok, parts}
        error -> translate(error, nil)
      end
    else
      error -> translate(error, nil)
    end
  end

  defp only(table, tags) do
    present = names(table)

    conditions =
      for {name, value} <- tags, column = "tag:" <> name, column in present do
        if value, do: Expr.eq(Expr.col(column), value), else: Expr.is_null(Expr.col(column))
      end

    Array.filter(table, Expr.all_of(conditions))
  end

  defp series(batch, view) do
    names = Enum.map(view.tags, &("tag:" <> elem(&1, 0)))
    found = names(batch)

    case Enum.filter(names, &(&1 in found)) do
      [] ->
        {:ok, [names |> Enum.map(fn _ -> nil end) |> List.to_tuple()]}

      present ->
        with {:ok, groups} <- Array.group_by(batch, present, []),
             {:ok, columns} <- Array.to_columns(groups, @call) do
          count = Array.length(groups)
          nothing = List.duplicate(nil, count)
          {:ok, names |> Enum.map(&Map.get(columns, &1, nothing)) |> Enum.zip()}
        end
    end
  end

  defp names(%Array{dtype: {:struct, fields}}), do: Enum.map(fields, &elem(&1, 0))

  defp pack(batch, view) do
    found = names(batch)
    rows = Array.length(batch)

    with {:ok, {times, nil}} <- buffer(batch, "ts_us"),
         {:ok, {seqs, nil}} <- buffer(batch, "seq") do
      Enum.reduce_while(Enum.reverse(view.fields), [], fn {name, _}, done ->
        # A column that came later than the file.
        result =
          if ("field:" <> name) in found,
            do: buffer(batch, "field:" <> name),
            else: {:ok, {:binary.copy(<<0::64>>, rows), :binary.copy(<<0>>, rows)}}

        case result do
          {:ok, {numbers, nil}} -> {:cont, [{numbers, :binary.copy(<<1>>, rows)} | done]}
          {:ok, column} -> {:cont, [column | done]}
          error -> {:halt, error}
        end
      end)
      |> case do
        fields when is_list(fields) -> {:ok, [times, seqs | fields]}
        error -> error
      end
    end
  end

  defp buffer(batch, name) do
    with {:ok, column} <- Array.child(batch, name), do: Array.to_buffer(column, @unbounded)
  end

  @doc "Sorts packed columns, as `next_packed/2` returns them, by time and sequence."
  def sort_packed([times, seqs | fields], view) do
    with {:ok, times} <- Array.from_buffer(times, :i64),
         {:ok, seqs} <- Array.from_buffer(seqs, :i64),
         {:ok, fields} <- unpack(fields, view),
         {:ok, table} <- Array.from_columns([{"ts_us", times}, {"seq", seqs} | fields]),
         {:ok, sorted} <- Array.sort(table, ["ts_us", "seq"]) do
      pack(sorted, view)
    end
    |> translate(nil)
  end

  defp unpack(fields, view) do
    Enum.zip([fields, view.fields, view.types])
    |> Enum.reduce_while({:ok, []}, fn {{numbers, valid}, {name, _}, type}, {:ok, done} ->
      case Array.from_buffer(numbers, {:nullable, @types[type]}, validity: valid) do
        {:ok, array} -> {:cont, {:ok, [{"field:" <> name, array} | done]}}
        error -> {:halt, error}
      end
    end)
  end

  @doc "Packed integers as packed floats, each the nearest one."
  def packed_floats(integers) do
    with {:ok, integers} <- Array.from_buffer(integers, :i64),
         {:ok, floats} <- Array.cast(integers, :f64),
         {:ok, {floats, nil}} <- Array.to_buffer(floats, @unbounded) do
      {:ok, floats}
    end
    |> translate(nil)
  end

  defp scan(file, filter, view, whole? \\ false) do
    plan = if whole?, do: file, else: Vortex.filter(file, condition(filter))
    Vortex.select(plan, ["ts_us", "seq" | present(file, view)])
  end

  defp condition(filter) do
    time = Expr.col("ts_us")

    tags = Enum.map(filter.tags, fn {name, value} -> Expr.eq(Expr.col("tag:" <> name), value) end)
    late = if filter.after_seq > 0, do: [Expr.gt(Expr.col("seq"), filter.after_seq)], else: []

    behind =
      case filter do
        %{after: {last, seq}} ->
          [
            Expr.gte(time, last),
            Expr.any_of([Expr.gt(time, last), Expr.gt(Expr.col("seq"), seq)])
          ]

        _ ->
          []
      end

    Expr.all_of([Expr.gte(time, filter.from), Expr.lt(time, filter.to)] ++ tags ++ late ++ behind)
  end

  # A file from before a column was added does not have it.
  defp present(file, view) do
    names = MapSet.new(Vortex.schema(file), &elem(&1, 0))

    (Enum.map(view.tags, &("tag:" <> elem(&1, 0))) ++
       Enum.map(view.fields, &("field:" <> elem(&1, 0))))
    |> Enum.filter(&(&1 in names))
  end

  @doc """
  Returns the next rows as a table, for `rows/2` or `columns/2`, or `:eof`. After `:too_large` the cursor is of
  no more use, and `large_cursor/3` goes on from there.
  """
  def next(cursor) do
    case Cursor.next(cursor, timeout: @timeout) do
      {:error, %Vortex.Error{code: :resource_limit}} -> :too_large
      result -> translate(result, nil)
    end
  end

  @doc "How many rows of a file are before a time. Files are in order of time."
  def position(file, time) do
    plan = Vortex.filter(file, Expr.lt(Expr.col("ts_us"), time))
    translate(Vortex.count(plan, timeout: @timeout), nil)
  end

  @doc "The times of every `step`th row of a file. Reads `steps` of these at once, so that memory does not grow with the file."
  def times(file, rows, step, steps \\ 256) do
    plan = Vortex.select(file, ["ts_us"])

    0..(rows - 1)//(step * steps)
    |> Enum.reduce_while({:ok, []}, fn start, {:ok, parts} ->
      count = min(step * steps, rows - start)

      with {:ok, table} <-
             plan
             |> Vortex.row_range(start, count)
             |> Vortex.collect([timeout: @timeout] ++ @call),
           {:ok, times} <- Array.child(table, "ts_us"),
           {:ok, some} <- Array.take(times, 0..(count - 1)//step, @call),
           {:ok, part} <- Array.to_list(some, @call) do
        {:cont, {:ok, [part | parts]}}
      else
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, parts} -> {:ok, parts |> Enum.reverse() |> Enum.concat()}
      error -> translate(error, nil)
    end
  end

  @doc """
  The wanted ones among `count` rows from the position `start`, for `rows/2`, or `:too_large`.

  The rows are read as they are and then filtered in memory. For so few that takes half the time of a
  filter in the scan, which has a cost of its own.
  """
  def part(file, filter, view, start, count, whole? \\ false) do
    needed = Enum.map(filter.tags, fn {name, _} -> "tag:" <> name end)
    columns = Enum.uniq(["ts_us", "seq" | present(file, view)] ++ needed)
    plan = file |> Vortex.select(columns) |> Vortex.row_range(start, count)

    with {:ok, table} <- few(plan, count) do
      if whole?, do: {:ok, table}, else: translate(Array.filter(table, condition(filter)), nil)
    end
  end

  def size(table), do: Array.length(table)

  def bytes(table), do: Array.nbytes(table)

  def slice(table, start, count), do: translate(Array.slice(table, start, count), nil)

  @doc """
  Aggregates the rows that a filter wants, by window and tags, returning a native `%Vortex.Array{}`
  descriptor that can cross process boundaries with zero copy. Decode in the caller with
  `decode_group/1`. With `sorted?`, the rows are in the order of windows and tags that terms have.
  """
  def group(file, filter, interval, group_by, measures, max_groups, {apart?, whole?, sorted?}) do
    names = MapSet.new(Vortex.schema(file), &elem(&1, 0))

    keys =
      for {tag, n} <- Enum.with_index(group_by),
          ("tag:" <> tag) in names,
          do: {"g#{n}", Expr.col("tag:" <> tag)}

    # Not before the first row, so that the division is one of positive numbers.
    base = if interval, do: Integer.floor_div(filter.from, interval) * interval, else: 0

    # With `apart?`, rollup `ts_us` is already the exact window start.
    window =
      cond do
        apart? -> Expr.col("ts_us")
        interval -> Expr.divide(Expr.subtract(Expr.col("ts_us"), base), interval)
        true -> Expr.lit(0, :i64)
      end

    aggregates =
      for {stats, n} <- Enum.with_index(measures),
          {stat, function, field} <- stats,
          ("field:" <> field) in names,
          do: {"#{stat}#{n}", {function, "field:" <> field}}

    options = [timeout: @timeout, max_rows: max_groups, max_bytes: @call[:max_bytes]]
    plan = if whole?, do: file, else: Vortex.filter(file, condition(filter))
    keys = [{"w", window} | keys]

    result =
      if apart? do
        values = for {name, {_, field}} <- aggregates, do: {name, Expr.col(field)}
        plan |> Vortex.select(keys ++ values) |> Vortex.collect(options)
      else
        Vortex.group_by(plan, keys, aggregates, options)
      end

    with {:ok, table} <- result,
         {:ok, table} <- if(sorted?, do: sort_groups(table, keys), else: {:ok, table}) do
      {:ok, {table, base, interval, apart?, length(group_by), measures}}
    end
    |> translate(nil)
  end

  # Vortex puts nulls last, and `nil` is less than any text.
  defp sort_groups(table, [_ | tags]) do
    tags =
      for {name, _} <- tags,
          key <- [desc: Expr.is_null(Expr.col(name)), asc: Expr.col(name)],
          do: key

    Array.sort(table, [{:asc, Expr.col("w")} | tags])
  end

  def decode_group({table, base, interval, apart?, tag_count, measures}) do
    with {:ok, columns} <- translate(Array.to_columns(table, [structs: false] ++ @call), nil) do
      rows = Array.length(table)
      column = &Map.get_lazy(columns, &1, fn -> List.duplicate(nil, rows) end)
      tags = Enum.map(0..(tag_count - 1)//1, &column.("g#{&1}"))

      fields =
        for {stats, n} <- Enum.with_index(measures),
            do: for({stat, _, _} <- stats, do: {stat, column.("#{stat}#{n}")})

      windows =
        if apart?,
          do: columns["w"],
          else: Enum.map(columns["w"], &(base + &1 * (interval || 1)))

      {:ok, {rows, windows, tags, fields}}
    end
  end

  def has_field?(file, name), do: List.keymember?(Vortex.schema(file), "field:" <> name, 0)

  @doc """
  What the increase of counters needs to know of each window of each series, out of tables of `table/5`, of
  which only rows behind `after_seq` count. Returns a map of `{window, tags}` to `{first_time, last_time, fields}`,
  where a field is `{count, first, last, rise}`. The rise is that between points of the window, or nil if it has
  fewer than two. `base` is a start of a window before all points.
  """
  def follow(tables, tags, fields, base, window, after_seq) do
    keys = Enum.map(tags, &("tag:" <> &1))
    fields = Enum.map(fields, &("field:" <> &1))

    with {:ok, joined} <- Array.concat(tables, @unbounded),
         {:ok, late} <- behind(joined, after_seq),
         {:ok, sorted} <- Array.sort(late, keys ++ ["ts_us", "seq"]),
         {:ok, runs} <- runs(sorted, keys, fields, base, window),
         {:ok, runs} <- skip_nulls(runs, sorted, keys, fields, base, window) do
      {:ok,
       Map.new(runs, fn {key, {first, last, parts}} ->
         {key,
          {first, last, for({count, from, to, _, rise} <- parts, do: {count, from, to, rise})}}
       end)}
    end
    |> translate(nil)
  end

  defp behind(table, 0), do: {:ok, table}
  defp behind(table, seq), do: Array.filter(table, Expr.gt(Expr.col("seq"), seq))

  # A point follows the one before it that has a value. Where some have none, the neighbours are not
  # enough, which shows in the number of rises. Then the field is looked at without the other rows.
  defp skip_nulls(runs, sorted, keys, fields, base, window) do
    fields
    |> Enum.with_index()
    |> Enum.filter(fn {_, n} ->
      Enum.any?(runs, fn {_, {_, _, parts}} ->
        {count, _, _, rises, _} = Enum.at(parts, n)
        count > 1 and rises != count - 1
      end)
    end)
    |> Enum.reduce_while({:ok, runs}, fn {field, n}, {:ok, runs} ->
      with {:ok, valid} <- Array.filter(sorted, Expr.is_valid(Expr.col(field))),
           {:ok, found} <- runs(valid, keys, [field], base, window) do
        {:cont,
         {:ok,
          Enum.reduce(found, runs, fn {key, {_, _, [part]}}, runs ->
            Map.update!(runs, key, fn {first, last, parts} ->
              {first, last, List.replace_at(parts, n, part)}
            end)
          end)}}
      else
        error -> {:halt, error}
      end
    end)
  end

  # The rows of a series and window follow each other, so they get a number, which is a faster key than text.
  # Columns that are sorted or computed are only worked out when they are used, and each time again. So
  # `solid/1` does that once.
  defp runs(sorted, keys, fields, base, window) do
    count = Array.length(sorted)

    with true <- count > 0,
         {:ok, table} <- solid(sorted, ["ts_us" | keys] ++ fields),
         {:ok, pairs} <- pairs(table, ["ts_us" | keys] ++ fields, count - 1),
         {:ok, numbers} <- numbers(pairs, keys, base, window),
         {:ok, column} <- Array.from_buffer(numbers, :i64),
         {:ok, table} <- Array.with_columns(table, [{"run", column}]),
         {:ok, ends} <- ends(table, keys, fields),
         {:ok, rises} <- rises(pairs, column, fields, count - 1) do
      none = List.duplicate({0, nil}, length(fields))

      {:ok,
       Map.new(ends, fn {run, first, last, tags, parts} ->
         parts =
           Enum.zip_with(parts, Map.get(rises, run, none), fn {count, from, to}, {rises, rise} ->
             {count, from, to, rises, rise}
           end)

         {{base + div(first - base, window) * window, tags}, {first, last, parts}}
       end)}
    else
      false -> {:ok, %{}}
      error -> error
    end
  end

  defp solid(table, names) do
    names
    |> Enum.reduce_while({:ok, []}, fn name, {:ok, done} ->
      with {:ok, column} <- Array.child(table, name),
           {:ok, column} <- Array.canonicalize(column) do
        {:cont, {:ok, [{name, column} | done]}}
      else
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, columns} -> columns |> Enum.reverse() |> Array.from_columns()
      error -> error
    end
  end

  # Each row beside the one before it.
  defp pairs(table, names, count) do
    names
    |> Enum.reduce_while({:ok, []}, fn name, {:ok, done} ->
      with {:ok, column} <- Array.child(table, name),
           {:ok, old} <- Array.slice(column, 0, count),
           {:ok, now} <- Array.slice(column, 1, count) do
        {:cont, {:ok, [{"old:" <> name, old}, {"now:" <> name, now} | done]}}
      else
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, columns} -> Array.from_columns(columns)
      error -> error
    end
  end

  # The number of the run of each row, as a buffer of `i64`.
  defp numbers(pairs, keys, base, window) do
    start = &Expr.divide(Expr.subtract(Expr.col(&1), base), window)
    same = [Expr.eq(start.("now:ts_us"), start.("old:ts_us")) | Enum.map(keys, &same/1)]

    with {:ok, flags} <- Array.evaluate(pairs, Expr.if_else(Expr.all_of(same), 0, 1)),
         {:ok, {flags, _}} <- Array.to_buffer(flags, @unbounded),
         do: {:ok, flags |> number(1, 0, []) |> Enum.reverse() |> IO.iodata_to_binary()}
  end

  defp number(<<0::64, rest::binary>>, rows, run, done), do: number(rest, rows + 1, run, done)

  defp number(<<_::64, rest::binary>>, rows, run, done),
    do: number(rest, 1, run + 1, [copies(run, rows) | done])

  defp number(<<>>, rows, run, done), do: [copies(run, rows) | done]

  defp copies(run, rows), do: :binary.copy(<<run::64-signed-native>>, rows)

  defp same(key) do
    {now, old} = {Expr.col("now:" <> key), Expr.col("old:" <> key)}
    Expr.any_of([Expr.eq(now, old), Expr.all_of([Expr.is_null(now), Expr.is_null(old)])])
  end

  defp ends(table, keys, fields) do
    tags = Enum.with_index(keys, fn key, n -> {"tag#{n}", {:first, key}} end)

    values =
      for {field, n} <- Enum.with_index(fields),
          stat <- [:count, :first, :last],
          do: {"#{stat}#{n}", {stat, field}}

    wanted = [{"from", {:first, "ts_us"}}, {"to", {:last, "ts_us"}}] ++ tags ++ values

    with {:ok, columns} <- by_run(table, wanted) do
      size = length(columns["run"])

      parts =
        for {_, n} <- Enum.with_index(fields),
            do: Enum.zip([columns["count#{n}"], columns["first#{n}"], columns["last#{n}"]])

      parts = parts |> zip(size) |> Enum.map(&Tuple.to_list/1)
      tags = tags |> Enum.map(fn {name, _} -> columns[name] end) |> zip(size)
      {:ok, Enum.zip([columns["run"], columns["from"], columns["to"], tags, parts])}
    end
  end

  # How often and how much each field rose from one row of a run to the next.
  defp rises(_, _, _, 0), do: {:ok, %{}}

  defp rises(pairs, runs, fields, count) do
    names = for {_, n} <- Enum.with_index(fields), do: "rise#{n}"
    wanted = for name <- names, stat <- [:count, :sum], do: {"#{stat} #{name}", {stat, name}}

    with {:ok, old} <- Array.slice(runs, 0, count),
         {:ok, now} <- Array.slice(runs, 1, count),
         {:ok, pairs} <- Array.with_columns(pairs, [{"old", old}, {"run", now}]),
         {:ok, pairs} <- Array.with_columns(pairs, Enum.zip(names, Enum.map(fields, &climb/1))),
         {:ok, table} <- solid(pairs, ["run" | names]),
         {:ok, columns} <- by_run(table, wanted) do
      parts = for name <- names, do: Enum.zip(columns["count #{name}"], columns["sum #{name}"])
      parts = parts |> zip(length(columns["run"])) |> Enum.map(&Tuple.to_list/1)
      {:ok, columns["run"] |> Enum.zip(parts) |> Map.new()}
    end
  end

  # A counter that is lower than before started again.
  defp climb(field) do
    {now, old} = {Expr.col("now:" <> field), Expr.col("old:" <> field)}
    more = Expr.if_else(Expr.gte(now, old), Expr.subtract(now, old), now)
    same = Expr.eq(Expr.col("run"), Expr.col("old"))
    Expr.if_else(Expr.all_of([same, Expr.is_valid(now), Expr.is_valid(old)]), more, nil)
  end

  defp by_run(table, wanted) do
    with {:ok, groups} <- Array.group_by(table, ["run"], wanted, @unbounded),
         do: Array.to_columns(groups, [structs: false] ++ @unbounded)
  end

  def close(%Vortex.File{} = file), do: Vortex.close(file)
  def close(%Cursor{} = cursor), do: Cursor.close(cursor)

  @doc "The rows of a table."
  def rows(table, view) do
    with {:ok, {count, times, seqs, tags, fields}} <- columns(table, view),
         do: {:ok, join(times, seqs, zip(tags, count), zip(fields, count))}
  end

  @doc """
  The columns of a table as lists, `{count, times, seqs, tags, fields}`. Those that the file does not have are nil
  in every row.
  """
  def columns(table, view) do
    with {:ok, columns} <- translate(Array.to_columns(table, [structs: false] ++ @unbounded), nil) do
      count = Array.length(table)
      column = &Map.get_lazy(columns, &1, fn -> List.duplicate(nil, count) end)
      tags = Enum.map(view.tags, &column.("tag:" <> elem(&1, 0)))
      fields = Enum.map(view.fields, &column.("field:" <> elem(&1, 0)))
      {:ok, {count, columns["ts_us"], columns["seq"], tags, fields}}
    end
  end

  @doc "Makes a tuple for each row out of columns."
  def zip([], rows), do: List.duplicate({}, rows)
  def zip([only], _rows), do: Enum.map(only, &{&1})
  def zip([a, b], _rows), do: Enum.zip(a, b)
  # `Enum.zip/1` takes several times as long for these.
  def zip([a, b, c], _rows), do: tuples(a, b, c)
  def zip([a, b, c, d], _rows), do: tuples(a, b, c, d)
  def zip([a, b, c, d, e], _rows), do: tuples(a, b, c, d, e)
  def zip(columns, _rows), do: Enum.zip(columns)

  defp tuples([a | as], [b | bs], [c | cs]), do: [{a, b, c} | tuples(as, bs, cs)]
  defp tuples([], [], []), do: []

  defp tuples([a | as], [b | bs], [c | cs], [d | ds]),
    do: [{a, b, c, d} | tuples(as, bs, cs, ds)]

  defp tuples([], [], [], []), do: []

  defp tuples([a | as], [b | bs], [c | cs], [d | ds], [e | es]),
    do: [{a, b, c, d, e} | tuples(as, bs, cs, ds, es)]

  defp tuples([], [], [], [], []), do: []

  defp join([time | times], [seq | seqs], [tag | tags], [field | fields]),
    do: [{{time, seq}, tag, field} | join(times, seqs, tags, fields)]

  defp join([], [], [], []), do: []

  defp with_file(path, fun) do
    with {:ok, file} <- translate(Vortex.open(path, timeout: @timeout), path) do
      try do
        fun.(file)
      after
        Vortex.close(file)
      end
    end
  end

  # A table in memory has no path.
  defp about(path, details) when is_binary(path), do: Map.put(details, :path, path)
  defp about(_, details), do: details

  # The message of a Vortex error holds no data, only names of columns.
  defp translate({:error, %Vortex.Error{} = error}, path) do
    details = %{code: error.code, operation: error.operation, message: Exception.message(error)}
    {:error, {:vortex, about(path, details)}}
  end

  defp translate(result, _path), do: result
end

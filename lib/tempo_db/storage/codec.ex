defmodule TempoDB.Storage.Codec do
  @moduledoc false
  # The bounded binary encoding of the log and the manifest, see docs/storage-format.md.
  #
  # Integers are big-endian. Decoders are for bytes that passed a checksum, and still check every
  # length against what is there. They throw `{:malformed, what}`; `run/1` turns that into a value.

  alias TempoDB.{Schema, Segment}

  @types %{int64: 1, float64: 2, string: 3, boolean: 4}
  @codes Map.new(@types, fn {type, code} -> {code, type} end)

  @spec run((-> result)) :: {:ok, result} | {:error, atom()} when result: var
  def run(fun) do
    {:ok, fun.()}
  catch
    {:malformed, what} -> {:error, what}
  end

  def malformed(what), do: throw({:malformed, what})

  def name(name), do: [<<byte_size(name)::16>>, name]

  def take_name(<<size::16, name::binary-size(size), rest::binary>>) when size > 0 do
    if String.valid?(name), do: {:binary.copy(name), rest}, else: malformed(:name)
  end

  def take_name(_), do: malformed(:name)

  def schema(%Schema{} = schema) do
    [
      <<schema.id::32, schema.version::32>>,
      name(schema.measurement),
      <<length(schema.tags)::16>>,
      Enum.map(schema.tags, &name/1),
      <<length(schema.fields)::16>>,
      Enum.map(schema.fields, fn {name, type} -> [name(name), Map.fetch!(@types, type)] end)
    ]
  end

  def take_schema(<<id::32, version::32, rest::binary>>) when id > 0 and version > 0 do
    {measurement, rest} = take_name(rest)
    {tags, rest} = take_list(rest, &take_name/1)
    {fields, rest} = take_list(rest, &take_field/1)
    names = Enum.map(fields, &elem(&1, 0))

    if tags != Enum.uniq(tags) or names != Enum.uniq(names) or fields == [],
      do: malformed(:schema)

    {%Schema{id: id, version: version, measurement: measurement, tags: tags, fields: fields},
     rest}
  end

  def take_schema(_), do: malformed(:schema)

  defp take_field(bytes) do
    case take_name(bytes) do
      {name, <<code, rest::binary>>} when is_map_key(@codes, code) -> {{name, @codes[code]}, rest}
      _ -> malformed(:field)
    end
  end

  defp take_list(<<count::16, rest::binary>>, take), do: take_many(rest, count, take, [])
  defp take_list(_, _), do: malformed(:list)

  @doc "Decodes `count` items one by one. Nothing is allocated from the count itself."
  def take_many(rest, 0, _take, done), do: {Enum.reverse(done), rest}

  def take_many(bytes, count, take, done) do
    {item, rest} = take.(bytes)
    take_many(rest, count - 1, take, [item | done])
  end

  # Sets of tag values, by position of the tag: this count alone for one that is not known.
  @unknown 0xFFFF

  def segment(%Segment{} = s) do
    [
      fixed(s),
      <<length(s.tag_sets)::16>>,
      for set <- s.tag_sets do
        if set,
          do: [<<length(set)::16>> | Enum.map(set, &[<<byte_size(&1)::32>>, &1])],
          else: <<@unknown::16>>
      end
    ]
  end

  defp fixed(s) do
    <<Base.decode16!(s.id, case: :lower)::binary-16, s.measurement_id::32, s.day::signed-32,
      s.schema_version::32, s.rows::64, s.bytes::64, s.sha256::binary-32, s.min_ts::signed-64,
      s.max_ts::signed-64, s.min_seq::64, s.max_seq::64, s.rollup_id::32, s.covered::64>>
  end

  defp take_sets(<<count::16, rest::binary>>),
    do: take_many(rest, count, &take_set/1, [])

  defp take_sets(_), do: malformed(:tag_sets)

  defp take_set(<<@unknown::16, rest::binary>>), do: {nil, rest}

  defp take_set(<<count::16, rest::binary>>),
    do: take_many(rest, count, &take_tag_value/1, [])

  defp take_set(_), do: malformed(:tag_sets)

  defp take_tag_value(<<size::32, value::binary-size(size), rest::binary>>),
    do: {:binary.copy(value), rest}

  defp take_tag_value(_), do: malformed(:tag_sets)

  def take_segment(
        <<id::binary-16, measurement_id::32, day::signed-32, schema_version::32, rows::64,
          bytes::64, sha256::binary-32, min_ts::signed-64, max_ts::signed-64, min_seq::64,
          max_seq::64, rollup_id::32, covered::64, rest::binary>>
      ) do
    {sets, rest} = take_sets(rest)

    segment = %Segment{
      id: Base.encode16(id, case: :lower),
      measurement_id: measurement_id,
      day: day,
      schema_version: schema_version,
      rows: rows,
      bytes: bytes,
      sha256: :binary.copy(sha256),
      min_ts: min_ts,
      max_ts: max_ts,
      min_seq: min_seq,
      max_seq: max_seq,
      rollup_id: rollup_id,
      covered: covered,
      tag_sets: sets
    }

    {segment, rest}
  end

  def take_segment(_), do: malformed(:segment)

  # Tags are strings, or this length alone for one that is absent. A field is a zero byte for nil,
  # or a one and the value.
  @absent 0xFFFFFFFF

  @doc "Appends a row to a binary, which the VM does without a copy."
  def row(done, id, {{time, _seq}, tags, fields}) do
    done = tags(<<done::binary, id::32, time::signed-64>>, tags, 0, tuple_size(tags))
    fields(done, fields, 0, tuple_size(fields))
  end

  defp tags(done, _, count, count), do: done

  defp tags(done, tags, n, count) do
    case elem(tags, n) do
      nil -> tags(<<done::binary, @absent::32>>, tags, n + 1, count)
      tag -> tags(<<done::binary, byte_size(tag)::32, tag::binary>>, tags, n + 1, count)
    end
  end

  defp fields(done, _, count, count), do: done

  defp fields(done, fields, n, count) do
    case elem(fields, n) do
      v when is_float(v) -> <<done::binary, 1, v::float-64>>
      v when is_integer(v) -> <<done::binary, 1, v::signed-64>>
      nil -> <<done::binary, 0>>
      true -> <<done::binary, 1, 1>>
      false -> <<done::binary, 1, 0>>
      v -> <<done::binary, 1, byte_size(v)::32, v::binary>>
    end
    |> fields(fields, n + 1, count)
  end

  @doc """
  Decodes the rows of a log frame, with sequence numbers from `seq` on. There must be `count` of them and
  nothing behind.

  Each function here matches the bytes and gives what is left only to the next one. So the VM goes through
  all of them with one match context, and makes no binary for the rest after every value. For that, every
  clause needs a pattern of a binary, also where `<<rest::binary>>` takes all of it. The compiler tells with
  `ERL_COMPILER_OPTIONS=bin_opt_info`.
  """
  def take_rows(bytes, seq, count, schemas), do: take_rows(bytes, seq, count, schemas, [])

  defp take_rows(<<rest::binary>>, _seq, 0, _schemas, done),
    do: if(rest == "", do: Enum.reverse(done), else: malformed(:trailing_bytes))

  defp take_rows(<<id::32, time::signed-64, rest::binary>>, seq, count, schemas, done) do
    case schemas do
      %{^id => %{tags: tags, fields: fields}} ->
        take_tags(rest, tags, [], {id, {time, seq}, fields, count, schemas, done})

      _ ->
        malformed(:measurement)
    end
  end

  defp take_rows(_, _, _, _, _), do: malformed(:row)

  # The last argument is what the row has so far, and what is needed after it.
  defp take_tags(<<rest::binary>>, [], tags, {id, key, fields, count, schemas, done}),
    do: take_fields(rest, fields, [], {id, key, tuple(tags), count, schemas, done})

  defp take_tags(<<@absent::32, rest::binary>>, [_ | names], tags, row),
    do: take_tags(rest, names, [nil | tags], row)

  defp take_tags(<<size::32, v::binary-size(size), rest::binary>>, [_ | names], tags, row),
    do: take_tags(rest, names, [text(v) | tags], row)

  defp take_tags(_, _, _, _), do: malformed(:string)

  defp take_fields(
         <<rest::binary>>,
         [],
         values,
         {id, {_, seq} = key, tags, count, schemas, done}
       ),
       do: take_rows(rest, seq + 1, count - 1, schemas, [{id, {key, tags, tuple(values)}} | done])

  defp take_fields(<<0, rest::binary>>, [_ | fields], values, row),
    do: take_fields(rest, fields, [nil | values], row)

  defp take_fields(<<1, rest::binary>>, [{_, type} | fields], values, row),
    do: take_value(rest, type, fields, values, row)

  defp take_fields(_, _, _, _), do: malformed(:value)

  defp take_value(<<v::float-64, rest::binary>>, :float64, fields, values, row),
    do: take_fields(rest, fields, [v | values], row)

  defp take_value(<<v::signed-64, rest::binary>>, :int64, fields, values, row),
    do: take_fields(rest, fields, [v | values], row)

  defp take_value(<<v, rest::binary>>, :boolean, fields, values, row) when v in [0, 1],
    do: take_fields(rest, fields, [v == 1 | values], row)

  defp take_value(<<size::32, v::binary-size(size), rest::binary>>, :string, fields, values, row),
    do: take_fields(rest, fields, [text(v) | values], row)

  defp take_value(_, :string, _, _, _), do: malformed(:string)
  defp take_value(_, _, _, _, _), do: malformed(:value)

  # A copy, so that a small value does not keep a whole record in memory.
  defp text(value) do
    if String.valid?(value, :fast_ascii), do: :binary.copy(value), else: malformed(:string)
  end

  # Of values in reverse.
  defp tuple([a]), do: {a}
  defp tuple([b, a]), do: {a, b}
  defp tuple(values), do: values |> Enum.reverse() |> List.to_tuple()
end

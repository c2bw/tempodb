defmodule TempoDB.Schema do
  @moduledoc false
  # The columns of one measurement. New columns make a new version, and go after the old ones.
  #
  # A stored row is `{{time, seq}, tags, fields}`, with the values as tuples in schema order. A row
  # from before a column was added is shorter, and lacks exactly the last ones.

  @enforce_keys [:id, :measurement, :version, :tags, :fields]
  # `before` has the fields of older files of the same version, which only summaries have.
  defstruct @enforce_keys ++ [before: nil]

  @type type :: :int64 | :float64 | :string | :boolean
  @type t :: %__MODULE__{
          id: pos_integer(),
          measurement: String.t(),
          version: pos_integer(),
          tags: [String.t()],
          fields: [{String.t(), type()}]
        }

  @doc "The schema that a first point gives a new measurement."
  @spec infer(pos_integer(), TempoDB.Point.normal()) ::
          {:ok, t()} | {:error, {:invalid_point, map()}}
  def infer(id, {measurement, _time, tags, fields}) do
    case Enum.find(fields, &(elem(&1, 1) == nil)) do
      nil ->
        {:ok,
         %__MODULE__{
           id: id,
           measurement: measurement,
           version: 1,
           tags: Enum.map(tags, &elem(&1, 0)),
           fields: Enum.map(fields, fn {name, type, _} -> {name, type} end)
         }}

      {name, _, _} ->
        unknown_type(name)
    end
  end

  defp unknown_type(name) do
    reason = "is nil before its type is known"
    {:error, {:invalid_point, %{part: :fields, name: name, reason: reason}}}
  end

  @doc """
  Puts the values of a point in schema order. Returns the schema too, which is a new one when the
  point has new columns and `options` allow them.
  """
  @spec fit(t(), TempoDB.Point.normal(), TempoDB.Options.t()) ::
          {:ok, t(), tuple(), tuple()} | {:error, {atom(), map()}}
  def fit(schema, {_measurement, _time, tags, fields} = point, options) do
    with {:ok, tags} <- fit_tags(schema.tags, tags, []),
         {:ok, fields} <- fit_fields(schema.fields, fields, []) do
      {:ok, schema, tags, fields}
    else
      :names when options.schema_changes == :additive -> extend(schema, point, options)
      :names -> names_conflict(schema, point)
      {:type, name, expected, actual} -> type_conflict(schema, name, expected, actual)
    end
  end

  defp names_conflict(schema, {_, _, tags, fields}) do
    conflict(schema, %{
      tags: difference(schema.tags, Enum.map(tags, &elem(&1, 0))),
      fields: difference(Enum.map(schema.fields, &elem(&1, 0)), Enum.map(fields, &elem(&1, 0)))
    })
  end

  defp type_conflict(schema, name, expected, actual),
    do: conflict(schema, %{field: name, expected: expected, actual: actual})

  # The general way, for points that lack columns or bring new ones.
  defp extend(schema, {_, _, tags, fields}, options) do
    types = Map.new(schema.fields)
    new_tags = for {name, _} <- tags, name not in schema.tags, do: name
    new_fields = for {name, type, _} <- fields, not is_map_key(types, name), do: {name, type}

    wrong =
      Enum.find(fields, fn {name, type, _} ->
        type != nil and Map.get(types, name, type) != type
      end)

    cond do
      wrong != nil ->
        {name, actual, _} = wrong
        type_conflict(schema, name, types[name], actual)

      untyped = Enum.find(new_fields, &(elem(&1, 1) == nil)) ->
        unknown_type(elem(untyped, 0))

      length(schema.tags) + length(new_tags) > options.max_tags ->
        {:error, {:limit_exceeded, %{option: :max_tags, limit: options.max_tags}}}

      length(schema.fields) + length(new_fields) > options.max_fields ->
        {:error, {:limit_exceeded, %{option: :max_fields, limit: options.max_fields}}}

      true ->
        schema =
          if new_tags == [] and new_fields == [],
            do: schema,
            else: %{
              schema
              | version: schema.version + 1,
                tags: schema.tags ++ new_tags,
                fields: schema.fields ++ new_fields
            }

        tag_values = Map.new(tags)
        field_values = Map.new(fields, fn {name, _, value} -> {name, value} end)

        {:ok, schema, pick(schema.tags, &tag_values[&1]),
         pick(schema.fields, fn {name, _} -> field_values[name] end)}
    end
  end

  defp pick(columns, fun), do: columns |> Enum.map(fun) |> List.to_tuple()

  @doc "Whether a schema can follow another: the same columns first, then maybe more."
  def follows?(new, old) do
    new.id == old.id and new.measurement == old.measurement and new.version == old.version + 1 and
      List.starts_with?(new.tags, old.tags) and List.starts_with?(new.fields, old.fields)
  end

  @doc "Gives a row of an earlier version the columns that it lacks."
  def pad({key, tags, fields} = row, schema) do
    case {length(schema.tags) - tuple_size(tags), length(schema.fields) - tuple_size(fields)} do
      {0, 0} -> row
      {t, f} -> {key, pad_tuple(tags, t), pad_tuple(fields, f)}
    end
  end

  defp pad_tuple(tuple, 0), do: tuple
  defp pad_tuple(tuple, n), do: List.to_tuple(Tuple.to_list(tuple) ++ List.duplicate(nil, n))

  defp fit_tags([], [], []), do: {:ok, {}}
  defp fit_tags([n1], [{n1, v1}], []), do: {:ok, {v1}}
  defp fit_tags([n1, n2], [{n1, v1}, {n2, v2}], []), do: {:ok, {v1, v2}}
  defp fit_tags([n1, n2, n3], [{n1, v1}, {n2, v2}, {n3, v3}], []), do: {:ok, {v1, v2, v3}}
  defp fit_tags([], [], done), do: {:ok, done |> Enum.reverse() |> List.to_tuple()}

  defp fit_tags([name | names], [{name, value} | tags], done),
    do: fit_tags(names, tags, [value | done])

  defp fit_tags(_, _, _), do: :names

  defp fit_fields([{n1, t1}], [{n1, a1, v1}], []) when a1 == t1 or a1 == nil, do: {:ok, {v1}}

  defp fit_fields([{n1, t1}, {n2, t2}], [{n1, a1, v1}, {n2, a2, v2}], [])
       when (a1 == t1 or a1 == nil) and (a2 == t2 or a2 == nil),
       do: {:ok, {v1, v2}}

  defp fit_fields([], [], done), do: {:ok, done |> Enum.reverse() |> List.to_tuple()}

  defp fit_fields([{name, type} | types], [{name, actual, value} | fields], done)
       when actual == type or actual == nil,
       do: fit_fields(types, fields, [value | done])

  defp fit_fields([{name, type} | types], [{name, actual, _} | fields], _done) do
    # Different names say more than a type that differs.
    if Enum.map(types, &elem(&1, 0)) == Enum.map(fields, &elem(&1, 0)),
      do: {:type, name, type, actual},
      else: :names
  end

  defp fit_fields(_, _, _), do: :names

  defp difference(expected, actual),
    do: %{missing: expected -- actual, unknown: actual -- expected}

  defp conflict(schema, context),
    do: {:error, {:schema_conflict, Map.put(context, :measurement, schema.measurement)}}

  @hour 3_600_000_000
  # So many different sets of tags are kept while points are built.
  alias TempoDB.Storage.Vortex

  @shared_tags 1000

  @doc "What `point/2` needs to build points with the columns of a view."
  def known(view) do
    names = fn columns -> Enum.map(columns, &elem(&1, 0)) end

    %{
      tags: names.(view.tags),
      fields: names.(view.fields),
      shared: %{},
      hour: nil,
      start: nil,
      time: nil,
      timestamp: nil
    }
  end

  @doc """
  Builds the public point of a row, and returns it with what helps to build the next one. A tag that is nil
  is absent.

  Points that follow each other are mostly of the same hour, and many have the same tags. So the calendar is
  asked once for each hour, and points with the same tags share one map. Those of the same moment share its timestamp.
  """
  @spec point({{integer(), pos_integer()}, tuple(), tuple()}, map()) :: {TempoDB.Point.t(), map()}
  def point({{time, _seq}, tags, fields}, known) do
    known = timestamp(time, known)
    {names, known} = shared(tags, known)
    fields = field_map(known.fields, fields)
    {%TempoDB.Point{timestamp: known.timestamp, tags: names, fields: fields}, known}
  end

  @doc "Puts the points of a batch of columns, `{count, times, seqs, tags, fields}`, in front of others, the last one first."
  def points({count, times, _, tags, fields}, points, known) do
    # Tuples of tags for the map of those that are known, but none for the fields.
    add(times, Vortex.zip(tags, count), field_maps(known.fields, fields, count), points, known)
  end

  defp add([time | times], [tags | more_tags], [fields | more_fields], points, known) do
    known = timestamp(time, known)
    {names, known} = shared(tags, known)
    point = %TempoDB.Point{timestamp: known.timestamp, tags: names, fields: fields}
    add(times, more_tags, more_fields, [point | points], known)
  end

  defp add([], [], [], points, known), do: {points, known}

  @doc "A map for each row, given the names of some columns, the columns, and how many rows they have."
  def field_maps([a], [as], _), do: for(x <- as, do: %{a => x})
  def field_maps([a, b], [as, bs], _), do: maps(a, b, as, bs)
  def field_maps([a, b, c], [as, bs, cs], _), do: maps(a, b, c, as, bs, cs)
  def field_maps([a, b, c, d], [as, bs, cs, ds], _), do: maps(a, b, c, d, as, bs, cs, ds)

  def field_maps([a, b, c, d, e], [as, bs, cs, ds, es], _),
    do: maps(a, b, c, d, e, as, bs, cs, ds, es)

  def field_maps(names, columns, count),
    do: columns |> Vortex.zip(count) |> Enum.map(&field_map(names, &1))

  defp maps(a, b, [x | xs], [y | ys]), do: [%{a => x, b => y} | maps(a, b, xs, ys)]
  defp maps(_, _, [], []), do: []

  defp maps(a, b, c, [x | xs], [y | ys], [z | zs]),
    do: [%{a => x, b => y, c => z} | maps(a, b, c, xs, ys, zs)]

  defp maps(_, _, _, [], [], []), do: []

  defp maps(a, b, c, d, [x | xs], [y | ys], [z | zs], [v | vs]),
    do: [%{a => x, b => y, c => z, d => v} | maps(a, b, c, d, xs, ys, zs, vs)]

  defp maps(_, _, _, _, [], [], [], []), do: []

  defp maps(a, b, c, d, e, [x | xs], [y | ys], [z | zs], [v | vs], [w | ws]) do
    [
      %{a => x, b => y, c => z, d => v, e => w}
      | maps(a, b, c, d, e, xs, ys, zs, vs, ws)
    ]
  end

  defp maps(_, _, _, _, _, [], [], [], [], []), do: []

  defp timestamp(time, %{time: time} = known), do: known

  defp timestamp(time, known) do
    hour = Integer.floor_div(time, @hour)

    known =
      if hour == known.hour,
        do: known,
        else: %{known | hour: hour, start: DateTime.from_unix!(hour * @hour, :microsecond)}

    rest = time - hour * @hour
    second = div(rest, 1_000_000)

    timestamp = %{
      known.start
      | minute: div(second, 60),
        second: rem(second, 60),
        microsecond: {rem(rest, 1_000_000), 6}
    }

    %{known | time: time, timestamp: timestamp}
  end

  defp field_map([k1], {v1}), do: %{k1 => v1}
  defp field_map([k1, k2], {v1, v2}), do: %{k1 => v1, k2 => v2}
  defp field_map([k1, k2, k3], {v1, v2, v3}), do: %{k1 => v1, k2 => v2, k3 => v3}

  defp field_map([k1, k2, k3, k4], {v1, v2, v3, v4}),
    do: %{k1 => v1, k2 => v2, k3 => v3, k4 => v4}

  defp field_map(names, tuple), do: names |> pairs(Tuple.to_list(tuple)) |> :maps.from_list()

  defp shared(tags, %{shared: shared} = known) do
    case shared do
      %{^tags => map} ->
        {map, known}

      _ ->
        map =
          for {_, value} = tag <- pairs(known.tags, Tuple.to_list(tags)), value != nil, do: tag

        map = :maps.from_list(map)
        shared = if map_size(shared) >= @shared_tags, do: %{}, else: shared
        {map, %{known | shared: Map.put(shared, tags, map)}}
    end
  end

  defp pairs([name | names], [value | values]), do: [{name, value} | pairs(names, values)]
  defp pairs([], []), do: []

  @doc "Estimates the memory of a stored row, as `TempoDB.Point.normalize/5` does."
  def row_bytes({_key, tags, fields}) do
    t_size = tuple_size(tags)
    f_size = tuple_size(fields)
    base = TempoDB.Point.overhead(t_size + f_size)
    base = tuple_string_bytes(tags, 0, t_size, base)
    tuple_string_bytes(fields, 0, f_size, base)
  end

  defp tuple_string_bytes(_tuple, n, n, sum), do: sum

  defp tuple_string_bytes(tuple, n, size, sum) do
    case elem(tuple, n) do
      v when is_binary(v) -> tuple_string_bytes(tuple, n + 1, size, sum + byte_size(v))
      _ -> tuple_string_bytes(tuple, n + 1, size, sum)
    end
  end
end

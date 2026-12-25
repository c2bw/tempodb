defmodule TempoDB.Point do
  @moduledoc """
  One point of a measurement, as queries return it.

  `timestamp` is a UTC `DateTime` with microseconds. `tags` maps names to strings, and `fields`
  maps names to integers, floats, strings, booleans or `nil`. Names are always strings.
  """

  @enforce_keys [:timestamp, :tags, :fields]
  defstruct @enforce_keys

  @type value :: integer() | float() | String.t() | boolean() | nil
  @type t :: %__MODULE__{
          timestamp: DateTime.t(),
          tags: %{String.t() => String.t()},
          fields: %{String.t() => value()}
        }

  @typedoc false
  # A checked point: names are strings in order, times are Unix microseconds.
  @type normal ::
          {String.t(), integer(), [{String.t(), String.t()}],
           [{String.t(), TempoDB.Schema.type() | nil, value()}]}

  @min_i64 -0x8000000000000000
  @max_i64 0x7FFFFFFFFFFFFFFF

  # What a DateTime can express, in Unix microseconds.
  @first_time DateTime.to_unix(~U[-9999-01-01 00:00:00.000000Z], :microsecond)
  @last_time DateTime.to_unix(~U[9999-12-31 23:59:59.999999Z], :microsecond)

  @doc false
  # What a point takes in memory besides its strings. Measured, see test/buffer_test.exs.
  def overhead(columns), do: 240 + 24 * columns

  @doc false
  @spec normalize(term(), term(), term(), integer(), TempoDB.Options.t()) ::
          {:ok, normal(), non_neg_integer()} | {:error, {:invalid_point | :invalid_option, map()}}
  # Runs for every point, and is the largest part of loading many. So the usual cases have short
  # ways that make little garbage.
  def normalize(measurement, fields, opts, now, limits) do
    with {:ok, tags, time} <- options(opts, now),
         {:ok, measurement} <- name(measurement, :measurement, limits),
         {:ok, time} <- time(time),
         {:ok, tags} <- pairs(tags, :tags, 0, limits.max_tags, limits),
         {:ok, fields} <- pairs(fields, :fields, 1, limits.max_fields, limits),
         {:ok, tags, bytes} <- tags(tags, limits, [], 0),
         {:ok, checked, bytes} <- fields(fields, limits, [], bytes) do
      {:ok, {measurement, time, tags, checked}, bytes + overhead(length(tags) + length(checked))}
    end
  end

  defp options([], now), do: {:ok, %{}, now}
  defp options([tags: tags], now), do: {:ok, tags, now}
  defp options([timestamp: time], _), do: {:ok, %{}, time}
  defp options([tags: tags, timestamp: time], _), do: {:ok, tags, time}
  defp options([timestamp: time, tags: tags], _), do: {:ok, tags, time}

  # Anything else is wrong, and this says how.
  defp options(opts, _), do: TempoDB.Options.known(opts, [:tags, :timestamp])

  @doc false
  # Unix microseconds of a UTC DateTime or an integer that a DateTime can express.
  def time(%DateTime{utc_offset: 0, std_offset: 0, time_zone: "Etc/UTC"} = time) do
    if time.calendar == Calendar.ISO,
      do: {:ok, DateTime.to_unix(time, :microsecond)},
      else: invalid(:timestamp, "must use Calendar.ISO")
  end

  def time(%DateTime{}), do: invalid(:timestamp, "must be in UTC")

  def time(time) when is_integer(time) and time >= @first_time and time <= @last_time,
    do: {:ok, time}

  def time(time) when is_integer(time) and time in @min_i64..@max_i64//1,
    do: invalid(:timestamp, "is outside the calendar")

  def time(_), do: invalid(:timestamp, "must be a UTC DateTime or integer Unix microseconds")

  # The entries of a map with names as strings, in their order.
  defp pairs(map, what, min, max, limits) when is_map(map) and not is_struct(map) do
    if map_size(map) >= min and map_size(map) <= max do
      case named(:maps.to_list(map), what, limits, []) do
        {:error, _} = error ->
          error

        [_, _ | _] = named ->
          sorted = :lists.keysort(1, named)

          case duplicate(sorted) do
            nil -> {:ok, sorted}
            name -> invalid(what, "has the name twice, as atom and string", %{name: name})
          end

        named ->
          {:ok, named}
      end
    else
      invalid(what, "must have #{min} to #{max} entries")
    end
  end

  defp pairs(_, what, _, _, _), do: invalid(what, "must be a map")

  defp named([], _, _, done), do: done

  defp named([{key, value} | rest], what, limits, done) do
    case name(key, what, limits) do
      {:ok, name} -> named(rest, what, limits, [{name, value} | done])
      error -> error
    end
  end

  defp duplicate([{name, _}, {name, _} | _]), do: name
  defp duplicate([_ | rest]), do: duplicate(rest)
  defp duplicate([]), do: nil

  @doc false
  def name(name, what, limits) when is_atom(name) and name not in [nil, true, false],
    do: name(Atom.to_string(name), what, limits)

  def name(name, what, limits) when is_binary(name) do
    cond do
      name == "" ->
        invalid(what, "has an empty name")

      byte_size(name) > limits.max_name_bytes ->
        invalid(what, "has a name that is too long")

      plain?(name) ->
        {:ok, name}

      not String.valid?(name) ->
        invalid(what, "has a name that is not UTF-8")

      control?(name) ->
        invalid(what, "has a name with control characters")

      true ->
        {:ok, name}
    end
  end

  def name(_, what, _), do: invalid(what, "must be named by strings or atoms")

  # Printable ASCII, as most names are.
  defp plain?(<<c, rest::binary>>) when c >= 0x20 and c < 0x7F, do: plain?(rest)
  defp plain?(rest), do: rest == ""

  defp control?(<<c::utf8, _::binary>>) when c < 0x20 or c in 0x7F..0x9F, do: true
  defp control?(<<_::utf8, rest::binary>>), do: control?(rest)
  defp control?(<<>>), do: false

  defp tags([], _, done, bytes), do: {:ok, Enum.reverse(done), bytes}

  defp tags([{name, value} = tag | rest], limits, done, bytes) do
    with :ok <- text(:tags, name, value, limits),
         do: tags(rest, limits, [tag | done], bytes + byte_size(value))
  end

  defp fields([], _, done, bytes), do: {:ok, Enum.reverse(done), bytes}

  defp fields([{name, value} | rest], limits, done, bytes) do
    with {:ok, field} <- field(name, value, limits) do
      bytes = if is_binary(value), do: bytes + byte_size(value), else: bytes
      fields(rest, limits, [field | done], bytes)
    end
  end

  defp field(name, value, _) when is_integer(value) do
    if value in @min_i64..@max_i64//1,
      do: {:ok, {name, :int64, value}},
      else: invalid(:fields, "has an integer beyond 64 bits", %{name: name})
  end

  defp field(name, value, _) when is_float(value), do: {:ok, {name, :float64, value}}
  defp field(name, value, _) when is_boolean(value), do: {:ok, {name, :boolean, value}}
  defp field(name, nil, _), do: {:ok, {name, nil, nil}}

  defp field(name, value, limits) when is_binary(value) do
    with :ok <- text(:fields, name, value, limits), do: {:ok, {name, :string, value}}
  end

  defp field(name, _, _),
    do: invalid(:fields, "has a value of an unsupported type", %{name: name})

  defp text(what, name, value, limits) do
    cond do
      not is_binary(value) ->
        invalid(what, "must have string values", %{name: name})

      byte_size(value) > limits.max_string_bytes ->
        invalid(what, "has a value that is too long", %{name: name})

      not String.valid?(value, :fast_ascii) ->
        invalid(what, "has a value that is not UTF-8", %{name: name})

      true ->
        :ok
    end
  end

  # The value itself never appears in an error.
  defp invalid(part, reason, more \\ %{}),
    do: {:error, {:invalid_point, Map.merge(%{part: part, reason: reason}, more)}}
end

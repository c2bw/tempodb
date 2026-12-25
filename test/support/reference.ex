defmodule TempoDB.Reference do
  @moduledoc false
  # The semantics of queries over a plain list of `{measurement, time, tags, fields}` in the order
  # of writing. Deliberately slow and obvious.

  alias TempoDB.Point

  def query(points, measurement, opts \\ []) do
    rows = points |> matching(measurement, opts) |> sorted(opts)
    # All fields that the measurement ever had.
    all =
      for {^measurement, _, _, fields} <- points, name <- Map.keys(fields), uniq: true, do: name

    result =
      if opts[:aggregate],
        do: aggregate(rows, opts),
        else: Enum.map(rows, &point(&1, opts[:select] || all))

    if opts[:limit], do: Enum.take(result, opts[:limit]), else: result
  end

  def latest(points, measurement, opts \\ []),
    do: points |> query(measurement, opts) |> List.last()

  def entries(points),
    do:
      Enum.map(points, fn {m, time, tags, fields} -> {m, fields, tags: tags, timestamp: time} end)

  defp matching(points, measurement, opts) do
    {from, to} = opts[:range] || {-1.0e30, 1.0e30}
    floor = opts[:floor] || from
    # Rollups can show points that have expired, in whole windows.
    visible = opts[:visible] || (&(&1 >= floor))

    for {m, time, tags, fields} <- points,
        m == measurement and time >= from and time < to and visible.(time),
        tags = strings(tags),
        Enum.all?(opts[:tags] || [], fn {name, value} -> tags[to_string(name)] == value end),
        do: {time, tags, strings(fields)}
  end

  # Stable, so equal times keep the order of writing, or its reverse.
  defp sorted(rows, opts) do
    rows = Enum.sort_by(rows, &elem(&1, 0))
    if opts[:order] == :desc and !opts[:aggregate], do: Enum.reverse(rows), else: rows
  end

  defp point({time, tags, fields}, names) do
    %Point{
      timestamp: DateTime.from_unix!(time, :microsecond),
      tags: tags,
      fields: Map.new(names, &{to_string(&1), fields[to_string(&1)]})
    }
  end

  defp aggregate(rows, opts) do
    window =
      with {unit, count} <- opts[:interval],
           do:
             count *
               %{
                 milliseconds: 1000,
                 seconds: 1_000_000,
                 minutes: 60_000_000,
                 hours: 3_600_000_000,
                 days: 86_400_000_000
               }[unit]

    groups = Enum.map(opts[:group_by] || [], &to_string/1)
    # Each row knows the values of its series before it.
    rows = with_previous(rows)

    rows
    |> Enum.group_by(fn {time, tags, _, _} ->
      {window && Integer.floor_div(time, window) * window, Enum.map(groups, &tags[&1])}
    end)
    |> Enum.sort_by(fn {{start, group}, _} ->
      {if(opts[:order] == :desc, do: -(start || 0), else: start), group}
    end)
    |> Enum.map(fn {{start, group}, rows} ->
      %{
        timestamp: start && DateTime.from_unix!(start, :microsecond),
        tags: groups |> Enum.zip(group) |> Map.new(),
        values:
          Map.new(opts[:select], fn field ->
            field = to_string(field)

            value =
              if is_list(opts[:aggregate]),
                do: Map.new(opts[:aggregate], &{&1, compute(&1, rows, field)}),
                else: compute(opts[:aggregate], rows, field)

            {field, value}
          end)
      }
    end)
  end

  defp with_previous(rows) do
    {rows, _} =
      Enum.map_reduce(rows, %{}, fn {time, tags, fields}, seen ->
        known = Map.get(seen, tags, %{})
        present = Map.reject(fields, fn {_, value} -> value == nil end)
        {{time, tags, fields, known}, Map.put(seen, tags, Map.merge(known, present))}
      end)

    rows
  end

  defp compute(:increase, rows, field) do
    rises =
      for {_, _, %{^field => value}, %{^field => before}} <- rows,
          value != nil,
          do: if(value >= before, do: value - before, else: value)

    if rises != [], do: Enum.sum(rises)
  end

  defp compute(aggregate, rows, field) do
    values = for {_, _, fields, _} <- rows, fields[field] != nil, do: fields[field]

    case {aggregate, values} do
      {:count, _} -> length(values)
      {_, []} -> nil
      {:sum, _} -> Enum.sum(values)
      {:mean, _} -> Enum.sum(values) / length(values)
      {:min, _} -> Enum.min(values)
      {:max, _} -> Enum.max(values)
    end
  end

  defp strings(map), do: Map.new(map, fn {key, value} -> {to_string(key), value} end)
end

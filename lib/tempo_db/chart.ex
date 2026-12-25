defmodule TempoDB.Chart do
  @moduledoc """
  Fewer points for drawing a line.

  This is for the eye and not for calculation: it leaves points out. Use an aggregate of
  `TempoDB.Query` where numbers matter. For points of the database, its `:downsample` does the same
  within the query and much faster. This function is for any other rows, such as windows of an aggregate.
  """

  @doc """
  Chooses at most `count` of the rows so that the line through them looks much the same, with its
  peaks. Rows are never changed.

      {:ok, points} = TempoDB.query(db, "cpu", tags: %{host: "a"})
      TempoDB.Chart.reduce(points, 500, & &1.fields["usage"])

  `rows` are points or windows of one series in order of time, and `value` returns the number to
  draw. Rows where that is `nil` are left out. The first and last row always stay. The method is
  "Largest Triangle Three Buckets" by Sveinn Steinarsson.
  """
  @spec reduce([row], pos_integer(), (row -> number() | nil)) :: [row]
        when row: %{:timestamp => DateTime.t(), optional(any()) => any()}
  def reduce(rows, count, value) when is_integer(count) and count >= 2 do
    points =
      for row <- rows,
          y = value.(row),
          do: {DateTime.to_unix(row.timestamp, :microsecond), y, row}

    size = length(points)

    if size <= count do
      Enum.map(points, &elem(&1, 2))
    else
      points = List.to_tuple(points)
      first = elem(points, 0)
      # The buckets between the first and last point, as ranges of positions.
      bound = &(1 + div(&1 * (size - 2), count - 2))
      last = elem(points, size - 1)

      {middle, _} =
        Enum.map_reduce(1..(count - 2)//1, first, fn bucket, previous ->
          following =
            if bucket == count - 2,
              do: last,
              else: average(points, bound.(bucket), bound.(bucket + 1) - 1)

          chosen =
            Enum.map(bound.(bucket - 1)..(bound.(bucket) - 1), &elem(points, &1))
            |> Enum.max_by(&area(previous, &1, following))

          {elem(chosen, 2), chosen}
        end)

      [elem(first, 2)] ++ middle ++ [elem(last, 2)]
    end
  end

  defp average(points, from, to) do
    {x, y} =
      Enum.reduce(from..to, {0, 0}, fn at, {x, y} ->
        {time, value, _} = elem(points, at)
        {x + time, y + value}
      end)

    {x / (to - from + 1), y / (to - from + 1), nil}
  end

  defp area({ax, ay, _}, {bx, by, _}, {cx, cy, _}),
    do: abs((ax - cx) * (by - ay) - (ax - bx) * (cy - ay))
end

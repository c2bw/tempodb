defmodule TempoDB.Points do
  @moduledoc false
  # Many points, made from columns. `TempoDB.Merge` makes rows first, which takes twice as long, but is faster for few.

  alias TempoDB.{Columns, Plan, Room, Schema}
  alias TempoDB.Storage.Vortex, as: Adapter

  @doc "Returns `{:ok, points}` or an error, or `:few` for a plan with few points."
  def run(snapshot, plan, view) do
    plan = Plan.after_floor(plan, snapshot.floor)
    rows = Columns.expected(snapshot, plan, view)

    if Columns.many?(rows) do
      # Twice what a point takes: a struct, a time, a map of fields and their numbers.
      words = 2 * (32 + 3 * length(view.fields))
      Room.with_room(rows * words, fn -> read(snapshot, plan, view) end)
    else
      :few
    end
  end

  defp read(snapshot, plan, view) do
    %{max_result_points: max_points, max_result_bytes: max_bytes} = options = snapshot.options
    # With a limit, the plan has compared it with this already.
    max_points = if plan.limit, do: plan.limit, else: max_points

    add = fn batch, {points, count, bytes, known} ->
      new_count = count + elem(batch, 0)
      new_bytes = bytes + Columns.bytes(batch, view)

      if new_count > max_points or new_bytes > max_bytes do
        too_large(batch, max_points - count, max_bytes - bytes, options)
      else
        {points, known} = Schema.points(batch, points, known)
        {:ok, {points, new_count, new_bytes, known}}
      end
    end

    with {:ok, {points, _, _, _}} <-
           Columns.fold(snapshot, plan, view, {[], 0, 0, Schema.known(view)}, add),
         do: {:ok, Enum.reverse(points)}
  end

  # Which limit the points reach first.
  defp too_large({count, _, _, tags, fields}, points, bytes, options) do
    rows = Enum.zip(Adapter.zip(tags, count), Adapter.zip(fields, count))

    option =
      Enum.reduce_while(rows, {points, bytes}, fn {tags, fields}, {points, bytes} ->
        bytes = bytes - Schema.row_bytes({nil, tags, fields})

        cond do
          points == 0 -> {:halt, :max_result_points}
          bytes < 0 -> {:halt, :max_result_bytes}
          true -> {:cont, {points - 1, bytes}}
        end
      end)

    {:error, {:result_too_large, %{option: option, limit: Map.fetch!(options, option)}}}
  end
end

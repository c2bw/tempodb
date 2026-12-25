defmodule TempoDB.Export do
  @moduledoc false
  # Points in a Vortex file of plain columns, for other programs.
  #
  # Tags and fields have their own names in it. Names that would collide there keep their kind in front, as in
  # the files of a database: `tag:host` and `field:host`. `TempoDB.Import` reads both.

  alias TempoDB.{Columns, Plan, Snapshot}
  alias TempoDB.Storage.Layout
  alias TempoDB.Storage.Vortex, as: Adapter

  @doc "Checks where a file is to go: a new name in a directory that exists, outside of the database."
  def destination(root, path) do
    with true <- (is_binary(path) and path != "") || invalid(path, "it is not a path"),
         {:ok, path} <- Layout.real_path(path),
         {:ok, root} <- Layout.real_path(root) do
      cond do
        List.starts_with?(Path.split(path), Path.split(root)) ->
          invalid(path, "it is inside of the database")

        not File.dir?(Path.dirname(path)) ->
          invalid(path, "its directory does not exist")

        File.exists?(path) ->
          invalid(path, "it is there already")

        true ->
          {:ok, path}
      end
    end
  end

  defp invalid(path, reason),
    do: {:error, {:invalid_destination, %{path: path, reason: reason}}}

  @doc "Returns `{:ok, %{path: path, points: count, bytes: size}}`."
  def run(snapshot, plan, view, path) do
    plan = Plan.after_floor(plan, snapshot.floor)
    {tags, fields} = names(view)
    columns = Enum.map(tags, &{&1, :string}) ++ Enum.zip(fields, view.types)

    metadata = [
      {"tempodb.export", "1"},
      {"tempodb.measurement", plan.measurement},
      # Names have no control characters.
      {"tempodb.tags", Enum.join(tags, "\n")}
    ]

    result =
      Adapter.export(path, columns, metadata, fn append ->
        with {:ok, groups, filter} <- Columns.groups(snapshot, plan) do
          Enum.reduce_while(groups, {:ok, nil}, fn
            [{:file, segment}], {:ok, nil} ->
              case export_segment(snapshot, segment, filter, view, tags, fields, append) do
                :ok -> {:cont, {:ok, nil}}
                error -> {:halt, error}
              end

            group, {:ok, nil} ->
              res =
                Columns.fold_group(group, snapshot, plan, filter, view, nil, fn
                  {0, _, _, _, _}, nil -> {:ok, nil}
                  {_, times, _, t_cols, f_cols}, nil -> append.([times | t_cols ++ f_cols])
                end)

              case res do
                {:ok, nil} -> {:cont, {:ok, nil}}
                error -> {:halt, error}
              end
          end)
        end
      end)

    with {:ok, %{rows: rows, bytes: bytes}} <- result,
         do: {:ok, %{path: path, points: rows, bytes: bytes}}
  end

  # Native Vortex-to-Vortex path for non-overlapping segments: avoids Elixir term round-trip.
  defp export_segment(snapshot, segment, filter, view, tag_names, field_names, append) do
    whole? =
      filter.from <= segment.min_ts and filter.to > segment.max_ts and filter.tags == [] and
        filter.after_seq == 0 and not is_map_key(filter, :after)

    with {:ok, file} <- Snapshot.open(snapshot, segment) do
      res =
        with {:ok, cursor} <-
               file |> Adapter.export_cursor(filter, view, whole?) |> Snapshot.opened(snapshot) do
          case drain_export(cursor, snapshot, view, tag_names, field_names, append, nil) do
            {:too_large, last_ts} ->
              Snapshot.close(snapshot, cursor)

              retry_large_export(
                file,
                snapshot,
                segment,
                filter,
                view,
                tag_names,
                field_names,
                append,
                last_ts
              )

            other ->
              Snapshot.close(snapshot, cursor)
              other
          end
        end

      Snapshot.close(snapshot, file)
      res
    end
    |> Snapshot.in_segment(snapshot, segment)
  end

  defp retry_large_export(
         file,
         snapshot,
         _segment,
         filter,
         view,
         tag_names,
         field_names,
         append,
         nil
       ) do
    whole? =
      filter.from <= Plan.first_time() and filter.to >= Plan.after_last() and filter.tags == [] and
        filter.after_seq == 0

    with {:ok, cursor} <-
           file |> Adapter.large_export_cursor(filter, view, whole?) |> Snapshot.opened(snapshot) do
      res = drain_export(cursor, snapshot, view, tag_names, field_names, append, :large)
      Snapshot.close(snapshot, cursor)
      res
    end
  end

  defp retry_large_export(
         _file,
         snapshot,
         segment,
         filter,
         view,
         _tag_names,
         _field_names,
         append,
         _last_ts
       ) do
    # Mid-stream large row fallback via standard Columns path (rare).
    plan = %Plan{
      measurement: "",
      from: filter.from,
      to: filter.to,
      tags: filter.tags,
      order: :asc
    }

    with {:ok, nil} <-
           Columns.fold_group([{:file, segment}], snapshot, plan, filter, view, nil, fn
             {0, _, _, _, _}, nil -> {:ok, nil}
             {_, times, _, t_cols, f_cols}, nil -> append.([times | t_cols ++ f_cols])
           end),
         do: :ok
  end

  defp drain_export(cursor, snapshot, view, tag_names, field_names, append, seen) do
    case Adapter.next(cursor) do
      :eof ->
        :ok

      :too_large ->
        {:too_large, seen}

      {:ok, batch} ->
        rows = Adapter.size(batch)

        if rows == 0 do
          drain_export(cursor, snapshot, view, tag_names, field_names, append, seen)
        else
          Snapshot.count(snapshot, :batches_read)
          Snapshot.count(snapshot, :rows_read, rows)

          with {:ok, out} <- Adapter.to_export_array(batch, view, tag_names, field_names),
               {:ok, nil} <- append.({:array, out}) do
            drain_export(cursor, snapshot, view, tag_names, field_names, append, :some)
          end
        end

      error ->
        error
    end
  end

  # SQL does not tell large from small letters in names, so names that differ only in them collide too.
  defp names(view) do
    all =
      for {kind, columns} <- [{"tag:", view.tags}, {"field:", view.fields}],
          {name, _} <- columns,
          do: {kind, name}

    taken = Enum.frequencies(["time" | Enum.map(all, &String.downcase(elem(&1, 1)))])

    all
    |> Enum.map(fn {kind, name} ->
      if taken[String.downcase(name)] > 1 or String.starts_with?(name, ["tag:", "field:"]),
        do: kind <> name,
        else: name
    end)
    |> Enum.split(length(view.tags))
  end
end

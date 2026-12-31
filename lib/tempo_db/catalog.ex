defmodule TempoDB.Catalog do
  @moduledoc false
  # What the coordinator publishes for processes that read and write, in an ETS table that only it changes.
  #
  # A lookup copies what it finds, so what belongs to one measurement has rows of its own. Otherwise each query and each
  # write would copy the metadata of all files of the database:
  #
  #   * `{:current, epoch, header}` - what all have in common;
  #   * `{{:measurement, name}, schema, view}` - all versions of the schema, the floor and the rollups;
  #   * `{{:segments, id}, segments}` - the files with points;
  #   * `{{:rollup_files, id}, index}` - the files of its rollups, by rollup and day.
  #
  # Rows change only together with the epoch, in one insert, which ETS makes atomic. So rows that were read between two
  # looks at the same epoch belong together. Files are apart from the rest, as floors rise with every flush.

  alias TempoDB.Schema

  @doc "Makes the table."
  def new, do: :ets.new(:epoch, [:set, :protected, read_concurrency: true])

  @doc """
  Publishes a header and those rows that are not in `before`, which is what the last call returned, or an empty map.
  Measurements are never dropped, so no row has to go.
  """
  def publish(table, epoch, header, measurements, before) do
    rows =
      for %{schema: schema, segments: segments, rollup_files: files, view: view} <- measurements,
          row <- [
            {{:measurement, schema.measurement}, schema, view},
            {{:segments, schema.id}, segments},
            {{:rollup_files, schema.id}, files}
          ],
          into: %{},
          do: {elem(row, 0), row}

    # Terms that did not change are the same ones in memory, which makes the comparison fast.
    changed = for {key, row} <- rows, before[key] !== row, do: row
    :ets.insert(table, [{:current, epoch, header} | changed])
    rows
  end

  @doc "The epoch and the header, or nil. This and all below raise an `ArgumentError` once the instance is gone."
  def current(table) do
    case :ets.lookup(table, :current) do
      [{:current, epoch, header}] -> {epoch, header}
      [] -> nil
    end
  end

  def epoch(table), do: :ets.lookup_element(table, :current, 2, nil)

  @doc "The newest schema of a measurement, and what else its queries need, or nil."
  def measurement(table, name) do
    case :ets.lookup(table, {:measurement, name}) do
      [{_, schema, view}] -> {schema, view}
      [] -> nil
    end
  end

  @doc "The newest schema of a measurement, or nil."
  def schema(table, name), do: :ets.lookup_element(table, {:measurement, name}, 2, nil)

  def segments(table, id), do: :ets.lookup_element(table, {:segments, id}, 2, [])
  def rollup_files(table, id), do: :ets.lookup_element(table, {:rollup_files, id}, 2, %{})

  @doc """
  The IDs by measurement and the schemas by ID of those entries of a batch that are known. It passes over all that is no
  entry, and stops at `max`.
  """
  def schemas(table, entries, max), do: schemas(entries, table, max, nil, %{}, %{})

  defp schemas([entry | rest], table, max, last, ids, schemas) when max > 0 do
    case entry do
      {^last, _, _} -> schemas(rest, table, max - 1, last, ids, schemas)
      {^last, _} -> schemas(rest, table, max - 1, last, ids, schemas)
      {name, _, _} -> add(name, rest, table, max - 1, ids, schemas)
      {name, _} -> add(name, rest, table, max - 1, ids, schemas)
      _ -> schemas(rest, table, max - 1, last, ids, schemas)
    end
  end

  defp schemas(_, _, _, _, ids, schemas), do: {ids, schemas}

  defp add(given, rest, table, max, ids, schemas) do
    name = if is_atom(given), do: Atom.to_string(given), else: given

    with true <- is_binary(name) and not is_map_key(ids, name),
         %Schema{id: id} = schema <- schema(table, name) do
      schemas(rest, table, max, given, Map.put(ids, name, id), Map.put(schemas, id, schema))
    else
      _ -> schemas(rest, table, max, given, ids, schemas)
    end
  end
end

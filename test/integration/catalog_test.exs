defmodule TempoDB.CatalogTest do
  @moduledoc "What an instance publishes for processes that read and write."
  use ExUnit.Case, async: true

  alias TempoDB.{Catalog, Client}

  @moduletag :tmp_dir
  @day 86_400_000_000

  defp rows(db) do
    {:ok, context} = Client.context(db)
    Map.new(:ets.tab2list(context.epoch), &{elem(&1, 0), &1})
  end

  test "a lookup has the files of its own measurement only", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual, retention: {:days, 40_000})

    for day <- 1..3,
        name <- ["a", "b"],
        do: :ok = TempoDB.write(db, name, %{v: day}, timestamp: day * @day)

    :ok = TempoDB.flush(db)
    before = rows(db)
    assert {_, [_, _, _]} = before[{:segments, 1}]
    {:current, _, header} = before[:current]
    refute Enum.any?([:segments, :schemas, :rollup_files], &is_map_key(header, &1))

    # A flush of one leaves the files of the other alone, although the floors of both rise.
    :ok = TempoDB.write(db, "a", %{v: 4}, timestamp: 4 * @day)
    :ok = TempoDB.flush(db)
    now = rows(db)
    assert {_, [_, _, _, _]} = now[{:segments, 1}]
    assert now[{:segments, 2}] == before[{:segments, 2}]
    assert elem(now[:current], 1) > elem(before[:current], 1)
    :ok = TempoDB.close(db)
  end

  test "finds the schemas of a batch", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    :ok = TempoDB.write_batch(db, [{"a", %{v: 1}}, {"b", %{v: 1}}, {"c", %{v: 1}}])
    {:ok, %{epoch: table}} = Client.context(db)

    entries = [{"a", %{}}, {:b, %{}, []}, {:b, %{}}, :wrong, {nil, %{}}, {"new", %{}}, {1, %{}}]
    assert {%{"a" => 1, "b" => 2} = ids, %{1 => _, 2 => _}} = Catalog.schemas(table, entries, 10)
    assert map_size(ids) == 2
    assert {%{"a" => 1} = ids, _} = Catalog.schemas(table, entries, 1)
    assert map_size(ids) == 1
    assert {%{"a" => 1}, _} = Catalog.schemas(table, [{"a", %{}} | :improper], 10)
    :ok = TempoDB.close(db)
  end

  # Each point is in memory or in a file, and moves from one to the other while these read. Mixing rows of two epochs
  # would lose points or count them twice.
  test "readers see every point once while flushes, merges and rollups publish", %{tmp_dir: dir} do
    {:ok, db} =
      TempoDB.open(dir, compact_files: 2, rollups: [{"a", {:minutes, 1}}, {"b", {:minutes, 1}}])

    names = ["a", "b"]
    for name <- names, do: :ok = TempoDB.write(db, name, %{v: 1}, timestamp: 0)
    confirmed = :atomics.new(1, [])
    :atomics.put(confirmed, 1, 1)
    stop = :atomics.new(1, [])

    readers =
      for n <- 1..6 do
        name = Enum.at(names, rem(n, 2))

        Task.async(fn ->
          Stream.repeatedly(fn ->
            least = :atomics.get(confirmed, 1)

            count =
              if n <= 4 do
                {:ok, [%{values: %{"v" => count}}]} = TempoDB.query(db, name, aggregate: :count)
                count
              else
                {:ok, points} = TempoDB.query(db, name)
                values = Enum.map(points, & &1.fields["v"])
                assert values == Enum.to_list(1..length(values))
                length(values)
              end

            # At most one batch is under way.
            assert count in least..(:atomics.get(confirmed, 1) + 1)
          end)
          |> Enum.take_while(fn _ -> :atomics.get(stop, 1) == 0 end)
          |> length()
        end)
      end

    for n <- 2..400 do
      :ok =
        TempoDB.write_batch(db, for(name <- names, do: {name, %{v: n}, timestamp: n * 7_000_000}))

      :atomics.put(confirmed, 1, n)
      if rem(n, 10) == 0, do: :ok = TempoDB.flush(db)
    end

    :atomics.put(stop, 1, 1)
    for count <- Task.await_many(readers, 60_000), do: assert(count > 0)
    :ok = TempoDB.close(db)
  end
end

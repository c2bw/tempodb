defmodule TempoDB.MemoryTest do
  @moduledoc "Aggregates of points that are not in files yet."
  use ExUnit.Case, async: true

  alias TempoDB.Reference

  @moduletag :tmp_dir
  @minute 60_000_000

  defp filled(dir, points, options \\ []) do
    {:ok, db} = TempoDB.open(dir, [maintenance: :manual] ++ options)

    for part <- Enum.chunk_every(points, 500),
        do: :ok = TempoDB.write_batch(db, Reference.entries(part))

    {:ok, %{segments: 0}} = TempoDB.info(db)
    db
  end

  # Columns that come later, missing fields, negative times, equal times, and not in order of time.
  # Tenths do not add up exactly, so the order of adding shows.
  defp points do
    :rand.seed(:exsss, {1, 2, 3})

    for n <- 1..3_000 do
      tags = %{host: "h#{:rand.uniform(4)}"}
      tags = if n > 1_000, do: Map.put(tags, :zone, "z#{:rand.uniform(2)}"), else: tags
      fields = %{v: :rand.uniform(1000) / 10 - 50}
      fields = if rem(n, 3) == 0, do: Map.put(fields, :n, :rand.uniform(100) - 50), else: fields
      fields = if n > 2_000 and rem(n, 5) == 0, do: %{text: "x", n: nil}, else: fields
      {"m", (:rand.uniform(600) - 300) * 1_000_000, tags, fields}
    end
  end

  test "are the same as adding up the points in order, to the last bit", %{tmp_dir: dir} do
    points = points()
    db = filled(dir, points)

    for aggregate <- [:mean, :sum, :count, :min, :max, [:max, :mean, :count], [:min, :sum]],
        group_by <- [[], [:host], [:zone], [:zone, :host]],
        tags <- [[], [host: "h2"], [zone: "z1", host: "h3"], [host: "none"]],
        more <- [
          [],
          [interval: {:minutes, 1}],
          [interval: {:seconds, 7}, range: {-100_500_000, 99_000_001}, order: :desc, limit: 9]
        ] do
      select = if aggregate == :count, do: [:v, :n, :text], else: [:n, :v]
      some = Enum.reject([group_by: group_by, tags: tags], &(elem(&1, 1) == []))
      options = [aggregate: aggregate, select: select] ++ some ++ more
      assert {:ok, found} = TempoDB.query(db, "m", options)
      assert found === Reference.query(points, "m", options), inspect(options)
    end

    :ok = TempoDB.close(db)
  end

  test "can have a window that is longer than all of time", %{tmp_dir: dir} do
    db = filled(dir, for(n <- 1..5, do: {"m", n, %{}, %{v: n}}))
    options = [aggregate: :sum, interval: {:days, 1_000_000_000}]
    assert {:ok, [%{values: %{"v" => 15}}]} = TempoDB.query(db, "m", options)
    :ok = TempoDB.close(db)
  end

  test "have the same limits as those of files", %{tmp_dir: dir} do
    points =
      for n <- 0..99, do: {"m", n * @minute, %{host: "h#{rem(n, 2)}"}, %{v: 1.0e308, w: 1}}

    db = filled(dir, points, max_result_points: 100)
    chart = [interval: {:minutes, 1}, group_by: [:host]]
    assert {:ok, rows} = TempoDB.query(db, "m", [aggregate: :max] ++ chart)
    assert length(rows) == 100
    assert {:error, {:overflow, %{aggregate: :sum}}} = TempoDB.query(db, "m", aggregate: :sum)

    assert {:ok, [%{values: %{"w" => 100}}]} =
             TempoDB.query(db, "m", aggregate: :sum, select: [:w])

    :ok = TempoDB.write(db, "m", %{v: 1.0}, tags: %{host: "h9"}, timestamp: 0)

    assert {:error, {:result_too_large, %{option: :max_result_points, limit: 100}}} =
             TempoDB.query(db, "m", [aggregate: :max] ++ chart)

    :ok = TempoDB.close(db)
  end

  # Files are open one at a time in the second database, which then does one thing after the other.
  test "are added up while files are read, with the same result", %{tmp_dir: dir} do
    {old, new} = Enum.split(points(), 1_500)

    both =
      for n <- [16, 1],
          do: filled(Path.join(dir, "#{n}"), old, max_open_segments: n, max_result_points: 600)

    for db <- both do
      :ok = TempoDB.flush(db)
      :ok = TempoDB.write_batch(db, Reference.entries(new))
      {:ok, %{segments: 2, buffered_points: 1_500}} = TempoDB.info(db)
    end

    for aggregate <- [[:mean, :sum, :min], :count],
        more <- [[], [interval: {:seconds, 7}], [interval: {:minutes, 1}, group_by: [:host]]] do
      options = [aggregate: aggregate, select: [:v, :n]] ++ more
      [{:ok, [_ | _] = found}, one_by_one] = Enum.map(both, &TempoDB.query(&1, "m", options))
      assert {:ok, found} === one_by_one
    end

    # Too many already in memory. Nothing stays behind, neither messages nor processes.
    many = [aggregate: :count, interval: {:seconds, 1}, group_by: [:host]]
    {:links, links} = Process.info(self(), :links)
    for db <- both, do: assert({:error, {:result_too_large, _}} = TempoDB.query(db, "m", many))
    assert Process.info(self(), :links) == {:links, links}
    refute_receive _, 50

    [db | _] = both
    # The least of some, as waiting for others on a busy computer counts too.
    sum = fn -> TempoDB.query(db, "m", aggregate: :sum, select: [:v]) end
    least = for(_ <- 1..5, do: elem(work(sum), 1)) |> Enum.min()
    assert least / 1_500 < 10
    for db <- both, do: :ok = TempoDB.close(db)
  end

  # Charts are asked for again and again while points come in. Counted in reductions, because
  # those hardly depend on what else the computer does.
  test "take little work for each point", %{tmp_dir: dir} do
    points =
      for n <- 0..1_999, h <- 1..10, do: {"m", n * 5_000_000, %{host: "host-#{h}"}, %{v: n / 8}}

    db = filled(dir, points)

    chart = [
      aggregate: :mean,
      interval: {:minutes, 5},
      group_by: [:host],
      range: {0, 3_600 * 24 * 1_000_000}
    ]

    {:ok, _} = TempoDB.query(db, "m", chart)
    {{:ok, rows}, work} = work(fn -> TempoDB.query(db, "m", chart) end)
    assert length(rows) == 340
    assert work / length(points) < 30
    :ok = TempoDB.close(db)
  end

  # What this process does itself.
  defp work(function) do
    {:reductions, before} = Process.info(self(), :reductions)
    result = function.()
    {:reductions, later} = Process.info(self(), :reductions)
    {result, later - before}
  end
end

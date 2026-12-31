defmodule TempoDB.AggregateModelTest do
  @moduledoc "Charts over files, rollups and memory that overlap in any way, against the model of `TempoDB.Reference`."
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TempoDB.{Reader, Reference}

  @moduletag :tmp_dir
  @moduletag :capture_log
  @moduletag timeout: 180_000
  @second 1_000_000
  @minute 60 * @second
  @hour 60 * @minute
  @day 24 * @hour
  @start 20_000 * @day - 6 * @hour

  # Texts that a sort by anything but bytes would put in another order. Any tag can be missing.
  defp tags do
    gen all(
          host <- member_of([nil, "", "a", "B", "é", "z", "ab"]),
          zone <- member_of([nil, "x", "y"])
        ) do
      for {name, value} <- [host: host, zone: zone], value != nil, into: %{}, do: {name, value}
    end
  end

  # Halves have exact sums. A field can be nil, or not there.
  defp point do
    gen all(
          offset <- integer(0..(3 * 24 * 60)),
          tags <- tags(),
          x <- one_of([constant(nil), map(integer(-40..40), &(&1 / 2))]),
          n <- one_of([constant(nil), integer(-1_000..1_000), constant(0x7FFFFFFFFFFFFFFF)]),
          both? <- boolean()
        ) do
      fields = if both?, do: %{x: x, n: n}, else: %{n: n}
      {"m", @start + offset * 3 * @minute + rem(offset, 7) * @second, tags, fields}
    end
  end

  defp step do
    frequency([
      {4, {:write, list_of(point(), min_length: 1, max_length: 60)}},
      {2, constant(:flush)},
      {2, constant(:maintain)}
    ])
  end

  defp aggregates do
    one_of([
      member_of([:count, :sum, :min, :max, :mean, :increase]),
      [:count, :sum, :min, :max, :mean, :increase]
      |> member_of()
      |> list_of(min_length: 1)
      |> map(&Enum.uniq/1)
    ])
  end

  defp question do
    gen all(
          aggregate <- aggregates(),
          interval <-
            member_of([
              nil,
              {:minutes, 1},
              {:minutes, 5},
              {:minutes, 15},
              {:hours, 1},
              {:hours, 7},
              {:days, 2}
            ]),
          group_by <- member_of([nil, [:host], [:zone], [:host, :zone], [:zone, :host]]),
          tags <- member_of([nil, nil, %{zone: "x"}, %{host: "a"}]),
          select <- member_of([[:x], [:n], [:n, :x]]),
          order <- member_of([:asc, :asc, :desc]),
          limit <- member_of([nil, nil, 1, 3, 20, 400]),
          range <- one_of([constant(nil), {integer(0..9_000), integer(1..5_000)}])
        ) do
      range =
        with {from, length} <- range do
          from = @start + from * @minute + rem(from, 3) * @second
          {from, from + length * @minute}
        end

      [aggregate: aggregate, interval: interval, group_by: group_by, tags: tags] ++
        [select: select, order: order, limit: limit, range: range]
    end
    |> map(&Enum.reject(&1, fn {_, value} -> value == nil end))
  end

  defp open(dir, rollups) do
    options = [maintenance: :manual, flush_interval: :infinity, rollups: rollups]
    TempoDB.open(dir, options)
  end

  property "are the same as from a list of points", %{tmp_dir: dir} do
    check all(
            rollups <-
              member_of([[], [{"m", {:minutes, 5}}], [{"m", {:minutes, 5}}, {"m", {:hours, 1}}]]),
            first <- list_of(point(), min_length: 1, max_length: 100),
            steps <- list_of(step(), max_length: 8),
            questions <- list_of(question(), length: 40),
            max_runs: 40
          ) do
      path = Path.join(dir, "#{System.unique_integer([:positive])}")
      {:ok, db} = open(path, rollups)
      # All columns, so that any question can be asked.
      first = [{"m", @start, %{host: "a", zone: "x"}, %{x: 1.0, n: 1}} | first]

      points =
        Enum.reduce([{:write, first} | steps], [], fn
          {:write, more}, points ->
            :ok = TempoDB.write_batch(db, Reference.entries(more))
            points ++ more

          :flush, points ->
            :ok = TempoDB.flush(db)
            points

          :maintain, points ->
            :ok = TempoDB.maintain(db)
            points
        end)

      for question <- questions do
        assert {:ok, Reference.query(points, "m", question)} == TempoDB.query(db, "m", question),
               inspect(question)
      end

      :ok = TempoDB.close(db)
      File.rm_rf!(path)
    end
  end

  test "points in memory leave the rest of a chart in columns, over one window of a file", %{
    tmp_dir: dir
  } do
    {:ok, db} = open(dir, [{"m", {:minutes, 5}}])

    points = fn ticks ->
      for n <- ticks, host <- ["b", "a", nil] do
        tags = if host, do: %{host: host}, else: %{}
        {"m", @start + n * @minute, tags, %{x: n / 2, n: n}}
      end
    end

    write = &(:ok = TempoDB.write_batch(db, Reference.entries(&1)))
    old = points.(0..2_002)
    write.(old)
    :ok = TempoDB.maintain(db)
    # In the last window of the rollup, and behind it.
    new = points.(2_003..2_050)
    write.(new)
    # A late one moves what is shared.
    late = points.(700..702)

    for {more, points} <- [{[], old ++ new}, {late, old ++ new ++ late}],
        write.(more),
        select <- [[:x], [:n, :x]],
        aggregate <- [:mean, :sum, [:mean, :min, :max, :count]],
        group_by <- [[], [group_by: [:host]]],
        interval <- [{:minutes, 5}, {:minutes, 10}] do
      question = [aggregate: aggregate, select: select, interval: interval] ++ group_by
      wanted = Reference.query(points, "m", question)
      assert {:ok, ^wanted, %{rollup: 300_000_000}} = Reader.all(db, "m", question)
      assert {:ok, wanted} == TempoDB.query(db, "m", [rollups: false] ++ question)
    end

    :ok = TempoDB.close(db)
  end

  test "sums beyond the floats are an error only where they are asked for", %{tmp_dir: dir} do
    {:ok, db} = open(dir, [{"m", {:minutes, 5}}])

    points =
      for n <- 0..99,
          _ <- 1..2,
          do:
            {"m", @start + n * 5 * @minute, %{host: "a"},
             %{x: if(n == 50, do: 1.0e308, else: 1.0)}}

    :ok = TempoDB.write_batch(db, Reference.entries(points))
    chart = [select: [:x], interval: {:minutes, 5}, group_by: [:host]]

    check = fn ->
      for rollups <- [true, false] do
        query = &TempoDB.query(db, "m", [aggregate: &1, rollups: rollups] ++ chart ++ &2)

        for {aggregate, first} <- [sum: :sum, mean: :mean] ++ [{[:max, :mean, :sum], :mean}] do
          assert {:error, {:overflow, %{aggregate: ^first}}} = query.(aggregate, [])
          assert {:error, {:overflow, %{aggregate: ^first}}} = query.(aggregate, limit: 51)
          assert {:ok, [_ | _] = rows} = query.(aggregate, limit: 50)
          assert length(rows) == 50
          assert {:ok, [_ | _]} = query.(aggregate, limit: 49, order: :desc)
        end

        assert {:ok, rows} = query.([:max, :count], [])
        assert Enum.at(rows, 50).values == %{"x" => %{max: 1.0e308, count: 2}}
      end
    end

    check.()
    :ok = TempoDB.flush(db)
    check.()
    :ok = TempoDB.maintain(db)
    check.()

    :ok =
      TempoDB.write_batch(db, [{"m", %{x: 1.0}, tags: %{host: "a"}, timestamp: @start + @day}])

    check.()
    :ok = TempoDB.close(db)
  end

  describe "a limit" do
    defp daily(days, tags),
      do: for(day <- days, n <- 0..9, do: {"m", @start + day * @day + n * @minute, tags, %{n: n}})

    test "reads only the files at the end that comes first", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, maintenance: :manual, max_result_points: 150)
      points = daily(0..39, %{host: "a"}) ++ daily([20], %{host: "rare"})
      :ok = TempoDB.write_batch(db, Reference.entries(points))
      :ok = TempoDB.flush(db)
      {:ok, %{segments: files}} = TempoDB.info(db)
      assert files >= 40

      for order <- [:asc, :desc], limit <- [1, 5, 10] do
        question = [aggregate: [:sum, :mean], select: [:n], interval: {:minutes, 1}]
        question = question ++ [order: order, limit: limit]
        wanted = Reference.query(points, "m", question)
        assert {:ok, ^wanted, %{segments_opened: opened}} = Reader.all(db, "m", question)
        assert opened <= 4
      end

      # The same without a limit has too many rows.
      assert {:error, {:result_too_large, _}} =
               TempoDB.query(db, "m", aggregate: :sum, interval: {:minutes, 1})

      :ok = TempoDB.close(db)
    end

    test "of more rows than are near the end reads all of them", %{tmp_dir: dir} do
      {:ok, db} = open(dir, [])
      points = daily(0..39, %{host: "a"}) ++ daily([20], %{host: "rare"})
      :ok = TempoDB.write_batch(db, Reference.entries(points))
      :ok = TempoDB.flush(db)

      for order <- [:asc, :desc], limit <- [15, 399, 400, 401] do
        question = [aggregate: :sum, select: [:n], interval: {:minutes, 1}, order: order]
        question = [limit: limit] ++ question
        wanted = Reference.query(points, "m", question)
        assert {:ok, ^wanted, %{rows_read: rows}} = Reader.all(db, "m", question)
        # Not much more than once.
        assert rows <= 500

        # Of a series that is far from both ends.
        question = [tags: %{host: "rare"}] ++ question
        assert {:ok, Reference.query(points, "m", question)} == TempoDB.query(db, "m", question)
      end

      :ok = TempoDB.close(db)
    end

    test "takes the same rollup as the whole range", %{tmp_dir: dir} do
      rollups = [{"m", {:minutes, 5}}, {"m", {:hours, 1}, retention: {:days, 3}}]
      {:ok, db} = open(dir, rollups)
      now = System.os_time(:microsecond)
      points = for n <- 0..479, do: {"m", now - n * @hour, %{host: "a"}, %{n: n}}
      :ok = TempoDB.write_batch(db, Reference.entries(points))
      :ok = TempoDB.maintain(db)
      question = [aggregate: :sum, select: [:n], interval: {:hours, 1}, order: :desc]
      {:ok, whole, %{rollup: 300_000_000}} = Reader.all(db, "m", question)
      {:ok, rows, %{rollup: 300_000_000}} = Reader.all(db, "m", [limit: 5] ++ question)
      assert rows == Enum.take(whole, 5)
      :ok = TempoDB.close(db)
    end
  end
end

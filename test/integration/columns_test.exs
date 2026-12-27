defmodule TempoDB.ColumnsTest do
  @moduledoc "Results as columns have the same points as queries, wherever the points are."
  use ExUnit.Case, async: true

  alias TempoDB.{Reader, Reference}

  @moduletag :tmp_dir
  @second 1_000_000
  @start 20_000 * 86_400 * @second

  defp open(dir, more \\ []) do
    options = [maintenance: :manual, flush_interval: :infinity, flush_rows: 100_000]
    {:ok, db} = TempoDB.open(dir, more ++ options)
    db
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 5_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))

    points
  end

  defp points(range, late \\ 0) do
    for i <- range do
      tags = if rem(i, 5) == 0, do: %{host: "h0"}, else: %{host: "h#{rem(i, 5)}", rack: "r"}

      {"m", @start + (div(i, 3) - late) * @second, tags,
       %{n: i, s: if(rem(i + 1, 4) > 0, do: "é#{i}")}}
    end
  end

  # The points of a query as columns.
  defp turned(points, tags, fields) do
    column = fn part, name -> Enum.map(points, &Map.get(Map.fetch!(&1, part), name)) end

    %{
      timestamps: Enum.map(points, &DateTime.to_unix(&1.timestamp, :microsecond)),
      tags: Map.new(tags, &{&1, column.(:tags, &1)}),
      fields: Map.new(fields, &{&1, column.(:fields, &1)})
    }
  end

  defp check(db, points) do
    from = @start + 1_000 * @second

    for range <- [nil, {from, from + 1}, {from, from + 3_000 * @second}, {0, 5}],
        tags <- [nil, %{host: "h3"}, %{host: "h3", rack: "r"}, %{host: "nobody"}],
        select <- [nil, [:n]],
        {order, limit} <- [{nil, nil}, {:desc, nil}, {:asc, 3}, {:desc, 1}, {:desc, 4_000}] do
      options =
        [range: range, tags: tags, select: select, order: order, limit: limit]
        |> Enum.reject(&(elem(&1, 1) == nil))

      expected = points |> Reference.query("m", options)
      {:ok, columns, stats} = Reader.columns(db, "m", options)

      assert columns ==
               turned(expected, ["host", "rack"], Enum.map(select || [:n, :s], &to_string/1)),
             inspect(options)

      assert stats.rows_returned == length(expected)
    end

    points
  end

  test "in memory, in files, in both, and with files that overlap", %{tmp_dir: dir} do
    db = open(dir)
    points = check(db, write(db, points(0..5_999)))
    :ok = TempoDB.flush(db)
    points = check(db, points)
    # After the file, and then among what it has.
    points = check(db, points ++ write(db, points(6_000..12_000)))
    points = check(db, points ++ write(db, points(12_001..15_000, 3_000)))
    :ok = TempoDB.flush(db)
    points = check(db, points)
    points = check(db, points ++ write(db, points(15_001..25_000)))
    :ok = TempoDB.flush(db)
    points = check(db, points)
    :ok = TempoDB.close(db)

    # Small batches, and files that are read one after the other.
    db = open(dir, max_open_segments: 2)
    check(db, points)
    :ok = TempoDB.close(db)
  end

  test "columns that came later than a file are nil in it", %{tmp_dir: dir} do
    db = open(dir)
    :ok = TempoDB.write(db, "m", %{a: 1}, timestamp: 1)
    :ok = TempoDB.flush(db)
    :ok = TempoDB.write(db, "m", %{a: 2, b: true}, tags: %{t: "x"}, timestamp: 2)

    wanted =
      {:ok,
       %{
         timestamps: [1, 2],
         tags: %{"t" => [nil, "x"]},
         fields: %{"a" => [1, 2], "b" => [nil, true]}
       }}

    assert TempoDB.columns(db, "m") == wanted
    :ok = TempoDB.flush(db)
    assert TempoDB.columns(db, "m") == wanted
    :ok = TempoDB.close(db)
  end

  test "limits and errors are those of a query", %{tmp_dir: dir} do
    db = open(dir, max_result_points: 100, max_result_bytes: 100_000)
    text = String.duplicate("x", 9_000)
    for t <- 1..100, do: :ok = TempoDB.write(db, "n", %{v: t}, timestamp: t)
    for t <- 1..20, do: :ok = TempoDB.write(db, "s", %{v: text}, timestamp: t)

    check = fn ->
      assert {:ok, %{timestamps: times}} = TempoDB.columns(db, "n")
      assert length(times) == 100
      {:ok, %{timestamps: [_, _]}} = TempoDB.columns(db, "s", limit: 2)

      for {name, options} <- [
            {"n", [range: {0, 200}]},
            {"s", []},
            {"s", [order: :desc]},
            {"s", [limit: 11]},
            {"s", [limit: 10]},
            {"nothing", []},
            {"n", [select: [:w]]},
            {"n", [tags: %{host: "a"}]},
            {"n", [limit: 0]}
          ] do
        case TempoDB.query(db, name, options) do
          {:ok, points} ->
            {:ok, columns} = TempoDB.columns(db, name, options)
            assert columns == turned(points, [], ["v"])

          error ->
            assert TempoDB.columns(db, name, options) == error
        end
      end
    end

    check.()
    :ok = TempoDB.write(db, "s", %{v: "y"}, timestamp: 21)
    :ok = TempoDB.flush(db)
    check.()

    :ok = TempoDB.write(db, "n", %{v: 101}, timestamp: 101)
    too_large = {:error, {:result_too_large, %{option: :max_result_points, limit: 100}}}
    assert TempoDB.columns(db, "n") == too_large
    :ok = TempoDB.flush(db)
    assert TempoDB.columns(db, "n") == too_large

    for option <- [aggregate: :mean, interval: {:hours, 1}, downsample: :lttb],
        do: assert({:error, {:invalid_option, _}} = TempoDB.columns(db, "n", [option]))

    :ok = TempoDB.close(db)
    assert TempoDB.columns(db, "n") == {:error, :closed}
  end

  test "files that overlap nothing never become rows", %{tmp_dir: dir} do
    db = open(dir)
    write(db, points(0..29_999))
    :ok = TempoDB.flush(db)
    {:ok, _} = TempoDB.columns(db, "m")

    work = fn fun ->
      {:reductions, before} = Process.info(self(), :reductions)
      {:ok, _} = fun.()
      {:reductions, later} = Process.info(self(), :reductions)
      later - before
    end

    points = work.(fn -> TempoDB.query(db, "m") end)
    columns = work.(fn -> TempoDB.columns(db, "m") end)
    assert columns * 2 < points, inspect({columns, points})
    :ok = TempoDB.close(db)
  end

  test "write_columns round-trips with columns/3 for new and existing schemas", %{tmp_dir: dir} do
    db = open(dir)

    first = %{
      timestamps: [@start + 1, @start + 2, @start + 3],
      tags: %{"host" => ["h0", "h1", "h0"]},
      fields: %{"usage" => [10.5, nil, 30.25]}
    }

    assert :ok = TempoDB.write_columns(db, "cpu", first)

    second = %{
      timestamps: [@start + 4, @start + 5],
      tags: %{"host" => ["h1", "h2"]},
      fields: %{"usage" => [40.0, 50.5]}
    }

    assert :ok = TempoDB.write_columns(db, "cpu", second)
    :ok = TempoDB.flush(db)

    assert {:ok,
            %{
              timestamps: [@start + 1, @start + 2, @start + 3, @start + 4, @start + 5],
              tags: %{"host" => ["h0", "h1", "h0", "h1", "h2"]},
              fields: %{"usage" => [10.5, nil, 30.25, 40.0, 50.5]}
            }} == TempoDB.columns(db, "cpu")

    assert {:error, {:invalid_point, _}} =
             TempoDB.write_columns(db, "cpu", %{
               timestamps: [@start + 6, @start + 7],
               tags: %{"host" => ["h0"]},
               fields: %{"usage" => [1.0, 2.0]}
             })

    :ok = TempoDB.close(db)
  end

  test "the limit of bytes is the same in memory and in files, to the last one", %{tmp_dir: dir} do
    entries =
      for n <- 1..1_500 do
        fields = %{n: n, s: String.duplicate("é", rem(n, 5)), x: 1.5}
        {"m", fields, tags: %{host: "host-#{rem(n, 3)}"}, timestamp: n}
      end

    text = for {_, fields, _} <- entries, do: 6 + byte_size(fields.s)
    bytes = 1_500 * TempoDB.Point.overhead(4) + Enum.sum(text)

    for {name, limit} <- [enough: bytes, little: bytes - 1] do
      {:ok, db} = TempoDB.open(Path.join(dir, "#{name}"), max_result_bytes: limit)
      :ok = TempoDB.write_batch(db, entries)
      in_memory = TempoDB.columns(db, "m")
      :ok = TempoDB.flush(db)
      assert TempoDB.columns(db, "m") == in_memory

      if name == :enough do
        assert {:ok, %{timestamps: times}} = in_memory
        assert times == Enum.to_list(1..1_500)
      else
        assert {:error, {:result_too_large, %{option: :max_result_bytes, limit: ^limit}}} =
                 in_memory
      end

      :ok = TempoDB.close(db)
    end
  end
end

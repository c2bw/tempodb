defmodule TempoDB.SmallReadTest do
  @moduledoc "Reads of few points out of large files: by position, and the last point from memory."
  use ExUnit.Case, async: true

  alias TempoDB.{Reader, Reference}

  @moduletag :tmp_dir
  @second 1_000_000
  @day 86_400 * @second
  @start 20_000 * @day

  defp open(dir, more \\ []) do
    options = [maintenance: :manual, flush_interval: :infinity, flush_rows: 100_000]
    {:ok, db} = TempoDB.open(dir, more ++ options)
    db
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 10_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))

    points
  end

  # Three points for each time. One host is only at the very beginning.
  defp points(range) do
    for i <- range do
      host = if i < 5, do: "rare", else: "h#{rem(i, 7)}"

      {"m", @start + div(i, 3) * @second, %{host: host},
       %{n: i, s: if(rem(i + 1, 4) > 0, do: "é#{i}")}}
    end
  end

  defp latest(db, tags, more \\ []) do
    options = if tags, do: [tags: tags] ++ more, else: more
    {:ok, point, stats} = Reader.latest(db, "m", options)
    {point, stats.segments_opened}
  end

  defp wanted(points, tags) do
    options = [order: :desc, limit: 1] ++ if(tags, do: [tags: tags], else: [])
    points |> Reference.query("m", options) |> List.first()
  end

  test "the times of a large file are read in parts", %{tmp_dir: dir} do
    db = open(dir)
    points = write(db, points(0..21_999))
    :ok = TempoDB.flush(db)
    TempoDB.close(db)
    [path] = Path.wildcard(Path.join(dir, "segments/**/*.vortex"))
    {:ok, file} = Vortex.open(path)
    all = points |> Enum.map(&elem(&1, 1)) |> Enum.sort()

    for step <- [1000, 2048], steps <- [1, 2, 3, 256] do
      assert TempoDB.Storage.Vortex.times(file, 22_000, step, steps) ==
               {:ok, Enum.take_every(all, step)}
    end

    Vortex.close(file)
  end

  test "ranges that cut a large file anywhere", %{tmp_dir: dir} do
    db = open(dir)
    points = write(db, points(0..21_999))
    :ok = TempoDB.flush(db)

    # Around the rows that the index of times knows, and in the middle of equal times.
    for row <- [1, 2047, 2048, 4096, 20_480, 21_998],
        length <- [1, 700, 6_000],
        tags <- [nil, %{host: "h3"}, %{host: "rare"}, %{host: "nobody"}],
        {order, limit} <- [{:asc, nil}, {:desc, nil}, {:asc, 3}, {:desc, 1}, {:desc, 5}] do
      from = @start + div(row, 3) * @second

      options =
        [range: {from, from + length * @second}, order: order, limit: limit, tags: tags]
        |> Enum.reject(&(elem(&1, 1) == nil))

      assert TempoDB.query(db, "m", options) == {:ok, Reference.query(points, "m", options)},
             inspect({row, options})
    end

    :ok = TempoDB.close(db)
  end

  test "longer ranges of a large file, with late points and equal times", %{tmp_dir: dir} do
    db = open(dir)

    late =
      for i <- 1..60_000//997, do: {"m", @start + div(i, 5) * @second, %{host: "h3"}, %{n: -i}}

    points = write(db, points(0..59_999) ++ late)
    :ok = TempoDB.flush(db)

    # More rows than are read by their position alone, from and to rows that the index of times knows, and others.
    for row <- [0, 1, 2047, 2048, 20_481, 40_000],
        length <- [5_600, 6_827, 20_000],
        tags <- [%{host: "h3"}, %{host: "rare"}, %{host: "nobody"}],
        limit <- [nil, 3] do
      from = @start + div(row, 3) * @second
      range = [range: {from, from + length * @second}, tags: tags]
      options = if limit, do: [limit: limit] ++ range, else: range
      expected = Reference.query(points, "m", options)
      assert TempoDB.query(db, "m", options) == {:ok, expected}, inspect({row, options})

      {:ok, columns} = TempoDB.columns(db, "m", options)
      assert columns.fields["n"] == Enum.map(expected, & &1.fields["n"])
    end

    :ok = TempoDB.close(db)
  end

  test "values that are too large to be read at once", %{tmp_dir: dir} do
    db = open(dir)
    text = String.duplicate("x", 20_000)

    points =
      for i <- 0..999,
          do: {"m", @start + i * @second, %{host: "h#{rem(i, 2)}"}, %{s: "#{i}#{text}"}}

    for batch <- Enum.chunk_every(points, 100),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))

    :ok = TempoDB.flush(db)

    for options <- [
          [],
          [order: :desc],
          [tags: %{host: "h1"}, order: :desc, limit: 2],
          [range: {@start + 7 * @second, @start + 900 * @second}, tags: %{host: "h0"}]
        ],
        do:
          assert(TempoDB.query(db, "m", options) == {:ok, Reference.query(points, "m", options)})

    :ok = TempoDB.close(db)
  end

  test "the last point is remembered, and never too long", %{tmp_dir: dir} do
    db = open(dir)
    points = write(db, points(0..29_999))
    :ok = TempoDB.flush(db)

    all = [nil, %{host: "h1"}, %{host: "rare"}, %{host: "nobody"}]

    for tags <- all do
      {point, _} = latest(db, tags)
      assert point == wanted(points, tags)
      assert {^point, 0} = latest(db, tags)
    end

    # Other columns are another question.
    {point, 1} = latest(db, %{host: "h1"}, select: [:n])
    assert Map.keys(point.fields) == ["n"]
    # A range that cuts the file is answered from the file.
    cut = {@start, @start + 100 * @second}
    {point, 1} = latest(db, %{host: "h1"}, range: cut)

    assert [point] ==
             Reference.query(points, "m", range: cut, tags: %{host: "h1"}, order: :desc, limit: 1)

    same = fn points, db ->
      for tags <- all ++ all, do: assert(elem(latest(db, tags), 0) == wanted(points, tags))
      points
    end

    late = @start + 5 * @second
    last = @start + 10_000 * @second

    # Later, late and equal times, in memory, in files, merged, and with a new column.
    points = same.(points ++ write(db, [{"m", late, %{host: "h1"}, %{n: 1}}]), db)
    points = same.(points ++ write(db, [{"m", last, %{host: "h1"}, %{n: 2}}]), db)
    :ok = TempoDB.flush(db)
    points = same.(points, db)
    points = same.(points ++ write(db, [{"m", last, %{host: "nobody"}, %{n: 3}}]), db)
    :ok = TempoDB.maintain(db)
    points = same.(points, db)
    new = %{n: nil, s: nil, new: 1.5}

    points =
      Enum.map(points, fn {m, t, tags, fields} -> {m, t, tags, Map.put_new(fields, :new, nil)} end)

    points = same.(points ++ write(db, [{"m", last, %{host: "rare"}, new}]), db)
    :ok = TempoDB.close(db)
    db = open(dir)
    same.(points, db)
    :ok = TempoDB.close(db)
  end

  test "a last point that has expired is gone", %{tmp_dir: dir} do
    time = :atomics.new(1, signed: true)
    :atomics.put(time, 1, @start + @day)
    db = open(dir, clock: fn -> :atomics.get(time, 1) end, retention: {:days, 2})
    write(db, points(0..99))
    :ok = TempoDB.flush(db)
    assert {%{}, 1} = latest(db, %{host: "h1"})
    assert {%{}, 0} = latest(db, %{host: "h1"})
    :atomics.put(time, 1, @start + 5 * @day)
    assert {nil, 0} = latest(db, %{host: "h1"})
    :ok = TempoDB.close(db)
  end

  # In reductions: 48 to 68 with what else the machine does, and 110 when each asked the calendar.
  test "points take little work each", %{tmp_dir: dir} do
    db = open(dir)
    write(db, points(0..9_999))
    :ok = TempoDB.flush(db)
    {:ok, _} = TempoDB.query(db, "m")
    {:reductions, before} = Process.info(self(), :reductions)
    {:ok, points} = TempoDB.query(db, "m")
    {:reductions, later} = Process.info(self(), :reductions)
    assert length(points) == 10_000
    assert (later - before) / 10_000 < 85
    :ok = TempoDB.close(db)
  end
end

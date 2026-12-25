defmodule TempoDB.LargeRowsTest do
  @moduledoc "Points with long texts or many fields are more than one step of reading may hold."
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @start 20_000 * 86_400 * 1_000_000

  defp open(dir, name) do
    options = [maintenance: :manual, flush_interval: :infinity, max_result_bytes: 1_000_000_000]
    {:ok, db} = TempoDB.open(Path.join(dir, name), options)
    db
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 60), do: :ok = TempoDB.write_batch(db, batch)
    :ok = TempoDB.flush(db)
  end

  # Several of a time, small ones first, and then up to the longest that there can be.
  defp points(count) do
    for i <- 0..(count - 1) do
      bytes = if i < div(count, 2), do: 90, else: 48_000
      # Vortex keeps what repeats only once, also in memory.
      text = Base.encode64(:rand.bytes(bytes))
      {"m", %{n: i, s: text}, tags: %{h: "h#{rem(i, 2)}"}, timestamp: @start + div(i, 7)}
    end
  end

  test "are read, copied and merged", %{tmp_dir: dir} do
    db = open(dir, "a")
    count = 400
    points = points(count)
    write(db, points)
    texts = Enum.map(points, &elem(&1, 1).s)
    numbers = Enum.to_list(0..(count - 1))

    assert {:ok, found} = TempoDB.query(db, "m")
    assert Enum.map(found, & &1.fields["n"]) == numbers
    assert Enum.map(found, & &1.fields["s"]) == texts
    assert {:ok, %{fields: %{"n" => ^numbers, "s" => ^texts}}} = TempoDB.columns(db, "m")
    assert {:ok, back} = TempoDB.query(db, "m", order: :desc)
    assert Enum.reverse(back) == found

    assert {:ok, half} = TempoDB.query(db, "m", tags: %{h: "h1"})
    assert half == Enum.filter(found, &(&1.tags["h"] == "h1"))
    stream = "m" |> TempoDB.Query.new() |> TempoDB.stream(db)
    assert Enum.count(stream) == count

    path = Path.join(dir, "m.vortex")
    assert {:ok, %{points: ^count}} = TempoDB.export(db, "m", path)
    other = open(dir, "b")
    assert {:ok, %{points: ^count}} = TempoDB.import(other, "m", path)
    :ok = TempoDB.maintain(other)
    assert {:ok, ^found} = TempoDB.query(other, "m")
    TempoDB.close(db)
    TempoDB.close(other)
  end

  test "with many fields are downsampled", %{tmp_dir: dir} do
    db = open(dir, "a")
    names = for i <- 1..60, do: "f#{i}"

    for batch <- Enum.chunk_every(0..29_999, 3_000) do
      entries =
        for i <- batch,
            do: {"m", Map.new(names, &{&1, :rand.uniform()}), timestamp: @start + i * 1_000_000}

      :ok = TempoDB.write_batch(db, entries)
    end

    :ok = TempoDB.flush(db)

    assert {:ok, points} =
             TempoDB.query(db, "m", downsample: :multivariate, resolution: {:points, 100})

    assert length(points) in 2..100
    TempoDB.close(db)
  end
end

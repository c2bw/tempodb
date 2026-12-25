defmodule TempoDB.ExportTest do
  @moduledoc "Exported files have the points of a query, in plain columns."
  use ExUnit.Case, async: true

  alias TempoDB.Reference
  alias Vortex.Array

  @moduletag :tmp_dir
  @second 1_000_000
  @start 20_000 * 86_400 * @second

  defp open(dir, more \\ []) do
    options = [maintenance: :manual, flush_interval: :infinity, flush_rows: 100_000]
    {:ok, db} = TempoDB.open(Path.join(dir, "db"), more ++ options)
    db
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 5_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))
  end

  defp points(range, late \\ 0) do
    for i <- range do
      tags = if rem(i, 5) == 0, do: %{host: "h0"}, else: %{host: "h#{rem(i, 5)}", rack: "r"}

      {"m", @start + (div(i, 3) - late) * @second, tags,
       %{n: i, f: i / 4, b: rem(i, 2) == 0, s: if(rem(i + 1, 4) > 0, do: "é#{i}")}}
    end
  end

  defp read(path) do
    file = Vortex.open!(path)
    table = file |> Vortex.scan() |> Vortex.collect!()
    columns = Array.to_columns!(table, structs: false)
    {:ok, metadata} = Vortex.metadata(file)
    result = {Vortex.schema(file), columns, metadata}
    Vortex.close(file)
    result
  end

  # Files alone, files that overlap, files with memory, and memory alone.
  defp fill(db) do
    write(db, points(0..20_000))
    :ok = TempoDB.flush(db)
    write(db, points(30_000..40_000))
    :ok = TempoDB.flush(db)
    write(db, points(30_000..30_500, 2))
    :ok = TempoDB.flush(db)
    write(db, points(39_000..41_000))
    write(db, points(300_000..300_010))
  end

  test "has the points of a query in their order", %{tmp_dir: dir} do
    db = open(dir)
    fill(db)
    path = Path.join(dir, "m.vortex")

    {:ok, wanted} = TempoDB.columns(db, "m")
    count = length(wanted.timestamps)
    assert {:ok, %{path: ^path, points: ^count, bytes: bytes}} = TempoDB.export(db, "m", path)
    assert File.stat!(path).size == bytes

    {schema, columns, metadata} = read(path)

    assert schema == [
             {"time", {:timestamp, :us, nil}},
             {"host", {:nullable, :utf8}},
             {"rack", {:nullable, :utf8}},
             {"b", {:nullable, :bool}},
             {"f", {:nullable, :f64}},
             {"n", {:nullable, :i64}},
             {"s", {:nullable, :utf8}}
           ]

    assert columns["time"] == wanted.timestamps
    assert Map.take(columns, ["host", "rack"]) == wanted.tags
    assert Map.take(columns, ["b", "f", "n", "s"]) == wanted.fields
    assert metadata["tempodb.measurement"] == "m"
    assert metadata["tempodb.tags"] == "host\nrack"
    TempoDB.close(db)
  end

  test "takes a range, tags and fields", %{tmp_dir: dir} do
    db = open(dir)
    fill(db)
    path = Path.join(dir, "m.vortex")
    range = {@start + 9_990 * @second, @start + 13_100 * @second}
    options = [range: range, tags: %{host: "h1"}, select: [:n]]
    {:ok, wanted} = TempoDB.columns(db, "m", options)

    assert {:ok, %{points: count}} = TempoDB.export(db, "m", path, options)
    assert count == length(wanted.timestamps) and count > 1_000
    {schema, columns, _} = read(path)
    assert Enum.map(schema, &elem(&1, 0)) == ["time", "host", "rack", "n"]
    assert columns["time"] == wanted.timestamps
    assert columns["n"] == wanted.fields["n"]

    assert {:error, {:invalid_option, %{option: :limit}}} =
             TempoDB.export(db, "m", path <> "2", limit: 1)

    assert {:error, {:unknown_column, _}} = TempoDB.export(db, "m", path <> "2", select: [:x])
    assert {:error, :unknown_measurement} = TempoDB.export(db, "x", path <> "2")
    refute File.exists?(path <> "2")
    TempoDB.close(db)
  end

  test "is not bound by the size of a result", %{tmp_dir: dir} do
    db = open(dir, max_result_points: 10)
    write(db, points(0..5_000))
    assert {:error, {:result_too_large, _}} = TempoDB.columns(db, "m")
    assert {:ok, %{points: 5_001}} = TempoDB.export(db, "m", Path.join(dir, "m.vortex"))
    TempoDB.close(db)
  end

  test "of no points has the columns", %{tmp_dir: dir} do
    db = open(dir)
    write(db, points(0..10))
    path = Path.join(dir, "m.vortex")
    assert {:ok, %{points: 0}} = TempoDB.export(db, "m", path, range: {0, 1})
    {schema, columns, _} = read(path)
    assert length(schema) == 7
    assert columns["n"] == []
    TempoDB.close(db)
  end

  # SQL does not tell large from small letters in names.
  test "names that would collide keep their kind", %{tmp_dir: dir} do
    db = open(dir)
    path = Path.join(dir, "m.vortex")

    :ok =
      TempoDB.write(db, "m", %{"Host" => 1, "time" => 2, "tag:x" => 3, "v" => 4},
        tags: %{"host" => "a", "x" => "b"}
      )

    assert {:ok, _} = TempoDB.export(db, "m", path)
    {schema, columns, metadata} = read(path)

    assert Enum.map(schema, &elem(&1, 0)) ==
             ["time", "tag:host", "x", "field:Host", "field:tag:x", "field:time", "v"]

    assert columns["field:tag:x"] == [3]
    assert metadata["tempodb.tags"] == "tag:host\nx"
    TempoDB.close(db)
  end

  test "replaces nothing, and stays out of the database", %{tmp_dir: dir} do
    db = open(dir)
    write(db, points(0..10))
    path = Path.join(dir, "m.vortex")
    File.write!(path, "mine")

    assert {:error, {:invalid_destination, %{path: ^path}}} = TempoDB.export(db, "m", path)
    assert File.read!(path) == "mine"

    for bad <- [Path.join([dir, "db", "segments", "m.vortex"]), Path.join(dir, "none/m.vortex")],
        do: assert({:error, {:invalid_destination, _}} = TempoDB.export(db, "m", bad))

    assert {:error, {:invalid_destination, _}} = TempoDB.export(db, "m", nil)
    assert Enum.sort(File.ls!(dir)) == ["db", "m.vortex"]
    TempoDB.close(db)
    assert {:error, :closed} = TempoDB.export(db, "m", path <> "2")
  end
end

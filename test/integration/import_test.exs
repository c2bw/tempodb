defmodule TempoDB.ImportTest do
  @moduledoc "Files of other programs, and exported ones, become points."
  use ExUnit.Case, async: true

  alias Vortex.Array

  @moduletag :tmp_dir
  @second 1_000_000
  @start 20_000 * 86_400 * @second

  defp open(dir, name \\ "db", more \\ []) do
    options = [maintenance: :manual, flush_interval: :infinity]
    {:ok, db} = TempoDB.open(Path.join(dir, name), more ++ options)
    db
  end

  # A file with typed columns, given as `{name, type, values}`.
  defp file(dir, columns, metadata \\ []) do
    path = Path.join(dir, "#{System.unique_integer([:positive])}.vortex")
    schema = for {name, type, _} <- columns, do: {name, type}
    values = for {name, _, values} <- columns, do: {name, values}
    Vortex.write!(path, Array.from_columns!(values, schema: schema), metadata: metadata)
    path
  end

  defp time(values \\ [@start, @start + 1]), do: {"time", {:timestamp, :us, nil}, values}

  defp nothing(db),
    do: assert({:error, :unknown_measurement} = TempoDB.query(db, "m"))

  test "an exported measurement is the same in another database", %{tmp_dir: dir} do
    a = open(dir, "a")

    points =
      for i <- 0..30_000 do
        fields = %{n: i, f: i / 8, b: rem(i, 3) == 0, s: if(rem(i + 1, 4) > 0, do: "é#{i}")}
        # Names that collide, late points, equal times and missing tags.
        fields = if i > 20_000, do: Map.put(fields, :host, i), else: fields
        tags = if rem(i, 7) == 0, do: %{rack: "r"}, else: %{host: "h#{rem(i, 7)}", rack: "r"}
        late = if rem(i, 1000) == 0, do: 500, else: 0
        {"m", fields, tags: tags, timestamp: @start + (div(i, 3) - late) * @second}
      end

    for batch <- Enum.chunk_every(points, 7_000), do: :ok = TempoDB.write_batch(a, batch)
    path = Path.join(dir, "m.vortex")
    assert {:ok, %{points: 30_001}} = TempoDB.export(a, "m", path)

    b = open(dir, "b")
    assert {:ok, %{points: 30_001}} = TempoDB.import(b, "copy", path)
    assert {:ok, wanted} = TempoDB.columns(a, "m")
    assert {:ok, ^wanted} = TempoDB.columns(b, "copy")
    :ok = TempoDB.close(b)

    # Also after they came from the log and went to files.
    b = open(dir, "b")
    :ok = TempoDB.maintain(b)
    assert {:ok, ^wanted} = TempoDB.columns(b, "copy")
    assert {:ok, _} = TempoDB.verify(b)
    TempoDB.close(a)
    TempoDB.close(b)
  end

  test "keeps a column without any value", %{tmp_dir: dir} do
    db = open(dir)
    path = file(dir, [time(), {"v", {:nullable, :f64}, [nil, nil]}, {"n", :i64, [1, 2]}])
    assert {:ok, %{points: 2}} = TempoDB.import(db, "m", path)
    assert {:ok, %{fields: %{"v" => [nil, nil], "n" => [1, 2]}}} = TempoDB.columns(db, "m")
    # Its type is known.
    assert {:error, {:schema_conflict, _}} = TempoDB.write(db, "m", %{v: 1})
    TempoDB.close(db)
  end

  test "takes numbers of other sizes, and times in other units", %{tmp_dir: dir} do
    db = open(dir)
    second = div(@start, @second)

    times = [
      {:i64, @start},
      {{:nullable, {:timestamp, :us, "UTC"}}, @start},
      {{:timestamp, :seconds, nil}, second},
      {{:timestamp, :ms, "Europe/Berlin"}, second * 1000},
      {{:timestamp, :ns, nil}, @start * 1000}
    ]

    for {{type, value}, n} <- Enum.with_index(times) do
      path =
        file(dir, [
          {"at", type, [value]},
          {"small", :i16, [-3]},
          {"count", :u64, [7]},
          {"sum", {:decimal, 38, 0}, [9]},
          {"single", :f32, [1.5]}
        ])

      assert {:ok, %{points: 1}} = TempoDB.import(db, "m#{n}", path, time: :at)
      assert {:ok, [point]} = TempoDB.query(db, "m#{n}")
      assert DateTime.to_unix(point.timestamp, :microsecond) == @start
      assert point.fields == %{"small" => -3, "count" => 7, "sum" => 9, "single" => 1.5}
    end

    TempoDB.close(db)
  end

  test "knows tags from the option, the file, or the name of the column", %{tmp_dir: dir} do
    db = open(dir)
    text = fn name -> {name, :utf8, ["a", "b"]} end
    columns = [time(), text.("host"), text.("note")]

    path = file(dir, columns)
    # Whether a text is a tag cannot be guessed.
    assert {:error, {:invalid_option, %{option: :tags}}} = TempoDB.import(db, "m", path)
    nothing(db)

    assert {:ok, _} = TempoDB.import(db, "option", path, tags: [:host])
    assert {:ok, _} = TempoDB.import(db, "none", path, tags: [])

    path = file(dir, columns, [{"tempodb.tags", "host"}])
    assert {:ok, _} = TempoDB.import(db, "file", path)
    assert {:ok, _} = TempoDB.import(db, "other", path, tags: ["note"])

    path = file(dir, [time(), text.("tag:host"), text.("field:host"), text.("field:tag:x")])
    assert {:ok, _} = TempoDB.import(db, "names", path)

    names = fn m ->
      {:ok, %{tags: tags, fields: fields}} = TempoDB.columns(db, m)
      {Map.keys(tags), Map.keys(fields)}
    end

    assert names.("option") == {["host"], ["note"]}
    assert names.("none") == {[], ["host", "note"]}
    assert names.("file") == {["host"], ["note"]}
    assert names.("other") == {["note"], ["host"]}
    assert names.("names") == {["host"], ["host", "tag:x"]}
    TempoDB.close(db)
  end

  test "adds to a measurement, and updates its rollups", %{tmp_dir: dir} do
    db = open(dir, "db", rollups: [{"m", {:minutes, 1}, []}])
    :ok = TempoDB.write(db, "m", %{n: 1, old: 1.0}, timestamp: @start)
    :ok = TempoDB.maintain(db)

    path =
      file(dir, [time([@start, @start + 1]), {"n", :i32, [2, 3]}, {"new", :bool, [true, false]}])

    assert {:ok, %{points: 2}} = TempoDB.import(db, "m", path)
    :ok = TempoDB.maintain(db)

    assert {:ok, [%{values: %{"n" => 6}}]} =
             TempoDB.query(db, "m", select: [:n], aggregate: :sum, interval: {:minutes, 1})

    assert {:ok,
            %{fields: %{"n" => [1, 2, 3], "old" => [1.0, nil, nil], "new" => [nil, true, false]}}} =
             TempoDB.columns(db, "m")

    TempoDB.close(db)
  end

  test "one bad row anywhere means that nothing is written", %{tmp_dir: dir} do
    db = open(dir, "db", max_string_bytes: 5, max_batch_points: 1_000)
    count = 25_000
    times = Enum.map(1..count, &(@start + &1))
    last = fn good, bad -> List.duplicate(good, count - 1) ++ [bad] end
    n = {"n", :i64, List.duplicate(1, count)}

    bad = [
      {"time", [{"time", {:nullable, {:timestamp, :us, nil}}, last.(@start, nil)}, n]},
      {"time", [{"time", :i64, last.(@start, 0x7FFFFFFFFFFFFFFF)}, n]},
      {"time", [{"time", {:timestamp, :ns, nil}, last.(@start * 1000, @start * 1000 + 1)}, n]},
      {"u", [time(times), {"u", :u64, last.(1, 0x8000000000000000)}]},
      {"field:s", [time(times), {"field:s", :utf8, last.("a", "123456")}]},
      {"tag:s", [time(times), n, {"tag:s", :utf8, last.("a", "123456")}]}
    ]

    row = count - 1

    for {column, columns} <- bad do
      path = file(dir, columns)

      assert {:error, {:invalid_file, %{path: ^path, column: ^column, row: ^row, reason: reason}}} =
               TempoDB.import(db, "m", path)

      assert is_binary(reason)
      nothing(db)
    end

    path = Path.join(dir, "nan.vortex")
    nan = Array.from_buffer!(<<1.0::little-64, 0x7FF8000000000000::little-64>>, :f64)
    times = Array.from_list!([@start, @start])
    Vortex.write!(path, Array.from_columns!([{"time", times}, {"f", nan}]))
    assert {:error, {:invalid_file, %{column: "f", row: 1}}} = TempoDB.import(db, "m", path)
    nothing(db)
    TempoDB.close(db)
  end

  test "refuses files and columns that cannot be points", %{tmp_dir: dir} do
    db = open(dir, "db", max_fields: 2)
    n = fn name -> {name, :i64, [1, 2]} end

    bad = [
      {[n.("n")], "time"},
      {[{"time", :utf8, ["a", "b"]}, n.("n")], "time"},
      {[{"time", {:date, :days}, [1, 2]}, n.("n")], "time"},
      {[time(), {"d", {:date, :days}, [1, 2]}], "d"},
      {[time(), {"d", {:decimal, 10, 2}, [1, 2]}], "d"},
      {[time(), n.("n"), n.("tag:x")], "tag:x"},
      {[time(), n.("n"), n.("field:n")], "field:n"},
      {[time(), n.("n"), n.("field:")], "field:"},
      {[time(), n.("a\nb")], "a\nb"}
    ]

    for {columns, column} <- bad do
      assert {:error, {:invalid_file, %{column: ^column}}} =
               TempoDB.import(db, "m", file(dir, columns))
    end

    # Without a field, or with too many.
    assert {:error, {:invalid_file, _}} =
             TempoDB.import(db, "m", file(dir, [time(), {"tag:x", :utf8, ["a", "b"]}]))

    many = file(dir, [time(), n.("a"), n.("b"), n.("c")])
    assert {:error, {:limit_exceeded, %{option: :max_fields}}} = TempoDB.import(db, "m", many)

    good = file(dir, [time(), n.("n")])

    assert {:error, {:invalid_option, %{option: :tags}}} =
             TempoDB.import(db, "m", good, tags: ["x"])

    assert {:error, {:invalid_option, %{option: :tags}}} =
             TempoDB.import(db, "m", good, tags: "n")

    assert {:error, {:invalid_option, %{option: :time}}} = TempoDB.import(db, "m", good, time: 1)
    assert {:error, {:invalid_option, %{option: :x}}} = TempoDB.import(db, "m", good, x: 1)
    assert {:error, {:invalid_measurement, _}} = TempoDB.import(db, "", good)
    assert {:error, {:vortex, _}} = TempoDB.import(db, "m", Path.join(dir, "missing"))
    assert {:error, {:invalid_option, %{option: :path}}} = TempoDB.import(db, "m", nil)
    text = Path.join(dir, "text")
    File.write!(text, "time,n\n1,2")
    assert {:error, {:vortex, _}} = TempoDB.import(db, "m", text)
    nothing(db)

    # A type that the measurement does not have.
    :ok = TempoDB.write(db, "m", %{n: 1.0})
    assert {:error, {:schema_conflict, _}} = TempoDB.import(db, "m", good)
    assert {:ok, [_]} = TempoDB.query(db, "m")
    TempoDB.close(db)
  end

  test "an empty file writes nothing", %{tmp_dir: dir} do
    db = open(dir)
    assert {:ok, %{points: 0}} = TempoDB.import(db, "m", file(dir, [time([]), {"n", :i64, []}]))
    nothing(db)
    TempoDB.close(db)
  end

  test "waits while the database is busy, and keeps to its limits", %{tmp_dir: dir} do
    limits = [
      flush_rows: 1_000,
      max_buffer_rows: 2_000,
      max_batch_points: 700,
      max_batch_bytes: 40_000
    ]

    db = open(dir, "db", limits)
    count = 20_000
    text = String.duplicate("x", 100)

    path =
      file(dir, [
        time(Enum.map(1..count, &(@start + &1))),
        {"field:s", :utf8, List.duplicate(text, count)}
      ])

    assert {:ok, %{points: ^count}} = TempoDB.import(db, "m", path)
    assert {:ok, [%{values: %{"s" => ^count}}]} = TempoDB.query(db, "m", aggregate: :count)
    TempoDB.close(db)
  end

  test "tells how many points are there when it has to stop", %{tmp_dir: dir} do
    # Points before the retention are only found when they are written.
    now = @start + 100 * 86_400 * @second

    db =
      open(dir, "db", max_batch_points: 100, retention: {:days, 10}, clock: fn -> now end)

    path =
      file(dir, [time(List.duplicate(now, 250) ++ [@start]), {"n", :i64, List.duplicate(1, 251)}])

    assert {:error, {:import_stopped, %{points: 200, reason: {:expired, _}}}} =
             TempoDB.import(db, "m", path)

    assert {:ok, points} = TempoDB.query(db, "m")
    assert length(points) == 200

    path = file(dir, [time([@start]), {"n", :i64, [1]}])
    assert {:error, {:expired, _}} = TempoDB.import(db, "m", path)
    TempoDB.close(db)
  end
end

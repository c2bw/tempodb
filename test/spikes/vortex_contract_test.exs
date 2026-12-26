defmodule TempoDB.Spikes.VortexContractTest do
  @moduledoc """
  Spike A: what TempoDB relies on in the pinned Vortex release, checked against Vortex itself.
  """
  use ExUnit.Case, async: true

  alias Vortex.{Array, Cursor, Expr, Scan, Writer}

  @moduletag :tmp_dir

  @min -9_223_372_036_854_775_808
  @max 9_223_372_036_854_775_807
  @schema [
    {"ts_us", :i64},
    {"seq", :i64},
    {"tag:høst 🌍", {:nullable, :utf8}},
    {"field:a.b", {:nullable, :f64}},
    {"field:i", {:nullable, :i64}},
    {"field:ok", {:nullable, :bool}},
    {"field:note", {:nullable, :utf8}},
    {"field:void", {:nullable, :f64}}
  ]
  @columns [
    {"ts_us", [@min, -1, 0, @max]},
    {"seq", [1, 2, 3, @max]},
    {"tag:høst 🌍", ["", "é", nil, "日本"]},
    {"field:a.b", [-0.0, 1.7976931348623157e308, nil, 5.0e-324]},
    {"field:i", [@min, @max, nil, 0]},
    {"field:ok", [true, false, nil, true]},
    {"field:note", ["", "a\nb", nil, "🌍"]},
    {"field:void", [nil, nil, nil, nil]}
  ]

  defp sequence_file(dir, rows) do
    path = Path.join(dir, "seq-#{rows}.vortex")

    batches =
      1..rows
      |> Stream.chunk_every(8192)
      |> Stream.map(&Array.from_columns!([{"ts_us", &1}, {"odd name", &1}]))

    {:ok, _} = Writer.write_stream(path, batches)
    path
  end

  test "types, values, names and order survive, as read by a fresh VM", %{tmp_dir: dir} do
    path = Path.join(dir, "round.vortex")
    table = Array.from_columns!(@columns, schema: @schema)
    {:ok, _} = Writer.write_stream(path, [table], schema: @schema, metadata: [{"k", "v"}])

    script = """
    file = Vortex.open!(hd(System.argv()))
    columns = file |> Vortex.read!() |> Vortex.Array.to_columns!(structs: false)
    term = {Vortex.schema(file), columns, Vortex.metadata!(file)}
    IO.write(Base.encode64(:erlang.term_to_binary(term)))
    """

    {out, 0} = TempoDB.TestVM.run(script, [path])
    {schema, columns, metadata} = out |> Base.decode64!() |> :erlang.binary_to_term()

    assert schema == @schema
    # Compared with ===, and the sign of zero on its own.
    assert columns === Map.new(@columns)
    assert <<1::1, _::63>> = <<hd(columns["field:a.b"])::float-64>>
    assert metadata == %{"k" => "v"}
  end

  test "an empty file keeps its schema", %{tmp_dir: dir} do
    path = Path.join(dir, "empty.vortex")
    assert {:ok, %{rows: 0}} = Writer.write_stream(path, [], schema: @schema)

    Vortex.with_file!(path, fn file ->
      assert Vortex.row_count(file) == 0
      assert Vortex.schema(file) == @schema
      assert Enum.to_list(Vortex.stream!(file)) == []
    end)
  end

  test "columns and predicates come from strings, with an unselected predicate column",
       %{tmp_dir: dir} do
    path = sequence_file(dir, 20_000)

    Vortex.with_file!(path, fn file ->
      predicate =
        Expr.all_of(Expr.gte(Expr.col("ts_us"), 9_999), Expr.lt(Expr.col("ts_us"), 10_002))

      result =
        file |> Vortex.filter(predicate) |> Vortex.select(["odd name"]) |> Vortex.collect!()

      assert Array.to_columns!(result) == %{"odd name" => [9_999, 10_000, 10_001]}

      unknown = "no such column #{System.unique_integer()}"

      assert {:error, %Vortex.Error{}} =
               file |> Vortex.filter(Expr.gt(Expr.col(unknown), 1)) |> Vortex.collect()

      # Names must not become atoms, of which there can only be so many. Their number says nothing here, as tests
      # that run at the same time load modules.
      for name <- ["odd name", unknown],
          do: assert_raise(ArgumentError, fn -> String.to_existing_atom(name) end)
    end)
  end

  test "streams keep file order, with and without a filter", %{tmp_dir: dir} do
    path = sequence_file(dir, 60_000)

    Vortex.with_file!(path, fn file ->
      ids = fn plan ->
        plan |> Vortex.stream!(batch_size: 777) |> Enum.flat_map(&Array.to_columns!(&1)["ts_us"])
      end

      assert ids.(file) == Enum.to_list(1..60_000)
      filtered = Vortex.filter(file, Expr.gte(Expr.col("ts_us"), 30_000))
      assert ids.(filtered) == Enum.to_list(30_000..60_000)
      last = file |> Vortex.row_range(59_999, 1) |> Vortex.collect!()
      assert Array.to_columns!(last)["ts_us"] == [60_000]
    end)
  end

  test "early halt, close and owner death release native resources", %{tmp_dir: dir} do
    path = sequence_file(dir, 60_000)

    Vortex.with_file!(path, fn file ->
      assert [%Array{}] = file |> Vortex.stream!(batch_size: 100) |> Enum.take(1)
      {:ok, cursor} = file |> Vortex.scan() |> Scan.cursor(batch_size: 100)
      {:ok, batch} = Cursor.next(cursor)
      :ok = Cursor.close(cursor)
      assert {:error, %Vortex.Error{code: :closed}} = Cursor.next(cursor)
      # A delivered batch outlives its cursor.
      assert Array.length(batch) == 100
    end)

    test = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        file = Vortex.open!(path)
        {:ok, cursor} = file |> Vortex.scan() |> Scan.cursor(batch_size: 100)
        {:ok, _} = Cursor.next(cursor)
        send(test, {:ready, self()})
        Process.sleep(:infinity)
        Cursor.close(cursor)
        Vortex.close(file)
      end)

    assert_receive {:ready, ^pid}, 5_000
    assert TempoDB.TestVM.open_files(path) > 0
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, _, _, :killed}, 5_000
    # No process holds the file any more, so its descriptor closes once garbage is collected.
    :erlang.garbage_collect()

    assert TempoDB.TestVM.eventually(fn ->
             :erlang.garbage_collect()
             TempoDB.TestVM.open_files(path) == 0
           end)
  end

  test "an unlinked file stays readable while open", %{tmp_dir: dir} do
    path = sequence_file(dir, 20_000)
    file = Vortex.open!(path)
    File.rm!(path)
    assert Vortex.count!(Vortex.filter(file, Expr.gt(Expr.col("ts_us"), 19_990))) == 10
    :ok = Vortex.close(file)
    assert {:error, %Vortex.Error{code: :not_found}} = Vortex.open(path)
  end

  test "unreadable files give typed errors", %{tmp_dir: dir} do
    path = Path.join(dir, "bad.vortex")
    File.write!(path, "not a vortex file at all")
    assert {:error, %Vortex.Error{code: :invalid_format}} = Vortex.open(path)
    good = sequence_file(dir, 1_000)
    File.write!(path, binary_part(File.read!(good), 0, div(File.stat!(good).size, 2)))
    assert {:error, %Vortex.Error{}} = Vortex.open(path)
  end

  test "writers do not replace a file and leave nothing behind when aborted", %{tmp_dir: dir} do
    path = sequence_file(dir, 10)
    before = File.read!(path)
    table = Array.from_columns!([{"ts_us", [1]}, {"odd name", [1]}])
    assert {:error, %Vortex.Error{code: :already_exists}} = Writer.write_stream(path, [table])
    assert File.read!(path) == before

    {:ok, writer} = Writer.open(Path.join(dir, "aborted.vortex"), [{"x", :i64}])
    :ok = Writer.abort(writer)
    # The staging file goes on a native thread, shortly after abort/1 returns.
    assert TempoDB.TestVM.eventually(fn -> File.ls!(dir) == [Path.basename(path)] end)
  end

  test "an explicit list of files is one dataset, and different schemas are refused",
       %{tmp_dir: dir} do
    [a, b, c] = for name <- ~w(a b c), do: Path.join(dir, name <> ".vortex")
    Vortex.write!(a, x: [1, 2])
    Vortex.write!(b, x: [3])
    Vortex.write!(c, y: ["other"])
    assert {:ok, dataset} = Vortex.Dataset.open([a, b])
    assert Vortex.count!(dataset) == 3
    # TempoDB therefore reads per file from its manifest, never a dataset over many schemas.
    # Opening does not notice, only reading does.
    {:ok, mixed} = Vortex.Dataset.open([a, c])
    assert {:error, %Vortex.Error{}} = Vortex.collect(mixed)
  end

  test "schedulers stay responsive during a large scan", %{tmp_dir: dir} do
    path = sequence_file(dir, 1_000_000)
    rss = TempoDB.TestVM.rss_kb()

    scan =
      Task.async(fn ->
        Vortex.with_file!(path, fn file ->
          file |> Vortex.stream!() |> Enum.reduce(0, &(Array.length(&1) + &2))
        end)
      end)

    late = heartbeat(scan, [])
    assert Task.await(scan) == 1_000_000
    grown = TempoDB.TestVM.rss_kb() - rss

    IO.puts(
      "\n  scan of 1M rows: worst timer lateness #{Enum.max([0 | late])} ms, RSS +#{grown} KiB"
    )

    assert Enum.max([0 | late]) < 250
    assert grown < 400_000
  end

  defp heartbeat(task, late) do
    if Process.alive?(task.pid) do
      start = System.monotonic_time(:millisecond)
      Process.sleep(2)
      heartbeat(task, [System.monotonic_time(:millisecond) - start - 2 | late])
    else
      late
    end
  end
end

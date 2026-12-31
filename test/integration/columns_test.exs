defmodule TempoDB.ColumnsTest do
  @moduledoc "Results as columns have the same points as queries, wherever the points are."
  use ExUnit.Case, async: true

  import TempoDB.Calls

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

    # A stream makes a row of each point, so the calls are seen.
    merges = &elem(calls({TempoDB.Merge, :new, :_}, &1), 1)
    assert merges.(fn -> "m" |> TempoDB.Query.new() |> TempoDB.stream(db) |> Stream.run() end) > 0
    assert merges.(fn -> {:ok, _} = TempoDB.columns(db, "m") end) == 0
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

  # What the coordinator is asked while a function runs.
  defp requests(db, function) do
    session = :trace.session_create(:requests, self(), [])
    :trace.process(session, db, true, [:receive])
    result = function.()
    :sys.get_state(db)
    :trace.session_destroy(session)
    {result, received([])}
  end

  defp received(kinds) do
    receive do
      {:trace, _, :receive, {:"$gen_call", _, {:request, _, request}}} ->
        received([elem(request, 0) | kinds])

      {:trace, _, :receive, _} ->
        received(kinds)
    after
      0 -> Enum.reverse(kinds)
    end
  end

  test "names of written columns can be atoms, and values can be absent", %{tmp_dir: dir} do
    db = open(dir)

    write = fn name, n, tags, fields ->
      columns = %{timestamps: [@start + n, @start + n + 1], tags: tags, fields: fields}
      requests(db, fn -> TempoDB.write_columns(db, name, columns) end)
    end

    whole = %{"usage" => [1.0, nil], "cores" => [1, 2]}
    assert {:ok, [:write]} = write.(:cpu, 0, %{host: ["a", "b"]}, whole)

    # The process that writes encodes all of these.
    for {name, tags, fields, n} <- [
          {:cpu, %{host: ["a", "b"]}, %{usage: [1.0, nil], cores: [1, 2]}, 2},
          {"cpu", %{:host => ["a", "b"]}, %{"usage" => [1.0, nil], :cores => [1, 2]}, 4},
          {:cpu, %{"host" => ["a", "b"]}, whole, 6},
          {"cpu", %{host: ["a", nil]}, whole, 8},
          {"cpu", %{}, %{cores: [1, 2]}, 10}
        ] do
      assert {:ok, [:write_fitted]} = write.(name, n, tags, fields)
    end

    twice = "has the name twice, as atom and string"

    for {tags, fields, part, name} <- [
          {%{host: ["a", "b"]}, %{:usage => [1.0, 1.0], "usage" => [2.0, 2.0]}, :fields, "usage"},
          {%{:host => ["a", "b"], "host" => ["a", "b"]}, whole, :tags, "host"}
        ] do
      assert {{:error, {:invalid_point, %{index: 0, part: ^part, name: ^name, reason: ^twice}}},
              []} =
               write.("cpu", 20, tags, fields)
    end

    for name <- [nil, true, 1],
        do:
          assert(
            {{:error, {:invalid_point, %{part: :measurement}}}, []} = write.(name, 20, %{}, whole)
          )

    assert {:ok, columns} = TempoDB.columns(db, "cpu")
    assert columns.timestamps == Enum.to_list(@start..(@start + 11))

    assert columns.tags == %{
             "host" =>
               List.duplicate(["a", "b"], 4) |> Enum.concat() |> Kernel.++(["a", nil, nil, nil])
           }

    assert columns.fields["cores"] == List.duplicate([1, 2], 6) |> Enum.concat()

    assert columns.fields["usage"] ==
             List.duplicate([1.0, nil], 6) |> Enum.concat() |> List.replace_at(10, nil)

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

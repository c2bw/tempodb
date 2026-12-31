defmodule TempoDB.QueryTest do
  @moduledoc "Filters, aggregates and streams, in memory, in files, and over both."
  use ExUnit.Case, async: true

  alias TempoDB.{Query, Reader, Reference}

  @moduletag :tmp_dir
  @noon 1_798_113_600_000_000
  @second 1_000_000

  # The fixture of the plan. The file boundary is after two and four points.
  @fixture [{0, "a", 10.0}, {10, "b", 90.0}, {5, "a", 20.0}, {5, "a", 30.0}, {60, "a", 40.0}]

  defp fixture(db, flush_after \\ []) do
    for {{seconds, host, usage}, n} <- Enum.with_index(@fixture, 1) do
      :ok =
        TempoDB.write(db, "cpu", %{usage: usage},
          tags: %{host: host},
          timestamp: @noon + seconds * @second
        )

      if n in flush_after, do: :ok = TempoDB.flush(db)
    end
  end

  test "the fixture of the plan, before, over and after flushes, and reopened", %{tmp_dir: dir} do
    check = fn db ->
      minute = [range: {@noon, @noon + 60 * @second}, tags: %{host: "a"}]
      assert {:ok, points} = TempoDB.query(db, "cpu", minute)
      assert Enum.map(points, & &1.fields["usage"]) == [10.0, 20.0, 30.0]

      assert {:ok, [first, second]} =
               TempoDB.query(db, "cpu",
                 tags: %{host: "a"},
                 interval: {:minutes, 1},
                 aggregate: [:mean, :count]
               )

      assert first == %{
               timestamp: DateTime.from_unix!(@noon, :microsecond),
               tags: %{},
               values: %{"usage" => %{mean: 20.0, count: 3}}
             }

      assert second.values == %{"usage" => %{mean: 40.0, count: 1}}

      assert {:ok,
              [
                %{tags: %{"host" => "a"}, values: %{"usage" => 40.0}, timestamp: nil},
                %{tags: %{"host" => "b"}}
              ]} =
               TempoDB.query(db, "cpu", group_by: [:host], aggregate: :max)

      assert {:ok, %{fields: %{"usage" => 90.0}}} = TempoDB.latest(db, "cpu", tags: %{host: "b"})
      assert {:ok, nil} = TempoDB.latest(db, "cpu", tags: %{host: "c"})
      assert {:ok, []} = TempoDB.query(db, "cpu", tags: %{host: "c"}, aggregate: :count)
    end

    {:ok, db} = TempoDB.open(Path.join(dir, "memory"))
    fixture(db)
    check.(db)
    :ok = TempoDB.close(db)

    {:ok, db} = TempoDB.open(Path.join(dir, "files"))
    fixture(db, [2, 4])
    check.(db)
    :ok = TempoDB.close(db)
    {:ok, db} = TempoDB.open(Path.join(dir, "files"))
    check.(db)
    :ok = TempoDB.close(db)
  end

  test "a day of samples gives 288 windows, the same by every way", %{tmp_dir: dir} do
    midnight = Integer.floor_div(@noon, 86_400 * @second) * 86_400 * @second

    points =
      for n <- 0..17_279,
          do: {"cpu", midnight + n * 5 * @second, %{host: "a"}, %{usage: rem(n * 37, 101) / 4}}

    {:ok, db} =
      TempoDB.open(dir, flush_rows: 5_000, clock: fn -> midnight + 86_400 * @second - 1 end)

    for batch <- Enum.chunk_every(points, 2_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))

    options = [
      range: {midnight, midnight + 86_400 * @second},
      select: [:usage],
      interval: {:minutes, 5},
      aggregate: :mean,
      group_by: [:host]
    ]

    assert {:ok, windows} = TempoDB.query(db, "cpu", options)
    assert length(windows) == 288
    assert windows == Reference.query(points, "cpu", options)

    built =
      Query.new(:cpu)
      |> Query.last(24, :hours)
      |> Query.select(["usage"])
      |> Query.interval(5, :minutes)
      |> Query.aggregate(:mean)
      |> Query.group_by([:host])

    assert TempoDB.all(built, db) == {:ok, windows}
    assert built |> TempoDB.stream(db) |> Enum.to_list() == windows
    :ok = TempoDB.close(db)
  end

  test "sums of any size, floats beyond their range, and nil", %{tmp_dir: dir} do
    big = 0x7FFFFFFFFFFFFFFF

    for {name, flush?} <- [{"memory", false}, {"files", true}] do
      {:ok, db} = TempoDB.open(Path.join(dir, name))

      :ok =
        TempoDB.write_batch(db, [
          {"m", %{i: big, f: 1.7e308, s: "x"}, timestamp: -1},
          {"m", %{i: big, f: 1.7e308, s: nil}, timestamp: 1},
          {"n", %{f: 1.0}, timestamp: 0},
          {"n", %{f: nil}, timestamp: 3_600_000_000}
        ])

      if flush?, do: :ok = TempoDB.flush(db)

      assert {:ok, [%{values: %{"i" => sum}}]} =
               TempoDB.query(db, "m", select: [:i], aggregate: :sum)

      assert sum == 2 * big

      assert {:ok, [%{values: %{"i" => mean}}]} =
               TempoDB.query(db, "m", select: [:i], aggregate: :mean)

      assert mean == big / 1
      assert {:error, {:overflow, _}} = TempoDB.query(db, "m", select: [:f], aggregate: :sum)

      assert {:ok, [%{values: %{"s" => 1, "i" => 2}}]} =
               TempoDB.query(db, "m", select: [:i, :s], aggregate: :count)

      # Windows before 1970 start at the multiple below.
      assert {:ok,
              [
                %{timestamp: ~U[1969-12-31 23:00:00.000000Z]},
                %{timestamp: ~U[1970-01-01 00:00:00.000000Z]}
              ]} =
               TempoDB.query(db, "m", interval: {:hours, 1}, aggregate: :max)

      assert {:ok,
              [
                _,
                %{
                  values: %{
                    "f" => %{count: 0, mean: nil, sum: nil, min: nil, max: nil, increase: nil}
                  }
                }
              ]} =
               TempoDB.query(db, "n",
                 interval: {:hours, 1},
                 aggregate: [:count, :mean, :sum, :min, :max, :increase]
               )

      :ok = TempoDB.close(db)
    end
  end

  test "counters that restart, over files and memory", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    # Two interfaces of one host. The first restarts between 25 and 3.
    for {value, n} <- Enum.with_index([10, 25, nil, 3, 8]) do
      for {name, factor} <- [{"eth0", 1}, {"eth1", 100}] do
        value = if name == "eth0", do: value, else: value && n * factor

        :ok =
          TempoDB.write(db, "net", %{bytes: value},
            tags: %{host: "a", if: name},
            timestamp: n * @second
          )
      end

      if n in [1, 3], do: :ok = TempoDB.flush(db)
    end

    assert {:ok, [%{values: %{"bytes" => 23}}]} =
             TempoDB.query(db, "net", tags: %{if: "eth0"}, aggregate: :increase)

    assert {:ok, [%{tags: %{"host" => "a"}, values: %{"bytes" => 423}}]} =
             TempoDB.query(db, "net", group_by: [:host], aggregate: :increase)

    assert {:ok, windows} =
             TempoDB.query(db, "net",
               tags: %{if: "eth0"},
               interval: {:seconds, 2},
               aggregate: :increase
             )

    assert Enum.map(windows, & &1.values["bytes"]) == [15, 3, 5]
    :ok = TempoDB.close(db)
  end

  test "a filter on tags goes to the files, and a plain latest reads one row", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    entries = for n <- 1..6_000, do: {"m", %{n: n}, tags: %{host: "h#{rem(n, 3)}"}, timestamp: n}
    :ok = TempoDB.write_batch(db, entries)
    :ok = TempoDB.flush(db)
    assert {:ok, points, %{rows_read: 2_000}} = Reader.all(db, "m", tags: %{host: "h1"})
    assert length(points) == 2_000

    assert {:ok, [_], %{rows_read: 1}} =
             Reader.latest(db, "m", []) |> then(fn {:ok, p, s} -> {:ok, [p], s} end)

    assert {:ok, [_, _], %{rows_read: read}} =
             Reader.all(db, "m", order: :desc, limit: 2, range: {0, 3_000})

    assert read == 2

    assert {:ok, [%{values: %{"n" => 2_000}}], %{rows_read: 1}} =
             Reader.all(db, "m", tags: %{host: "h1"}, aggregate: :count)

    :ok = TempoDB.close(db)
  end

  test "columns that are not there, and options that make no sense", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, max_result_points: 3)

    :ok =
      TempoDB.write_batch(
        db,
        for(n <- 1..5, do: {"m", %{v: n, s: "x"}, tags: %{t: "#{n}"}, timestamp: n})
      )

    for {options, kind, name} <- [
          {[tags: %{host: "a"}], :tag, "host"},
          {[select: [:w]], :field, "w"},
          {[select: [:t]], :field, "t"},
          {[group_by: ["v"], aggregate: :sum], :tag, "v"}
        ],
        do:
          assert(
            {:error, {:unknown_column, %{measurement: "m", kind: ^kind, name: ^name}}} =
              TempoDB.query(db, "m", options)
          )

    for {option, options} <- [
          range: [range: {:last, 0, :hours}],
          range: [range: {:last, 1, :years}],
          range: [range: {2, 1}],
          tags: [tags: %{t: 1}],
          tags: [tags: [{"t", "1"} | :x]],
          tags: [tags: [t: "1", t: "2"]],
          select: [select: []],
          select: [select: :v],
          select: [select: ["v", :v]],
          select: [select: [:v | :v]],
          order: [order: :up],
          limit: [limit: 0],
          interval: [interval: {:minutes, 1}],
          interval: [interval: {5, :minutes}, aggregate: :sum],
          group_by: [group_by: [:t]],
          aggregate: [aggregate: :median],
          aggregate: [aggregate: []],
          aggregate: [aggregate: :sum, select: [:s]],
          rollups: [aggregate: :sum, rollups: 1],
          having: [having: 1]
        ],
        do:
          assert(
            {:error, {:invalid_option, %{option: ^option}}} = TempoDB.query(db, "m", options),
            inspect(options)
          )

    assert {:error, {:result_too_large, %{option: :max_result_points}}} =
             TempoDB.query(db, "m", group_by: [:t], aggregate: :sum)

    :ok = TempoDB.flush(db)

    assert {:error, {:result_too_large, %{option: :max_result_points}}} =
             TempoDB.query(db, "m", group_by: [:t], aggregate: :sum)

    # The other columns still have their numbers.
    assert {:ok, [%{values: values}]} = TempoDB.query(db, "m", aggregate: :sum)
    assert values == %{"v" => 15}
    :ok = TempoDB.close(db)
  end

  test "a stream reads little ahead, sees one moment, and frees all when it stops", %{
    tmp_dir: dir
  } do
    {:ok, db} =
      TempoDB.open(dir, max_result_points: 10, max_buffer_rows: 50_000, max_batch_points: 50_000)

    write = fn range ->
      :ok = TempoDB.write_batch(db, for(n <- range, do: {"m", %{n: n}, timestamp: n}))
    end

    write.(1..30_000)
    :ok = TempoDB.flush(db)
    write.(30_001..31_000)
    query = Query.new("m")
    assert {:error, {:result_too_large, _}} = TempoDB.all(query, db)
    test = self()

    # Writes and flushes go on while the reader has stopped half way.
    reader =
      Task.async(fn ->
        query
        |> TempoDB.stream(db)
        |> Stream.with_index(1)
        |> Enum.reduce(0, fn {point, n}, count ->
          assert point.fields["n"] == n

          if n == 10,
            do:
              (
                send(test, :reading)
                receive(do: (:go -> :ok))
              )

          count + 1
        end)
      end)

    assert_receive :reading, 5_000
    {:ok, %{active_readers: 1}} = TempoDB.info(db)

    for n <- 1..4,
        do:
          (
            write.((40_000 + n * 1000)..(40_999 + n * 1000))
            :ok = TempoDB.flush(db)
          )

    send(reader.pid, :go)
    assert Task.await(reader, 30_000) == 31_000

    for order <- [:asc, :desc] do
      assert query |> Query.order(order) |> TempoDB.stream(db) |> Enum.take(3) |> length() == 3
    end

    # Queries inside of a stream do not close its files.
    nested =
      query |> TempoDB.stream(db) |> Stream.each(fn _ -> {:ok, _} = TempoDB.latest(db, "m") end)

    assert nested |> Enum.take(5_000) |> length() == 5_000

    {dead, monitor} =
      spawn_monitor(fn -> query |> TempoDB.stream(db) |> Enum.each(fn _ -> exit(:enough) end) end)

    assert_receive {:DOWN, ^monitor, _, ^dead, :enough}, 5_000

    assert_raise RuntimeError, fn ->
      query |> TempoDB.stream(db) |> Enum.each(fn _ -> raise "enough" end)
    end

    assert {:ok, %{active_readers: 0}} = TempoDB.info(db)

    assert TempoDB.TestVM.eventually(fn ->
             TempoDB.TestVM.only_idle_files?(db, Path.join(dir, "segments"))
           end)

    assert_raise TempoDB.Error, ~r/unknown_measurement/, fn ->
      Query.new("none") |> TempoDB.stream(db) |> Enum.to_list()
    end

    assert_raise TempoDB.Error, ~r/unknown_column/, fn ->
      query |> Query.tags(a: "b") |> TempoDB.stream(db) |> Enum.to_list()
    end

    assert {:ok, %{active_readers: 0}} = TempoDB.info(db)
    :ok = TempoDB.close(db)
  end

  test "a damaged file makes a stream raise after the good ones", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir)
    day = 86_400 * @second

    for n <- 0..1,
        do:
          (
            :ok = TempoDB.write(db, "m", %{n: n}, timestamp: n * day)
            :ok = TempoDB.flush(db)
          )

    :ok = TempoDB.close(db)
    [file] = Path.wildcard(Path.join(dir, "segments/*/1970-01-02/*"))
    <<first, rest::binary>> = File.read!(file)
    File.write!(file, <<Bitwise.bxor(first, 1), rest::binary>>)
    {:ok, db} = TempoDB.open(dir)
    test = self()

    assert_raise TempoDB.Error, ~r/corrupt_segment/, fn ->
      Query.new("m") |> TempoDB.stream(db) |> Enum.each(&send(test, &1.fields["n"]))
    end

    assert_received 0
    refute_received 1
    assert {:error, {:corrupt_segment, _}} = TempoDB.query(db, "m", aggregate: :sum)
    assert {:ok, [_]} = TempoDB.query(db, "m", range: {0, day}, aggregate: :sum)
    :ok = TempoDB.close(db)
  end
end

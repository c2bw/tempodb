defmodule TempoDB.AggregateTest do
  @moduledoc "Short ways of aggregates, against the model of `TempoDB.Reference`."
  # Not async: it traces calls.
  use ExUnit.Case, async: false

  alias TempoDB.{Buffer, Reference}
  alias TempoDB.Storage.Vortex, as: Adapter

  @moduletag :tmp_dir
  @moduletag :capture_log
  @second 1_000_000
  @minute 60 * @second
  @hour 60 * @minute

  # How often a function is called while another one runs, by this process and those that it starts.
  defp calls({module, name, arity}, function) do
    test = self()
    collector = spawn_link(fn -> collect(test, 0) end)
    :erlang.trace_pattern({module, name, arity}, true, [:global])
    :erlang.trace(self(), true, [:call, :set_on_spawn, {:tracer, collector}])
    result = function.()
    :erlang.trace(self(), false, [:call, :set_on_spawn])
    :erlang.trace_pattern({module, name, arity}, false, [:global])
    reference = :erlang.trace_delivered(:all)
    receive do: ({:trace_delivered, :all, ^reference} -> :ok)
    send(collector, :stop)
    receive do: ({:calls, count} -> {result, count})
  end

  defp collect(test, count) do
    receive do
      {:trace, _, :call, _} -> collect(test, count + 1)
      :stop -> send(test, {:calls, count})
    end
  end

  defp write(db, points) do
    for batch <- Enum.chunk_every(points, 10_000),
        do: :ok = TempoDB.write_batch(db, Reference.entries(batch))
  end

  describe "windows in memory that are shorter than a bucket" do
    # Tenths, whose sums show in what order they were added.
    defp gauge(from, to) do
      for n <- from..(to - 1), host <- ["a", "b"] do
        value = if rem(n, 11) == 1, do: nil, else: rem(n * 7, 100) / 10
        {"m", n * 5 * @second, %{host: host}, %{v: value, w: n}}
      end
    end

    test "are right the first time, from the cache, and after more points", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, flush_interval: :infinity)
      points = gauge(-100, 300)
      write(db, points)
      # Late points, in buckets that were read already.
      late = for n <- 1..50, do: {"m", n * 7 * @second, %{host: "a"}, %{v: n / 10, w: n}}

      for {more, points} <- [{[], points}, {late, points ++ late}] do
        write(db, more)

        for aggregate <- [:mean, :sum, :count, [:min, :max, :mean, :count]],
            interval <- [{:minutes, 1}, {:seconds, 150}, {:seconds, 1}, {:seconds, 7}],
            group <- [[], [group_by: [:host]]],
            select <- [[:v], [:v, :w]],
            range <- [[], [range: {-93 * @second, 1_234 * @second}]] do
          options = [aggregate: aggregate, interval: interval, select: select] ++ group ++ range
          wanted = Reference.query(points, "m", options)
          for _ <- 1..2, do: assert({:ok, wanted} == TempoDB.query(db, "m", options))
        end
      end

      :ok = TempoDB.close(db)
    end

    test "are not summed up again when nothing changed", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, flush_interval: :infinity)
      write(db, gauge(0, 700))
      options = [aggregate: [:mean, :max], interval: {:minutes, 1}, group_by: [:host]]
      query = fn -> TempoDB.query(db, "m", options) end
      {first, count} = calls({Buffer, :fold_bucket, 9}, query)
      assert count > 0
      assert {^first, 0} = calls({Buffer, :fold_bucket, 9}, query)
      :ok = TempoDB.close(db)
    end
  end

  describe "increases of many points" do
    # Counters that start again, with nulls, two of integers and one of halves, whose sums are exact.
    defp counters(from, to) do
      for n <- from..(to - 1), {host, zone, k} <- [{"a", "x", 1}, {"b", "x", 3}, {"c", nil, 5}] do
        tags = if zone, do: %{host: host, zone: zone}, else: %{host: host}

        {"m", n * 2 * @second, tags,
         %{
           n: if(rem(n, 13) == k, do: nil, else: rem(n * k, 4_001)),
           m: if(rem(div(n, 400), 3) == 1, do: nil, else: rem(n, 977) * k),
           x: rem(n * k, 1_003) / 2
         }}
      end
    end

    defp questions do
      for aggregate <- [:increase, [:count, :increase], [:increase, :max, :sum]],
          more <- [
            [],
            [interval: {:minutes, 5}, group_by: [:host]],
            [interval: {:minutes, 7}, group_by: [:zone], order: :desc, limit: 20],
            [interval: {:hours, 1}, range: {-@hour + 1_234_567, @hour + 7_654_321}],
            [interval: {:minutes, 5}, tags: %{host: "b"}],
            [range: {17 * @second, @hour}, tags: %{zone: "x"}, group_by: [:host]]
          ],
          do: [aggregate: aggregate, select: [:n, :m, :x]] ++ more
    end

    defp check(db, points) do
      for options <- questions() do
        assert {:ok, Reference.query(points, "m", options)} == TempoDB.query(db, "m", options),
               inspect(options)
      end
    end

    test "are those of the points, over files and memory", %{tmp_dir: dir} do
      options = [maintenance: :manual, flush_interval: :infinity, flush_rows: 200_000]
      {:ok, db} = TempoDB.open(dir, options)
      first = counters(-3_500, 3_500)
      write(db, first)
      :ok = TempoDB.flush(db)
      query = fn -> TempoDB.query(db, "m", aggregate: :increase, interval: {:minutes, 5}) end
      {_, count} = calls({Adapter, :follow, 6}, query)
      assert count > 0
      # With about a point in each window, rows are faster.
      narrow = [aggregate: :increase, interval: {:seconds, 2}, select: [:n], group_by: [:host]]
      wanted = {:ok, Reference.query(first, "m", narrow)}
      assert {^wanted, 0} = calls({Adapter, :follow, 6}, fn -> TempoDB.query(db, "m", narrow) end)
      check(db, first)

      # Points in memory, behind those in files.
      second = first ++ counters(3_500, 3_800)
      write(db, counters(3_500, 3_800))
      check(db, second)

      # Another file and late points in memory, both between those of the first.
      late =
        for {m, t, tags, fields} <- counters(-1_000, 1_500), do: {m, t + @second, tags, fields}

      write(db, late)
      check(db, second ++ late)
      :ok = TempoDB.flush(db)
      check(db, second ++ late)
      :ok = TempoDB.close(db)
    end

    test "count what was read, and leave no process behind", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, maintenance: :manual)
      write(db, counters(0, 4_000))
      :ok = TempoDB.flush(db)
      options = [aggregate: :increase, interval: {:minutes, 5}, select: [:n]]
      links = Process.info(self(), :links)
      {:ok, _, stats} = TempoDB.Reader.all(db, "m", options)
      assert %{segments_opened: 1, rows_read: 12_000} = stats
      assert Process.info(self(), :links) == links
      :ok = TempoDB.close(db)
    end

    test "beyond 64 bits are exact", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, maintenance: :manual)
      large = 0x7FFFFFFFFFFFFFFF

      points =
        for n <- 0..19_999,
            do: {"m", n * @second, %{}, %{n: if(rem(n, 2) == 0, do: -large, else: large)}}

      write(db, points)
      :ok = TempoDB.flush(db)
      options = [aggregate: :increase, select: [:n]]
      assert {:ok, Reference.query(points, "m", options)} == TempoDB.query(db, "m", options)
      :ok = TempoDB.close(db)
    end

    test "too many windows are an error", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, maintenance: :manual, max_result_points: 100)
      write(db, counters(0, 4_000))
      :ok = TempoDB.flush(db)

      assert {:error, {:result_too_large, %{option: :max_result_points}}} =
               TempoDB.query(db, "m", aggregate: :increase, interval: {:seconds, 20})

      :ok = TempoDB.close(db)
    end

    test "a damaged file is named", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, maintenance: :manual)
      write(db, counters(0, 4_000))
      :ok = TempoDB.flush(db)
      [file] = Path.wildcard(Path.join(dir, "segments/**/*.vortex"))
      size = File.stat!(file).size
      File.chmod!(file, 0o600)
      File.write!(file, :binary.copy(<<0>>, size))

      assert {:error, {:corrupt_segment, %{path: ^file}}} =
               TempoDB.query(db, "m", aggregate: :increase, interval: {:minutes, 5})

      :ok = TempoDB.close(db)
    end
  end
end

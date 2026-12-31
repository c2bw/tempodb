defmodule TempoDB.NativeTest do
  @moduledoc "What an instance does with the buffer in the native library."
  # One test takes the library away from all.
  use ExUnit.Case, async: false

  alias TempoDB.{Catalog, Client, Fit, Native}

  @moduletag :tmp_dir
  @bucket 300_000_000

  defp context(db) do
    {:ok, context} = Client.context(db)
    {_, header} = Catalog.current(context.epoch)
    {context, header}
  end

  defp eventually(fun, tries \\ 300) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("did not happen")

      true ->
        Process.sleep(10)
        eventually(fun, tries - 1)
    end
  end

  test "no database opens without the library", %{tmp_dir: dir} do
    :ok = Native.status()
    :persistent_term.put(Native, {:error, {:load_failed, ~c"no such file"}})

    try do
      assert {:error, {:native_unavailable, %{library: :tempo_db, reason: {:load_failed, _}}}} =
               TempoDB.open(Path.join(dir, "db"))

      # Nothing was made.
      refute File.exists?(Path.join(dir, "db"))
    after
      :persistent_term.put(Native, :ok)
    end

    {:ok, db} = TempoDB.open(Path.join(dir, "db"))
    :ok = TempoDB.close(db)
  end

  test "a batch that was made for an older schema gets the new columns", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, flush_interval: :infinity)
    :ok = TempoDB.write(db, "m", %{a: 1}, tags: %{host: "x"}, timestamp: 1)
    {context, _} = context(db)
    old = Catalog.schema(context.epoch, "m")
    :ok = TempoDB.write(db, "m", %{a: 2, b: 2.5}, tags: %{host: "x", zone: "z"}, timestamp: 2)

    entries =
      for t <- 3..4, do: {"m", %{"a" => t}, [tags: %{"host" => "y"}, timestamp: t]}

    {:fitted, 2, bytes, versions, payload, first} =
      Fit.elixir(entries, %{"m" => old.id}, %{old.id => old}, context.options)

    assert versions == %{1 => 1}
    request = {:write_fitted, versions, 2, bytes, payload, first}
    assert Client.call(context, request, bytes) == :ok
    :ok = TempoDB.write(db, "m", %{a: 5, b: 5.5}, tags: %{host: "x", zone: "z"}, timestamp: 5)

    check = fn db ->
      {:ok, points} = TempoDB.query(db, "m")
      assert Enum.map(points, & &1.fields["a"]) == [1, 2, 3, 4, 5]
      assert Enum.map(points, & &1.fields["b"]) == [nil, 2.5, nil, nil, 5.5]
      assert Enum.map(points, & &1.tags["zone"]) == [nil, "z", nil, nil, "z"]
    end

    check.(db)
    # From the log, and from a file.
    Process.unlink(db)
    monitor = Process.monitor(db)
    Process.exit(db, :kill)
    assert_receive {:DOWN, ^monitor, _, _, _}
    {:ok, db} = TempoDB.open(dir, lock_timeout: 5_000)
    check.(db)
    :ok = TempoDB.flush(db)
    check.(db)
    :ok = TempoDB.close(db)
  end

  test "a killed instance leaves no points in memory", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, flush_interval: :infinity)
    :ok = TempoDB.write(db, "m", %{a: 1}, timestamp: 1)
    {_, epoch} = context(db)
    assert Native.buffer_memory(epoch.active_table) > 0
    Process.unlink(db)
    Process.exit(db, :kill)

    eventually(fn ->
      try do
        Native.buffer_memory(epoch.active_table)
        false
      rescue
        ArgumentError -> true
      end
    end)
  end

  describe "few points in each bucket" do
    defp sparse(count, step) do
      fields = Map.new(1..50, &{"f#{&1}", &1 / 2})
      for n <- 1..count, do: {"m", fields, [timestamp: n * step]}
    end

    @limits [
      flush_interval: :infinity,
      max_buffer_bytes: 4 * 1024 * 1024,
      flush_bytes: 1024 * 1024,
      max_batch_bytes: 1024 * 1024
    ]

    test "are flushed by what they take, before a write is refused", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, @limits)

      # An estimate of 0.4 MB, which alone would not begin a flush, and 2.5 MB in memory.
      for part <- Enum.chunk_every(sparse(300, @bucket), 50),
          do: :ok = TempoDB.write_batch(db, part)

      eventually(fn -> match?({:ok, %{checkpoint: c}} when c > 0, TempoDB.info(db)) end)
      assert count(db) == 300
      :ok = TempoDB.close(db)
    end

    test "are not flushed earlier if they share buckets", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, @limits)

      for part <- Enum.chunk_every(sparse(500, 1_000), 50),
          do: :ok = TempoDB.write_batch(db, part)

      Process.sleep(100)
      assert {:ok, %{checkpoint: 0, buffered_points: 500, flushing: false}} = TempoDB.info(db)
      :ok = TempoDB.close(db)
    end

    defp count(db) do
      {:ok, rows} = TempoDB.query(db, "m", select: ["f1"], limit: 1_000)
      length(rows)
    end

    test "replay in parts if the log has more than fits", %{tmp_dir: dir} do
      {:ok, db} = TempoDB.open(dir, flush_interval: :infinity)

      for part <- Enum.chunk_every(sparse(1_000, @bucket), 100),
          do: :ok = TempoDB.write_batch(db, part)

      Process.unlink(db)
      monitor = Process.monitor(db)
      Process.exit(db, :kill)
      assert_receive {:DOWN, ^monitor, _, _, _}
      {:ok, db} = TempoDB.open(dir, [lock_timeout: 5_000] ++ @limits)
      assert {:ok, %{recovery: %{checkpoints: parts, replayed_points: 1_000}}} = TempoDB.info(db)
      assert parts > 0
      assert count(db) == 1_000
      :ok = TempoDB.close(db)
    end
  end
end

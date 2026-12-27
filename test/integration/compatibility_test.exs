defmodule TempoDB.CompatibilityTest do
  @moduledoc "What docs/compatibility.md promises: old directories, and the public functions."
  use ExUnit.Case, async: true

  alias TempoDB.{Offline, Reference, StorageFixture}

  @moduletag :tmp_dir
  @moduletag :capture_log

  defp tree(dir) do
    for path <- [dir | Path.wildcard(Path.join(dir, "**"), match_dot: true)], into: %{} do
      content = if File.regular?(path), do: File.read!(path), else: :directory
      {Path.relative_to(path, dir), content}
    end
  end

  defp check(db, points, names) do
    for name <- names do
      assert TempoDB.query(db, name) == {:ok, Reference.query(points, name)}
      assert {:ok, last} = TempoDB.latest(db, name)
      assert last == Reference.latest(points, name)
    end

    options = [
      aggregate: [:count, :max],
      select: [:usage],
      group_by: [:host],
      interval: {:seconds, 7}
    ]

    assert TempoDB.query(db, "cpu", options) == {:ok, Reference.query(points, "cpu", options)}

    # Rollups of that time do not have increases, so the points are read.
    for interval <- [{:seconds, 7}, {:hours, 2}, {:days, 1}] do
      options = [aggregate: :increase, select: [:usage], interval: interval]
      assert TempoDB.query(db, "cpu", options) == {:ok, Reference.query(points, "cpu", options)}
    end
  end

  test "a database of storage version 3 opens", %{tmp_dir: dir} do
    path = StorageFixture.unpack(3, dir)
    points = StorageFixture.points(3)
    assert {:ok, %{version: 3, points_in_log: 40}} = Offline.verify(path)
    {:ok, db} = TempoDB.open(path, StorageFixture.options())
    assert {:ok, %{recovery: %{replayed_points: 40, unknown_files: 0}}} = TempoDB.info(db)
    check(db, points, ["cpu", "log é"])

    summary = fn ->
      # The points of this one have expired, and its summary has not.
      assert {:ok, []} = TempoDB.query(db, "old")
      options = [aggregate: [:count, :sum, :min, :max], interval: {:hours, 2}, select: [:n]]
      assert TempoDB.query(db, "old", options) == {:ok, Reference.query(points, "old", options)}
    end

    summary.()
    :ok = TempoDB.maintain(db)
    check(db, points, ["cpu", "log é"])
    summary.()

    # A new point on a day brings the increases of all its windows into the rollup.
    test = self()
    handler = inspect(test)
    event = [:tempo_db, :query, :stop]
    send_it = fn _, _, metadata, _ -> if self() == test, do: send(test, {:query, metadata}) end
    :ok = :telemetry.attach(handler, event, send_it, nil)
    {"cpu", time, tags, fields} = points |> Enum.filter(&(elem(&1, 0) == "cpu")) |> List.last()
    new = {"cpu", time + 1, tags, fields}
    :ok = TempoDB.write_batch(db, Reference.entries([new]))
    :ok = TempoDB.maintain(db)
    range = {20_000 * 86_400_000_000, 20_001 * 86_400_000_000}
    options = [aggregate: :increase, select: [:usage], interval: {:minutes, 5}, range: range]
    wanted = Reference.query(points ++ [new], "cpu", options)
    assert TempoDB.query(db, "cpu", options) == {:ok, wanted}
    assert_receive {:query, %{rollup: 300_000_000}}
    :telemetry.detach(handler)
    assert {:ok, _} = TempoDB.verify(db)
    :ok = TempoDB.close(db)
  end

  test "other versions are refused and not touched", %{tmp_dir: dir} do
    path = StorageFixture.unpack(3, dir)

    for version <- [1, 2, 4] do
      File.write!(Path.join(path, "VERSION"), "tempodb-storage #{version}\n")
      before = tree(path)
      refused = {:error, {:unsupported_version, %{found: version, supported: [3]}}}
      assert TempoDB.open(path) == refused
      assert Offline.verify(path) == refused
      assert Offline.inventory(path) == refused
      assert Offline.salvage(path, Path.join(dir, "new")) == refused
      assert tree(path) == before
    end
  end

  # A change of these lists needs an entry in the changelog, and a removal a new minor version (0.3).
  test "the public functions" do
    functions = fn module ->
      Code.ensure_loaded!(module)
      {:docs_v1, _, _, _, _, _, docs} = Code.fetch_docs(module)

      for {{:function, name, arity}, _, _, doc, _} <- docs, doc != :hidden, uniq: true do
        "#{name}/#{arity}"
      end
      |> Enum.sort()
    end

    assert functions.(TempoDB) ==
             ~w(all/2 backup/2 child_spec/1 close/1 columns/3 drop_rollup/3 expire/1 export/4 flush/1 import/4 info/1 latest/3 maintain/1
                open/2 query/3 restore/2 start_link/1 stream/2 verify/1 write/4 write_batch/3 write_columns/4)

    assert functions.(Offline) == ~w(inventory/1 salvage/2 verify/1)
    assert functions.(TempoDB.Chart) == ~w(reduce/3)

    assert functions.(TempoDB.Query) ==
             ~w(aggregate/2 downsample/4 group_by/2 interval/3 last/3 limit/2 new/1 order/2 range/3 rollups/2
                select/2 tags/2)

    public =
      for module <- Application.spec(:tempo_db, :modules),
          {:docs_v1, _, _, _, doc, _, _} <- [Code.fetch_docs(module)],
          doc != :hidden,
          not String.contains?(inspect(module), ["Reference", "Fixture", "TestVM", "Crash"]),
          do: inspect(module)

    assert Enum.sort(public) ==
             ~w(TempoDB TempoDB.Chart TempoDB.Error TempoDB.Offline TempoDB.Options TempoDB.Point
                TempoDB.Query TempoDB.Rollups TempoDB.Telemetry)
  end
end

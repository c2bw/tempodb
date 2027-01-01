defmodule TempoDB.DownsampleGroupsTest do
  @moduledoc "Charts of several series, or of several selections, from one query."
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  defp open(dir, options \\ []) do
    {:ok, db} = TempoDB.open(dir, [maintenance: :manual] ++ options)
    db
  end

  # Random points of four series, one without a zone and one with equal times, in files that overlap and in memory.
  defp fill(db) do
    :rand.seed(:exsss, {7, 8, 9})

    for part <- 1..5 do
      points =
        for n <- 1..400 do
          id = Enum.random(if part < 3, do: ["a", "b"], else: ["b", "c", "d"])
          tags = if id == "c", do: %{id: id, app: "x"}, else: %{id: id, app: "x", zone: "z"}
          fields = %{f: :rand.uniform(1000) / 10, i: :rand.uniform(2 ** 62)}
          fields = if :rand.uniform(9) == 1, do: Map.delete(fields, :i), else: fields
          fields = if part > 3 and id == "d", do: Map.put(fields, :late, n), else: fields
          {"m", fields, tags: tags, timestamp: div(:rand.uniform(3_000) + part * 400, 3)}
        end

      :ok =
        TempoDB.write_batch(
          db,
          points ++ [{"m", %{f: 1.0}, tags: %{id: "other", app: "y"}, timestamp: part}]
        )

      if part < 5, do: :ok = TempoDB.flush(db)
    end
  end

  test "each group and selection is what a query of its own returns", %{tmp_dir: dir} do
    dbs = for n <- [1, 16], do: open(Path.join(dir, "#{n}"), max_open_segments: n)
    Enum.each(dbs, &fill/1)
    [_, db] = dbs

    for range <- [{0, 2_000}, {300, 700}, {900, 901}],
        count <- [3, 60, 5_000],
        extra <- [[], [max_gap: {:milliseconds, 1}], [order: :desc]],
        segments? <- [true, false] do
      base = [range: range, downsample: :multivariate, segments: segments?] ++ extra
      {:ok, points} = TempoDB.query(db, "m", range: range, tags: %{app: "x"})
      rows = Enum.frequencies_by(points, & &1.tags["id"])

      expected =
        for select <- [["f", "i"], ["late"], ["f"]], {id, own} <- Enum.sort(rows) do
          share = max(2, ceil(count * own / length(points)))

          {:ok, chart} =
            TempoDB.query(
              db,
              "m",
              [tags: %{id: id}, select: select, resolution: {:points, share}] ++ base
            )

          Map.put(
            %{tags: %{"id" => id}, select: select},
            if(segments?, do: :segments, else: :points),
            chart
          )
        end

      options =
        [
          tags: %{app: "x"},
          group_by: [:id],
          select: [[:f, :i], [:late], [:f]],
          resolution: {:points, count}
        ] ++ base

      for db <- dbs, do: assert(TempoDB.query(db, "m", options) == {:ok, expected})
    end

    Enum.each(dbs, &TempoDB.close/1)
  end

  test "selections of one series need no group", %{tmp_dir: dir} do
    db = open(dir)
    fill(db)
    chart = [tags: %{id: "a"}, downsample: :lttb, resolution: {:points, 20}]
    {:ok, f} = TempoDB.query(db, "m", [select: [:f]] ++ chart)
    {:ok, i} = TempoDB.query(db, "m", [select: [:i]] ++ chart)

    assert TempoDB.query(db, "m", [select: [[:f], [:i]]] ++ chart) ==
             {:ok,
              [%{tags: %{}, select: ["f"], points: f}, %{tags: %{}, select: ["i"], points: i}]}

    assert {:error, {:several_series, _}} =
             TempoDB.query(db, "m", Keyword.delete(chart, :tags) ++ [select: [[:f], [:i]]])

    :ok = TempoDB.close(db)
  end

  test "a group is one series", %{tmp_dir: dir} do
    db = open(dir)
    fill(db)
    chart = [downsample: :lttb, select: [:f], resolution: {:points, 20}]

    assert {:error, {:several_series, %{tags: [_, _]}}} =
             TempoDB.query(db, "m", [group_by: [:app]] ++ chart)

    assert {:ok, [_, _, _, _, _]} = TempoDB.query(db, "m", [group_by: [:app, :id]] ++ chart)
    assert {:ok, []} = TempoDB.query(db, "m", [group_by: [:id], range: {90_000, 90_001}] ++ chart)
    :ok = TempoDB.close(db)
  end

  test "options that do not fit are refused", %{tmp_dir: dir} do
    db = open(dir, max_result_points: 50)

    :ok =
      TempoDB.write_batch(
        db,
        for(n <- 1..100, do: {"m", %{a: n, b: n}, tags: %{id: "x"}, timestamp: n})
      )

    chart = [downsample: :lttb, resolution: {:points, 40}]

    for {options, option} <- [
          {[select: [[:a], [:b]]], :select},
          {[select: [[:a], [:b]], aggregate: :mean], :select},
          {[select: [[:a], :b]] ++ chart, :select},
          {[select: [[:a], []]] ++ chart, :select},
          {[select: [[:a, :b]]] ++ chart, :downsample},
          {[group_by: [:id]], :group_by},
          {[select: [:a], interval: {:seconds, 1}] ++ chart, :interval}
        ] do
      assert {:error, {:invalid_option, %{option: ^option}}} = TempoDB.query(db, "m", options)
    end

    # The limit is for all charts of a query.
    assert {:error, {:result_too_large, %{option: :max_result_points}}} =
             TempoDB.query(db, "m", [select: [[:a], [:b]]] ++ chart)

    :ok = TempoDB.close(db)
  end
end

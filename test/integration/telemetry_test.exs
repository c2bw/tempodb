defmodule TempoDB.TelemetryTest do
  use ExUnit.Case, async: true

  @moduletag :tmp_dir
  @moduletag :capture_log
  @events [
    [:write, :stop],
    [:query, :stop],
    [:wal, :sync],
    [:flush, :stop],
    [:maintenance, :stop],
    [:retention, :stop],
    [:recovery, :stop]
  ]

  test "every event, without tags or values", %{tmp_dir: dir} do
    test = self()
    path = Path.join(dir, "db")

    :telemetry.attach_many(
      dir,
      Enum.map(@events, &[:tempo_db | &1]),
      fn event, measurements, metadata, _ ->
        if metadata.path == path, do: send(test, {tl(event), measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(dir) end)

    options = [
      name: :observed,
      maintenance: :manual,
      retention: {:days, 1},
      rollups: [{"m", {:hours, 1}}]
    ]

    time = :atomics.new(1, [])
    {:ok, db} = TempoDB.open(path, [clock: fn -> :atomics.get(time, 1) end] ++ options)

    assert_received {[:recovery, :stop], %{duration: _, replayed_points: 0, discarded_bytes: 0},
                     %{name: :observed}}

    for n <- 1..2 do
      :ok =
        TempoDB.write(db, "m", %{secret_field: "secret-value", v: n},
          tags: %{secret_tag: "secret-host"},
          timestamp: n
        )

      assert_received {[:write, :stop], %{points: 1, bytes: bytes, duration: duration},
                       %{result: :ok}}

      assert bytes > 0 and duration > 0
      assert_received {[:wal, :sync], %{bytes: _, duration: _}, %{result: :ok}}
      :ok = TempoDB.flush(db)
      assert_received {[:flush, :stop], %{points: 1, segments: 1}, %{result: :ok}}
    end

    {:error, _} = TempoDB.write(db, "m", %{v: "x"})
    assert_received {[:write, :stop], %{}, %{result: :schema_conflict}}
    :ok = TempoDB.maintain(db)

    assert_received {[:maintenance, :stop], %{files_read: 2, files_written: 1},
                     %{kind: :rollup, result: :ok}}

    assert_received {[:maintenance, :stop], %{files_read: 2, files_written: 1},
                     %{kind: :compaction}}

    {:ok, _} = TempoDB.query(db, "m", tags: %{secret_tag: "secret-host"})

    assert_received {[:query, :stop],
                     %{rows_returned: 2, segments_opened: 1, segments_considered: 1},
                     %{kind: :points, measurement: "m", rollup: nil}}

    {:ok, _} = TempoDB.query(db, "m", aggregate: :sum, select: [:v])

    assert_received {[:query, :stop], %{rows_returned: 1},
                     %{kind: :aggregate, rollup: 3_600_000_000}}

    {:ok, _} = TempoDB.latest(db, "m")
    assert_received {[:query, :stop], %{rows_returned: 1}, %{kind: :latest}}
    [_] = TempoDB.Query.new("m") |> TempoDB.stream(db) |> Enum.take(1)
    assert_received {[:query, :stop], %{duration: _}, %{kind: :stream, result: :ok}}
    {:error, _} = TempoDB.query(db, "none")
    assert_received {[:query, :stop], %{duration: _}, %{result: :unknown_measurement}}

    :atomics.put(time, 1, 10 * 86_400_000_000)
    :ok = TempoDB.maintain(db)
    assert_received {[:retention, :stop], %{files: 1, points: 2}, _}
    :ok = TempoDB.close(db)

    for _ <- 1..100,
        do:
          (receive do
             message -> refute(inspect(message) =~ "secret")
           after
             0 -> :ok
           end)
  end
end

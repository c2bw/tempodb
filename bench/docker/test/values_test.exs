defmodule Dataset.ValuesTest do
  use ExUnit.Case, async: true
  import Dataset.Made
  alias Dataset.Generator

  test "without scenarios there is each round, and counters never fall" do
    for {c, rows} <- all(plain()) do
      assert length(rows) == 8_640
      assert Enum.all?(rows, &(&1["written"] == &1["time"]))
      assert Enum.uniq(Enum.map(rows, & &1["container_id"])) |> length() == 1
      for [a, b] <- steps(rows, "time"), do: assert((b - a) in 7_000_000..13_000_000)

      for key <-
            ~w(cpu_time_ns cpu_throttled_ns disk_read_bytes disk_write_bytes) ++
              if(c.donor == 1, do: [], else: ~w(network_rx_bytes network_tx_bytes)),
          [a, b] <- steps(rows, key),
          do: assert(b >= a)
    end
  end

  test "zeros and unchanged values are as often as in the trace" do
    {_, rows} = Enum.find(all(plain()), fn {c, _} -> c.donor == 0 end)
    zeros = Enum.count(rows, &(&1["cpu_percent"] == 0.0)) / length(rows)
    assert_in_delta zeros, 6 / 7, 0.01
    same = Enum.count(steps(rows, "memory_used_bytes"), fn [a, b] -> a == b end) / length(rows)
    assert_in_delta same, 8 / 9, 0.01
    small = steps(rows, "network_rx_bytes") |> Enum.count(fn [a, b] -> a == b end)
    assert_in_delta small / length(rows), 1 / 3, 0.01
  end

  test "small numbers do not become zero" do
    assert Generator.scale(1, 0.8, 1) == 1
    assert Generator.scale(4_096, 0.4, 4_096) == 4_096
    assert Generator.scale(0, 1.25, 4_096) == 0
  end

  test "a replay without changes is the trace" do
    trace = trace()

    for {c, rows} <- all(plain(containers: 3, rounds: 500, vary: false, replay: 100), trace) do
      samples = elem(trace.donors, c.donor).samples

      for {row, n} <- Enum.with_index(rows, 100) do
        assert row["cpu_percent"] == elem(elem(samples, n), 1)
        assert row["memory_used_bytes"] == elem(elem(samples, n), 4)
      end

      for {[a, b], n} <- Enum.with_index(steps(rows, "cpu_time_ns"), 101),
          do: assert(b - a == elem(elem(samples, n), 2))
    end
  end
end

defmodule Dataset.UnitsTest do
  use ExUnit.Case, async: true
  import Dataset.Made

  test "values keep their units, limits, zeros and missing fields" do
    for settings <- [plain(), eventful()], {c, rows} <- all(settings), row <- rows do
      assert rem(row["memory_used_bytes"], 4_096) == 0
      assert row["memory_used_bytes"] in 4_096..row["memory_limit_bytes"]
      assert rem(row["memory_cache_bytes"], 4_096) == 0
      assert rem(row["disk_read_bytes"], 4_096) == 0 and rem(row["disk_write_bytes"], 4_096) == 0
      assert rem(row["cpu_time_ns"], 1_000) == 0
      assert is_float(row["cpu_percent"]) and row["cpu_percent"] <= row["cpu_count"] * 100
      assert is_nil(row["network_rx_bytes"]) == (c.donor == 1)
      if c.donor == 1, do: assert(row["cpu_percent"] == 0.0)
    end
  end
end

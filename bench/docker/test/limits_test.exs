defmodule Dataset.LimitsTest do
  use ExUnit.Case, async: true
  import Dataset.Made
  alias Dataset.Fleet

  test "limits hold CPU back" do
    settings = struct!(plain(containers: 40), limited: 0.2)
    limited = Enum.filter(Fleet.new(trace(), settings), & &1.limit)
    assert length(limited) == 8
    result = all(settings, trace(), limited)
    for {c, rows} <- result, do: assert(Enum.all?(rows, &(&1["cpu_percent"] <= c.limit)))
    assert Enum.any?(result, fn {_, rows} -> List.last(rows)["cpu_throttled_ns"] > 0 end)
  end
end

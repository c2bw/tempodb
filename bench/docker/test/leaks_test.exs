defmodule Dataset.LeaksTest do
  use ExUnit.Case, async: true
  import Dataset.Made
  alias Dataset.Fleet

  test "leaks grow until a restart" do
    settings = struct!(plain(containers: 20, rounds: 4 * 8_640 + 100), leaking: 0.2)
    leaking = Enum.filter(Fleet.new(trace(), settings), & &1.leak)
    assert length(leaking) == 4

    for {c, rows} <- all(settings, trace(), leaking) do
      used = Enum.map(rows, & &1["memory_used_bytes"])
      # The third made-up container is at the limit of its memory from the start.
      if c.donor != 2, do: assert(Enum.max(used) > 1.5 * hd(used))
      assert Enum.any?(steps(rows, "memory_used_bytes"), fn [a, b] -> b < a end)
      assert length(rows) < settings.rounds
    end
  end
end

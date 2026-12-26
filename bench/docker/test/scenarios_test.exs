defmodule Dataset.ScenariosTest do
  use ExUnit.Case, async: true
  import Dataset.Made

  test "counters fall only at a restart, and the ID changes only at a redeploy" do
    settings = eventful(restarts: 14, redeploys: 7, away: 0, leaking: 0)

    for {c, rows} <- all(settings) do
      falls = Enum.count(steps(rows, "cpu_time_ns"), fn [a, b] -> b < a end)
      ids = rows |> Enum.map(& &1["container_id"]) |> Enum.dedup() |> length()
      redeploys = Enum.count(c.events, &(elem(&1, 1) == :redeploy))
      assert ids - 1 <= redeploys and falls <= length(c.events)
      if c.donor == 2, do: assert(falls >= 1)
      assert length(rows) < 8_640
    end
  end

  test "a node that is away leaves out samples of all its containers, whose counters go on" do
    settings = struct!(plain(rounds: 3 * 8_640), away: 14)
    result = all(settings)

    for {_, members} <- Enum.group_by(result, fn {c, _} -> c.node end) do
      assert members |> Enum.map(fn {_, rows} -> length(rows) end) |> Enum.uniq() |> length() == 1

      for {_, rows} <- members do
        assert length(rows) < 3 * 8_640
        for [a, b] <- steps(rows, "cpu_time_ns"), do: assert(b >= a)
      end
    end
  end

  test "each scenario leaves the others as they are" do
    [{_, a}] = Enum.take(all(plain()), 1)
    [{_, b}] = Enum.take(all(struct!(plain(), late: 0.5)), 1)
    assert Enum.map(a, &Map.delete(&1, "written")) == Enum.map(b, &Map.delete(&1, "written"))
    assert a != b
  end
end

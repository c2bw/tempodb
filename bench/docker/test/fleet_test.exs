defmodule Dataset.FleetTest do
  use ExUnit.Case, async: true
  import Dataset.Made
  alias Dataset.Fleet

  test "a fleet larger than the trace has unique names, IDs and nodes for each copy" do
    fleet = Fleet.new(trace(), plain(containers: 1_100, rounds: 10))
    assert length(fleet) == 1_100
    assert fleet |> Enum.uniq_by(& &1.name) |> length() == 1_100
    assert fleet |> Enum.uniq_by(&Fleet.id(plain(), &1.index, 0)) |> length() == 1_100

    for {_, copies} <- Enum.group_by(fleet, & &1.node, & &1.copy),
        do: assert(length(Enum.uniq(copies)) == 1)

    # Each copy has every donor once.
    assert fleet |> Enum.take(3) |> Enum.map(& &1.donor) |> Enum.sort() == [0, 1, 2]
  end

  test "names are as long as the real ones" do
    lengths = for c <- Fleet.new(trace(), plain()), do: {c.donor, byte_size(c.name)}
    assert Enum.uniq(lengths) |> Enum.sort() == [{0, 12}, {1, 4}, {2, 30}]
  end

  test "blocks cover all rounds and stay inside of the trace" do
    settings = plain(containers: 30, rounds: 40_000)

    for c <- Fleet.new(trace(), settings) do
      assert [{0, _} | _] = c.blocks

      for [{first, from}, {next, _}] <-
            Enum.chunk_every(c.blocks ++ [{settings.rounds, 0}], 2, 1, :discard) do
        assert next > first
        assert from >= 0 and from + next - first <= trace_rounds()
      end
    end
  end
end

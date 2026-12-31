defmodule TempoDB.ParallelMapTest do
  use ExUnit.Case, async: true

  alias TempoDB.Parallel

  test "results come in the order of the items" do
    late = fn n -> Process.sleep(10 - n) && n * 2 end

    for at_once <- [1, 4],
        do:
          assert(
            1..9 |> Parallel.map(at_once, late) |> Enum.to_list() == Enum.map(1..9, &(&1 * 2))
          )
  end

  test "what goes wrong is the same as without processes, after the results before it" do
    test = self()

    for at_once <- [1, 4] do
      results = fn fail ->
        1..9
        |> Parallel.map(at_once, &if(&1 == 3, do: fail.(), else: &1))
        |> Enum.each(&send(test, {at_once, &1}))
      end

      assert_raise ArgumentError, "three", fn ->
        results.(fn -> raise ArgumentError, "three" end)
      end

      assert_received {^at_once, 2}
      refute_received {^at_once, 4}
      assert catch_throw(results.(fn -> throw(:three) end)) == :three
      assert catch_exit(results.(fn -> exit(:three) end)) == :three
    end

    refute_received {:EXIT, _, _}
  end

  test "whoever has enough stops the rest" do
    assert 1..1_000_000 |> Parallel.map(4, & &1) |> Enum.take(3) == [1, 2, 3]
  end
end

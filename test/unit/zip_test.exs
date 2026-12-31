defmodule TempoDB.ZipTest do
  @moduledoc "Tuples out of columns."
  use ExUnit.Case, async: true

  alias TempoDB.Storage.Vortex, as: Adapter

  test "any number of columns gives a tuple for each row" do
    for count <- 1..7, rows <- [0, 1, 5] do
      columns = for n <- 1..count, do: for(row <- 1..rows//1, do: {n, row})
      wanted = for row <- 1..rows//1, do: List.to_tuple(for n <- 1..count, do: {n, row})
      assert Adapter.zip(columns, rows) == wanted
    end

    assert Adapter.zip([], 2) == [{}, {}]
  end
end

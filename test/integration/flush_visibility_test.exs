defmodule TempoDB.FlushVisibilityTest do
  use ExUnit.Case, async: true
  @moduletag :tmp_dir

  # The instance reports a flush right after its commit, and waits for the handler.
  test "a query never sees points in both the buffer and its new file", %{tmp_dir: dir} do
    {:ok, db} = TempoDB.open(dir, maintenance: :manual)
    test = self()
    # A process that asked before has what it needs to read without the instance.
    reader = spawn_link(fn -> reader(db, test) end)
    assert_receive :ready
    handler = inspect(test)

    ask = fn _, _, _, _ ->
      if self() == db do
        send(reader, {:ask, self()})
        receive do: (:asked -> :ok), after: (5_000 -> :ok)
      end
    end

    :ok = :telemetry.attach(handler, [:tempo_db, :flush, :stop], ask, nil)
    on_exit(fn -> :telemetry.detach(handler) end)
    for n <- 1..3, do: :ok = TempoDB.write(db, "cpu", %{n: n}, timestamp: n)
    :ok = TempoDB.flush(db)
    assert_receive {:seen, {{:ok, [%{values: %{"n" => 3}}]}, {:ok, points}}}
    assert length(points) == 3
    :ok = TempoDB.close(db)
  end

  defp reader(db, test) do
    TempoDB.query(db, "cpu")
    send(test, :ready)

    receive do
      {:ask, from} ->
        send(
          test,
          {:seen, {TempoDB.query(db, "cpu", aggregate: :count), TempoDB.query(db, "cpu")}}
        )

        send(from, :asked)
    end
  end
end

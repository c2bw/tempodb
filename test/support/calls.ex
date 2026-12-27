defmodule TempoDB.Calls do
  @moduledoc false
  # Counts the calls of a function that another one makes, also in processes that it starts.

  # How often a function is called while another one runs, by this process and those that it starts.
  def calls({module, name, arity}, function) do
    test = self()
    collector = spawn_link(fn -> collect(test, 0) end)
    :erlang.trace_pattern({module, name, arity}, true, [:global])
    :erlang.trace(self(), true, [:call, :set_on_spawn, {:tracer, collector}])
    result = function.()
    :erlang.trace(self(), false, [:call, :set_on_spawn])
    :erlang.trace_pattern({module, name, arity}, false, [:global])
    reference = :erlang.trace_delivered(:all)
    receive do: ({:trace_delivered, :all, ^reference} -> :ok)
    send(collector, :stop)
    receive do: ({:calls, count} -> {result, count})
  end

  defp collect(test, count) do
    receive do
      {:trace, _, :call, _} -> collect(test, count + 1)
      :stop -> send(test, {:calls, count})
    end
  end
end

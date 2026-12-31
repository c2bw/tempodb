defmodule TempoDB.Parallel do
  @moduledoc false
  # The same work on many items, in processes that end with the caller.

  @doc """
  A stream of the results of a function for each item, in the order of the items, with up to `at_once` at a time.
  What the function raises or throws, the caller raises or throws when it gets to that item.

  Each process gets a copy of what the function holds, so that must be little.
  """
  def map(items, 1, fun), do: Stream.map(items, fun)

  def map(items, at_once, fun) do
    items
    |> Task.async_stream(&attempt(fun, &1), max_concurrency: at_once, timeout: :infinity)
    |> Stream.map(fn
      {:ok, {:ok, result}} -> result
      {:ok, {kind, reason, stack}} -> :erlang.raise(kind, reason, stack)
    end)
  end

  defp attempt(fun, item) do
    {:ok, fun.(item)}
  catch
    kind, reason -> {kind, reason, __STACKTRACE__}
  end
end

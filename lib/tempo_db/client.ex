defmodule TempoDB.Client do
  @moduledoc false
  # The calling side of an instance. Requests take a slot before they are sent, so that a slow
  # disk leads to `:busy` rather than to an ever longer mailbox.

  @doc "Finds an instance by pid or name."
  def context(server) do
    with pid when is_pid(pid) <- whereis(server),
         [{_, context}] <- Registry.lookup(TempoDB.Registry, pid) do
      {:ok, context}
    else
      _ -> {:error, :closed}
    end
  end

  defp whereis(server) do
    GenServer.whereis(server)
  rescue
    _ -> nil
  end

  @doc """
  Sends a request. `bytes` is the estimated memory of the points in it.

  `:unknown_outcome` means that the request was sent and no answer came.
  """
  def call(context, request, bytes \\ 0, timeout \\ 60_000) do
    key = make_ref()

    # A busy instance must still be able to close.
    with :ok <- if(request == :close, do: :ok, else: admit(context, key, bytes)) do
      try do
        GenServer.call(context.pid, {:request, key, request}, timeout)
      catch
        :exit, {:noproc, _} -> {:error, :closed}
        :exit, {:timeout, _} -> {:error, {:unknown_outcome, %{reason: :timeout}}}
        :exit, {_, _} -> {:error, {:unknown_outcome, %{reason: :instance_stopped}}}
      end
    end
  end

  # Slots name their owner, and the coordinator drops those of dead processes. So a process killed
  # between taking a slot and sending does not reduce the capacity for good.
  defp admit(%{slots: slots, options: options} = context, key, bytes) do
    :ets.insert(slots, {key, self(), bytes})
    waiting = :ets.tab2list(slots)
    total = Enum.reduce(waiting, 0, fn {_, _, bytes}, sum -> sum + bytes end)
    buffered = :atomics.get(context.buffered, 1)

    # A request on its own always goes through, because the coordinator starts a flush when it
    # has no room.
    if length(waiting) > options.max_pending_requests or
         (bytes > 0 and length(waiting) > 1 and total + buffered > options.max_buffer_bytes) do
      :ets.delete(slots, key)
      {:error, :busy}
    else
      :ok
    end
  rescue
    ArgumentError -> {:error, :closed}
  end
end

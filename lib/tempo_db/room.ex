defmodule TempoDB.Room do
  @moduledoc false
  # Room on the heap for a large result.
  #
  # A heap grows in steps, and all that lives on it is copied at each of them. For a result of a hundred thousand points that
  # took longer than to read and build it. So the caller gets a heap at once in which the result fits.

  # A result below this grows with few steps.
  @least 100_000
  # 128 MB. More is not reserved, as the numbers of rows are estimates.
  @most 16_777_216

  @doc "Runs a function with room for about so many words, and leaves the process as it was."
  def with_room(words, fun) do
    words = min(words, @most)

    if words >= @least and larger?(words) do
      before = Process.flag(:min_heap_size, words)

      try do
        # This makes the heap as large.
        :erlang.garbage_collect()
        fun.()
      after
        Process.flag(:min_heap_size, before)
      end
      |> tap(fn _ -> :erlang.garbage_collect() end)
    else
      fun.()
    end
  end

  # What a process already has would be copied. And one with a limit of its own must not be ended for this.
  defp larger?(words) do
    [total_heap_size: size, max_heap_size: limit] =
      Process.info(self(), [:total_heap_size, :max_heap_size])

    size < words and limit.size == 0
  end
end

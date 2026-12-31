defmodule TempoDB.OpenFiles do
  @moduledoc false
  # Open handles of files that are not packs, between the queries that read them. To open a file and parse its footer
  # takes about as long as a small read.
  #
  # Closing a handle closes it for everyone, so a handle is only here while nobody reads it: a query takes it out and
  # puts it back. Queries that read a file at the same time have a handle each. So whatever is here can be closed at any
  # time, and what a killed process had is closed with its heap.
  #
  # A file that no manifest names must not stay open, or the disk keeps its space. The coordinator closes what is here
  # when the file goes out of the manifest, and again when it deletes it. By then no snapshot has the file, and `put/4`
  # looks for that after it has put a handle here.

  alias TempoDB.Storage.Vortex, as: Adapter

  @most 64
  # Handles of one file.
  @places 4

  def new, do: :ets.new(:open_files, [:set, :public, write_concurrency: true])

  @doc "A handle that only the caller has from now on, or nil."
  def take(table, id), do: take(table, id, 1)

  defp take(_, _, place) when place > @places, do: nil

  defp take(table, id, place) do
    case :ets.take(table, {id, place}) do
      [{_, file, _}] -> file
      [] -> take(table, id, place + 1)
    end
  rescue
    # The table goes when the instance stops.
    ArgumentError -> nil
  end

  @doc "Gives a handle back, which the caller must not use any more. `valid?` tells whether its snapshot still counts."
  def put(table, id, file, valid?) do
    if insert(table, id, file, 1) do
      if valid?.(), do: shrink(table), else: close(table, id)
    else
      Adapter.close(file)
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  defp insert(_, _, _, place) when place > @places, do: false

  defp insert(table, id, file, place) do
    :ets.insert_new(table, {{id, place}, file, System.monotonic_time()}) or
      insert(table, id, file, place + 1)
  rescue
    ArgumentError -> false
  end

  # Whoever finds too many closes the one that was used least recently.
  defp shrink(table) do
    if :ets.info(table, :size) > @most do
      with [_ | _] = found <- :ets.select(table, [{{:"$1", :_, :"$2"}, [], [{{:"$2", :"$1"}}]}]) do
        {_, key} = Enum.min(found)
        close_key(table, key)
        # Another one may have closed the same.
        shrink(table)
      end
    end
  end

  @doc "Closes the handles of a file that nobody reads."
  def close(table, id), do: Enum.each(1..@places, &close_key(table, {id, &1}))

  defp close_key(table, key),
    do: for({_, file, _} <- :ets.take(table, key), do: Adapter.close(file))

  @doc "Closes all that nobody reads."
  def close_all(table),
    do: for({{id, _}, _, _} <- :ets.tab2list(table), do: close(table, id))
end

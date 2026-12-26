defmodule Compare.Docker.Series do
  @moduledoc false
  # Numbers for the tags of samples, for databases that would store the text again with each sample.

  def new, do: :ets.new(:series, [:public])

  @doc "Replaces the tags of each row by a number. `add` stores those that are new."
  def number(table, rows, add) do
    for [time, node, container, id | fields] <- rows do
      key = {node, container, id}

      number =
        case :ets.lookup(table, key) do
          [{_, number}] ->
            number

          [] ->
            number = :ets.info(table, :size) + 1
            add.([number, node, container, id])
            :ets.insert(table, {key, number})
            number
        end

      [number, time | fields]
    end
  end
end

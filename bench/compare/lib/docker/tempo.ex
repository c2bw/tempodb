defmodule Compare.Docker.Tempo do
  @moduledoc false
  @behaviour Compare.Docker.Engine
  alias Compare.Docker.Engine

  def name, do: "TempoDB"
  def settings, do: "defaults, one measurement with three tags"

  def open(dir) do
    {:ok, db} = TempoDB.open(dir)
    {db, dir}
  end

  def close({db, _}), do: :ok = TempoDB.close(db)
  def another(state), do: state
  def close_other(_), do: :ok
  def bytes({_, dir}), do: Compare.Engine.du(dir)
  def settle({db, _}), do: :ok = TempoDB.maintain(db)

  def encode(_, rows) do
    [times | columns] = Enum.zip_with(rows, & &1)
    {tags, fields} = Enum.split(columns, length(Engine.tags()))

    %{
      timestamps: times,
      tags: Map.new(Enum.zip(Engine.tags(), tags)),
      fields: Map.new(Enum.zip(Engine.fields(), fields))
    }
  end

  def insert({db, _} = state, columns) do
    case TempoDB.write_columns(db, "container", columns) do
      :ok ->
        :ok

      # Memory is full until a flush has ended. The wait is part of the time.
      {:error, :busy} ->
        Process.sleep(5)
        insert(state, columns)
    end
  end

  def query({db, _}, {kind, container, from, to}) do
    ask = fn options ->
      tags = if container, do: [tags: %{"container" => container}], else: []
      {:ok, rows} = TempoDB.query(db, "container", [range: {from, to}] ++ tags ++ options)
      rows
    end

    both = ["cpu_percent", "memory_used_bytes"]
    interval = &[interval: {:milliseconds, div(&1, 1000)}]

    case kind do
      :points ->
        for p <- ask.(select: both), do: [us(p) | Enum.map(both, &p.fields[&1])]

      {:windows, us} ->
        for w <- ask.([select: both, aggregate: [:mean, :max]] ++ interval.(us)) do
          [cpu, memory] = Enum.map(both, &w.values[&1])
          [us(w), cpu.mean, cpu.max, memory.mean, memory.max]
        end

      :now ->
        # The rows are in order of time, so the last one of each container stays.
        ask.(select: both)
        |> Map.new(&{&1.tags["container"], &1})
        |> Enum.sort()
        |> Enum.map(fn {name, p} -> [name, us(p) | Enum.map(both, &p.fields[&1])] end)

      :top ->
        ask.(select: ["cpu_percent"], aggregate: :mean, group_by: ["container"])
        |> Enum.map(&[&1.tags["container"], &1.values["cpu_percent"]])
        |> Enum.sort_by(fn [name, mean] -> {-mean, name} end)
        |> Enum.take(10)

      {:rates, us} ->
        counters = ~w(network_rx_bytes network_tx_bytes disk_read_bytes disk_write_bytes)

        for w <- ask.([select: counters, aggregate: :increase] ++ interval.(us)),
            do: [us(w) | Enum.map(counters, &(w.values[&1] || 0))]

      {:nodes, us} ->
        for w <- ask.([select: both, aggregate: :mean, group_by: ["node"]] ++ interval.(us)),
            do: [us(w), w.tags["node"] | Enum.map(both, &w.values[&1])]

      :count ->
        [w] = ask.(select: ["pids"], aggregate: :count)
        [[w.values["pids"]]]
    end
  end

  defp us(row), do: DateTime.to_unix(row.timestamp, :microsecond)
end

defmodule Compare.Tempo do
  @behaviour Compare.Engine
  alias Compare.Engine

  def name, do: "TempoDB"
  def settings, do: "defaults, `fsync` on every write"

  def open(dir, options \\ []) do
    {:ok, db} = TempoDB.open(dir, options)
    {db, dir}
  end

  def close({db, _}), do: :ok = TempoDB.close(db)

  # Points expire by age, so the clock of the instance decides what is old.
  def open_expiring(dir, start, days) do
    clock = :atomics.new(1, signed: true)
    :atomics.put(clock, 1, start + days * 86_400_000_000)
    :persistent_term.put({__MODULE__, dir}, {clock, days})
    open(dir, options(dir))
  end

  defp options(dir) do
    case :persistent_term.get({__MODULE__, dir}, nil) do
      {clock, days} -> [retention: {:days, days}, clock: fn -> :atomics.get(clock, 1) end]
      nil -> []
    end
  end

  def open_again(dir), do: open(dir, [lock_timeout: 5_000] ++ options(dir))
  def another(state), do: state
  def close_other(_), do: :ok

  def expire({db, dir}, time) do
    {clock, days} = :persistent_term.get({__MODULE__, dir})
    :atomics.put(clock, 1, time + days * 86_400_000_000)
    :ok = TempoDB.expire(db)
  end

  def shrink(_), do: nil

  def encode(_, rows),
    do:
      for(
        {t, host, x} <- rows,
        do: {"cpu", %{"usage" => x}, tags: %{"host" => host}, timestamp: t}
      )

  def insert({db, _} = state, entries) do
    case TempoDB.write_batch(db, entries) do
      :ok ->
        :ok

      # Memory is full until a flush has ended. The wait is part of the time.
      {:error, :busy} ->
        Process.sleep(5)
        insert(state, entries)
    end
  end

  def writers(db, count, fun), do: Compare.at_once(count, &fun.(db, &1))

  def settle({db, _} = state) do
    :ok = TempoDB.maintain(db)
    state
  end

  def rollup({_, dir} = state) do
    close(state)
    dir |> open(rollups: [{"cpu", {:hours, 1}}]) |> settle()
  end

  def bytes({_, dir}), do: Engine.du(dir)

  def query({db, _}, {:latest, host, _, _}) do
    {:ok, point} = TempoDB.latest(db, "cpu", tags: %{"host" => host})
    [point]
  end

  def query({db, _}, {kind, host, from, to}) do
    chart = fn us, more ->
      [aggregate: :mean, interval: {:milliseconds, div(us, 1000)}, group_by: ["host"]] ++ more
    end

    options =
      case kind do
        :points -> [tags: %{"host" => host}]
        {:chart_host, us} -> chart.(us, tags: %{"host" => host}, rollups: false)
        {:chart, us} -> chart.(us, rollups: false)
        :chart_rollup -> chart.(3_600_000_000, [])
      end

    {:ok, rows} = TempoDB.query(db, "cpu", [range: {from, to}] ++ options)
    rows
  end

  def rows(found) do
    for row <- found do
      x = if is_map_key(row, :values), do: row.values["usage"], else: row.fields["usage"]
      {DateTime.to_unix(row.timestamp, :microsecond), row.tags["host"], x}
    end
  end
end

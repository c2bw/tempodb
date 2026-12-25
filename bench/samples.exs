defmodule TempoDB.Bench.Samples do
  @moduledoc false
  # Deterministic samples as a host agent would send them. The same seed gives the same points.

  @step 5_000_000

  def start, do: DateTime.to_unix(~U[2026-11-01 00:00:00Z], :microsecond)

  @doc """
  Points of `hosts` hosts every five seconds, for ticks `first..last`, as entries for
  `TempoDB.write_batch/2`. `late` is the share of points that come an hour late.
  """
  def cpu(hosts, ticks, seed, late \\ 0.0) do
    state = :rand.seed_s(:exsss, {seed, ticks.first, 0})

    {entries, _} =
      Enum.flat_map_reduce(ticks, state, fn tick, state ->
        Enum.map_reduce(1..hosts, state, fn host, state ->
          {noise, state} = :rand.uniform_s(state)
          {luck, state} = :rand.uniform_s(state)
          usage = Float.round(50 + 30 * :math.sin(tick / 700 + host) + 10 * noise, 2)
          time = start() + tick * @step - if(luck < late, do: 3_600_000_000, else: 0)
          {{"cpu", %{"usage" => usage}, tags: %{"host" => name(host)}, timestamp: time}, state}
        end)
      end)

    entries
  end

  @doc "One tick of three measurements per host: a gauge, a size in bytes, and a counter that resets."
  def mixed(hosts, tick, seed) do
    state = :rand.seed_s(:exsss, {seed, tick, 1})
    time = start() + tick * @step

    {entries, _} =
      Enum.flat_map_reduce(1..hosts, state, fn host, state ->
        {noise, state} = :rand.uniform_s(state)
        opts = [tags: %{"host" => name(host)}, timestamp: time]

        {[
           {"cpu", %{"usage" => Float.round(100 * noise, 2)}, opts},
           {"memory", %{"used_bytes" => 8_000_000_000 + trunc(noise * 1.0e9)}, opts},
           # Back to zero every 1,000 ticks, as after a restart of the host.
           {"network", %{"rx_bytes" => rem(tick, 1_000) * 125_000 * host}, opts}
         ], state}
      end)

    entries
  end

  def name(host), do: "server-" <> String.pad_leading(Integer.to_string(host), 3, "0")
end

defmodule Dataset.Generator do
  @moduledoc """
  The samples of one container, from the samples of its donor.

  A row is a list: the time of writing, the number of the container, and then what `columns/0` names. Both
  times are Unix microseconds.
  """
  alias Dataset.{Fleet, Settings}

  @day 8_640
  @round_us 10_000_000

  def columns do
    ~w(time node container container_id cpu_percent cpu_time_ns cpu_throttled_ns cpu_count
       memory_used_bytes memory_cache_bytes memory_limit_bytes network_rx_bytes network_tx_bytes
       disk_read_bytes disk_write_bytes pids)
  end

  @doc "The state before the first round."
  def start(settings, container) do
    %{
      blocks: container.blocks,
      block: -1,
      from: 0,
      factors: nil,
      events: container.events,
      counters: List.to_tuple(container.counters),
      generation: 0,
      id: Fleet.id(settings, container.index, 0),
      # Rounds from which it runs, and from which its node answers, again.
      up: 0,
      seen: 0,
      leaks_from: 0,
      random: Settings.random(settings, {:late, container.index})
    }
  end

  @doc "Returns the rows of some rounds, in order of time, and the state after them."
  def rows(settings, trace, container, state, rounds) do
    donor = elem(trace.donors, container.donor)

    {rows, state} =
      Enum.reduce(rounds, {[], state}, fn round, {rows, state} ->
        state = state |> enter(settings, container, round) |> happen(settings, container, round)

        if round < state.up do
          {rows, state}
        else
          sample = elem(donor.samples, state.from + round)
          {row, state} = row(settings, container, donor, state, round, sample)
          if round < state.seen, do: {rows, state}, else: {[row | rows], state}
        end
      end)

    {Enum.reverse(rows), state}
  end

  ## Blocks and events

  defp enter(%{blocks: [{first, from} | rest]} = state, settings, container, round)
       when first <= round do
    block = state.block + 1

    # Large differences are between containers. Between blocks they are small, or values would look smoother than
    # they are, and memory that is flat would get steps.
    factors =
      if settings.vary do
        {[used, cache | others], _} =
          settings |> Settings.random({:values, container.index, block}) |> Fleet.uniform(7)

        blocks =
          for {all, u} <- Enum.zip(container.factors, others), do: all * Fleet.factor(u, 0.9)

        List.to_tuple([(used - 0.5) / 5, (cache - 0.5) / 5 | blocks])
      else
        {0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 1.0}
      end

    enter(
      %{state | blocks: rest, block: block, from: from - first, factors: factors},
      settings,
      container,
      round
    )
  end

  defp enter(state, _, _, _), do: state

  defp happen(%{events: [{at, kind, down} | rest]} = state, settings, container, round)
       when at <= round do
    state = %{state | events: rest}

    state =
      case kind do
        :away ->
          %{state | seen: max(state.seen, at + down)}

        :restart ->
          again(state, at, down)

        :redeploy ->
          generation = state.generation + 1
          id = Fleet.id(settings, container.index, generation)
          again(%{state | generation: generation, id: id}, at, down)
      end

    happen(state, settings, container, round)
  end

  defp happen(state, _, _, _), do: state

  defp again(state, at, down) do
    up = max(state.up, at + down)
    %{state | counters: {0, 0, 0, 0, 0, 0}, up: up, leaks_from: up}
  end

  ## Values

  defp row(settings, container, donor, state, round, sample) do
    {offset, percent, cpu, throttled, used, cache, rx, tx, read, write, pids} = sample
    {used_part, cache_part, f_cpu, f_rx, f_tx, f_read, f_write} = state.factors
    {cpu0, throttled0, rx0, tx0, read0, write0} = state.counters
    daily = if container.daily?, do: daily(round), else: 1.0

    percent = if f_cpu * daily == 1.0, do: percent, else: percent * f_cpu * daily
    percent = min(percent, donor.cpus * 100.0)
    cpu = scale(cpu, f_cpu * daily, 1_000)

    {percent, cpu, held} = hold(percent, cpu, container.limit)

    cpu = cpu0 + cpu
    throttled = throttled0 + throttled + held
    rx = rx && rx0 + scale(rx, f_rx * daily, 1)
    tx = tx && tx0 + scale(tx, f_tx * daily, 1)
    read = read0 + scale(read, f_read, 4_096)
    write = write0 + scale(write, f_write, 4_096)

    used =
      used + container.used_move + Fleet.pages(donor.used_spread * used_part) +
        leak(container, donor, state, round)

    cache = cache + container.cache_move + Fleet.pages(donor.cache_spread * cache_part)

    time = settings.start + round * @round_us + container.place_us + offset
    {delay, random} = late(settings, state.random)

    row = [
      time + delay,
      container.index,
      time,
      container.node,
      container.name,
      state.id,
      percent,
      cpu,
      throttled,
      donor.cpus,
      used |> max(4_096) |> min(donor.limit),
      max(cache, 0),
      donor.limit,
      rx,
      tx,
      read,
      write,
      pids
    ]

    {row, %{state | counters: {cpu, throttled, rx || 0, tx || 0, read, write}, random: random}}
  end

  @doc "Zero stays zero, and nothing else becomes it."
  def scale(0, _, _), do: 0
  def scale(x, 1.0, _), do: x
  def scale(x, factor, unit), do: max(round(x * factor / unit), 1) * unit

  # Above its limit a container waits. What it wanted to use beyond that is the time that it was held back.
  defp hold(percent, cpu, limit) when limit != nil and percent > limit do
    most = trunc(limit * 100_000) * 1_000
    {limit, min(cpu, most), round((percent - limit) * 100_000) * 1_000}
  end

  defp hold(percent, cpu, _), do: {percent, cpu, 0}

  # A triangle with its top at 14:00 and its bottom at 02:00. `sin` is not the same on all machines.
  defp daily(round) do
    away = abs(rem(round, @day) - 5_040)
    away = min(away, @day - away)
    1 + 0.4 * (1 - away / 2_160)
  end

  defp leak(%{leak: nil}, _, _, _), do: 0

  defp leak(%{leak: leak}, donor, state, round) do
    done = min((round - state.leaks_from) / leak.rounds, 1.0)
    Fleet.pages(donor.used * leak.growth * done)
  end

  defp late(%{late: share}, random) when share == 0, do: {0, random}

  defp late(%{late: share}, random) do
    case :rand.uniform_s(random) do
      {u, random} when u < share -> :rand.uniform_s(3_600_000_000, random)
      {_, random} -> {0, random}
    end
  end
end

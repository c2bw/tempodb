defmodule Dataset.Fleet do
  @moduledoc """
  Who is in the dataset: containers with their names, nodes, blocks of the trace, and events.
  """
  alias Dataset.Settings

  @day 8_640
  # Blocks of 1 to 3 hours. Each container changes to the next one up to 5 minutes before or after the others.
  @block 360..1_080
  @apart 30

  @words ~w(web api auth cart mail jobs search queue cache proxy images billing orders worker metrics)

  @doc "Returns the containers, as maps. The same trace and settings give the same ones."
  def new(trace, %Settings{} = settings) do
    count = tuple_size(trace.donors)

    members =
      0..(settings.containers - 1)
      |> Enum.chunk_every(count)
      |> Enum.with_index()
      |> Enum.flat_map(fn {indexes, copy} ->
        {order, _} =
          shuffle(Enum.to_list(0..(count - 1)), Settings.random(settings, {:order, copy}))

        for {index, donor} <- Enum.zip(indexes, order), do: {index, copy, donor}
      end)

    copies = members |> Enum.map(&elem(&1, 1)) |> Enum.uniq()
    chains = Map.new(copies, &{&1, chain(trace, settings, &1)})
    nodes = nodes(trace, members)
    groups = groups(settings, members)
    roles = roles(trace, settings, members)

    for {index, copy, donor} <- members do
      source = elem(trace.donors, donor)
      node = nodes[{copy, source.node}]
      group = groups[index]
      random = Settings.random(settings, {:container, index})
      {[near, used, cache, uptime | sizes], _} = uniform(random, 9)
      {[place], _} = settings |> Settings.random({:node, node}) |> uniform(1)

      %{
        index: index,
        donor: donor,
        copy: copy,
        node: "node-" <> pad(node, 2),
        name: name(index, group, source.name_length),
        group: group,
        # The collector asks all containers of a node within about a second.
        place_us: trunc(2_000_000 + place * 5_000_000 + near * 1_000_000),
        blocks: blocks(chains[copy], settings, index),
        used_move: if(settings.vary, do: pages(source.used * (factor(used) - 1)), else: 0),
        cache_move: if(settings.vary, do: pages(source.cache * (factor(cache) - 1)), else: 0),
        # Of CPU, received, sent, read and written.
        factors:
          if(settings.vary, do: Enum.map(sizes, &factor/1), else: [1.0, 1.0, 1.0, 1.0, 1.0]),
        # As after 1 to 60 days.
        counters:
          for(
            {total, unit} <- Enum.zip(source.totals, [1_000, 1_000, 1, 1, 4_096, 4_096]),
            do: trunc(total * (1 + 59 * uptime) * @day / trace.rounds / unit) * unit
          ),
        daily?: MapSet.member?(roles.daily, index),
        limit: if(MapSet.member?(roles.limited, index), do: max(source.busy, 1.0)),
        leak: roles.leaking[index],
        events: events(settings, index, group, node, roles.leaking[index])
      }
    end
  end

  @doc "A factor from `least` to its inverse, as often below 1 as above it."
  def factor(u, least \\ 0.8)
  def factor(u, least) when u < 0.5, do: least + 2 * (1 - least) * u
  def factor(u, least), do: 1 / (least + 2 * (1 - least) * (1 - u))

  @doc "The ID of a container, which changes when it is replaced."
  def id(settings, index, generation) do
    :sha256
    |> :crypto.hash("#{settings.seed}/#{index}/#{generation}")
    |> Base.encode16(case: :lower)
  end

  @doc "Several numbers from 0 to 1."
  def uniform(random, count),
    do: Enum.map_reduce(1..count, random, fn _, random -> :rand.uniform_s(random) end)

  def pages(bytes), do: round(bytes / 4_096) * 4_096

  ## Names

  defp nodes(_, members) when members == [], do: %{}

  defp nodes(trace, members) do
    members
    |> Enum.map(fn {_, copy, donor} -> {copy, elem(trace.donors, donor).node} end)
    |> Enum.uniq()
    |> Enum.sort()
    |> Enum.with_index(1)
    |> Map.new()
  end

  # Up to five containers next to each other are replaced together, and their names begin alike.
  defp groups(settings, members) do
    random = Settings.random(settings, :groups)

    {groups, _} =
      Enum.map_reduce(members, {random, 0, 0}, fn {index, _, _}, {random, group, left} ->
        if left > 0 do
          {{index, group}, {random, group, left - 1}}
        else
          {size, random} = :rand.uniform_s(5, random)
          {{index, group + 1}, {random, group + 1, size - 1}}
        end
      end)

    Map.new(groups)
  end

  # As long as the real one, if the number leaves room. The number makes it unique.
  defp name(index, group, length) do
    number = pad(index, 3)
    room = length - byte_size(number) - 1

    if room < 1 do
      String.pad_leading(number, length, "c")
    else
      words = Stream.map(0..20, &Enum.at(@words, rem(group * 7 + &1 * 4, length(@words))))
      text = words |> Enum.join("-") |> binary_part(0, room) |> String.replace(~r/-$/, "s")
      text <> "-" <> number
    end
  end

  defp pad(number, width), do: number |> Integer.to_string() |> String.pad_leading(width, "0")

  ## Blocks

  # The blocks that all containers of a copy follow, as `{first_round, round_of_the_trace}`.
  defp chain(_, %{replay: from}, _) when from != nil, do: [{0, from}]

  defp chain(trace, settings, copy) do
    if trace.rounds < @block.last + 2 * @apart, do: raise("the trace is too short for blocks")
    random = Settings.random(settings, {:blocks, copy})

    Stream.unfold({0, random}, fn {round, random} ->
      if round < settings.rounds do
        {more, random} = :rand.uniform_s(@block.last - @block.first + 1, random)
        length = @block.first + more - 1
        {from, random} = :rand.uniform_s(trace.rounds - length - 2 * @apart + 1, random)
        {{round, from - 1 + @apart}, {round + length, random}}
      end
    end)
    |> Enum.to_list()
  end

  defp blocks([first | rest], settings, index) do
    random = Settings.random(settings, {:apart, index})

    {rest, _} =
      Enum.map_reduce(rest, random, fn {round, from}, random ->
        {n, random} = :rand.uniform_s(2 * @apart + 1, random)
        shift = n - 1 - @apart
        {{round + shift, from + shift}, random}
      end)

    [first | rest]
  end

  ## Scenarios

  defp roles(trace, settings, members) do
    count = length(members)
    indexes = Enum.map(members, &elem(&1, 0))
    busy = Map.new(members, fn {index, _, donor} -> {index, elem(trace.donors, donor).busy} end)

    some = fn from, role, share ->
      {order, _} = shuffle(from, Settings.random(settings, role))
      Enum.take(order, round(count * share))
    end

    # A limit does nothing for a container that is idle.
    busiest = indexes |> Enum.sort_by(&{-busy[&1], &1}) |> Enum.take(div(count + 1, 2))

    leaking =
      for index <- some.(indexes, :leaking, settings.leaking), into: %{} do
        {[days, more], _} = settings |> Settings.random({:leak, index}) |> uniform(2)
        # Once to twice more than it had, over 1 to 4 days.
        {index, %{rounds: trunc(@day * (1 + 3 * days)), growth: 1 + more}}
      end

    %{
      daily: MapSet.new(some.(indexes, :daily, settings.daily)),
      limited: MapSet.new(some.(busiest, :limited, settings.limited)),
      leaking: leaking
    }
  end

  # `{round, kind, rounds without samples}`, in order. While a node is away, its containers go on.
  defp events(settings, index, group, node, leak) do
    restarts = times(settings, {:restart, index}, settings.restarts / 7, 1..3)

    redeploys =
      for {round, down} <- times(settings, {:redeploy, group}, settings.redeploys / 7, 1..3) do
        {[apart], _} = settings |> Settings.random({:redeploy, index, round}) |> uniform(1)
        {round + trunc(apart * 3), down}
      end

    away = times(settings, {:away, node}, settings.away / 14, 30..180)
    full = if leak, do: for(n <- leak.rounds..settings.rounds//leak.rounds, do: {n, 2}), else: []

    [restart: restarts ++ full, redeploy: redeploys, away: away]
    |> Enum.flat_map(fn {kind, list} -> for {round, down} <- list, do: {round, kind, down} end)
    |> Enum.sort()
  end

  defp times(settings, key, each_day, down) do
    random = Settings.random(settings, key)

    {found, _} =
      Enum.flat_map_reduce(0..div(settings.rounds - 1, @day), random, fn day, random ->
        {u, random} = :rand.uniform_s(random)

        Enum.map_reduce(List.duplicate(day, trunc(each_day + u)), random, fn day, random ->
          {round, random} = :rand.uniform_s(@day, random)
          {more, random} = :rand.uniform_s(down.last - down.first + 1, random)
          {{day * @day + round - 1, down.first + more - 1}, random}
        end)
      end)

    found
  end

  defp shuffle(list, random) do
    {keyed, random} =
      Enum.map_reduce(list, random, fn x, random ->
        {u, random} = :rand.uniform_s(random)
        {{u, x}, random}
      end)

    {keyed |> Enum.sort() |> Enum.map(&elem(&1, 1)), random}
  end
end

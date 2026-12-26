defmodule Dataset.Made do
  # A made-up trace, and what tests do with it.
  alias Dataset.{Fleet, Generator, Settings, Trace}

  @rounds 1_400
  @names ["written", "number" | Generator.columns()]

  # Three made-up containers: a busy one, an idle one without network, and one near its limits.
  def names, do: @names
  def trace_rounds, do: @rounds

  def trace do
    sample = fn donor, n ->
      busy = rem(n, 7) == 0

      case donor do
        0 ->
          {rem(n * 37, 2_000) - 1_000, if(busy, do: 40.0 + rem(n, 50), else: 0.0),
           if(busy, do: 400_000_000, else: 0), 0, (20_000 + div(n, 9)) * 4_096, 4_096, rem(n, 3),
           66, 0, if(busy, do: 4_096, else: 0), 5}

        1 ->
          {0, 0.0, 0, 0, 1_000 * 4_096, 0, nil, nil, 0, 0, 1}

        2 ->
          {5, 199.0, 1_990_000_000, 0, 9_990 * 4_096, 10 * 4_096, 1_000, 1_000, 8_192, 0, 2}
      end
    end

    Trace.new(
      for {donor, node, length, cpus, limit} <- [
            {0, 0, 12, 4, 100_000 * 4_096},
            {1, 0, 4, 4, 100_000 * 4_096},
            {2, 1, 30, 2, 10_000 * 4_096}
          ] do
        Trace.donor(node, length, cpus, limit, for(n <- 0..(@rounds - 1), do: sample.(donor, n)))
      end
    )
  end

  def all(settings, trace \\ trace(), fleet \\ nil) do
    for container <- fleet || Fleet.new(trace, settings) do
      state = Generator.start(settings, container)
      {rows, _} = Generator.rows(settings, trace, container, state, 0..(settings.rounds - 1))
      {container, Enum.map(rows, &Map.new(Enum.zip(@names, &1)))}
    end
  end

  def plain(more \\ []),
    do: struct!(Settings.variant("plain"), [containers: 8, rounds: 8_640] ++ more)

  def eventful(more \\ []),
    do: struct!(Settings.variant("eventful"), [containers: 8, rounds: 8_640] ++ more)

  def steps(rows, key), do: rows |> Enum.map(& &1[key]) |> Enum.chunk_every(2, 1, :discard)
end

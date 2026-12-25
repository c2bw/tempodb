# The second round: reads during writes, deleting, recovery and memory. Prints Markdown.
#
#     MIX_ENV=prod mix run round2.exs                          30 days, about 15 minutes
#     MIX_ENV=prod mix run round2.exs --days 3 --quick         a short look
#     MIX_ENV=prod mix run round2.exs --only tempodb,duckdb    some of them
{opts, []} =
  OptionParser.parse!(System.argv(),
    strict: [
      days: :integer,
      quick: :boolean,
      only: :string,
      child: :string,
      victim: :string,
      dir: :string,
      count: :integer,
      seconds: :integer
    ]
  )

alias Compare.Round2

quick = opts[:quick] || false
days = opts[:days] || 30

run = %{
  days: days,
  seconds: opts[:seconds] || if(quick, do: 3, else: 20),
  crashes: if(quick, do: 2, else: 7)
}

engine = &Map.fetch!(Round2.engines(), &1)

cond do
  name = opts[:victim] ->
    IO.puts("PID #{System.pid()}")
    Round2.victim(engine.(name), opts[:dir], opts[:count])

  name = opts[:child] ->
    result =
      if name == "nothing",
        do: Round2.nothing(run),
        else: Round2.run(engine.(name), Path.join(opts[:dir], "main"), run)

    File.write!(Path.join(opts[:dir], "result"), :erlang.term_to_binary(result))

  true ->
    names = ~w(tempodb sqlite sqlite-clustered duckdb postgres postgres-partitions)
    chosen = if opts[:only], do: String.split(opts[:only], ","), else: names
    root = Path.join([__DIR__, "tmp", "round2-#{System.pid()}"])

    child = fn name ->
      dir = Path.join(root, name)
      File.mkdir_p!(dir)
      System.cmd("sync", [])

      args =
        ~w(run round2.exs --child #{name} --dir #{dir} --days #{days} --seconds #{run.seconds})

      {_, 0} = System.cmd("mix", args, into: IO.stream(:stderr, :line), stderr_to_stdout: true)
      result = dir |> Path.join("result") |> File.read!() |> :erlang.binary_to_term()
      File.rm_rf!(dir)
      result
    end

    {results, nothing} =
      try do
        results =
          for name <- chosen do
            result = child.(name)
            # Partitions change nothing there.
            if name == "postgres-partitions" do
              Map.put(result, :recovery, nil)
            else
              Compare.log("#{result.name}: crashes")
              dir = Path.join(root, "crash-#{name}")
              File.mkdir_p!(dir)
              times = Round2.recovery(engine.(name), name, dir, run)
              File.rm_rf!(dir)
              Map.put(result, :recovery, times)
            end
          end

        {results, child.("nothing")}
      after
        File.rm_rf!(root)
      end

    Round2.same!(results)

    IO.puts("""
    - #{DateTime.utc_now() |> DateTime.truncate(:second)}, 10 hosts, #{days} days, #{10 * days * 17_280} points at first
    - #{System.schedulers_online()} threads, Elixir #{System.version()}, OTP #{System.otp_release()}
    - #{length(chosen)} databases had the same points in the end, and no read missed a confirmed one.
    """)

    Round2.report(results, nothing)
end

# Containers of the dataset that bench/docker makes, in TempoDB and other databases. Prints Markdown.
#
#     MIX_ENV=prod mix run docker.exs ../tmp/docker/eventful-14d                       13 days, and one that is written live
#     MIX_ENV=prod mix run docker.exs ../tmp/docker/eventful-14d --days 2 --quick      a short look
#     ... --only tempodb,duckdb                                                        some of them
#
# Postgres needs Docker, and runs in a container that is removed at the end.
{opts, [dir]} =
  OptionParser.parse!(System.argv(), strict: [days: :integer, quick: :boolean, only: :string])

quick = opts[:quick] || false
data = Compare.Docker.dataset(dir, opts[:days] || 14, if(quick, do: 30, else: 200))

names =
  if opts[:only], do: String.split(opts[:only], ","), else: ~w(tempodb duckdb sqlite postgres)

engines = for name <- names, do: Map.fetch!(Compare.Docker.engines(), name)
root = Path.join([__DIR__, "tmp", "docker-#{System.pid()}"])

results =
  try do
    for {engine, n} <- Enum.with_index(engines) do
      work = Path.join(root, "#{n}")
      File.mkdir_p!(work)
      # Leftover dirty pages of one must not slow down the next.
      System.cmd("sync", [])
      result = Compare.Docker.run(engine, work, data, quick)
      File.rm_rf!(work)
      result
    end
  after
    File.rm_rf!(root)
  end

answers = Compare.Docker.same!(results)

IO.puts("""
- #{DateTime.utc_now() |> DateTime.truncate(:second)}, `#{data.variant}` #{String.slice(data.sha256, 0, 12)}, #{data.containers} containers, #{length(data.files)} days, #{data.rows} rows of #{Compare.Docker.fields()} fields
- #{System.schedulers_online()} threads, Elixir #{System.version()}, OTP #{System.otp_release()}
- Times are p50 / p95. All gave the same answers to #{answers} queries.
""")

for engine <- engines, do: IO.puts("- **#{engine.name()}**: #{engine.settings()}")
Compare.Docker.report(results)

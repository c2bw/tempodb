# TempoDB beside SQLite, DuckDB and Postgres. Prints Markdown.
#
#     cd bench/compare && mix deps.get
#     MIX_ENV=prod mix run run.exs                         10 hosts, 30 days, 5.2 million points
#     MIX_ENV=prod mix run run.exs --days 1 --quick        a short look
#     MIX_ENV=prod mix run run.exs --only tempodb,sqlite   some of them
#
# Postgres needs Docker, and runs in a container that is removed at the end.
{opts, []} =
  OptionParser.parse!(System.argv(),
    strict: [hosts: :integer, days: :integer, quick: :boolean, only: :string]
  )

quick = opts[:quick] || false

opts =
  %{hosts: opts[:hosts] || 10, days: opts[:days] || 30, only: opts[:only]}
  |> Map.merge(if quick, do: %{reads: 20, writes: 200}, else: %{reads: 200, writes: 1000})

names = ~w(tempodb sqlite sqlite-clustered duckdb postgres)
chosen = if opts.only, do: String.split(opts.only, ","), else: names
engines = for name <- chosen, do: Map.fetch!(Compare.engines(), name)
root = Path.join([__DIR__, "tmp", "run-#{System.pid()}"])

results =
  try do
    for {engine, n} <- Enum.with_index(engines) do
      dir = Path.join(root, "#{n}")
      File.mkdir_p!(dir)
      # Leftover dirty pages of one must not slow down the next.
      System.cmd("sync", [])
      result = Compare.run(engine, dir, opts)
      File.rm_rf!(dir)
      result
    end
  after
    File.rm_rf!(root)
  end

answers = Compare.same!(results)

IO.puts("""
- #{DateTime.utc_now() |> DateTime.truncate(:second)}, #{opts.hosts} hosts, #{opts.days} days, #{opts.hosts * opts.days * 17_280} points
- #{System.schedulers_online()} threads, Elixir #{System.version()}, OTP #{System.otp_release()}
- TempoDB #{Application.spec(:tempo_db, :vsn)}, exqlite #{Application.spec(:exqlite, :vsn)}, duckdbex #{Application.spec(:duckdbex, :vsn)} with DuckDB #{Duckdbex.library_version()}, postgrex #{Application.spec(:postgrex, :vsn)}
- Times are p50 / p95. All gave the same answers to #{answers} queries.
""")

for engine <- engines, do: IO.puts("- **#{engine.name()}**: #{engine.settings()}")
Compare.report(results)

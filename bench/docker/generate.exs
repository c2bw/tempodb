# Makes a dataset from a trace.
#
#     MIX_ENV=prod mix run generate.exs <trace.parquet> <new directory>              plain, 200 containers, 14 days
#     ... --variant eventful                                                         with all scenarios
#     ... --days 1 --containers 50 --seed 7
#     ... --variant eventful --restarts 0.5 --redeploys 3 --away 0 --late 0.01      other scenarios
rates =
  [restarts: :float, redeploys: :float, away: :float] ++
    [late: :float, daily: :float, leaking: :float, limited: :float]

{opts, [parquet, dir]} =
  OptionParser.parse!(System.argv(),
    strict: [variant: :string, days: :integer, containers: :integer, seed: :integer] ++ rates
  )

{variant, opts} = Keyword.pop(opts, :variant, "plain")
{days, opts} = Keyword.pop(opts, :days, 14)
settings = variant |> Dataset.Settings.variant() |> struct!([rounds: days * 8_640] ++ opts)

if days < 1 or settings.containers < 1,
  do: raise("there must be at least one day and one container")

for key <- [:late, :daily, :leaking, :limited],
    Map.fetch!(settings, key) > 1,
    do: raise("#{key} is a share, up to 1")

for {key, _} <- rates, Map.fetch!(settings, key) < 0, do: raise("#{key} is below 0")

if variant == "plain" and Enum.any?(rates, fn {key, _} -> opts[key] end),
  do: raise("scenarios need --variant eventful")

hash = :crypto.hash(:sha256, File.read!(parquet)) |> Base.encode16(case: :lower)
trace = Dataset.Trace.load(parquet)

{us, manifest} =
  :timer.tc(fn ->
    Dataset.Writer.write(trace, settings, dir, %{variant: variant, trace_sha256: hash})
  end)

bytes = manifest.files |> Enum.map(& &1.bytes) |> Enum.sum()

IO.puts(
  "#{manifest.rows} rows, #{div(bytes, 1_000_000)} MB, #{div(us, 1_000_000)} s, sha256 #{manifest.sha256}"
)

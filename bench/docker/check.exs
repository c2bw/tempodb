# How close generated data is to hours of the recording that it was not made from. Prints Markdown.
#
#     MIX_ENV=prod mix run check.exs <trace.parquet>
#     ... --no-vary       mixes blocks without changing values, to see which of the two a difference comes from
{opts, [parquet]} = OptionParser.parse!(System.argv(), strict: [vary: :boolean])
work = Path.join(Path.dirname(Path.expand(parquet)), "check-#{System.pid()}")
File.mkdir_p!(work)

rows =
  try do
    Dataset.Check.run(parquet, work, Keyword.get(opts, :vary, true))
  after
    File.rm_rf!(work)
  end

number = fn
  x when x == 0 -> "0"
  x when abs(x) >= 1_000 -> x |> round() |> Integer.to_string()
  x -> x |> Kernel./(1) |> Float.round(3) |> to_string()
end

percent = &"#{Float.round(100 * &1, 1)}%"
IO.puts("| Measure | Held-out | Generated | Generated is off by | Real windows are off by | |")
IO.puts("| --- | --- | --- | --- | --- | --- |")

within =
  for {name, _, held, made, far, real} <- rows do
    ok = far <= real

    IO.puts(
      "| #{name} | #{number.(held)} | #{number.(made)} | #{percent.(far)} | #{percent.(real)} | #{if ok, do: "within", else: "**outside**"} |"
    )

    ok
  end

IO.puts("\n#{Enum.count(within, & &1)} of #{length(within)} are within.")

# What an index on tag values is worth: none, the exact sets of the manifest, and a prototype of
# Bloom filters, which TempoDB does not have.
#
#     MIX_ENV=prod mix run bench/index.exs [--days 60] [--points 10000]
#
# One file for each day. `host` has the same 10 values in every file, `job` 3 of 40 per file, and
# `request` a value of its own for every fifth point.
import Bitwise, only: [<<<: 2]
alias TempoDB.{Merge, Plan, Snapshot}
alias TempoDB.Storage.{Disk, Manifest}
alias TempoDB.Storage.Vortex, as: Adapter

defmodule Bloom do
  import Bitwise
  @hashes 7

  def build(values) do
    bits = max(length(values) * 10, 64)

    set =
      for value <- values, at <- positions(value, bits), uniq: true, do: at

    filled = set |> Enum.sort() |> Enum.group_by(&div(&1, 8), &(1 <<< rem(&1, 8)))
    bytes = for n <- 0..div(bits, 8), into: <<>>, do: <<Enum.sum(Map.get(filled, n, [0]))>>
    {bits, bytes}
  end

  def member?({bits, bytes}, value) do
    Enum.all?(positions(value, bits), fn at ->
      (:binary.at(bytes, div(at, 8)) >>> rem(at, 8) &&& 1) == 1
    end)
  end

  defp positions(value, bits) do
    a = :erlang.phash2(value, 1 <<< 32)
    b = :erlang.phash2({value}, 1 <<< 32)
    for n <- 0..(@hashes - 1), do: rem(a + n * b, bits)
  end
end

{opts, _} = OptionParser.parse!(System.argv(), strict: [days: :integer, points: :integer])
days = opts[:days] || 60
points = opts[:points] || 10_000
root = Path.join([__DIR__, "tmp", "index-#{System.unique_integer([:positive])}"])
start = 20_000 * 86_400_000_000
request = &"request-#{:erlang.phash2({:request, &1}, 1 <<< 30)}-#{&1}"

try do
  sets = Path.join(root, "sets")
  {:ok, db} = TempoDB.open(sets, maintenance: :manual, flush_rows: 100_000)

  for day <- 0..(days - 1) do
    for chunk <- Enum.chunk_every(0..(points - 1), 1000) do
      batch =
        for n <- chunk do
          tags = %{
            host: "host-#{rem(n, 10)}",
            job: "job-#{rem(day * 7 + rem(n, 3), 40)}",
            request: request.(div(day * points + n, 5))
          }

          time = start + day * 86_400_000_000 + div(n * 86_400_000_000, points)
          {"events", %{n: n}, tags: tags, timestamp: time}
        end

      :ok = TempoDB.write_batch(db, batch)
    end
  end

  :ok = TempoDB.maintain(db)
  :ok = TempoDB.close(db)

  # The same without sets.
  none = Path.join(root, "none")
  File.cp_r!(sets, none)
  {:ok, manifest} = Manifest.load(none)
  bare = for s <- manifest.segments, do: %{s | tag_sets: []}
  bytes = &byte_size(Manifest.encode(&1))
  bare_manifest = %{manifest | segments: bare, generation: manifest.generation + 1}
  :ok = Manifest.commit(%Disk{}, none, bare_manifest)
  files = length(bare)

  # Building, from the values of one file at a time.
  values =
    for segment <- bare do
      path = TempoDB.Storage.Layout.segment(none, segment)
      rows = Vortex.read!(path, columns: ["tag:host", "tag:job", "tag:request"])
      {:ok, columns} = Vortex.Array.to_columns(rows, max_rows: 1_000_000, max_bytes: 1 <<< 29)
      {segment.id, columns}
    end

  chunked = for {_, columns} <- values, {_, c} <- columns, do: Enum.chunk_every(c, 8192)

  {set_us, _} =
    :timer.tc(fn -> for c <- chunked, do: Enum.reduce(c, [], &Adapter.add_values/2) end)

  {bloom_us, blooms} =
    :timer.tc(fn ->
      Map.new(values, fn {id, c} -> {id, Bloom.build(Enum.uniq(c["tag:request"]))} end)
    end)

  bloom_bytes = blooms |> Enum.map(fn {_, {_, b}} -> byte_size(b) end) |> Enum.sum()
  total = bare |> Enum.map(& &1.bytes) |> Enum.sum()

  IO.puts("""
  #{files} files, #{days * points} points, #{div(total, 1024)} KiB of Vortex files.

  | Index | Bytes per file | Time to build per file |
  | --- | --- | --- |
  | exact sets, all three tags | #{div(bytes.(manifest) - bytes.(bare_manifest), files)} | #{div(set_us, files)} us |
  | Bloom, `request` only, 10 bits per value | #{div(bloom_bytes, files)} | #{div(bloom_us, files)} us |

  | Lookup | Index | Files opened | p50 | p95 | First one after opening |
  | --- | --- | --- | --- | --- | --- |\
  """)

  # The path of a query, with a filter on files in between.
  run = fn db, tag, value, keep ->
    {:ok, context} = TempoDB.Client.context(db)
    {:ok, plan} = Plan.new("events", [tags: %{tag => value}], context.options)

    {:ok, rows, opened} =
      Snapshot.with_lease(context, {:snapshot, plan}, fn s ->
        {:ok, view} = Plan.resolve(plan, s.schema)
        merge = Merge.new(s, Enum.filter(s.segments, keep), Plan.filter(plan), view)
        chunks = merge |> Merge.chunks(8192, 1 <<< 30) |> Enum.to_list()
        {:ok, chunks |> Enum.map(&length/1) |> Enum.sum(), Snapshot.counters(s).segments_opened}
      end)

    {rows, opened}
  end

  lookups = [
    {"`host`, in every file", :host, fn n -> "host-#{rem(n, 10)}" end},
    {"`job`, in some files", :job, fn n -> "job-#{rem(n * 11, 40)}" end},
    {"`job` that never was", :job, fn n -> "job-x#{n}" end},
    {"`request`, in one file", :request, fn n -> request.(n * 997) end},
    {"`request` that never was", :request, fn n -> "request-x#{n}" end}
  ]

  all = fn _tag, _value -> fn _ -> true end end

  bloom = fn
    :request, value -> fn s -> Bloom.member?(blooms[s.id], value) end
    _, _ -> fn _ -> true end
  end

  for {name, tag, value} <- lookups do
    results =
      for {index, path, keep} <- [
            {"none", none, all},
            {"exact sets", sets, all},
            {"Bloom", none, bloom}
          ],
          index != "Bloom" or tag == :request do
        open = fn -> TempoDB.open(path, maintenance: :manual) |> elem(1) end

        first =
          for n <- 1..3 do
            db = open.()
            {us, _} = :timer.tc(fn -> run.(db, tag, value.(n), keep.(tag, value.(n))) end)
            :ok = TempoDB.close(db)
            us
          end

        db = open.()
        # Checksums are compared once per instance.
        run.(db, tag, "warm up", fn _ -> true end)
        {:ok, _} = TempoDB.query(db, "events", limit: 1)
        for n <- 1..3, do: run.(db, tag, value.(n), keep.(tag, value.(n)))

        timed =
          for n <- 1..20 do
            {us, result} = :timer.tc(fn -> run.(db, tag, value.(n), keep.(tag, value.(n))) end)
            {us, result}
          end

        :ok = TempoDB.close(db)
        times = timed |> Enum.map(&elem(&1, 0)) |> Enum.sort()
        opened = timed |> Enum.map(fn {_, {_, opened}} -> opened end) |> Enum.sum()
        ms = &"#{Float.round(&1 / 1000, 1)} ms"

        IO.puts(
          "| #{name} | #{index} | #{Float.round(opened / 20, 1)} of #{files} | " <>
            "#{ms.(Enum.at(times, 10))} | #{ms.(Enum.at(times, 18))} | #{ms.(Enum.at(Enum.sort(first), 1))} |"
        )

        Enum.map(timed, fn {_, {rows, _}} -> rows end)
      end

    # Whatever the index, the answers are the same.
    1 = results |> Enum.uniq() |> length()
  end
after
  File.rm_rf!(root)
end

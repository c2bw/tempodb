defmodule TempoDB.MergeTest do
  @moduledoc "Merging tables within Vortex, compared with the rows."
  use ExUnit.Case, async: true

  alias TempoDB.{Compaction, Merge, Plan, Schema, Segment, Snapshot}
  alias TempoDB.Storage.{Disk, Layout}
  alias TempoDB.Storage.Vortex, as: Adapter

  @moduletag :tmp_dir
  @day 86_400_000_000
  @everything %{from: 0, to: @day, tags: [], after_seq: 0}

  @old %Schema{
    id: 1,
    version: 1,
    measurement: "m",
    tags: ["host"],
    fields: [{"f", :float64}, {"i", :int64}]
  }
  @new %{
    @old
    | version: 2,
      tags: ["host", "zone"],
      fields: @old.fields ++ [{"s", :string}, {"b", :boolean}]
  }

  setup %{tmp_dir: dir} do
    :rand.seed(:exsss, {1, 2, 3})
    disk = %Disk{}
    File.mkdir_p!(Layout.job(dir, "job"))
    verified = :ets.new(:verified, [:set, :public])
    schemas = %{1 => @old, 2 => @new}
    {:ok, disk: disk, source: %{root: dir, verified: verified, schemas: schemas, tables: []}}
  end

  defp maybe(value), do: if(:rand.uniform(5) > 1, do: value)

  defp row(schema, time, seq) do
    tags = {maybe("h#{:rand.uniform(4)}"), maybe("zoné #{:rand.uniform(50)}")}
    number = :rand.uniform(1000) - 500

    fields =
      {maybe(number / 8), maybe(number * 0x10000000000),
       maybe(String.duplicate("é", rem(seq, 40))), maybe(number > 0)}

    if schema.version == 1,
      do: {{time, seq}, {elem(tags, 0)}, {elem(fields, 0), elem(fields, 1)}},
      else: {{time, seq}, tags, fields}
  end

  # A segment with the rows, moved to where it is read from.
  defp segment(%{disk: disk, source: source}, schema, rows) do
    rows = Enum.sort(rows)
    chunks = Enum.chunk_every(rows, 1000)
    {:ok, segment, path} = Segment.stage(disk, source.root, "job", <<0::128>>, schema, 0, chunks)
    to = Layout.segment(source.root, segment)
    File.mkdir_p!(Path.dirname(to))
    File.rename!(path, to)
    segment
  end

  defp three(context, times) do
    for {schema, n} <- [{@old, 0}, {@new, 1}, {@new, 2}] do
      segment(context, schema, for(i <- 1..3000, do: row(schema, times.(i), 3 * i + n)))
    end
  end

  defp by_rows(source, segments) do
    Snapshot.with_local(source, 9, fn snapshot ->
      snapshot
      |> Merge.new(segments, @everything, Plan.whole_view(@new))
      |> Merge.chunks(1000, 1_000_000)
      |> Enum.concat()
    end)
  end

  # What the merge writes, read back, and the kinds of its chunks.
  defp merged(%{disk: disk, source: source}, segments, limits) do
    Snapshot.with_local(source, 9, fn snapshot ->
      chunks = snapshot |> Compaction.chunks(segments, @new, limits) |> Enum.to_list()
      {:ok, segment, path} = Segment.stage(disk, source.root, "job", <<0::128>>, @new, 0, chunks)
      {:ok, file} = Adapter.open(path, @new)
      view = Plan.whole_view(@new)
      {:ok, part} = Adapter.part(file, @everything, view, 0, segment.rows)
      {:ok, rows} = Adapter.rows(part, view)
      Adapter.close(file)
      {segment, rows, Enum.map(chunks, &if(is_list(&1), do: :rows, else: :table))}
    end)
  end

  test "all types, nils, columns that came later and equal times", context do
    segments = three(context, fn i -> rem(i * 7919, 2500) * 1000 end)
    wanted = by_rows(context.source, segments)
    {segment, rows, kinds} = merged(context, segments, {1_000_000, 64 * 1024 * 1024})
    assert rows == wanted
    assert kinds == [:table]
    assert %{rows: 9000, min_ts: 0, max_ts: 2_499_000, min_seq: 3, max_seq: 9002} = segment

    # The sets are what the rows have, and none where there are many values.
    assert segment.tag_sets == [~w(h1 h2 h3 h4), nil]
  end

  test "tables that follow each other, and those of one point", context do
    follow =
      for n <- [2, 0, 1],
          do: segment(context, @new, for(i <- 1..500, do: row(@new, n * 1000 + i, n * 500 + i)))

    single = segment(context, @new, [row(@new, 5000, 1)])
    # Only the sequence tells the order of these two.
    late = for seq <- [9_001, 9_000], do: segment(context, @new, [row(@new, 6000, seq)])

    for segments <- [follow, [single | follow], late, late ++ follow, [single, hd(late)]] do
      {_, rows, kinds} = merged(context, segments, {1_000_000, 64 * 1024 * 1024})
      assert rows == by_rows(%{context.source | tables: []}, segments)
      assert kinds == [:table]
    end
  end

  test "zeros with and without a sign are no damage", context do
    zeros = fn first, sign ->
      for i <- 0..99,
          do:
            {{first + i * 2, first + i * 2}, {nil},
             {if(rem(i, 2) == 0, do: 0.0, else: sign * 0.0), 1}}
    end

    for order <- [&Function.identity/1, &Enum.reverse/1] do
      segments =
        order.([segment(context, @old, zeros.(1, -1.0)), segment(context, @old, zeros.(2, 1.0))])

      {_, rows, [:table]} = merged(context, segments, {1_000_000, 64 * 1024 * 1024})
      assert length(rows) == 200
      # The sign stays as well.
      assert :erlang.term_to_binary(rows) ==
               :erlang.term_to_binary(by_rows(context.source, segments))
    end
  end

  test "in parts when it would take too much memory", context do
    segments = three(context, fn i -> rem(i * 7919, 2500) * 1000 end)
    wanted = by_rows(context.source, segments)

    # Vortex can keep up to 16 KiB for a few rows of a table, and there are three.
    for limits <- [{2_000, 64 * 1024 * 1024}, {1_000_000, 60_000}] do
      {_, rows, kinds} = merged(context, segments, limits)
      assert rows == wanted
      assert length(kinds) > 3 and Enum.uniq(kinds) == [:table]
    end

    # Most points in one microsecond, which cannot be parted.
    segments = three(context, fn i -> if rem(i, 10) == 0, do: i * 1000, else: 5000 end)
    wanted = by_rows(context.source, segments)
    {_, rows, kinds} = merged(context, segments, {2_000, 64 * 1024 * 1024})
    assert rows == wanted
    assert Enum.sort(Enum.uniq(kinds)) == [:rows, :table]
  end
end

# A prototype: how should a flush store the points of many measurements?
#
#     MIX_ENV=prod mix run bench/packed.exs [measurements ...]
#
# Nothing of this is in TempoDB. Each layout gets the same 60,000 points of one day, already sorted,
# and has to end with synced files that were read back and compared with what was written.
#
#   today     a file per measurement, one after the other, with the code of TempoDB
#   parallel  the same files, eight at once
#   packed    a Vortex table per measurement, one after another in a single file
#   shared    a single Vortex table. Its columns are places for tags and for fields of a type, and each
#             measurement uses as many as it needs. Rows are in order of measurement, time and sequence
defmodule Packed do
  alias TempoDB.{Schema, Segment}
  alias TempoDB.Storage.{Disk, Layout}
  alias TempoDB.Storage.Vortex, as: Adapter
  alias Vortex.{Array, Expr, Writer}

  @edition "core2026.08.3"
  @day 20_758
  @disk %Disk{}
  @rows 60_000
  @stats [rows: :count, min_ts: {:min, "ts_us"}, max_ts: {:max, "ts_us"}] ++
           [min_seq: {:min, "seq"}, max_seq: {:max, "seq"}]

  # One to four fields for each measurement, of two types and with names of their own.
  def data(m) do
    for id <- 1..m do
      fields =
        for f <- 1..(rem(id, 4) + 1),
            do: {"m#{id}_f#{f}", if(rem(id + f, 3) == 0, do: :int64, else: :float64)}

      schema =
        struct(Schema, id: id, version: 1, measurement: "m#{id}", tags: ["host"], fields: fields)

      rows =
        for n <- 0..(div(@rows, m) - 1) do
          values =
            for {{_, type}, f} <- Enum.with_index(fields) do
              if type == :int64,
                do: n * f + id,
                else: Float.round(50 + 30 * :math.sin(n / 700 + id) + :rand.uniform() * f, 2)
            end

          {{@day * 86_400_000_000 + n * 1_000_000, n * m + id}, {"server-#{rem(n, 10)}"},
           List.to_tuple(values)}
        end

      {schema, rows}
    end
  end

  def flush(:today, root, data), do: files(root, data, 1)
  def flush(:parallel, root, data), do: files(root, data, 8)

  def flush(:packed, root, data) do
    parts =
      each(data, 8, fn {schema, rows} ->
        columns = Adapter.columns(schema)
        values = values(rows)

        {:ok, table} =
          columns |> names() |> Enum.zip(values) |> Array.from_columns(schema: columns)

        meta = Adapter.metadata(<<0::128>>, "x", schema, @day)
        {:ok, bytes} = Array.to_binary(table, edition: @edition, metadata: meta)
        {:ok, file} = Vortex.open({:binary, bytes})
        {:ok, found} = Vortex.aggregate(file, @stats)
        Vortex.close(file)
        true = found == stats(rows)
        {schema.id, bytes, :crypto.hash(:sha256, bytes)}
      end)

    path = Path.join(root, "all")
    :ok = Disk.write_new(@disk, path, Enum.map(parts, &elem(&1, 1)))
    :ok = Disk.sync_dir(@disk, root)

    {places, _} =
      Enum.map_reduce(parts, 0, fn {id, bytes, _}, at ->
        {{id, {path, at, byte_size(bytes)}}, at + byte_size(bytes)}
      end)

    Map.new(places)
  end

  def flush(:shared, root, data) do
    path = Path.join(root, "all")
    types = [:float64, :int64]
    count = fn schema, type -> Enum.count(schema.fields, &(elem(&1, 1) == type)) end

    most =
      Map.new(types, fn t -> {t, data |> Enum.map(&count.(elem(&1, 0), t)) |> Enum.max()} end)

    physical = %{float64: :f64, int64: :i64}

    columns =
      [{"m", :i64}, {"ts_us", :i64}, {"seq", :i64}, {"tag0", {:nullable, :utf8}}] ++
        for t <- types, n <- 1..most[t]//1, do: {"#{t}#{n}", {:nullable, physical[t]}}

    options = [edition: @edition, durability: :sync, overwrite: false]
    {:ok, writer} = Writer.open(path, columns, options)

    data
    |> Stream.flat_map(fn {schema, rows} ->
      # Where each place of the table finds its value in the points of this measurement.
      from = places(schema, most, types)

      Stream.map(rows, fn {{time, seq}, tags, fields} ->
        [schema.id, time, seq, elem(tags, 0) | Enum.map(from, &(&1 && elem(fields, &1)))]
      end)
    end)
    |> Stream.chunk_every(8192)
    |> Enum.each(fn chunk ->
      table = columns |> names() |> Enum.zip(Enum.zip_with(chunk, & &1))
      {:ok, array} = Array.from_columns(table, schema: columns)
      :ok = Writer.append(writer, array)
    end)

    {:ok, _} = Writer.finish(writer)
    {:ok, file} = Vortex.open(path)
    {:ok, table} = Vortex.group_by(file, ["m"], @stats)
    {:ok, found} = Array.to_rows(table)
    Vortex.close(file)
    wanted = Map.new(data, fn {schema, rows} -> {schema.id, stats(rows)} end)

    true =
      wanted ==
        Map.new(found, fn row ->
          {row["m"], for({k, _} <- @stats, into: %{}, do: {k, row["#{k}"]})}
        end)

    {:ok, _} = Disk.sha256(path)
    :ok = Disk.sync_dir(@disk, root)

    Map.new(data, fn {schema, _} ->
      at = Enum.find_index(places(schema, most, types), &(&1 == 0))
      {schema.id, {path, schema.id, columns |> names() |> Enum.at(4 + at)}}
    end)
  end

  defp places(schema, most, types) do
    Enum.flat_map(types, fn type ->
      own = for {{_, ^type}, n} <- Enum.with_index(schema.fields), do: n
      own ++ List.duplicate(nil, most[type] - length(own))
    end)
  end

  defp files(root, data, at_once) do
    :ok = Disk.mkdir(@disk, Path.join(root, "tmp"))
    :ok = Disk.mkdir(@disk, Layout.job(root, "job"))

    staged =
      each(data, at_once, fn {schema, rows} ->
        chunks = Enum.chunk_every(rows, 8192)
        {:ok, segment, path} = Segment.stage(@disk, root, "job", <<0::128>>, schema, @day, chunks)
        true = segment.rows == length(rows)
        {schema.id, path}
      end)

    each(staged, at_once, fn {id, path} ->
      dir = Path.join(root, "m#{id}")
      :ok = Disk.mkdir(@disk, dir)
      :ok = Disk.link(@disk, path, Path.join(dir, "file"))
      :ok = Disk.sync_dir(@disk, dir)
      {id, Path.join(dir, "file")}
    end)
    |> Map.new()
  end

  # Fresh data of one measurement: the points of a host in ten minutes, and means by minute.
  def read(kind, place, field, what) do
    {file, field, own} = open(place, field)
    from = @day * 86_400_000_000
    ts = Expr.col("ts_us")
    tag = if own == [], do: "tag:host", else: "tag0"

    result =
      case what do
        :points ->
          filter = [Expr.lt(ts, from + 600_000_000), Expr.eq(Expr.col(tag), "server-1")]

          {:ok, batch} =
            file
            |> Vortex.filter(Expr.all_of(own ++ filter))
            |> Vortex.select(["ts_us", "seq", field])
            |> Vortex.collect()

          {:ok, columns} = Array.to_columns(batch)
          Enum.zip([columns["ts_us"], columns["seq"], columns[field]])

        :means ->
          filter = Expr.all_of(own ++ [Expr.gte(ts, from)])
          keys = [{"w", Expr.divide(ts, 60_000_000)}, {"t", Expr.col(tag)}]

          {:ok, table} =
            file
            |> Vortex.filter(filter)
            |> Vortex.group_by(keys, s: {:sum, field}, n: {:count, field})

          {:ok, rows} = Array.to_rows(table)
          rows |> Enum.map(&{&1["w"], &1["t"], &1["n"], round(&1["s"] * 100)}) |> Enum.sort()
      end

    Vortex.close(file)
    _ = kind
    result
  end

  # Three flushes of one day become one, read and written in the same layout. Then what opening a
  # database does with every file: it looks whether the file is there, with its size.
  def merge(m, base) do
    data = data(m)
    third = div(div(@rows, m), 3)

    parts =
      for n <- 0..2,
          do: Enum.map(data, fn {s, rows} -> {s, Enum.slice(rows, n * third, third)} end)

    for kind <- [:today, :parallel, :packed], not (m >= 1000 and kind == :today) do
      sources =
        for {part, n} <- Enum.with_index(parts) do
          root = Path.join(base, "merge-#{m}-#{kind}-#{n}")
          File.mkdir_p!(root)
          flush(kind, root, part)
        end

      times =
        for round <- 1..if(m >= 1000, do: 1, else: 3) do
          root = Path.join(base, "merged-#{m}-#{kind}-#{round}")
          File.mkdir_p!(root)

          {us, _} =
            :timer.tc(fn ->
              merged =
                each(data, if(kind == :today, do: 1, else: 8), fn {schema, _} ->
                  {schema, sources |> Enum.flat_map(&all(&1[schema.id], schema)) |> Enum.sort()}
                end)

              true = merged == Enum.map(data, fn {s, rows} -> {s, Enum.take(rows, 3 * third)} end)
              flush(kind, root, merged)
            end)

          us
        end

      paths =
        sources
        |> Enum.flat_map(&Map.values/1)
        |> Enum.map(&if(is_tuple(&1), do: elem(&1, 0), else: &1))
        |> Enum.uniq()

      {look, _} = :timer.tc(fn -> Enum.each(paths, &File.lstat!/1) end)
      IO.puts("| #{m} | #{kind} | #{ms(median(times))} | #{length(paths)} | #{ms(look)} |")
    end
  end

  defp all(place, schema) do
    {file, _, _} = open(place, "")
    {:ok, batch} = Vortex.collect(file)
    {:ok, columns} = Array.to_columns(batch)
    Vortex.close(file)
    fields = Enum.zip(for {name, _} <- schema.fields, do: columns["field:" <> name])
    keys = Enum.zip(columns["ts_us"], columns["seq"])
    Enum.zip([keys, Enum.zip([columns["tag:host"]]), fields])
  end

  defp open({path, at, size}, field) when is_integer(size) do
    {:ok, io} = :file.open(path, [:raw, :binary, :read])
    {:ok, bytes} = :file.pread(io, at, size)
    :file.close(io)
    {:ok, file} = Vortex.open({:binary, bytes})
    {file, "field:" <> field, []}
  end

  defp open({path, id, column}, _) do
    {:ok, file} = Vortex.open(path)
    {file, column, [Expr.eq(Expr.col("m"), id)]}
  end

  defp open(path, field) do
    {:ok, file} = Vortex.open(path)
    {file, "field:" <> field, []}
  end

  def names(columns), do: Enum.map(columns, &elem(&1, 0))

  defp values(rows) do
    rows
    |> Enum.map(fn {{time, seq}, tags, fields} ->
      [time, seq | Tuple.to_list(tags) ++ Tuple.to_list(fields)]
    end)
    |> Enum.zip_with(& &1)
  end

  defp stats(rows) do
    {times, seqs} = rows |> Enum.map(&elem(&1, 0)) |> Enum.unzip()
    {min_ts, max_ts} = Enum.min_max(times)
    {min_seq, max_seq} = Enum.min_max(seqs)
    %{rows: length(rows), min_ts: min_ts, max_ts: max_ts, min_seq: min_seq, max_seq: max_seq}
  end

  defp each(items, 1, fun), do: Enum.map(items, fun)

  defp each(items, at_once, fun) do
    items
    |> Task.async_stream(fun, max_concurrency: at_once, timeout: :infinity)
    |> Enum.map(fn {:ok, result} -> result end)
  end

  def median(list), do: list |> Enum.sort() |> Enum.at(div(length(list), 2))
  def ms(us), do: Float.round(us / 1000, 1)

  def run(m, base) do
    data = data(m)
    kinds = [:today, :parallel, :packed, :shared]
    rounds = if m >= 1000, do: 2, else: 5

    results =
      for round <- 1..rounds, kind <- kinds, not (m >= 1000 and kind == :today and round > 1) do
        root = Path.join(base, "#{m}-#{kind}-#{round}")
        File.mkdir_p!(root)
        :erlang.garbage_collect()
        {us, places} = :timer.tc(fn -> flush(kind, root, data) end)
        File.rm_rf!(Path.join(root, "tmp"))
        files = root |> Path.join("**") |> Path.wildcard() |> Enum.filter(&File.regular?/1)
        bytes = files |> Enum.map(&File.stat!(&1).size) |> Enum.sum()
        {kind, us, length(files), bytes, places}
      end

    # Every layout must give the same answers.
    asked = data |> Enum.map(&elem(&1, 0)) |> Enum.take_random(20)
    placed = Map.new(results, fn {kind, _, _, _, places} -> {kind, places} end)

    reads =
      for what <- [:points, :means], into: %{} do
        times =
          for schema <- asked, reduce: %{} do
            times ->
              {field, _} = hd(schema.fields)

              answers =
                for kind <- kinds do
                  _ = read(kind, placed[kind][schema.id], field, what)

                  {us, answer} =
                    :timer.tc(fn -> read(kind, placed[kind][schema.id], field, what) end)

                  {kind, us, answer}
                end

              [_] = answers |> Enum.map(&elem(&1, 2)) |> Enum.uniq()

              Enum.reduce(answers, times, fn {k, us, _}, t ->
                Map.update(t, k, [us], &[us | &1])
              end)
          end

        {what, times}
      end

    for kind <- kinds do
      mine = Enum.filter(results, &(elem(&1, 0) == kind))
      times = Enum.map(mine, &elem(&1, 1))
      {_, _, files, bytes, _} = hd(mine)

      IO.puts(
        "| #{m} | #{kind} | #{ms(median(times))} (#{ms(Enum.min(times))}-#{ms(Enum.max(times))}) | #{files} | " <>
          "#{Float.round(bytes / @rows, 1)} | #{ms(median(reads.points[kind]))} | #{ms(median(reads.means[kind]))} |"
      )
    end
  end
end

base = Path.expand("tmp/packed-#{System.pid()}", __DIR__)
File.mkdir_p!(base)
{merge?, sizes} = {"--merge" in System.argv(), System.argv() -- ["--merge"]}
sizes = Enum.map(if(sizes == [], do: ~w(1 10 100 1000), else: sizes), &String.to_integer/1)

if merge? do
  IO.puts(
    "| Measurements | Layout | Merging three flushes, ms | Files before | Looking at them, ms |"
  )

  IO.puts("| --- | --- | --- | --- | --- |")
else
  IO.puts(
    "| Measurements | Layout | Flush, ms (range) | Files | Bytes/point | One host, ms | Means, ms |"
  )

  IO.puts("| --- | --- | --- | --- | --- | --- | --- |")
end

try do
  for m <- sizes, do: if(merge?, do: Packed.merge(m, base), else: Packed.run(m, base))
after
  File.rm_rf!(base)
end

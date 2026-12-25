defmodule TempoDB.PackTest do
  use ExUnit.Case, async: true

  alias TempoDB.{Pack, Schema, Segment}
  alias TempoDB.Storage.Disk
  alias TempoDB.Storage.Vortex, as: Adapter

  @moduletag :tmp_dir

  @database <<1..16//1 |> Enum.to_list() |> :binary.list_to_bin()::binary>>
  @id String.duplicate("ab", 16)

  # Computed by another implementation, with Python's struct, zlib and hashlib.
  @header "544d504f50414b310102030405060708090a0b0c0d0e0f10ababababababababababababababababf0b3786f"
  @index "00000002" <>
           "000000000000002c" <>
           "0101010101010101010101010101010100000001ffffffff000000010000000000000002" <>
           "00000000000000037692c3ad3540bb803c020b3aee66cd8887123234ea0c6e7143c0add73ff431ed" <>
           "fffffffffffffffbffffffffffffffff00000000000000010000000000000003" <>
           "000000000000000000000000" <>
           "00010002000000016100000002c3a9" <>
           "000000000000002f" <>
           "0202020202020202020202020202020200000002ffffffff000000030000000000000001" <>
           "00000000000000058b5b9db0c13db24256c829aa364aa90c6d2eba318b9232a4ab9313b954d3555f" <>
           "fffffffffffffff9fffffffffffffff900000000000000020000000000000002" <>
           "000000000000000000000000" <> "0002ffff0000"

  defp hex(bytes), do: Base.encode16(bytes, case: :lower)
  defp sha(bytes), do: :crypto.hash(:sha256, bytes)

  defp table(n, data, changes \\ %{}) do
    segment = %Segment{
      id: String.duplicate("0#{n}", 16),
      measurement_id: n,
      day: -1,
      schema_version: 1,
      rows: 2,
      bytes: byte_size(data),
      sha256: sha(data),
      min_ts: -5,
      max_ts: -1,
      min_seq: 1,
      max_seq: 3,
      tag_sets: [["a", "é"]]
    }

    {Map.merge(segment, changes), data}
  end

  defp two do
    second = %{schema_version: 3, rows: 1, min_ts: -7, max_ts: -7, min_seq: 2, max_seq: 2}
    [table(1, "one"), table(2, "three", Map.put(second, :tag_sets, [nil, []]))]
  end

  defp write(path, tables, disk \\ %Disk{}) do
    with {:ok, pack} <- Pack.create(disk, path, @database, @id, -1) do
      Enum.reduce_while(tables, {:ok, pack}, fn {segment, bytes}, {:ok, pack} ->
        case Pack.append(pack, segment, bytes) do
          {:ok, pack} -> {:cont, {:ok, pack}}
          error -> {:halt, error}
        end
      end)
      |> case do
        {:ok, pack} -> Pack.finish(pack)
        error -> error
      end
    end
  end

  test "golden bytes", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    assert {:ok, pack, tables} = write(path, two())

    ending =
      "0000000000000034" <>
        "00000119" <>
        "d4e3b1612bcb8a6f40b634795d8a04ecbbec7796b51fb23c233353f92bdfd7f7" <> "544d504f50414b45"

    assert hex(File.read!(path)) == @header <> hex("onethree") <> @index <> ending

    assert pack == %Pack{
             id: @id,
             day: -1,
             bytes: 44 + 8 + 281 + 52,
             index_offset: 52,
             index_bytes: 281,
             index_sha256: @index |> Base.decode16!(case: :lower) |> sha(),
             tables: 2,
             dropped: []
           }

    assert [one, three] = tables
    assert {one.pack, one.offset} == {@id, 44}
    assert {three.pack, three.offset} == {@id, 47}
    assert Enum.map(tables, &%{&1 | pack: nil, offset: 0}) == Enum.map(two(), &elem(&1, 0))
  end

  test "is read with the entry of the manifest, or by its end", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    {:ok, pack, tables} = write(path, two())

    assert Pack.load(path, @database, pack) == {:ok, tables}
    assert Pack.find(path) == {:ok, {@database, pack}}
    assert Enum.map(tables, &Pack.read(path, &1)) == [{:ok, "one"}, {:ok, "three"}]
    assert Pack.check(path, tables) == :ok
  end

  test "leaves out dropped tables", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    {:ok, pack, [one, three]} = write(path, two())
    assert Pack.load(path, @database, %{pack | dropped: [one.offset]}) == {:ok, [three]}
    # What is dropped must have been there.
    assert {:error, {:corrupt_segment, %{reason: :inconsistent}}} =
             Pack.load(path, @database, %{pack | dropped: [one.offset + 1]})
  end

  test "any changed byte is found", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    {:ok, pack, _} = write(path, two())
    bytes = File.read!(path)
    changed = Path.join(dir, "b.pack")

    for at <- 0..(byte_size(bytes) - 1) do
      before = binary_part(bytes, 0, at)
      rest = binary_part(bytes, at + 1, byte_size(bytes) - at - 1)
      File.write!(changed, [before, Bitwise.bxor(:binary.at(bytes, at), 1), rest])

      # By the manifest, which has no use for the end.
      if at < pack.index_offset + pack.index_bytes do
        result =
          with {:ok, tables} <- Pack.load(changed, @database, pack),
               do: Pack.check(changed, tables)

        assert {:error, {:corrupt_segment, %{path: ^changed}}} = result, "byte #{at}"
      end

      # On its own.
      result =
        with {:ok, {@database, pack}} <- Pack.find(changed),
             {:ok, tables} <- Pack.load(changed, @database, pack),
             do: Pack.check(changed, tables)

      assert {:error, {:corrupt_segment, %{path: ^changed}}} = result, "byte #{at}"
    end
  end

  test "a cut-off, longer or missing file is found", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    {:ok, pack, _} = write(path, two())
    bytes = File.read!(path)

    for size <- 0..(byte_size(bytes) - 1) do
      File.write!(path, binary_part(bytes, 0, size))
      assert {:error, {:corrupt_segment, _}} = Pack.load(path, @database, pack)
      assert {:error, {:corrupt_segment, _}} = Pack.find(path)
    end

    File.write!(path, bytes <> "x")
    assert {:error, {:corrupt_segment, _}} = Pack.load(path, @database, pack)
    assert {:error, {:corrupt_segment, _}} = Pack.find(path)

    File.rm!(path)
    assert {:error, {:corrupt_segment, %{reason: :enoent}}} = Pack.load(path, @database, pack)
  end

  test "belongs to one database", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    {:ok, pack, _} = write(path, two())
    assert {:error, {:corrupt_segment, _}} = Pack.load(path, <<0::128>>, pack)

    assert Pack.owner(path) == {:ok, {@database, @id}}
    File.write!(path, "something else that is long enough for the header of a pack")
    assert {:error, _} = Pack.owner(path)
  end

  test "an index that contradicts itself is refused", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    {one, data} = table(1, "one")

    for {name, tables} <- [
          other_day: [{%{one | day: 0}, data}],
          same_table_twice: [{one, data}, {one, data}],
          same_measurement: [{one, data}, {%{one | id: String.duplicate("09", 16)}, data}],
          points_and_rollups: [{one, data}, table(2, "two", %{rollup_id: 1, covered: 1})],
          nothing: []
        ] do
      assert {:error, {:corrupt_segment, %{reason: :inconsistent}}} = write(path, tables),
             "#{name}"

      File.rm(path)
    end
  end

  test "bytes that are not those of the table are refused", %{tmp_dir: dir} do
    {one, _} = table(1, "one")
    path = Path.join(dir, "a.pack")
    assert {:error, {:corrupt_segment, %{reason: :checksum}}} = write(path, [{one, "two"}])
  end

  test "never replaces a file, and passes on what the disk says", %{tmp_dir: dir} do
    path = Path.join(dir, "a.pack")
    File.write!(path, "mine")
    assert {:error, {:io, %{reason: :eexist}}} = write(path, two())
    assert File.read!(path) == "mine"

    for step <- [:append, :sync] do
      disk = %Disk{
        hook: fn operation, _ -> if operation == step, do: {:error, :enospc}, else: :ok end
      }

      assert {:error, {:io, %{reason: :enospc}}} =
               write(Path.join(dir, "#{step}.pack"), two(), disk)
    end
  end

  test "real tables are built in memory and read from the pack", %{tmp_dir: dir} do
    schemas =
      for n <- 1..3 do
        %Schema{
          id: n,
          version: 1,
          measurement: "m#{n}",
          tags: ["host"],
          fields: [{"value#{n}", Enum.at([:float64, :int64, :string], n - 1)}]
        }
      end

    # More than one chunk, so that a table is put together from several.
    rows = fn n ->
      for i <- 1..100 do
        value = Enum.at([i / 4, i * n, "é#{i}"], n - 1)
        {{i * 1000, i * n}, {if(rem(i, 7) > 0, do: "h#{rem(i, 3)}")}, {value}}
      end
    end

    built =
      for schema <- schemas do
        chunks = Enum.chunk_every(rows.(schema.id), 30)
        assert {:ok, segment, bytes} = Segment.build(schema, 0, chunks)

        assert %{rows: 100, min_ts: 1000, max_ts: 100_000, tag_sets: [["h0", "h1", "h2"]]} =
                 segment

        assert {segment.bytes, segment.sha256} == {byte_size(bytes), sha(bytes)}
        {segment, bytes}
      end

    path = Path.join(dir, "a.pack")
    {:ok, writer} = Pack.create(%Disk{}, path, @database, @id, 0)

    writer =
      Enum.reduce(built, writer, fn {segment, bytes}, writer ->
        {:ok, writer} = Pack.append(writer, segment, bytes)
        writer
      end)

    {:ok, _, tables} = Pack.finish(writer)

    for {schema, table} <- Enum.zip(schemas, tables) do
      {:ok, bytes} = Pack.read(path, table)
      {:ok, file} = Adapter.open({:binary, bytes}, schema)
      [{field, _}] = schema.fields
      view = %{tags: [{"host", 0}], fields: [{field, 0}]}
      filter = %{from: 0, to: 1_000_000, tags: [], after_seq: 0}
      {:ok, cursor} = Adapter.cursor(file, filter, view, 1000)
      {:ok, batch} = Adapter.next(cursor)
      assert Adapter.rows(batch, view) == {:ok, rows.(schema.id)}
      Adapter.close(cursor)
      Adapter.close(file)
    end

    assert {:error, {:vortex, details}} = Adapter.describe({:binary, "nothing"}, hd(schemas))
    refute Map.has_key?(details, :path)
  end
end

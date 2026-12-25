defmodule TempoDB.StorageFormatTest do
  @moduledoc "Golden bytes. A change here needs a new storage version."
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TempoDB.{Pack, Rollup, Schema, Segment}
  alias TempoDB.Storage.{Disk, Layout, Manifest, WAL}

  @moduletag :tmp_dir

  @id <<1..16//1 |> Enum.to_list() |> :binary.list_to_bin()::binary>>
  @schema %Schema{
    id: 1,
    measurement: "cpu",
    version: 1,
    tags: ["h"],
    fields: [{"b", :boolean}, {"f", :float64}, {"i", :int64}, {"s", :string}]
  }
  @second %{@schema | version: 2, tags: ["h", "a"], fields: @schema.fields ++ [{"c", :int64}]}
  @rows [
    {1, {{-1, 1}, {"é"}, {true, -0.0, -2, "x"}}},
    {1, {{2, 2}, {""}, {nil, nil, nil, nil}}}
  ]

  # Checksums were computed by another implementation, Python's zlib and hashlib.
  @frame "5450463100000066000000000000000100000002bd914dfb"

  test "log header", %{tmp_dir: dir} do
    File.mkdir_p!(Path.join(dir, "wal"))
    File.mkdir_p!(Path.join(dir, "tmp"))
    {:ok, wal} = WAL.create(%Disk{}, dir, @id, 7)
    WAL.close(wal)

    assert File.read!(Path.join(dir, "wal/00000000000000000007.log"))
           |> Base.encode16(case: :lower) ==
             "544d504f57414c32" <>
               "0102030405060708090a0b0c0d0e0f10" <> "0000000000000007" <> "e4210705"
  end

  test "log frame" do
    bytes = 1 |> WAL.frame([@schema], @rows) |> IO.iodata_to_binary()

    payload =
      "0001" <>
        "0000000100000001" <>
        "0003637075" <>
        "0001" <>
        "000168" <>
        "0004" <>
        "00016204" <>
        "00016602" <>
        "00016901" <>
        "00017303" <>
        "00000001ffffffffffffffff" <>
        "00000002c3a9" <>
        "0101" <>
        "018000000000000000" <>
        "01fffffffffffffffe" <>
        "010000000178" <>
        "000000010000000000000002" <> "00000000" <> "00000000"

    assert Base.encode16(bytes, case: :lower) == @frame <> payload <> "7f3eb4d3"

    frame = %{
      payload: Base.decode16!(payload, case: :lower),
      first_seq: 1,
      rows: 2,
      path: "p",
      at: 0
    }

    assert {:ok, {[schema], rows}} = WAL.decode(frame, %{})
    assert schema == @schema
    assert rows === @rows

    # Every shorter payload is refused, and so is a longer one.
    for size <- 0..(byte_size(frame.payload) - 1) do
      cut = %{frame | payload: binary_part(frame.payload, 0, size)}
      assert {:error, {:corrupt_wal, _}} = WAL.decode(cut, %{})
    end

    assert {:error, {:corrupt_wal, _}} =
             WAL.decode(%{frame | payload: frame.payload <> <<0>>}, %{})
  end

  test "rows of any schema come back from the log, and damage is refused" do
    text = string(:utf8, max_length: 20)

    value = fn
      :boolean -> boolean()
      :float64 -> float()
      :int64 -> integer(-0x8000000000000000..0x7FFFFFFFFFFFFFFF)
      :string -> text
    end

    types =
      list_of(member_of([:boolean, :float64, :int64, :string]), min_length: 1, max_length: 5)

    shapes = list_of({integer(0..4), types}, min_length: 1, max_length: 3)

    check all(
            shapes <- shapes,
            schemas = schemas(shapes),
            rows <-
              list_of(
                bind(member_of(schemas), fn schema ->
                  tags = List.duplicate(one_of([nil, text]), length(schema.tags))
                  fields = for {_, type} <- schema.fields, do: one_of([nil, value.(type)])

                  {constant(schema.id), integer(-1_000_000..1_000_000), fixed_list(tags),
                   fixed_list(fields)}
                end),
                min_length: 1,
                max_length: 10
              )
          ) do
      rows =
        for {{id, time, tags, fields}, seq} <- Enum.with_index(rows, 7),
            do: {id, {{time, seq}, List.to_tuple(tags), List.to_tuple(fields)}}

      [_, payload, _] = WAL.frame(7, [], rows)
      frame = %{payload: payload, first_seq: 7, rows: length(rows), path: "p", at: 0}
      known = Map.new(schemas, &{&1.id, &1})
      assert {:ok, {[], decoded}} = WAL.decode(frame, known)
      assert decoded === rows

      for changed <- [
            %{frame | payload: binary_part(payload, 0, byte_size(payload) - 1)},
            %{frame | payload: payload <> <<0>>},
            %{frame | rows: frame.rows + 1},
            %{frame | rows: frame.rows - 1}
          ] do
        assert {:error, {:corrupt_wal, _}} = WAL.decode(changed, known)
      end
    end
  end

  test "values in the log that cannot be are named" do
    decode = fn values ->
      payload = <<0::16, 1::32, 5::64, values::binary>>
      frame = %{payload: payload, first_seq: 1, rows: 1, path: "p", at: 0}
      WAL.decode(frame, %{1 => @schema})
    end

    good = <<1::32, "h", 1, 1, 1, 1.5::float-64, 1, 7::64, 1, 1::32, "s">>
    assert {:ok, {[], [{1, {{5, 1}, {"h"}, {true, 1.5, 7, "s"}}}]}} = decode.(good)

    for {values, reason} <- [
          {<<1::32, 0xFF, 0, 0, 0, 0>>, :string},
          {<<9::32, "h", 0, 0, 0, 0>>, :string},
          {<<1::32, "h", 1, 2, 0, 0, 0>>, :value},
          {<<1::32, "h", 2, 0, 0, 0>>, :value},
          # Not a number.
          {<<1::32, "h", 0, 1, 0x7FF8000000000000::64, 0, 0>>, :value},
          {<<1::32, "h", 0, 0, 1, 7::32>>, :value},
          {<<1::32, "h", 0, 0, 0, 1, 1::32, 0xFF>>, :string},
          {<<1::32, "h", 0, 0, 0, 1, 2::32, "s">>, :string}
        ] do
      assert {:error, {:corrupt_wal, %{reason: {:payload, ^reason}}}} = decode.(values)
    end
  end

  defp schemas(shapes) do
    for {{tags, types}, id} <- Enum.with_index(shapes, 1) do
      %Schema{
        id: id,
        measurement: "m#{id}",
        version: 1,
        tags: Enum.map(1..tags//1, &"t#{&1}"),
        fields: types |> Enum.with_index() |> Enum.map(fn {type, n} -> {"f#{n}", type} end)
      }
    end
  end

  defp manifest do
    segment = %Segment{
      id: String.duplicate("ab", 16),
      measurement_id: 1,
      day: -1,
      schema_version: 1,
      rows: 1,
      bytes: 100,
      sha256: :binary.copy(<<7>>, 32),
      min_ts: -1,
      max_ts: -1,
      min_seq: 1,
      max_seq: 1,
      tag_sets: [["", "é"]]
    }

    summary = %{
      segment
      | id: String.duplicate("cd", 16),
        schema_version: 2,
        rows: 3,
        sha256: :binary.copy(<<8>>, 32),
        min_ts: -300_000_000,
        max_ts: -300_000_000,
        max_seq: 3,
        rollup_id: 4,
        covered: 2,
        tag_sets: [nil, []]
    }

    %Manifest{
      database_id: @id,
      generation: 2,
      checkpoint: 2,
      next_measurement_id: 2,
      schemas: [@schema, @second],
      segments: [segment, summary],
      packs: [
        %Pack{
          id: String.duplicate("ef", 16),
          day: -1,
          bytes: 1000,
          index_offset: 600,
          index_bytes: 348,
          index_sha256: :binary.copy(<<9>>, 32),
          tables: 3,
          dropped: [44, 300]
        }
      ],
      floors: %{1 => -5},
      next_rollup_id: 5,
      rollups: [%Rollup{id: 4, measurement_id: 1, window: 300_000_000, floor: -600_000_000}]
    }
  end

  test "manifest" do
    bytes = Manifest.encode(manifest())

    assert :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower) ==
             "22f129a0dcd24d44bdb1080734124dce852f1deb850d84c4214fd7f010b28a83"

    assert Manifest.decode(bytes) == {:ok, manifest()}

    # Any changed byte is noticed.
    for at <- 0..(byte_size(bytes) - 1) do
      {head, <<byte, rest::binary>>} = :erlang.split_binary(bytes, at)
      assert {:error, _} = Manifest.decode(<<head::binary, Bitwise.bxor(byte, 1), rest::binary>>)
    end
  end

  test "a frame that adds columns has them in all its rows" do
    frame = WAL.frame(5, [@second], [{1, {{3, 5}, {"", nil}, {nil, nil, nil, nil, 9}}}])
    bytes = IO.iodata_to_binary(frame)

    assert :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower) ==
             "607b497c5c774b2d12c47b10ee84bf5a394d38783f9bcc77e22becc623a4ecdb"

    short = WAL.frame(5, [@second], [{1, {{3, 5}, {""}, {nil, nil, nil, nil}}}])
    payload = short |> Enum.at(1)
    frame = %{payload: payload, first_seq: 5, rows: 1, path: "p", at: 0}

    assert {:ok, {[@second], [{1, {{3, 5}, {"", nil}, {nil, nil, nil, nil, nil}}}]}} =
             WAL.decode(frame, %{1 => @schema})

    # It does not follow nothing, nor itself.
    assert {:error, {:corrupt_wal, _}} = WAL.decode(frame, %{})
    assert {:error, {:corrupt_wal, _}} = WAL.decode(frame, %{1 => @second})
  end

  test "a manifest that contradicts itself is refused, even with a good checksum" do
    [segment, summary] = manifest().segments
    [rollup] = manifest().rollups
    [pack] = manifest().packs

    for changed <- [
          %{manifest() | packs: [pack, pack]},
          # Nothing would be left of it, and offsets are in order.
          %{manifest() | packs: [%{pack | tables: 2}]},
          %{manifest() | packs: [%{pack | dropped: [300, 44]}]},
          %{manifest() | packs: [%{pack | dropped: [44, 44]}]},
          %{manifest() | next_measurement_id: 1},
          %{manifest() | checkpoint: 0},
          %{manifest() | schemas: []},
          %{manifest() | schemas: [@second]},
          %{manifest() | schemas: [@second, @schema]},
          %{manifest() | schemas: [@schema, %{@second | fields: tl(@second.fields)}]},
          %{manifest() | floors: %{2 => 0}},
          %{manifest() | rollups: []},
          %{manifest() | rollups: [rollup, rollup]},
          %{manifest() | rollups: [%{rollup | window: 7}]},
          %{manifest() | next_rollup_id: 4},
          %{manifest() | segments: [summary, %{summary | id: segment.id}]},
          %{manifest() | segments: [%{summary | covered: 3}]},
          %{manifest() | segments: [%{segment | covered: 1}]},
          %{manifest() | segments: [segment, segment]},
          %{manifest() | segments: [%{segment | day: 0}]},
          %{manifest() | segments: [%{segment | rows: 0}]}
        ] do
      assert {:error, :inconsistent} = changed |> Manifest.encode() |> Manifest.decode()
    end
  end

  describe "tables in packs" do
    # A database with one file and one pack, whose tables are not real Vortex files.
    setup %{tmp_dir: dir} do
      [segment, _] = manifest().segments
      disk = %Disk{}
      for name <- Layout.directories(), do: File.mkdir_p!(Path.join(dir, name))
      id = String.duplicate("ef", 16)
      File.mkdir_p!(Path.dirname(Layout.pack(dir, %{id: id, day: -1})))
      {:ok, writer} = Pack.create(disk, Layout.pack(dir, %{id: id, day: -1}), @id, id, -1)
      other = %{@schema | id: 2, measurement: "memory"}

      writer =
        for {schema, data} <- [{@schema, "one"}, {other, "three"}], reduce: writer do
          writer ->
            table = %{
              segment
              | id: String.duplicate("0#{schema.id}", 16),
                measurement_id: schema.id,
                bytes: byte_size(data),
                sha256: :crypto.hash(:sha256, data)
            }

            {:ok, writer} = Pack.append(writer, table, data)
            writer
        end

      {:ok, pack, tables} = Pack.finish(writer)

      manifest = %{
        manifest()
        | schemas: [@schema, other],
          next_measurement_id: 3,
          segments: [segment | tables],
          packs: [pack],
          rollups: []
      }

      %{disk: disk, manifest: manifest, segment: segment, tables: tables, pack: pack}
    end

    test "are not in the manifest, and come back when it is loaded", %{tmp_dir: dir} = c do
      %{manifest: manifest, segment: segment} = c
      assert {:ok, %{segments: [^segment]}} = manifest |> Manifest.encode() |> Manifest.decode()
      :ok = Manifest.commit(c.disk, dir, manifest)
      assert Manifest.load(dir) == {:ok, manifest}
    end

    test "are dropped one by one, and then the pack goes", %{tmp_dir: dir} = c do
      %{manifest: manifest, segment: segment, tables: [one, two], pack: pack} = c

      # A file has no place in a pack.
      assert Manifest.settle(manifest, %{manifest | segments: [one, two]}) ==
               {%{manifest | segments: [one, two]}, [segment], []}

      assert {next, [^one], []} =
               Manifest.settle(manifest, %{manifest | segments: [segment, two]})

      assert next.segments == [segment, two]
      assert next.packs == [%{pack | dropped: [one.offset]}]
      :ok = Manifest.commit(c.disk, dir, next)
      assert Manifest.load(dir) == {:ok, next}

      assert {last, [^two], [%{id: id}]} = Manifest.settle(next, %{next | segments: [segment]})
      assert id == pack.id
      assert {last.segments, last.packs} == {[segment], []}
    end

    test "must fit to the rest of the manifest", %{tmp_dir: dir} = c do
      %{manifest: manifest, tables: [one | _]} = c

      for changed <- [
            %{manifest | schemas: [@schema]},
            %{manifest | checkpoint: 0},
            %{manifest | segments: [%{one | pack: nil, offset: 0} | manifest.segments]}
          ] do
        :ok = Manifest.commit(c.disk, dir, changed)
        assert {:error, {:corrupt_root, %{reason: :inconsistent}}} = Manifest.load(dir)
      end
    end

    test "a damaged pack is named, and the rest can still be read", %{tmp_dir: dir} = c do
      %{manifest: manifest, segment: segment, pack: pack} = c
      :ok = Manifest.commit(c.disk, dir, manifest)
      path = Layout.pack(dir, pack)
      File.write!(path, binary_part(File.read!(path), 0, pack.bytes - 1))

      problem =
        {:corrupt_segment, %{path: path, segment: pack.id, reason: {:size, pack.bytes - 1}}}

      assert Manifest.load(dir) == {:error, problem}
      without = %{manifest | segments: [segment], packs: []}
      assert Manifest.load_whole(dir) == {:ok, without, [{pack, problem}]}
    end
  end

  test "paths and days" do
    segment = %{id: "x", measurement_id: 3, day: -1, rollup_id: 0}
    assert Layout.segment("/r", segment) == "/r/segments/m000003/1969-12-31/x.vortex"
    summary = %{segment | rollup_id: 7}
    assert Layout.segment("/r", summary) == "/r/rollups/r000007/1969-12-31/x.vortex"
    packed = Map.put(segment, :pack, "p")
    assert Layout.segment("/r", packed) == "/r/packs/1969-12-31/p.pack"
    assert Layout.pack("/r", %{id: "p", day: -1}) == "/r/packs/1969-12-31/p.pack"
    assert Segment.day(-1) == -1
    assert Segment.day(0) == 0
    assert Segment.day(86_400_000_000 - 1) == 0
    assert Segment.day_range(-1) == {-86_400_000_000, 0}
    assert Layout.number("000000000012.manifest", "manifest") == 12
    assert Layout.number("12.manifest.tmp", "manifest") == nil
  end

  test "mount points" do
    table = """
    1 0 8:1 / / rw - ext4 /dev/a rw
    2 1 0:5 / /data rw shared:1 - nfs4 host:/x rw
    3 1 0:6 / /data/my\\040disk rw - xfs /dev/b rw
    """

    assert Layout.mounted(table, "/home") == "ext4"
    assert Layout.mounted(table, "/database") == "ext4"
    assert Layout.mounted(table, "/data/x") == "nfs4"
    assert Layout.mounted(table, "/data/my disk/x") == "xfs"
  end
end

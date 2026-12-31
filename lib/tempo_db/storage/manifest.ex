defmodule TempoDB.Storage.Manifest do
  @moduledoc false
  # The complete committed state: schemas, live segments, and the checkpoint. CURRENT names the
  # one manifest that counts. See docs/storage-format.md.

  alias TempoDB.{Pack, Parallel, Rollup, Schema, Segment}
  alias TempoDB.Storage.{Codec, Disk, Layout}

  @magic "TMPOMAN3"
  @current_magic "TMPOCUR1"
  @max_bytes 256 * 1024 * 1024
  # Packs whose index is read at once.
  @at_once 8

  @enforce_keys [:database_id, :generation]
  defstruct [
    :database_id,
    :generation,
    # Every point up to this sequence number is in a segment. It never goes down.
    checkpoint: 0,
    next_measurement_id: 1,
    # Every version of every schema, in order.
    schemas: [],
    # All tables with points and rollups that count. Those in packs have `pack` set. They are not in the
    # encoded manifest, but in the index of their pack.
    segments: [],
    packs: [],
    # By measurement ID: earlier points have expired for good, also when the clock goes back or
    # the option changes.
    floors: %{},
    next_rollup_id: 1,
    rollups: []
  ]

  @type t :: %__MODULE__{}

  @doc "The size of all files with tables."
  def bytes(manifest) do
    files = Enum.filter(manifest.segments, &(&1.pack == nil))
    (files ++ manifest.packs) |> Enum.map(& &1.bytes) |> Enum.sum()
  end

  @doc "The newest schemas by measurement ID."
  def current_schemas(manifest), do: Map.new(manifest.schemas, &{&1.id, &1})

  def encode(%__MODULE__{} = manifest) do
    files = Enum.filter(manifest.segments, &(&1.pack == nil))

    body = [
      manifest.database_id,
      <<manifest.generation::64, manifest.checkpoint::64, manifest.next_measurement_id::32>>,
      <<length(manifest.schemas)::32>>,
      Enum.map(manifest.schemas, &Codec.schema/1),
      <<length(files)::32>>,
      Enum.map(files, &Codec.segment/1),
      <<length(manifest.packs)::32>>,
      Enum.map(manifest.packs, &pack/1),
      <<map_size(manifest.floors)::32>>,
      for({id, floor} <- Enum.sort(manifest.floors), do: <<id::32, floor::signed-64>>),
      <<manifest.next_rollup_id::32, length(manifest.rollups)::32>>,
      for(
        r <- manifest.rollups,
        do: <<r.id::32, r.measurement_id::32, r.window::64, r.floor::signed-64>>
      )
    ]

    head = [@magic, <<IO.iodata_length(body)::32>>, body]
    IO.iodata_to_binary([head, :crypto.hash(:sha256, head)])
  end

  defp pack(p) do
    [
      <<Base.decode16!(p.id, case: :lower)::binary-16, p.day::signed-32, p.bytes::64,
        p.index_offset::64, p.index_bytes::32, p.index_sha256::binary-32, p.tables::32,
        length(p.dropped)::32>>
      | Enum.map(p.dropped, &<<&1::64>>)
    ]
  end

  @doc "Decodes a manifest, without the tables in its packs."
  def decode(<<@magic, size::32, body::binary-size(size), sum::binary-32>> = bytes) do
    if :crypto.hash(:sha256, binary_part(bytes, 0, 12 + size)) == sum,
      do: Codec.run(fn -> body(body) end),
      else: {:error, :checksum}
  end

  def decode(_), do: {:error, :framing}

  defp body(<<id::binary-16, generation::64, checkpoint::64, next::32, count::32, rest::binary>>) do
    {schemas, rest} = Codec.take_many(rest, count, &Codec.take_schema/1, [])
    {segments, rest} = take_counted(rest, &Codec.take_segment/1)
    {packs, rest} = take_counted(rest, &take_pack/1)
    {floors, rest} = take_counted(rest, &take_floor/1)
    {{next_rollup, rollups}, rest} = take_rollups(rest)
    if rest != "", do: Codec.malformed(:trailing_bytes)

    manifest = %__MODULE__{
      database_id: :binary.copy(id),
      generation: generation,
      checkpoint: checkpoint,
      next_measurement_id: next,
      schemas: schemas,
      segments: segments,
      packs: packs,
      floors: Map.new(floors),
      next_rollup_id: next_rollup,
      rollups: rollups
    }

    if consistent?(manifest), do: manifest, else: Codec.malformed(:inconsistent)
  end

  defp body(_), do: Codec.malformed(:size)

  defp take_counted(<<count::32, rest::binary>>, take), do: Codec.take_many(rest, count, take, [])
  defp take_counted(_, _), do: Codec.malformed(:size)

  defp take_floor(<<id::32, floor::signed-64, rest::binary>>), do: {{id, floor}, rest}
  defp take_floor(_), do: Codec.malformed(:floor)

  defp take_rollups(<<next::32, rest::binary>>) do
    {rollups, rest} = take_counted(rest, &take_rollup/1)
    {{next, rollups}, rest}
  end

  defp take_rollups(_), do: Codec.malformed(:size)

  defp take_rollup(<<id::32, measurement_id::32, window::64, floor::signed-64, rest::binary>>)
       when window > 0,
       do: {%Rollup{id: id, measurement_id: measurement_id, window: window, floor: floor}, rest}

  defp take_rollup(_), do: Codec.malformed(:rollup)

  defp take_pack(
         <<id::binary-16, day::signed-32, bytes::64, offset::64, length::32, sum::binary-32,
           tables::32, count::32, rest::binary>>
       ) do
    {dropped, rest} = Codec.take_many(rest, count, &take_offset/1, [])

    pack = %Pack{
      id: Base.encode16(id, case: :lower),
      day: day,
      bytes: bytes,
      index_offset: offset,
      index_bytes: length,
      index_sha256: :binary.copy(sum),
      tables: tables,
      dropped: dropped
    }

    {pack, rest}
  end

  defp take_pack(_), do: Codec.malformed(:pack)

  defp take_offset(<<offset::64, rest::binary>>), do: {offset, rest}
  defp take_offset(_), do: Codec.malformed(:pack)

  defp consistent?(manifest) do
    schemas = Map.new(manifest.schemas, &{{&1.id, &1.version}, &1})
    current = manifest |> current_schemas() |> Map.values()
    names = Enum.map(current, & &1.measurement)
    segments = Enum.map(manifest.segments, & &1.id)
    rollups = Map.new(manifest.rollups, &{&1.id, &1.measurement_id})

    ordered?(manifest.schemas) and Enum.uniq(names) == names and
      MapSet.size(MapSet.new(segments)) == length(segments) and
      packs?(manifest.packs) and
      Enum.all?(current, &(&1.id < manifest.next_measurement_id)) and
      Enum.all?(manifest.floors, fn {id, _} -> is_map_key(schemas, {id, 1}) end) and
      map_size(rollups) == length(manifest.rollups) and apart?(manifest.segments) and
      Enum.all?(manifest.rollups, fn r ->
        r.id in 1..(manifest.next_rollup_id - 1)//1 and
          is_map_key(schemas, {r.measurement_id, 1}) and rem(86_400_000_000, r.window) == 0
      end) and
      Enum.all?(manifest.segments, fn s ->
        is_map_key(schemas, {s.measurement_id, s.schema_version}) and s.rows > 0 and
          length(s.tag_sets) in [
            0,
            length(schemas[{s.measurement_id, s.schema_version}].tags)
          ] and s.min_ts <= s.max_ts and filed?(s) and s.min_seq in 1..s.max_seq//1 and
          if s.rollup_id == 0,
            do: s.max_seq <= manifest.checkpoint and s.covered == 0,
            else: rollups[s.rollup_id] == s.measurement_id and s.covered <= manifest.checkpoint
      end)
  end

  defp filed?(%{rollup_id: 0} = s),
    do: Segment.day(s.min_ts) == s.day and Segment.day(s.max_ts) == s.day

  # Under the first of their month. At first each day had a table of its own, under that day.
  defp filed?(s) do
    month = Segment.month(s.min_ts)
    Segment.month(s.max_ts) == month and s.day in month..Segment.day(s.min_ts)
  end

  # No day has two tables of one rollup.
  defp apart?(segments) do
    segments
    |> Enum.filter(&(&1.rollup_id > 0))
    |> Enum.map(&{&1.rollup_id, Segment.day(&1.min_ts), Segment.day(&1.max_ts)})
    |> Enum.sort()
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.all?(fn [{a, _, last}, {b, first, _}] -> a != b or last < first end)
  end

  # Something is left of each pack.
  defp packs?(packs) do
    ids = Enum.map(packs, & &1.id)

    Enum.uniq(ids) == ids and
      Enum.all?(packs, fn pack ->
        length(pack.dropped) < pack.tables and
          pack.dropped == pack.dropped |> Enum.uniq() |> Enum.sort()
      end)
  end

  @doc """
  Finds out what a manifest no longer has of the one before it, and marks it in its packs. Returns
  `{manifest, tables, packs}`: what to commit, the tables that are gone, and the packs of which nothing
  is left, which are not in the manifest any more.
  """
  def settle(old, new) do
    # A flush only adds tables, and there can be very many.
    gone =
      if List.starts_with?(new.segments, old.segments) do
        []
      else
        live = MapSet.new(new.segments, & &1.id)
        Enum.reject(old.segments, &(&1.id in live))
      end

    dropped = for %{pack: id, offset: offset} when id != nil <- gone, do: {id, offset}

    if dropped == [] do
      {new, gone, []}
    else
      dropped = Enum.group_by(dropped, &elem(&1, 0), &elem(&1, 1))

      {empty, packs} =
        new.packs
        |> Enum.map(&%{&1 | dropped: Enum.sort(&1.dropped ++ Map.get(dropped, &1.id, []))})
        |> Enum.split_with(&(length(&1.dropped) == &1.tables))

      {%{new | packs: packs}, gone, empty}
    end
  end

  # By ID, then by version from 1 on, each with the columns of the one before.
  defp ordered?(schemas) do
    schemas
    |> Enum.reduce_while(nil, fn schema, last ->
      first? = schema.version == 1 and (last == nil or schema.id > last.id)

      if first? or (last != nil and Schema.follows?(schema, last)),
        do: {:cont, schema},
        else: {:halt, :no}
    end) != :no
  end

  @doc """
  Writes a generation and points CURRENT at it.

  `{:error, :before_commit, reason}` means that the old generation still counts, and
  `{:error, :uncertain, reason}` that either may.
  """
  def commit(disk, root, manifest), do: commit_encoded(disk, root, encoded(manifest))

  @doc "What `commit_encoded/3` needs of a manifest. Far less than the manifest, for another process."
  def encoded(manifest) do
    bytes = encode(manifest)
    {manifest.generation, bytes, current(manifest, bytes)}
  end

  def commit_encoded(disk, root, {generation, bytes, current}) do
    path = Layout.manifest(root, generation)
    tmp = &Path.join([root, "tmp", &1])

    with :ok <- if(byte_size(bytes) > @max_bytes, do: too_large(path), else: :ok),
         :ok <- Disk.publish(disk, tmp.("manifest"), path, bytes),
         :ok <- Disk.barrier(disk, :manifest_durable),
         :ok <- Disk.write_new(disk, tmp.("current"), current),
         :ok <- Disk.barrier(disk, :current_staged) do
      with :ok <- Disk.rename(disk, tmp.("current"), Layout.current(root)),
           :ok <- Disk.barrier(disk, :current_renamed),
           :ok <- Disk.sync_dir(disk, root) do
        :ok
      else
        {:error, reason} -> {:error, :uncertain, reason}
      end
    else
      {:error, reason} -> {:error, :before_commit, reason}
    end
  end

  defp too_large(path),
    do: {:error, {:io, %{operation: :write, path: path, reason: :manifest_too_large}}}

  defp current(manifest, bytes) do
    head =
      <<@current_magic, manifest.database_id::binary-16, manifest.generation::64,
        :crypto.hash(:sha256, bytes)::binary-32>>

    <<head::binary, :erlang.crc32(head)::32>>
  end

  @doc """
  Reads the manifest that CURRENT names, with the tables of its packs. Never looks for another one.
  """
  def load(root) do
    case load_whole(root) do
      {:ok, manifest, []} -> {:ok, manifest}
      {:ok, _, [{_, reason} | _]} -> {:error, reason}
      error -> error
    end
  end

  @doc """
  The same without the packs whose index is damaged. Returns `{:ok, manifest, [{pack, reason}]}`.
  """
  def load_whole(root) do
    with {:ok, pointer} <- read(root, "CURRENT", Layout.current(root), 1024),
         {:ok, {id, generation, sum}} <- pointer(pointer),
         path = Layout.manifest(root, generation),
         name = Path.relative_to(path, root),
         {:ok, bytes} <- read(root, name, path, @max_bytes),
         :ok <- if(:crypto.hash(:sha256, bytes) == sum, do: :ok, else: corrupt(name, :checksum)),
         {:ok, manifest} <- with({:error, reason} <- decode(bytes), do: corrupt(name, reason)) do
      if {manifest.database_id, manifest.generation} == {id, generation},
        do: attach(root, name, manifest),
        else: corrupt(name, :identity)
    end
  end

  @doc "Adds the tables of packs to a manifest from `decode/1`. Returns the same as `load_whole/1`."
  def attach(root, name, manifest) do
    id = manifest.database_id

    {whole, damaged} =
      manifest.packs
      |> Parallel.map(@at_once, &{&1, Pack.load(Layout.pack(root, &1), id, &1)})
      |> Enum.split_with(&match?({_, {:ok, _}}, &1))

    tables = Enum.flat_map(whole, fn {_, {:ok, tables}} -> tables end)
    packs = Enum.map(whole, &elem(&1, 0))
    manifest = %{manifest | segments: manifest.segments ++ tables, packs: packs}

    if tables == [] or consistent?(manifest),
      do: {:ok, manifest, Enum.map(damaged, fn {pack, {:error, reason}} -> {pack, reason} end)},
      else: corrupt(name, :inconsistent)
  end

  defp pointer(<<head::binary-64, sum::32>>) do
    with true <- :erlang.crc32(head) == sum,
         <<@current_magic, id::binary-16, generation::64, hash::binary-32>> <- head,
         do: {:ok, {id, generation, hash}},
         else: (_ -> corrupt("CURRENT", :checksum))
  end

  defp pointer(_), do: corrupt("CURRENT", :framing)

  defp read(_root, name, path, max) do
    with {:error, {:io, %{reason: reason}}} <- Disk.read(path, max), do: corrupt(name, reason)
  end

  @doc "Reads the bytes of a manifest, for `decode/1`."
  def read(path), do: Disk.read(path, @max_bytes)

  defp corrupt(file, reason), do: {:error, {:corrupt_root, %{file: file, reason: reason}}}
end

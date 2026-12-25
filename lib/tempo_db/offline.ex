defmodule TempoDB.Offline do
  @moduledoc """
  Tools for a database that is not open, and for backups.

  None of them changes the directory that it reads. They return `{:error, :already_open}` while an
  instance has it open. `salvage/2` writes a new database into another directory,
  which must be missing or empty, and which appears only when it is complete.
  """

  alias TempoDB.Segment
  alias TempoDB.Storage.{Copy, Disk, Layout, Lock, Manifest, Recovery, WAL}
  alias TempoDB.Storage.Vortex, as: Adapter

  @doc """
  Lists what a directory holds, from its manifest and log, without reading the Vortex files.

  Returns a map with `:version` of the storage format, `:kind`, which is `:database` or `:backup`,
  `:database_id`, `:sequence`, which is the number of the last point, `:measurements`, `:files`
  and `:log`. Small tables of a day share a file. They have an `:offset`, where their `:bytes` begin, and
  it is `nil` for others. The log has the points that are in no file yet, the bytes of an unfinished write at
  its end, and `:error` if it is damaged.
  """
  @spec inventory(Path.t()) :: {:ok, map()} | {:error, TempoDB.reason()}
  def inventory(path) do
    with_root(path, fn root, found ->
      with {:ok, manifest} <- Manifest.load(root) do
        log = read_log(root, manifest)

        {:ok,
         %{
           version: found.version,
           kind: if(found.backup?, do: :backup, else: :database),
           database_id: Base.encode16(manifest.database_id, case: :lower),
           sequence: log.last_seq,
           measurements: measurements(manifest, log.schemas),
           files: Enum.map(manifest.segments, &file(manifest, &1)),
           log: %{
             points: log.last_seq - manifest.checkpoint,
             unfinished_bytes: log.tail || 0,
             error: log.error
           }
         }}
      end
    end)
  end

  defp measurements(manifest, schemas) do
    Map.new(schemas, fn {id, schema} ->
      files = Enum.filter(manifest.segments, &(&1.measurement_id == id and &1.rollup_id == 0))

      {schema.measurement,
       %{
         tags: schema.tags,
         fields: Map.new(schema.fields),
         points_in_files: files |> Enum.map(& &1.rows) |> Enum.sum(),
         first: files |> Enum.map(& &1.min_ts) |> Enum.min(fn -> nil end) |> time(),
         last: files |> Enum.map(& &1.max_ts) |> Enum.max(fn -> nil end) |> time(),
         rollup_intervals_us: for(r <- manifest.rollups, r.measurement_id == id, do: r.window)
       }}
    end)
  end

  defp time(nil), do: nil
  defp time(time), do: DateTime.from_unix!(time, :microsecond)

  defp file(manifest, segment) do
    rollup = Enum.find(manifest.rollups, &(&1.id == segment.rollup_id))

    %{
      path: Path.relative_to(Layout.segment("/", segment), "/"),
      measurement: Copy.schema(manifest, segment).measurement,
      rollup_interval_us: rollup && rollup.window,
      rows: segment.rows,
      bytes: segment.bytes,
      offset: if(segment.pack, do: segment.offset),
      sha256: Base.encode16(segment.sha256, case: :lower)
    }
  end

  @doc """
  Reads everything and compares it with its checksums and statistics.

  Returns `{:ok, counts}`, or `{:error, {:damaged, %{problems: reasons}}}` with **all** problems
  found. An unfinished write at the end of the log is no damage: it was never confirmed, and the
  next `TempoDB.open/2` removes it.
  """
  @spec verify(Path.t()) :: {:ok, map()} | {:error, TempoDB.reason()}
  def verify(path), do: with_root(path, &verify_root/2)

  defp verify_root(root, found) do
    with {:ok, manifest, packs} <- Manifest.load_whole(root) do
      directories =
        for name <- Layout.directories(),
            {:error, reason} <- [Disk.directory(Path.join(root, name))],
            do: reason

      files = for {_, {:error, reason}} <- check_files(root, manifest), do: reason
      log = read_log(root, manifest)

      case directories ++ Enum.map(packs, &elem(&1, 1)) ++ files ++ List.wrap(log.error) do
        [] ->
          counts = Copy.summary(root, manifest)
          in_log = log.last_seq - manifest.checkpoint

          {:ok,
           Map.merge(counts, %{
             version: found.version,
             sequence: log.last_seq,
             points: counts.points + in_log,
             points_in_log: in_log,
             unfinished_bytes: log.tail || 0
           })}

        problems ->
          {:error, {:damaged, %{problems: problems}}}
      end
    end
  end

  defp check_files(root, manifest) do
    for segment <- manifest.segments,
        do: {segment, Segment.check_fully(root, segment, Copy.schema(manifest, segment))}
  end

  @doc """
  Writes a new database from what is intact in a damaged one.

  It takes every Vortex file that is whole, and the log up to its first damage. **The rest is
  lost** in the new database, so keep the damaged one. The result has what `TempoDB.restore/2`
  returns, and `:lost`:

    * `:files` - the reasons why files, or tables in shared files, were left out;
    * `:points` - how many points were in those of them that are no rollups. A rollup may still
      have them in its sums. For a shared file that is damaged as a whole this is not known, and they are
      not counted;
    * `:log` - why the log was cut, or `nil`. How many points followed cannot be known;
    * `:manifest` - why the newest manifest was not used but the one before, or `nil`.
  """
  @spec salvage(Path.t(), Path.t()) :: {:ok, map()} | {:error, TempoDB.reason()}
  def salvage(source, destination) do
    with_root(source, fn root, _ ->
      with {:ok, destination} <- Copy.destination(root, destination),
           {:ok, manifest, packs, problem} <- best_manifest(root) do
        {whole, broken} =
          root |> check_files(manifest) |> Enum.split_with(fn {_, result} -> result == :ok end)

        {kept, _, _} =
          Manifest.settle(manifest, %{manifest | segments: Enum.map(whole, &elem(&1, 0))})

        with {:ok, log, summary} <- copy(root, kept, destination) do
          lost = %{
            files:
              Enum.map(packs, &elem(&1, 1)) ++
                Enum.map(broken, fn {_, {:error, reason}} -> reason end),
            points: Enum.sum(for {%{rollup_id: 0, rows: rows}, _} <- broken, do: rows),
            log: log.error,
            manifest: problem
          }

          {:ok, summary |> with_log(log) |> Map.put(:lost, lost)}
        end
      end
    end)
  end

  # Any manifest that is whole was complete with its files when it was written. The newest one is
  # best, also when CURRENT cannot tell.
  defp best_manifest(root) do
    with {:error, problem} <- Manifest.load_whole(root) do
      with {:ok, names} <- Layout.list(Path.join(root, "manifests")) do
        names
        |> Enum.filter(&Layout.number(&1, "manifest"))
        |> Enum.sort(:desc)
        |> Enum.find_value({:error, problem}, fn name ->
          with {:ok, bytes} <- Manifest.read(Path.join([root, "manifests", name])),
               {:ok, manifest} <- Manifest.decode(bytes),
               {:ok, manifest, packs} <- Manifest.attach(root, name, manifest),
               do: {:ok, manifest, packs, problem},
               else: (_ -> nil)
        end)
      end
    else
      {:ok, manifest, packs} -> {:ok, manifest, packs, nil}
    end
  end

  defp with_log(summary, %{last_seq: last}),
    do: %{summary | points: summary.points + last - summary.sequence, sequence: last}

  # What the log has up to its first damage.
  defp copy(root, manifest, destination) do
    disk = %Disk{}

    Copy.run(disk, root, manifest, destination, [], fn wal ->
      {:ok, read_log(root, manifest, &Disk.append(disk, wal.io, wal.path, WAL.again(&1)))}
    end)
  end

  # Reads the points that are in no file yet, frame by frame, up to the first damage.
  defp read_log(root, manifest, fun \\ fn _ -> :ok end) do
    # What was read before an error counts too.
    key = make_ref()
    Process.put(key, {Manifest.current_schemas(manifest), manifest.checkpoint})

    result =
      Recovery.read_logs(root, manifest, fn frame ->
        {schemas, _} = Process.get(key)

        with {:ok, {new, _}} <- WAL.decode(frame, schemas),
             :ok <- fun.(frame) do
          schemas = Map.merge(schemas, Map.new(new, &{&1.id, &1}))
          Process.put(key, {schemas, frame.first_seq + frame.rows - 1})
          :ok
        end
      end)

    {schemas, last_seq} = Process.delete(key)
    log = %{schemas: schemas, last_seq: last_seq, tail: nil, error: nil}

    case result do
      {:ok, tail} -> %{log | tail: tail}
      {:error, reason} -> %{log | error: reason}
    end
  end

  # A backup and a copy have no LOCK, and get none.
  defp with_root(path, fun) do
    with {:ok, _} <- Adapter.available(),
         {:ok, root} <- Layout.real_path(path),
         {:ok, found} <- Layout.identify(root) do
      if File.exists?(Layout.lock(root)),
        do:
          Task.async(fn -> locked(root, fn -> fun.(root, found) end) end) |> Task.await(:infinity),
        else: fun.(root, found)
    end
  end

  defp locked(root, fun) do
    with {:ok, lock} <- Lock.acquire(Layout.lock(root), 0) do
      try do
        fun.()
      after
        Lock.release(lock)
      end
    end
  end
end

defmodule TempoDB.Storage.Copy do
  @moduledoc false
  # Makes a new directory from the files that a manifest names: a backup, a restored database, or
  # one that was salvaged. Everything is built beside the destination, read back and
  # compared, and only then gets its name. So whatever has that name is complete.

  alias TempoDB.{Pack, Parallel, Schema, Segment}
  alias TempoDB.Storage.{Disk, Layout, Manifest, Recovery, WAL}
  alias TempoDB.Storage.Vortex, as: Adapter

  @doc "Checks a destination: it must be missing or empty, and outside of the source."
  def destination(source, path) do
    with true <- is_binary(path) || invalid(path, "it is not a path"),
         {:ok, path} <- Layout.real_path(path) do
      cond do
        List.starts_with?(Path.split(path), Path.split(source)) ->
          invalid(path, "it is inside of the source")

        File.ls(path) in [{:ok, []}, {:error, :enoent}] ->
          {:ok, path}

        true ->
          invalid(path, "it is there already and is not an empty directory")
      end
    end
  end

  defp invalid(path, reason),
    do: {:error, {:invalid_destination, %{path: path, reason: reason}}}

  @doc """
  Copies. `log` is called with the new empty log, may append to it, and returns `{:ok, value}`.
  With `backup: true` the result is a backup, which cannot be opened. `readers` is by how many the threads of
  Vortex are shared, 1 by default.

  Returns `{:ok, value, summary}`.
  """
  def run(disk, source, manifest, destination, opts, log \\ fn _ -> {:ok, nil} end) do
    staging = "#{destination}.partial-#{Layout.new_id()}"

    result =
      with :ok <- Layout.create_root(disk, Path.dirname(destination)),
           :ok <- Disk.mkdir(disk, staging),
           :ok <- directories(disk, staging, manifest),
           :ok <- each(files(manifest), &copy(disk, source, staging, &1)),
           :ok <- each(manifest.packs, &copy_pack(disk, source, staging, manifest, &1)),
           :ok <- each(days(staging, manifest), &Disk.sync_dir(disk, &1)),
           {:ok, value} <- write_log(disk, staging, manifest, log),
           :ok <- commit(disk, staging, manifest),
           :ok <- marks(disk, staging, opts[:backup]),
           :ok <- check(staging, manifest, opts[:readers] || 1),
           :ok <- Disk.rename(disk, staging, destination),
           :ok <- Disk.sync_dir(disk, Path.dirname(destination)),
           do: {:ok, value, summary(destination, manifest)}

    # Its name is ours alone, and after the rename nothing has it.
    with {:error, _} <- result do
      File.rm_rf(staging)
      result
    end
  end

  def summary(path, manifest) do
    {raw, summed} = Enum.split_with(manifest.segments, &(&1.rollup_id == 0))

    %{
      path: path,
      sequence: manifest.checkpoint,
      segments: length(raw),
      rollup_files: length(summed),
      points: sum(raw, & &1.rows),
      bytes: Manifest.bytes(manifest)
    }
  end

  defp sum(list, fun), do: list |> Enum.map(fun) |> Enum.sum()

  defp files(manifest), do: Enum.filter(manifest.segments, &(&1.pack == nil))

  defp days(root, manifest),
    do: Enum.uniq(Enum.map(files(manifest) ++ manifest.packs, &Layout.file_dir(root, &1)))

  defp directories(disk, root, manifest) do
    fixed = Enum.map(Layout.directories(), &Path.join(root, &1))
    groups = manifest |> files() |> Enum.map(&Layout.group_dir(root, &1)) |> Enum.uniq()
    each(fixed ++ groups ++ days(root, manifest), &Disk.mkdir(disk, &1))
  end

  defp copy(disk, source, root, segment) do
    from = Layout.segment(source, segment)

    with :ok <- Segment.check_presence(source, segment),
         {:ok, sha256} <- Disk.copy(disk, from, Layout.segment(root, segment)) do
      if sha256 == segment.sha256, do: :ok, else: Segment.corrupt(segment, from, :checksum)
    end
  end

  # With its dropped tables, whose bytes do not matter. The copy is compared with the manifest later.
  defp copy_pack(disk, source, root, manifest, pack) do
    from = Layout.pack(source, pack)

    with {:ok, tables} <- Pack.load(from, manifest.database_id, pack),
         :ok <- Pack.check(from, tables),
         {:ok, _} <- Disk.copy(disk, from, Layout.pack(root, pack)),
         do: :ok
  end

  defp write_log(disk, root, manifest, log) do
    with {:ok, wal} <- WAL.create(disk, root, manifest.database_id, manifest.checkpoint + 1) do
      try do
        with {:ok, value} <- log.(wal),
             :ok <- Disk.sync(disk, wal.io, wal.path),
             do: {:ok, value}
      after
        WAL.close(wal)
      end
    end
  end

  defp commit(disk, root, manifest) do
    with {:error, _, reason} <- Manifest.commit(disk, root, manifest), do: {:error, reason}
  end

  # VERSION last, as for a new database.
  defp marks(disk, root, backup?) do
    tmp = Path.join([root, "tmp", "version"])

    with :ok <-
           if(backup?,
             do: Disk.publish(disk, tmp, Layout.backup_file(root), Layout.backup_text()),
             else: :ok
           ),
         do: Disk.publish(disk, tmp, Layout.version_file(root), Layout.version_text())
  end

  defp check(root, wanted, readers) do
    with {:ok, found} <- Recovery.check(root) do
      if sorted(found) == sorted(wanted),
        do: found |> check_tables(root, readers) |> each(&elem(&1, 1)),
        else: {:error, {:corrupt_root, %{file: "CURRENT", reason: :mismatch}}}
    end
  end

  @doc "Compares each table of a manifest with everything that is known about it, as a stream of `{table, result}`."
  def check_tables(manifest, root, readers) do
    manifest.segments
    |> Stream.map(&{&1, schema(manifest, &1)})
    |> Parallel.map(Adapter.parallel(readers), fn {segment, schema} ->
      {segment, Segment.check_fully(root, segment, schema)}
    end)
  end

  # Tables of packs come after files when a manifest is loaded.
  defp sorted(manifest), do: %{manifest | segments: Enum.sort_by(manifest.segments, & &1.id)}

  @doc "The schema that a file of a manifest was written with."
  def schema(manifest, segment) do
    %Schema{} =
      schema =
      Enum.find(
        manifest.schemas,
        &(&1.id == segment.measurement_id and &1.version == segment.schema_version)
      )

    if segment.rollup_id > 0, do: TempoDB.Rollup.schema(schema), else: schema
  end

  defp each(items, fun) do
    Enum.reduce_while(items, :ok, fn item, :ok ->
      case fun.(item) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end
end

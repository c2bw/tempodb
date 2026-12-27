defmodule TempoDB.Storage.Recovery do
  @moduledoc false
  # Creates a database, or brings one back to its last acknowledged write. The caller holds the
  # lock. Only the steps that docs/storage-format.md names change anything on disk.

  alias TempoDB.{Buffer, Options, Pack, Segment}
  alias TempoDB.Storage.{Checkpoint, Disk, Layout, Manifest, WAL}
  alias TempoDB.Storage.Vortex, as: Adapter

  @evidence_files 8

  @doc "Creates an empty database. VERSION comes last and marks that creation has finished."
  def create(disk, root) do
    database_id = :crypto.strong_rand_bytes(16)
    manifest = %Manifest{database_id: database_id, generation: 1}
    version = Path.join([root, "tmp", "version"])

    with :ok <- sync_parent(disk, root),
         :ok <- make_directories(disk, root),
         {:ok, wal} <- WAL.create(disk, root, database_id, 1),
         :ok <- WAL.close(wal),
         :ok <- first_manifest(disk, root, manifest) do
      Disk.publish(disk, version, Layout.version_file(root), Layout.version_text())
    end
  end

  # An interrupted creation may have made the root and not synced it. A parent that may not be read
  # cannot be synced. Then the root was there before us, and is the business of who made it.
  defp sync_parent(disk, root) do
    case Disk.sync_dir(disk, Path.dirname(root)) do
      {:error, {:io, %{reason: :eacces}}} -> :ok
      result -> result
    end
  end

  defp first_manifest(disk, root, manifest) do
    with {:error, _, reason} <- Manifest.commit(disk, root, manifest), do: {:error, reason}
  end

  defp make_directories(disk, root) do
    Enum.reduce_while(Layout.directories(), :ok, fn name, :ok ->
      case Disk.mkdir(disk, Path.join(root, name)) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  @doc """
  Recovers a database.

  Returns a map with the manifest, the newest schemas by ID, all by ID and version, the buffer with everything after the
  checkpoint, the open log, the paths of all logs, and a report.
  """
  def run(disk, root, options) do
    buffer = Buffer.new()

    result =
      with {:ok, manifest} <- check(root),
           {:ok, logs} <- logs(root, manifest),
           # First everything is checked, then anything is changed.
           {:ok, scan} <- scan(logs, manifest),
           {:ok, tail} <- cut_tail(disk, root, scan),
           {:ok, state} <- replay(disk, root, options, logs, manifest, buffer),
           {:ok, wal} <- WAL.open(scan.path, scan.first_seq, scan.size) do
        cleaned = clean(disk, root, state.manifest)

        report =
          Map.merge(cleaned, %{
            replayed_batches: state.batches,
            replayed_points: state.points,
            skipped_batches: state.skipped,
            checkpoints: state.checkpoints,
            discarded_tail: tail
          })

        {:ok,
         %{
           manifest: state.manifest,
           schemas: state.schemas,
           versions: state.versions,
           buffer: state.buffer,
           last_seq: scan.last_seq,
           wal: wal,
           logs: logs.all,
           report: report
         }}
      end

    with {:error, _} <- result do
      # Replay may have replaced it.
      Buffer.delete(buffer)
      result
    end
  end

  @doc "Checks that all is there that the manifest names, and returns it. Changes nothing."
  def check(root) do
    with :ok <- check_directories(root),
         {:ok, manifest} <- Manifest.load(root),
         :ok <- check_segments(root, manifest),
         do: {:ok, manifest}
  end

  defp check_directories(root) do
    Enum.reduce_while(Layout.directories(), :ok, fn name, :ok ->
      case Disk.directory(Path.join(root, name)) do
        :ok -> {:cont, :ok}
        {:error, {:io, %{reason: reason}}} -> {:halt, corrupt(name, reason)}
      end
    end)
  end

  defp corrupt(file, reason), do: {:error, {:corrupt_root, %{file: file, reason: reason}}}

  # Those in packs were checked with the manifest.
  defp check_segments(root, manifest) do
    files = Enum.filter(manifest.segments, &(&1.pack == nil))

    directories =
      files
      |> Enum.flat_map(&[Layout.group_dir(root, &1), Layout.day_dir(root, &1)])
      |> Enum.uniq()

    with nil <- Enum.find(directories, &(Disk.directory(&1) != :ok)) do
      Enum.reduce_while(files, :ok, fn segment, :ok ->
        case Segment.check_presence(root, segment) do
          :ok -> {:cont, :ok}
          error -> {:halt, error}
        end
      end)
    else
      path -> {:error, {:corrupt_segment, %{path: path, reason: :missing_directory}}}
    end
  end

  # The logs in order. Those before `start` hold only points that are in segments, so they are
  # neither read nor needed. The start is the last log that begins at or before the first point
  # that is not.
  defp logs(root, manifest) do
    with {:ok, names} <- Layout.list(Path.join(root, "wal")) do
      all =
        for(
          n <- names,
          number = Layout.number(n, "log"),
          do: {number, Path.join([root, "wal", n])}
        )

      all = Enum.sort(all)
      {before, rest} = Enum.split_with(all, fn {first, _} -> first <= manifest.checkpoint + 1 end)

      cond do
        Enum.any?(all, fn {first, path} -> path != Layout.wal(root, first) or first == 0 end) ->
          WAL.corrupt("wal", 0, :file_name)

        before == [] ->
          expected = manifest.checkpoint + 1
          WAL.corrupt("wal", 0, {:missing, first_seq: expected})

        true ->
          {:ok, %{all: all, needed: [List.last(before) | rest]}}
      end
    end
  end

  # Checks every needed frame, and finds where the log ends.
  defp scan(%{needed: needed}, manifest) do
    newest = List.last(needed)
    {{first, _}, _} = List.pop_at(needed, 0)

    Enum.reduce_while(needed, {:ok, first}, fn {first_seq, path} = log, {:ok, expected} ->
      with :ok <- if(first_seq == expected, do: :ok, else: gap(path, first_seq, expected)),
           {:ok, _, last_seq, size, tail} <-
             WAL.fold(path, manifest.database_id, first_seq, nil, &check_frame(&1, &2, manifest)) do
        cond do
          log == newest and last_seq < manifest.checkpoint ->
            {:halt, WAL.corrupt(path, size, {:ends_before_checkpoint, last_seq})}

          log == newest ->
            {:halt,
             {:ok,
              %{path: path, first_seq: first_seq, last_seq: last_seq, size: size, tail: tail}}}

          tail != nil ->
            {:halt, WAL.corrupt(path, size, :incomplete_frame)}

          true ->
            {:cont, {:ok, last_seq + 1}}
        end
      else
        error -> {:halt, error}
      end
    end)
  end

  defp gap(path, first_seq, expected),
    do: WAL.corrupt(path, 0, {:sequence, first_seq, expected: expected})

  defp check_frame(frame, acc, %{checkpoint: checkpoint}) do
    if frame.first_seq <= checkpoint and frame.first_seq + frame.rows - 1 > checkpoint,
      do: WAL.corrupt(frame.path, frame.at, {:crosses_checkpoint, checkpoint}),
      else: {:ok, acc}
  end

  @doc """
  Calls `fun` with every frame after the checkpoint, in order, until it or a check fails. Returns
  `{:ok, tail}` with the bytes of an unfinished write at the end, or nil. Changes nothing.
  """
  def read_logs(root, manifest, fun) do
    with {:ok, %{needed: [{first, _} | _] = needed}} <- logs(root, manifest) do
      result =
        Enum.reduce_while(needed, {:ok, first, nil, nil}, fn {first, path},
                                                             {_, next, tail, last} ->
          with :ok <- if(tail, do: WAL.corrupt(last, 0, :incomplete_frame), else: :ok),
               :ok <- if(first == next, do: :ok, else: gap(path, first, next)),
               {:ok, _, last_seq, _, tail} <-
                 WAL.fold(path, manifest.database_id, first, nil, &visit(&1, &2, manifest, fun)) do
            {:cont, {:ok, last_seq + 1, tail, path}}
          else
            error -> {:halt, error}
          end
        end)

      case result do
        {:ok, next, _, path} when next <= manifest.checkpoint ->
          WAL.corrupt(path, 0, {:ends_before_checkpoint, next - 1})

        {:ok, _, tail, _} ->
          {:ok, tail}

        error ->
          error
      end
    end
  end

  defp visit(frame, acc, manifest, fun) do
    with {:ok, _} <- check_frame(frame, acc, manifest),
         :ok <- if(frame.first_seq > manifest.checkpoint, do: fun.(frame), else: :ok),
         do: {:ok, acc}
  end

  # Only the end of the newest log may be incomplete: the write that a crash cut off, which was
  # never acknowledged. A copy of it stays in recovery/.
  defp cut_tail(_disk, _root, %{tail: nil}), do: {:ok, nil}

  defp cut_tail(disk, root, %{path: path, size: size, tail: length}) do
    file = Path.basename(path)
    name = "#{Path.rootname(file)}-#{size}-#{Layout.new_id()}.tail"
    evidence = Path.join([root, "recovery", name])

    with {:ok, io} <- Disk.open(path, [:read]),
         read = :file.pread(io, size, length),
         :file.close(io),
         {:ok, bytes} <- read,
         :ok <- Disk.write_new(disk, evidence, bytes),
         :ok <- Disk.sync_dir(disk, Path.dirname(evidence)),
         :ok <- Disk.barrier(disk, :tail_saved),
         :ok <- Disk.truncate(disk, path, size) do
      {:ok, %{file: file, offset: size, bytes: length, evidence: Path.join("recovery", name)}}
    else
      {:error, {:io, _}} = error -> error
      other -> {:error, {:io, %{operation: :read, path: path, reason: other}}}
    end
  end

  defp replay(disk, root, options, logs, manifest, buffer) do
    state = %{
      manifest: manifest,
      schemas: Manifest.current_schemas(manifest),
      versions: Map.new(manifest.schemas, &{{&1.id, &1.version}, &1}),
      buffer: buffer,
      batches: 0,
      points: 0,
      skipped: 0,
      checkpoints: 0
    }

    Enum.reduce_while(logs.needed, {:ok, state}, fn {first_seq, path}, {:ok, state} ->
      case WAL.fold(path, manifest.database_id, first_seq, state, fn frame, state ->
             replay_frame(disk, root, options, frame, state)
           end) do
        {:ok, state, _, _, _} -> {:cont, {:ok, state}}
        error -> {:halt, error}
      end
    end)
  end

  defp replay_frame(_, _, _, %{first_seq: first}, %{manifest: %{checkpoint: checkpoint}} = state)
       when first <= checkpoint,
       do: {:ok, %{state | skipped: state.skipped + 1}}

  defp replay_frame(disk, root, options, frame, state) do
    with {:ok, state} <- make_room(disk, root, options, frame.rows, state),
         {:ok, {new, schemas, rows}} <- WAL.decode_schemas(frame, state.schemas),
         {:ok, buffer} <- insert(state.buffer, frame, rows, new, schemas) do
      {:ok,
       %{
         state
         | schemas: schemas,
           versions: Map.merge(state.versions, Map.new(new, &{{&1.id, &1.version}, &1})),
           buffer: buffer,
           batches: state.batches + 1,
           points: state.points + frame.rows
       }}
    end
  end

  defp insert(buffer, frame, rows, new, schemas) do
    # The buffer remembers those that it got before.
    schemas = if buffer.rows == 0, do: schemas, else: Map.new(new, &{&1.id, &1})

    with {:error, reason} <- Buffer.insert(buffer, rows, frame.rows, frame.first_seq, schemas),
         do: WAL.bad_payload(frame, reason)
  end

  # The log can hold more than the buffer may, for example after the limits were lowered. What has
  # been replayed so far then becomes a checkpoint.
  defp make_room(disk, root, options, rows, %{buffer: buffer} = state) do
    if buffer.rows > 0 and
         (buffer.rows + rows > options.max_buffer_rows or
            Buffer.memory(buffer) >= options.max_buffer_bytes) do
      job = Layout.new_id()
      id = state.manifest.database_id
      retention = &Options.retention(options, &1)

      with {:ok, staged} <-
             Checkpoint.stage(disk, root, job, id, buffer, state.schemas, retention),
           %{floors: floors} = state.manifest,
           next = Checkpoint.next(state.manifest, staged, state.versions, buffer.last_seq, floors),
           {:ok, manifest} <- Checkpoint.publish(disk, root, next, staged) do
        Checkpoint.clean(disk, root, job)
        Buffer.delete(buffer)

        {:ok,
         %{state | manifest: manifest, buffer: Buffer.new(), checkpoints: state.checkpoints + 1}}
      else
        {:error, reason} -> {:error, reason}
        {:error, _, reason} -> {:error, reason}
      end
    else
      {:ok, state}
    end
  end

  # Removes what a crash left behind. A file goes only when its name has our form, nothing refers
  # to it, and, for segments, it carries the ID of this database. The rest stays and is counted.
  defp clean(disk, root, manifest) do
    {jobs, other_tmp} =
      root |> entries("tmp") |> Enum.split_with(&(&1 =~ ~r/\Ajob-[0-9a-f]{32}\z/))

    Enum.each(jobs, fn "job-" <> id -> Checkpoint.clean(disk, root, id) end)

    {staged, other_tmp} = Enum.split_with(other_tmp, &(&1 in ~w(manifest wal current version)))
    Enum.each(staged, &Disk.delete(disk, Path.join([root, "tmp", &1])))

    for name <- entries(root, "manifests"),
        number = Layout.number(name, "manifest"),
        number not in (manifest.generation - 1)..manifest.generation//1,
        do: Disk.delete(disk, Path.join([root, "manifests", name]))

    root
    |> entries("recovery")
    |> Enum.filter(&String.ends_with?(&1, ".tail"))
    |> Enum.sort()
    |> Enum.drop(-@evidence_files)
    |> Enum.each(&Disk.delete(disk, Path.join([root, "recovery", &1])))

    {removed, unknown} = clean_segments(disk, root, manifest)

    %{
      removed_jobs: length(jobs),
      removed_segments: removed,
      unknown_files: unknown + length(other_tmp)
    }
  end

  defp clean_segments(disk, root, manifest) do
    live = MapSet.new(manifest.segments, &Layout.segment(root, &1))

    paths =
      for kind <- ["segments", "rollups"],
          group <- entries(root, kind),
          day <- entries(root, Path.join(kind, group)),
          file <- entries(root, Path.join([kind, group, day])),
          path = Path.join([root, kind, group, day, file]),
          path not in live,
          do: path

    packs =
      for day <- entries(root, "packs"),
          file <- entries(root, Path.join("packs", day)),
          path = Path.join([root, "packs", day, file]),
          path not in live,
          do: path

    Enum.reduce(paths ++ packs, {0, 0}, fn path, {removed, unknown} ->
      id = path |> Path.basename() |> Path.rootname()

      with true <- id =~ ~r/\A[0-9a-f]{32}\z/,
           {:ok, %{type: :regular}} <- File.lstat(path),
           :ok <- owned(path, manifest.database_id, id),
           :ok <- Disk.delete(disk, path) do
        {removed + 1, unknown}
      else
        _ -> {removed, unknown + 1}
      end
    end)
  end

  defp owned(path, database_id, id) do
    owner = Base.encode16(database_id, case: :lower)

    case Path.extname(path) do
      ".vortex" -> with {:ok, {^owner, ^id}} <- Adapter.owner(path), do: :ok
      ".pack" -> with {:ok, {^database_id, ^id}} <- Pack.owner(path), do: :ok
      _ -> :error
    end
  end

  defp entries(root, relative) do
    case Layout.list(Path.join(root, relative)) do
      {:ok, names} -> names
      {:error, _} -> []
    end
  end
end

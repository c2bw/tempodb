defmodule TempoDB.Storage.Checkpoint do
  @moduledoc false
  # Moves a sealed buffer into segments. A worker stages files, and the coordinator publishes them
  # all at once by committing one manifest.

  alias TempoDB.{Buffer, Pack}
  alias TempoDB.Storage.{Disk, Layout, Manifest, Tables}

  @chunk_rows 8192
  @chunk_bytes 4 * 1024 * 1024

  @doc """
  Writes a table for each measurement and day into the staging directory of a job, which only this
  job uses. Small ones of a day share a pack, if `retention` returns the same for their measurements.

  Returns `{:ok, staged}` as `TempoDB.Storage.Tables.write/2` does.
  """
  def stage(disk, root, job, database_id, buffer, schemas, retention) do
    tables =
      for {{id, day}, count} <- Enum.sort(buffer.partitions) do
        schema = Map.fetch!(schemas, id)

        %{
          key: {day, false, retention.(schema.measurement)},
          schema: schema,
          day: day,
          rollup: nil,
          size: if(Pack.few?(count), do: :small, else: :large),
          read: & &1.(Buffer.chunks(buffer.table, id, day, @chunk_rows, @chunk_bytes)),
          check: &same_rows(&1, count)
        }
      end

    with :ok <- Disk.mkdir(disk, Layout.job(root, job)),
         to = %{disk: disk, root: root, job: job, database_id: database_id},
         {:ok, staged} <- Tables.write(to, tables),
         do: check_total(staged, buffer)
  end

  defp same_rows(%{rows: rows}, rows), do: :ok

  defp same_rows(segment, rows),
    do: {:error, {:segment_mismatch, %{expected: rows, written: segment.rows}}}

  defp files(staged), do: Enum.map(staged, &elem(&1, 0))

  defp check_total(staged, buffer) do
    total = staged |> Tables.segments() |> Enum.map(& &1.rows) |> Enum.sum()

    if total == buffer.rows,
      do: {:ok, staged},
      else: {:error, {:segment_mismatch, %{expected: buffer.rows, written: total}}}
  end

  @doc """
  The manifest that adds staged files to another. `checkpoint` is the last sequence of the buffer,
  and `versions` are all schemas up to it by ID and version.
  """
  def next(manifest, staged, versions, checkpoint, floors) do
    schemas = versions |> Enum.sort() |> Enum.map(&elem(&1, 1))

    %{
      manifest
      | generation: manifest.generation + 1,
        checkpoint: checkpoint,
        schemas: schemas,
        next_measurement_id: Enum.max([0 | Enum.map(schemas, & &1.id)]) + 1,
        segments: manifest.segments ++ Tables.segments(staged),
        packs: manifest.packs ++ Tables.packs(staged),
        floors: floors
    }
  end

  @doc """
  Moves staged files to their places and commits a manifest that names them.

  Returns `{:ok, manifest}`, or an error as from `Manifest.commit/3`.
  """
  def publish(disk, root, next, staged, synced_dirs \\ MapSet.new()) do
    with :ok <- link_all(disk, root, staged, synced_dirs),
         :ok <- Disk.barrier(disk, :segments_linked),
         :ok <- Manifest.commit(disk, root, next),
         :ok <- committed(Disk.barrier(disk, :current_durable)) do
      {:ok, next}
    else
      {:error, reason} -> {:error, :before_commit, reason}
      error -> error
    end
  end

  defp committed(:ok), do: :ok
  defp committed({:error, reason}), do: {:error, :uncertain, reason}

  defp link_all(disk, root, staged, synced_dirs) do
    days = staged |> files() |> Enum.map(&Layout.file_dir(root, &1)) |> Enum.uniq()
    groups = days |> Enum.map(&Path.dirname/1) |> Enum.uniq()
    skip_known? = disk.hook == nil

    need_groups =
      if skip_known?, do: Enum.reject(groups, &MapSet.member?(synced_dirs, &1)), else: groups

    need_days =
      if skip_known?, do: Enum.reject(days, &MapSet.member?(synced_dirs, &1)), else: days

    with :ok <- each(need_groups, &Disk.mkdir(disk, &1)),
         :ok <- each(need_days, &Disk.mkdir(disk, &1)),
         :ok <-
           each(staged, fn staged ->
             file = elem(staged, 0)

             with :ok <- Disk.link(disk, elem(staged, 1), Layout.file(root, file)),
                  do: Disk.barrier(disk, :segment_linked)
           end),
         do: each(days, &Disk.sync_dir(disk, &1))
  end

  @doc "Removes the files of a job that will not be committed, or that has been."
  def clean(disk, root, job, unpublished \\ []) do
    unpublished |> files() |> Enum.each(&Disk.delete(disk, Layout.file(root, &1)))

    _ = Disk.step(disk, :delete, Layout.job(root, job), fn -> remove_job(root, job) end)
    :ok
  end

  # File.rm_rf/1 removes symbolic links, and does not follow them.
  defp remove_job(root, job) do
    with {:ok, _} <- File.rm_rf(Layout.job(root, job)), do: :ok, else: (_ -> {:error, :rm_rf})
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

defmodule TempoDB.Segment do
  @moduledoc false
  # An immutable Vortex file with sorted points of one measurement and one UTC day, or with summaries of
  # one or more days of a month. `day` is the day of the points, or the first of that month.

  alias TempoDB.Pack
  alias TempoDB.Storage.{Disk, Layout}
  alias TempoDB.Storage.Vortex, as: Adapter

  @day 86_400_000_000

  @enforce_keys [:id, :measurement_id, :day, :schema_version, :rows, :bytes, :sha256] ++
                  [:min_ts, :max_ts, :min_seq, :max_seq]
  # A rollup file has the ID of its rollup, and the sequence number up to which it sums up points.
  # `tag_sets` has for each tag of the schema all values that are in the file, or nil if there are
  # too many. It is empty for files from before there were sets.
  # A small one is in the pack with the ID `pack`, from the byte `offset` on, see TempoDB.Pack.
  defstruct @enforce_keys ++ [rollup_id: 0, covered: 0, tag_sets: [], pack: nil, offset: 0]

  @type t :: %__MODULE__{}

  @doc "The UTC day of a time, as days since 1970-01-01. Works before that too."
  def day(time), do: Integer.floor_div(time, @day)

  @doc "The times of a day, from the first to that of the next day."
  def day_range(day), do: {day * @day, (day + 1) * @day}

  @doc "The first day of the month of a time, as days since 1970-01-01."
  def month(time) do
    day = day(time)
    day - Date.add(~D[1970-01-01], day).day + 1
  end

  @doc """
  What a table is about, among those with one `day`. Points with the same can be merged. Of a rollup
  there can be several tables, each with other days.
  """
  def subject(%{rollup_id: 0} = segment), do: {segment.measurement_id, 0, nil}
  def subject(segment), do: {segment.measurement_id, segment.rollup_id, segment.min_ts}

  @doc """
  Writes sorted chunks, see `TempoDB.Storage.Vortex.write/4`, to a new file in the staging directory of a job, reads it back
  and describes it. Runs in a worker and publishes nothing.
  """
  def stage(disk, root, job, database_id, schema, day, chunks, rollup \\ nil, opts \\ []) do
    id = Layout.new_id()
    path = Path.join(Layout.job(root, job), id <> ".vortex")
    metadata = Adapter.metadata(database_id, id, schema, day, rollup)

    {rollup_id, covered} =
      with({rollup, covered} <- rollup, do: {rollup.id, covered}) || {0, 0}

    with :ok <- Disk.step(disk, :stage_segment, path, fn -> :ok end),
         {:ok, written, tag_sets, bytes} <-
           Adapter.write_staged(path, schema, metadata, chunks, opts),
         {:ok, found} <- Adapter.describe_fast(path, schema),
         :ok <- same(written, found),
         {:ok, sha256} <- Disk.sha256(path) do
      {:ok,
       struct!(
         __MODULE__,
         Map.merge(written, %{
           id: id,
           measurement_id: schema.id,
           day: day,
           schema_version: schema.version,
           rollup_id: rollup_id,
           covered: covered,
           tag_sets: tag_sets,
           bytes: bytes,
           sha256: sha256
         })
       ), path}
    end
  end

  @doc """
  Makes such a file in memory, for a pack, and checks it in the same way. Returns
  `{:ok, segment, bytes}`.
  """
  def build(schema, day, chunks, rollup \\ nil) do
    {rollup_id, covered} =
      with({rollup, covered} <- rollup, do: {rollup.id, covered}) || {0, 0}

    with {:ok, bytes, written, tag_sets} <- Adapter.build(schema, chunks),
         {:ok, found} <- Adapter.describe_fast({:binary, bytes}, schema),
         :ok <- same(written, found) do
      {:ok,
       struct!(
         __MODULE__,
         Map.merge(written, %{
           id: Layout.new_id(),
           measurement_id: schema.id,
           day: day,
           schema_version: schema.version,
           rollup_id: rollup_id,
           covered: covered,
           tag_sets: tag_sets,
           bytes: byte_size(bytes),
           sha256: :crypto.hash(:sha256, bytes)
         })
       ), bytes}
    end
  end

  defp same(written, written), do: :ok

  defp same(written, found),
    do: {:error, {:segment_mismatch, %{written: written, found: found}}}

  @doc """
  Tells for sure that no row of a file has these tags. `false` proves nothing. `known` are the
  tags of the schema that the file was written with.
  """
  def excludes?(_segment, _known, []), do: false

  def excludes?(segment, known, tags) do
    Enum.any?(tags, fn {name, value} ->
      case Enum.find_index(known, &(&1 == name)) do
        # A file from before a tag was added has no point with it.
        nil ->
          true

        at ->
          with [_ | _] = set <- Enum.at(segment.tag_sets, at),
               do: value not in set,
               else: (set -> set == [])
      end
    end)
  end

  @doc "Checks that a committed file is there, with its size. Cheap, and done at every open."
  def check_presence(root, segment) do
    path = Layout.segment(root, segment)

    case File.lstat(path) do
      {:ok, %{type: :regular, size: size}} when size == segment.bytes -> :ok
      {:ok, %{type: :regular, size: size}} -> corrupt(segment, path, {:size, size})
      {:ok, %{type: type}} -> corrupt(segment, path, {:unexpected_file_type, type})
      {:error, reason} -> corrupt(segment, path, reason)
    end
  end

  @doc """
  What Vortex can open: the path of a file, or `{:binary, bytes}` of a table in a pack. With `check?`
  the checksum is compared.
  """
  def source(root, segment, check?)

  def source(root, %{pack: nil} = segment, check?) do
    path = Layout.segment(root, segment)

    case if(check?, do: Disk.sha256(path), else: {:ok, segment.sha256}) do
      {:ok, sha256} when sha256 == segment.sha256 -> {:ok, path}
      {:ok, _} -> corrupt(segment, path, :checksum)
      {:error, {:io, %{reason: reason}}} -> corrupt(segment, path, reason)
    end
  end

  def source(root, segment, check?) do
    path = Layout.segment(root, segment)

    with {:ok, bytes} <- Pack.read(path, segment),
         :ok <- if(check?, do: Pack.check_bytes(path, segment, bytes), else: :ok),
         do: {:ok, {:binary, bytes}}
  end

  @doc "All bytes of a table, compared with the checksum."
  def bytes(root, segment) do
    case source(root, segment, true) do
      {:ok, {:binary, bytes}} ->
        {:ok, bytes}

      {:ok, path} ->
        with {:ok, bytes} <- File.read(path),
             :ok <- Pack.check_bytes(path, segment, bytes) do
          {:ok, bytes}
        else
          {:error, reason} when is_atom(reason) -> corrupt(segment, path, reason)
          error -> error
        end

      error ->
        error
    end
  end

  @doc "Compares a table with everything that is known about it."
  def check_fully(root, segment, schema) do
    path = Layout.segment(root, segment)

    with :ok <- if(segment.pack, do: :ok, else: check_presence(root, segment)),
         {:ok, source} <- source(root, segment, true),
         {:ok, found} <- Adapter.describe(source, schema) do
      if found == Map.take(segment, Map.keys(found)),
        do: check_tag_sets(segment, path, source, schema),
        else: corrupt(segment, path, :statistics)
    end
  end

  defp check_tag_sets(segment, path, source, schema) do
    wanted = for {tag, set} <- Enum.zip(schema.tags, segment.tag_sets), set, do: {tag, set}

    case Adapter.tag_sets(source, Enum.map(wanted, &elem(&1, 0))) do
      {:ok, found} ->
        if found == Enum.map(wanted, &elem(&1, 1)),
          do: :ok,
          else: corrupt(segment, path, :tag_sets)

      error ->
        error
    end
  end

  def corrupt(segment, path, reason),
    do: {:error, {:corrupt_segment, %{segment: segment.id, path: path, reason: reason}}}
end

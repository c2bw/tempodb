defmodule TempoDB.Pack do
  @moduledoc false
  # Many small tables of one UTC day, or of summaries of one month, in one file: complete Vortex files one after another, then an
  # index of them. The manifest has the checksum of the index, and the index has those of the tables.
  # See docs/design-packed-files.md.
  #
  # All tables are points, or all are rollups. There is at most one for each measurement or rollup.

  alias TempoDB.Segment
  alias TempoDB.Storage.{Codec, Disk}

  @magic "TMPOPAK1"
  @end_magic "TMPOPAKE"
  @header_bytes 44
  @end_bytes 52
  @max_index_bytes 64 * 1024 * 1024

  # Up to these sizes a table goes into a pack. To read one, all of its bytes are loaded.
  @small_rows 16_384
  @small_bytes 512 * 1024

  # What the manifest has of a pack. `dropped` are the offsets of tables that no longer count, in order.
  @enforce_keys [:id, :day, :bytes, :index_offset, :index_bytes, :index_sha256, :tables]
  defstruct @enforce_keys ++ [dropped: []]

  @type t :: %__MODULE__{}

  @doc "Whether a table of so many rows may be built in memory for a pack."
  def few?(rows), do: rows <= @small_rows

  @doc "Whether a table of so many bytes belongs in a pack."
  def small?(bytes), do: bytes <= @small_bytes

  @doc """
  Starts a new file. Add tables with `append/3`, and end it with `finish/1`. After an error of these
  the file is closed, but still there. `abort/1` closes it at any other time.
  """
  def create(disk, path, database_id, id, day) do
    with {:ok, io} <- Disk.open(path, [:write, :exclusive]) do
      write(
        %{
          disk: disk,
          path: path,
          io: io,
          database_id: database_id,
          id: id,
          day: day,
          at: @header_bytes,
          tables: []
        },
        header(database_id, id)
      )
    end
  end

  @doc "Adds the bytes of a table that `Segment.build/4` made, or that are in another pack."
  def append(pack, segment, bytes) do
    table = %{segment | pack: pack.id, offset: pack.at}

    with {:ok, pack} <- write(pack, bytes),
         do: {:ok, %{pack | at: pack.at + byte_size(bytes), tables: [table | pack.tables]}}
  end

  @doc """
  Writes the index, syncs the file, and reads all of it back. Returns `{:ok, pack, tables}`. The file
  is not durable under its name yet.
  """
  def finish(writer) do
    tables = Enum.reverse(writer.tables)
    index = index(tables)
    sum = :crypto.hash(:sha256, index)
    size = byte_size(index)

    pack = %__MODULE__{
      id: writer.id,
      day: writer.day,
      bytes: writer.at + size + @end_bytes,
      index_offset: writer.at,
      index_bytes: size,
      index_sha256: sum,
      tables: length(tables)
    }

    ending = [<<writer.at::64, size::32>>, sum, @end_magic]

    with {:ok, _} <- write(writer, [index, ending]),
         synced = Disk.sync(writer.disk, writer.io, writer.path),
         :ok <- with(:ok <- abort(writer), do: synced),
         :ok <- verify_written(writer.path, writer.database_id, pack, tables) do
      {:ok, pack, tables}
    else
      {:ok, _} -> corrupt(writer.path, writer.id, :mismatch)
      error -> error
    end
  end

  defp verify_written(path, database_id, pack, tables) do
    with_file(path, pack.id, fn io, size ->
      with :ok <- if(size == pack.bytes, do: :ok, else: {:error, {:size, size}}),
           {:ok, head} <- read_at(io, 0, @header_bytes),
           :ok <- if(head == header(database_id, pack.id), do: :ok, else: {:error, :header}),
           {:ok, ending} <- read_at(io, size - @end_bytes, @end_bytes),
           <<offset::64, length::32, sum::binary-32, @end_magic>> <- ending,
           true <-
             (offset == pack.index_offset and length == pack.index_bytes and
                sum == pack.index_sha256) || {:error, :mismatch},
           {:ok, ^tables} <- read_index(io, pack) do
        check_open(io, path, tables)
      else
        {:ok, _} -> {:error, :mismatch}
        {:error, _} = error -> error
        _ -> {:error, :framing}
      end
    end)
  end

  def abort(writer) do
    _ = :file.close(writer.io)
    :ok
  end

  defp write(writer, data) do
    with {:error, _} = error <- Disk.append(writer.disk, writer.io, writer.path, data) do
      abort(writer)
      error
    else
      :ok -> {:ok, writer}
    end
  end

  defp header(database_id, id) do
    head = <<@magic, database_id::binary-16, Base.decode16!(id, case: :lower)::binary-16>>
    <<head::binary, :erlang.crc32(head)::32>>
  end

  defp index(tables) do
    IO.iodata_to_binary([
      <<length(tables)::32>>
      | Enum.map(tables, &[<<&1.offset::64>> | Codec.segment(&1)])
    ])
  end

  @doc """
  Reads the index of a pack as the manifest names it, and checks it. Returns `{:ok, tables}`, without
  those that were dropped. The checksums of the tables are for `check/2`.
  """
  def load(path, database_id, pack) do
    with_file(path, pack.id, fn io, size ->
      with :ok <- if(size == pack.bytes, do: :ok, else: {:error, {:size, size}}),
           {:ok, head} <- read_at(io, 0, @header_bytes),
           :ok <- if(head == header(database_id, pack.id), do: :ok, else: {:error, :header}),
           {:ok, tables} <- read_index(io, pack) do
        leave_out(tables, pack.dropped)
      end
    end)
  end

  @doc "Finds out about a pack from the file alone. Returns `{:ok, {database_id, pack}}`."
  def find(path) do
    with_file(path, nil, fn io, size ->
      with true <- size > @header_bytes + @end_bytes || {:error, {:size, size}},
           {:ok, head} <- read_at(io, 0, @header_bytes),
           {:ok, {database_id, id}} <- take_header(head),
           {:ok, ending} <- read_at(io, size - @end_bytes, @end_bytes),
           <<offset::64, length::32, sum::binary-32, @end_magic>> <- ending,
           pack = %__MODULE__{
             id: id,
             day: nil,
             bytes: size,
             index_offset: offset,
             index_bytes: length,
             index_sha256: :binary.copy(sum),
             tables: nil
           },
           {:ok, [first | _] = tables} <- read_index(io, pack) do
        {:ok, {database_id, %{pack | day: first.day, tables: length(tables)}}}
      else
        {:error, _} = error -> error
        _ -> {:error, :framing}
      end
    end)
  end

  @doc "The database and the ID that the header has, as `{:ok, {database_id, id}}`."
  def owner(path) do
    with_file(path, nil, fn io, _ ->
      with {:ok, head} <- read_at(io, 0, @header_bytes), do: take_header(head)
    end)
  end

  @doc "Reads the bytes of a table. They were not compared with the checksum."
  def read(path, table) do
    with_file(path, table.id, fn io, _ -> read_at(io, table.offset, table.bytes) end)
  end

  @doc "Compares tables with their checksums."
  def check(_path, []), do: :ok

  def check(path, tables) do
    with_file(path, hd(tables).id, fn io, _ -> check_open(io, path, tables) end)
  end

  defp check_open(io, path, tables) do
    Enum.reduce_while(tables, :ok, fn table, :ok ->
      case read_at(io, table.offset, table.bytes) do
        {:ok, bytes} ->
          case check_bytes(path, table, bytes) do
            :ok -> {:cont, :ok}
            error -> {:halt, error}
          end

        {:error, reason} ->
          {:halt, corrupt(path, table.id, reason)}
      end
    end)
  end

  @doc "Compares the bytes of a table, as `read/2` returns them, with its checksum."
  def check_bytes(path, table, bytes) do
    if :crypto.hash(:sha256, bytes) == table.sha256,
      do: :ok,
      else: corrupt(path, table.id, :checksum)
  end

  defp take_header(<<head::binary-40, sum::32>>) do
    with true <- :erlang.crc32(head) == sum,
         <<@magic, database_id::binary-16, id::binary-16>> <- head do
      {:ok, {:binary.copy(database_id), Base.encode16(id, case: :lower)}}
    else
      _ -> {:error, :header}
    end
  end

  # The index is right behind the tables, and the end of the file right behind the index.
  defp read_index(io, pack) do
    %{index_offset: offset, index_bytes: length} = pack

    with true <-
           (length <= @max_index_bytes and offset + length + @end_bytes == pack.bytes) ||
             {:error, :framing},
         {:ok, index} <- read_at(io, offset, length),
         true <- :crypto.hash(:sha256, index) == pack.index_sha256 || {:error, :index_checksum},
         {:ok, tables} <- Codec.run(fn -> take_index(index, pack.id) end) do
      if consistent?(tables, pack), do: {:ok, tables}, else: {:error, :inconsistent}
    end
  end

  defp take_index(<<count::32, rest::binary>>, id) do
    case Codec.take_many(rest, count, &take_table(&1, id), []) do
      {tables, ""} -> tables
      _ -> Codec.malformed(:trailing_bytes)
    end
  end

  defp take_index(_, _), do: Codec.malformed(:size)

  defp take_table(<<offset::64, rest::binary>>, id) do
    {segment, rest} = Codec.take_segment(rest)
    {%{segment | pack: id, offset: offset}, rest}
  end

  defp take_table(_, _), do: Codec.malformed(:size)

  defp consistent?([], _), do: false

  defp consistent?([first | _] = tables, pack) do
    ends = Enum.map(tables, &(&1.offset + &1.bytes))

    pack.day in [nil, first.day] and pack.tables in [nil, length(tables)] and
      Enum.map(tables, & &1.offset) ++ [pack.index_offset] == [@header_bytes | ends] and
      Enum.all?(tables, &(&1.day == first.day and &1.rollup_id > 0 == first.rollup_id > 0)) and
      unique?(tables, & &1.id) and unique?(tables, &Segment.subject/1)
  end

  defp unique?(tables, key), do: MapSet.size(MapSet.new(tables, key)) == length(tables)

  defp leave_out(tables, dropped) do
    {gone, kept} = Enum.split_with(tables, &(&1.offset in dropped))
    if length(gone) == length(dropped), do: {:ok, kept}, else: {:error, :inconsistent}
  end

  defp with_file(path, id, fun) do
    with {:ok, %{type: :regular, size: size}} <- File.lstat(path),
         {:ok, io} <- :file.open(path, [:read, :raw, :binary]) do
      try do
        case fun.(io, size) do
          {:error, {:corrupt_segment, _}} = error -> error
          {:error, reason} -> corrupt(path, id, reason)
          result -> result
        end
      after
        :file.close(io)
      end
    else
      {:ok, %{type: type}} -> corrupt(path, id, {:unexpected_file_type, type})
      {:error, reason} -> corrupt(path, id, reason)
    end
  end

  defp read_at(_, _, 0), do: {:ok, ""}

  defp read_at(io, offset, length) do
    case :file.pread(io, offset, length) do
      {:ok, bytes} when byte_size(bytes) == length -> {:ok, bytes}
      {:ok, _} -> {:error, :size}
      :eof -> {:error, :size}
      {:error, reason} -> {:error, reason}
    end
  end

  defp corrupt(path, id, reason), do: Segment.corrupt(%{id: id}, path, reason)
end

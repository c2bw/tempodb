defmodule TempoDB.Storage.WAL do
  @moduledoc false
  # The log: files of checksummed frames, one per batch. See docs/storage-format.md.
  #
  # The process that opens a log for writing must use it alone, and must stop appending after the
  # first error.

  alias TempoDB.{Options, Schema}
  alias TempoDB.Storage.{Codec, Disk, Layout}

  @magic "TMPOWAL2"
  @frame "TPF1"
  @header 36
  @frame_header 24

  # `size` is the end of the last good frame.
  @enforce_keys [:path, :first_seq, :size, :io]
  defstruct @enforce_keys

  @type t :: %__MODULE__{}

  def header_size, do: @header

  @doc "Creates an empty log durably, replacing one of the same name, and opens it."
  def create(disk, root, database_id, first_seq) do
    path = Layout.wal(root, first_seq)
    head = <<@magic, database_id::binary-16, first_seq::64>>
    data = <<head::binary, :erlang.crc32(head)::32>>

    with :ok <- Disk.publish(disk, Path.join([root, "tmp", "wal"]), path, data),
         do: open(path, first_seq, @header)
  end

  @doc "Opens an existing log to append at its end, which must be `size`."
  def open(path, first_seq, size) do
    with {:ok, io} <- Disk.open(path, [:read, :append]),
         do: {:ok, %__MODULE__{path: path, first_seq: first_seq, size: size, io: io}}
  end

  def close(%__MODULE__{io: io}), do: :file.close(io)

  @doc """
  Encodes a batch: new schemas, then rows as `{measurement_id, row}`. A row has all columns that
  its measurement has after the batch.
  """
  def frame(first_seq, schemas, rows) do
    {payload, _} = payload(schemas, rows)
    seal_payload(first_seq, length(rows), payload)
  end

  @doc "The payload of such a batch, and at which byte its rows begin."
  def payload(schemas, rows) do
    new = Map.new(schemas, &{&1.id, &1})
    rows = if new == %{}, do: rows, else: Enum.map(rows, &complete(&1, new))

    head = IO.iodata_to_binary([<<length(schemas)::16>>, Enum.map(schemas, &Codec.schema/1)])
    payload = Enum.reduce(rows, head, fn {id, row}, done -> Codec.row(done, id, row) end)
    {payload, byte_size(head)}
  end

  @doc "Seals a payload into a frame, which is `overhead/0` bytes longer."
  def seal_payload(first_seq, rows, payload), do: seal(first_seq, rows, payload)

  def overhead, do: @frame_header + 4

  @doc "The bytes of a frame that `fold/5` read."
  def again(frame), do: seal(frame.first_seq, frame.rows, frame.payload)

  defp seal(first_seq, rows, payload) do
    head = <<@frame, byte_size(payload)::32, first_seq::64, rows::32>>
    head = <<head::binary, :erlang.crc32(head)::32>>
    [head, payload, <<:erlang.crc32([head, payload])::32>>]
  end

  defp complete({id, row}, new) do
    case new do
      %{^id => schema} -> {id, Schema.pad(row, schema)}
      _ -> {id, row}
    end
  end

  @doc "Appends one or more frames and syncs once. After an error the end of the file is unknown."
  def append(disk, %__MODULE__{} = wal, frames, size \\ nil) do
    with :ok <- Disk.append(disk, wal.io, wal.path, frames),
         :ok <- Disk.barrier(disk, :wal_appended),
         :ok <- Disk.sync(disk, wal.io, wal.path, :wal_sync),
         :ok <- Disk.barrier(disk, :wal_synced),
         do: {:ok, %{wal | size: wal.size + (size || IO.iodata_length(frames))}}
  end

  @doc """
  Reads the frames of a file in order and folds `fun.(frame, acc)` over them, where a frame is
  `%{first_seq, rows, payload}`. `fun` returns `{:ok, acc}` or an error.

  Returns `{:ok, acc, last_seq, size, tail}`. The tail is nil, or how many bytes of an incomplete
  frame follow the last whole one. Everything else that is wrong is an error.
  """
  def fold(path, database_id, first_seq, acc, fun) do
    with {:ok, io} <- Disk.open(path, [:read, {:read_ahead, 1024 * 1024}]) do
      try do
        with :ok <- header(io, path, database_id, first_seq),
             {:ok, size} <- position(io, path, :eof),
             {:ok, _} <- position(io, path, @header) do
          frames(io, path, %{at: @header, size: size, next: first_seq}, acc, fun)
        end
      after
        :file.close(io)
      end
    end
  end

  defp header(io, path, database_id, first_seq) do
    case :file.read(io, @header) do
      {:ok, <<head::binary-32, sum::32>>} ->
        cond do
          :erlang.crc32(head) != sum ->
            corrupt(path, 0, :header_checksum)

          binary_part(head, 0, 8) != @magic ->
            corrupt(path, 0, :identity)

          binary_part(head, 8, 24) != <<database_id::binary, first_seq::64>> ->
            corrupt(path, 0, :identity)

          true ->
            :ok
        end

      _ ->
        corrupt(path, 0, :header)
    end
  end

  defp position(io, path, at) do
    case :file.position(io, at) do
      {:ok, position} -> {:ok, position}
      {:error, reason} -> corrupt(path, 0, reason)
    end
  end

  defp frames(io, path, s, acc, fun) do
    left = s.size - s.at

    cond do
      left == 0 ->
        {:ok, acc, s.next - 1, s.at, nil}

      left < @frame_header ->
        # Too short to have a checksum. What is there must still look like the start of a frame.
        with {:ok, bytes} <- read(io, path, s.at, left) do
          known = min(left, 4)

          if binary_part(bytes, 0, known) == binary_part(@frame, 0, known),
            do: {:ok, acc, s.next - 1, s.at, left},
            else: corrupt(path, s.at, :frame_header)
        end

      true ->
        with {:ok, head} <- read(io, path, s.at, @frame_header),
             {:ok, length, rows} <- frame_header(head, path, s) do
          if left < @frame_header + length + 4 do
            {:ok, acc, s.next - 1, s.at, left}
          else
            with {:ok, body} <- read(io, path, s.at, length + 4),
                 {payload, <<sum::32>>} = :erlang.split_binary(body, length),
                 :ok <- checksum([head, payload], sum, path, s.at),
                 frame = %{first_seq: s.next, rows: rows, payload: payload, path: path, at: s.at},
                 {:ok, acc} <- fun.(frame, acc) do
              s = %{s | at: s.at + @frame_header + length + 4, next: s.next + rows}
              frames(io, path, s, acc, fun)
            end
          end
        end
    end
  end

  defp frame_header(<<head::binary-20, sum::32>>, path, s) do
    with :ok <- checksum(head, sum, path, s.at),
         <<@frame, length::32, first_seq::64, rows::32>> <- head do
      cond do
        length > Options.hard_batch_bytes() -> corrupt(path, s.at, :frame_too_large)
        first_seq != s.next -> corrupt(path, s.at, {:sequence, first_seq, expected: s.next})
        rows == 0 -> corrupt(path, s.at, :empty_frame)
        true -> {:ok, length, rows}
      end
    else
      {:error, _} = error -> error
      _ -> corrupt(path, s.at, :frame_header)
    end
  end

  defp checksum(data, sum, path, at),
    do: if(:erlang.crc32(data) == sum, do: :ok, else: corrupt(path, at, :checksum))

  defp read(io, path, at, count) do
    case :file.read(io, count) do
      {:ok, bytes} when byte_size(bytes) == count -> {:ok, bytes}
      {:error, reason} -> corrupt(path, at, reason)
      _ -> corrupt(path, at, :short_read)
    end
  end

  @doc "Decodes a frame, given the schemas by ID so far. Returns the new schemas and the rows."
  def decode(frame, schemas) do
    with {:ok, {new, all, rows}} <- decode_schemas(frame, schemas),
         {:ok, rows} <-
           Codec.run(fn -> Codec.take_rows(rows, frame.first_seq, frame.rows, all) end) do
      {:ok, {new, rows}}
    else
      {:error, reason} when is_atom(reason) -> bad_payload(frame, reason)
      error -> error
    end
  end

  @doc "Decodes only the schemas of a frame. Returns the new ones, all by ID, and the bytes of the rows."
  def decode_schemas(frame, schemas) do
    Codec.run(fn ->
      <<count::16, rest::binary>> =
        if byte_size(frame.payload) >= 2, do: frame.payload, else: Codec.malformed(:size)

      {new, rest} = Codec.take_many(rest, count, &Codec.take_schema/1, [])
      all = Map.merge(schemas, Map.new(new, &{&1.id, &1}))
      names = all |> Map.values() |> Enum.map(& &1.measurement)

      valid? =
        names == Enum.uniq(names) and length(Enum.uniq_by(new, & &1.id)) == count and
          Enum.all?(new, fn schema ->
            old = schemas[schema.id]
            if old, do: Schema.follows?(schema, old), else: schema.version == 1
          end)

      if !valid?, do: Codec.malformed(:schema)

      {new, all, rest}
    end)
    |> case do
      {:ok, decoded} -> {:ok, decoded}
      {:error, reason} -> bad_payload(frame, reason)
    end
  end

  @doc "The error for a frame whose payload is not one."
  def bad_payload(frame, reason), do: corrupt(frame.path, frame.at, {:payload, reason})

  def corrupt(path, offset, reason),
    do: {:error, {:corrupt_wal, %{file: Path.basename(path), offset: offset, reason: reason}}}
end

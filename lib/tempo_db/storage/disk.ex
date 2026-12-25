defmodule TempoDB.Storage.Disk do
  @moduledoc false
  # Every change that TempoDB itself makes on disk goes through here, so that tests can make any
  # step fail and stop a process between two steps. Vortex writes its files on its own, see
  # TempoDB.Storage.Vortex.
  #
  # A hook gets the step and the path. It returns `:ok` to go on, `{:error, reason}` to fail, or
  # `{:partial, bytes, reason}` for a write that ends in between. It may also never return.

  defstruct [:hook]

  @type t :: %__MODULE__{hook: (atom(), Path.t() -> term()) | nil}
  @type error :: {:error, {:io, map()}}

  @doc "Names a point in a protocol, where tests may stop the VM."
  @spec barrier(t(), atom()) :: :ok | error()
  def barrier(disk, name), do: step(disk, name, "", fn -> :ok end)

  def append(disk, io, path, data) do
    case hook(disk, :append, path) do
      {:partial, bytes, reason} ->
        :ok = :file.write(io, binary_part(IO.iodata_to_binary(data), 0, bytes))
        # With a function in place of a reason, the test takes over with half of it written.
        reason = if is_function(reason), do: reason.(), else: reason
        failed(:append, path, reason)

      :ok ->
        wrap(:file.write(io, data), :append, path)

      {:error, reason} ->
        failed(:append, path, reason)
    end
  end

  def sync(disk, io, path, operation \\ :sync),
    do: step(disk, operation, path, fn -> :file.sync(io) end)

  @doc "Makes the entries of a directory durable."
  def sync_dir(disk, path) do
    step(disk, :sync_dir, path, fn ->
      with {:ok, io} <- :file.open(path, [:raw, :read, :directory]) do
        try do
          :file.sync(io)
        after
          :file.close(io)
        end
      end
    end)
  end

  @doc """
  Creates a directory and makes it durable in its parent. An existing one is fine, but is synced
  too: an earlier try may have ended between the two steps.
  """
  def mkdir(disk, path) do
    case step(disk, :mkdir, path, fn -> :file.make_dir(path) end) do
      :ok -> sync_dir(disk, Path.dirname(path))
      {:error, {:io, %{reason: :eexist}}} -> existing(disk, path)
      error -> error
    end
  end

  defp existing(disk, path) do
    with :ok <- directory(path), do: sync_dir(disk, Path.dirname(path))
  end

  @doc "Accepts a directory that is not a symbolic link."
  def directory(path) do
    case File.lstat(path) do
      {:ok, %{type: :directory}} -> :ok
      {:ok, %{type: type}} -> failed(:open, path, {:unexpected_file_type, type})
      {:error, reason} -> failed(:open, path, reason)
    end
  end

  @doc "Writes and syncs a new file. It is not durable under its name yet."
  def write_new(disk, path, data) do
    with {:ok, io} <- open(path, [:write]) do
      try do
        with :ok <- append(disk, io, path, data), do: sync(disk, io, path)
      after
        :file.close(io)
      end
    end
  end

  def open(path, modes),
    do: wrap(:file.open(path, [:raw, :binary | modes]), :open, path)

  def rename(disk, from, to),
    do: step(disk, :rename, to, fn -> :file.rename(from, to) end)

  @doc "Gives a file a second name, and fails when that name is taken."
  def link(disk, from, to),
    do: step(disk, :link, to, fn -> :file.make_link(from, to) end)

  @doc "Writes a file beside its place and moves it there, durably."
  def publish(disk, staging, path, data) do
    with :ok <- write_new(disk, staging, data),
         :ok <- rename(disk, staging, path),
         do: sync_dir(disk, Path.dirname(path))
  end

  def delete(disk, path) do
    case step(disk, :delete, path, fn -> :file.delete(path) end) do
      {:error, {:io, %{reason: :enoent}}} -> :ok
      result -> result
    end
  end

  @doc "Removes a directory if nothing is in it. It does not matter whether that works."
  def remove_empty(disk, path) do
    _ = step(disk, :remove_empty, path, fn -> :file.del_dir(path) end)
    :ok
  end

  @doc "Cuts a file to a size and syncs it."
  def truncate(disk, path, size) do
    with {:ok, io} <- open(path, [:read, :write]) do
      try do
        with {:ok, _} <- wrap(:file.position(io, size), :truncate, path),
             :ok <- step(disk, :truncate, path, fn -> :file.truncate(io) end),
             do: sync(disk, io, path)
      after
        :file.close(io)
      end
    end
  end

  @doc "Reads a regular file of at most `max` bytes."
  def read(path, max) do
    with {:ok, stat} <- wrap(File.lstat(path), :read, path) do
      cond do
        stat.type != :regular -> failed(:read, path, {:unexpected_file_type, stat.type})
        stat.size > max -> failed(:read, path, {:too_large, stat.size})
        true -> wrap(File.read(path), :read, path)
      end
    end
  end

  @doc "Bytes that this user can still write in the file system of a path, if `df` tells."
  def free_bytes(path) do
    with {out, 0} <- System.cmd("df", ["-Pk", "--", path], stderr_to_stdout: true),
         [_, line | _] <- String.split(out, "\n"),
         [_, _, _, free | _] <- String.split(line),
         {kib, ""} <- Integer.parse(free),
         do: {:ok, kib * 1024},
         else: (_ -> :unknown)
  rescue
    _ -> :unknown
  end

  @doc "Copies a file, syncs the copy, and returns the checksum of what was read."
  def copy(disk, from, to) do
    with :ok <- step(disk, :copy, to, fn -> :ok end),
         {:ok, input} <- open(from, [:read]) do
      try do
        with {:ok, output} <- open(to, [:write, :exclusive]) do
          try do
            with {:ok, sum} <- copy_all(input, output, {from, to}, :crypto.hash_init(:sha256)),
                 :ok <- sync(disk, output, to),
                 do: {:ok, sum}
          after
            :file.close(output)
          end
        end
      after
        :file.close(input)
      end
    end
  end

  defp copy_all(input, output, {from, to} = paths, sum) do
    case :file.read(input, 1024 * 1024) do
      {:ok, data} ->
        with :ok <- wrap(:file.write(output, data), :copy, to),
             do: copy_all(input, output, paths, :crypto.hash_update(sum, data))

      :eof ->
        {:ok, :crypto.hash_final(sum)}

      {:error, reason} ->
        failed(:read, from, reason)
    end
  end

  def sha256(path) do
    with {:ok, io} <- open(path, [:read, {:read_ahead, 0}]) do
      try do
        hash(io, path, :crypto.hash_init(:sha256))
      after
        :file.close(io)
      end
    end
  end

  defp hash(io, path, state) do
    case :file.read(io, 1024 * 1024) do
      {:ok, data} -> hash(io, path, :crypto.hash_update(state, data))
      :eof -> {:ok, :crypto.hash_final(state)}
      {:error, reason} -> failed(:read, path, reason)
    end
  end

  def step(disk, operation, path, fun) do
    case hook(disk, operation, path) do
      :ok -> wrap(fun.(), operation, path)
      {:error, reason} -> failed(operation, path, reason)
    end
  end

  defp hook(%{hook: nil}, _operation, _path), do: :ok
  defp hook(%{hook: hook}, operation, path), do: hook.(operation, path)

  defp wrap({:error, reason}, operation, path), do: failed(operation, path, reason)
  defp wrap(result, _operation, _path), do: result

  defp failed(operation, path, reason),
    do: {:error, {:io, %{operation: operation, path: path, reason: reason}}}
end

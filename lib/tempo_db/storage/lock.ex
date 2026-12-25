defmodule TempoDB.Storage.Lock do
  @moduledoc false
  # An exclusive lock on a directory, held by the operating system.
  #
  # OTP has no flock(2). A small helper process holds it instead: flock(1) locks the file and
  # becomes a shell that waits for a line or the end of its input. The kernel drops the lock when
  # that process ends, which it does when this VM asks for it, closes the port, or dies.
  #
  # The holder must watch the port: when the helper ends first, the lock is lost.

  alias TempoDB.Storage.Lock

  @enforce_keys [:port]
  defstruct [:port]

  @type t :: %Lock{port: port()}

  @conflict 75
  @wait "echo ready; read _; exit 0"

  @doc """
  Locks a file, creating it when missing. Waits up to `timeout` milliseconds for another holder.
  """
  @spec acquire(Path.t(), non_neg_integer()) ::
          {:ok, t()} | {:error, :already_open | {:lock_unavailable, map()}}
  def acquire(path, timeout) do
    with {:ok, flock} <- executable("flock"),
         {:ok, shell} <- executable("sh") do
      seconds = :erlang.float_to_binary(timeout / 1000, decimals: 3)
      wait = if timeout == 0, do: ["-n"], else: ["-w", seconds]
      args = wait ++ ["-E", "#{@conflict}", "--no-fork", path, shell, "-c", @wait]

      port =
        Port.open({:spawn_executable, flock}, [
          :binary,
          :exit_status,
          :use_stdio,
          :stderr_to_stdout,
          args: args
        ])

      await(port, "", timeout + 10_000)
    end
  end

  defp await(port, output, timeout) do
    receive do
      {^port, {:data, "ready\n"}} ->
        {:ok, %Lock{port: port}}

      {^port, {:data, data}} ->
        await(port, output <> data, timeout)

      {^port, {:exit_status, @conflict}} ->
        {:error, :already_open}

      {^port, {:exit_status, status}} ->
        reason = %{exit_status: status, output: String.slice(output, 0, 500)}
        {:error, {:lock_unavailable, reason}}
    after
      timeout ->
        close(port)
        {:error, {:lock_unavailable, %{reason: :timeout}}}
    end
  end

  @doc "Releases the lock and returns when it is free."
  @spec release(t()) :: :ok
  def release(%Lock{port: port}) do
    if held?(%Lock{port: port}) do
      Port.command(port, "\n")

      receive do
        {^port, {:exit_status, _}} -> :ok
      after
        5_000 -> close(port)
      end
    end

    :ok
  rescue
    # The helper ended in between.
    ArgumentError -> :ok
  end

  @doc "Tells whether the helper still runs, as far as this VM knows."
  @spec held?(t()) :: boolean()
  def held?(%Lock{port: port}), do: Port.info(port) != nil

  defp close(port) do
    Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp executable(name) do
    case System.find_executable(name) do
      nil -> {:error, {:lock_unavailable, %{missing_executable: name}}}
      path -> {:ok, path}
    end
  end
end

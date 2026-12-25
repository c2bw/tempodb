defmodule TempoDB.Spikes.FilesystemContractTest do
  @moduledoc """
  Spike B: exclusion between VMs, atomic replacement and synchronization on this system.
  """
  use ExUnit.Case, async: true

  alias TempoDB.Storage.Lock
  alias TempoDB.TestVM

  @moduletag :tmp_dir

  @hold """
  {:ok, _lock} = TempoDB.Storage.Lock.acquire(hd(System.argv()), 0)
  IO.puts("LOCKED")
  Process.sleep(:infinity)
  """

  test "one holder per file, whatever the path, inside one VM", %{tmp_dir: dir} do
    path = Path.join(dir, "LOCK")
    link = Path.join(dir, "alias")
    File.ln_s!(dir, link)
    assert {:ok, lock} = Lock.acquire(path, 0)
    assert Lock.held?(lock)
    assert {:error, :already_open} = Lock.acquire(path, 0)
    assert {:error, :already_open} = Lock.acquire(Path.join(link, "LOCK"), 50)
    assert :ok = Lock.release(lock)
    refute Lock.held?(lock)
    # The file stays, and does not stand for an owner.
    assert File.exists?(path)
    assert {:ok, lock} = Lock.acquire(path, 0)
    assert :ok = Lock.release(lock)
    assert :ok = Lock.release(lock)
  end

  test "another VM is kept out, and SIGKILL frees the lock", %{tmp_dir: dir} do
    path = Path.join(dir, "LOCK")
    vm = TestVM.start(@hold, [path])
    assert {:ok, _, "LOCKED"} = TestVM.await_line(vm, "LOCKED")
    assert {:error, :already_open} = Lock.acquire(path, 0)
    started = System.monotonic_time(:millisecond)
    :ok = TestVM.kill(vm)
    assert {:ok, lock} = Lock.acquire(path, 5_000)
    IO.puts("\n  lock free #{System.monotonic_time(:millisecond) - started} ms after SIGKILL")
    Lock.release(lock)
  end

  test "the owner learns when the helper dies", %{tmp_dir: dir} do
    {:ok, %{port: port} = lock} = Lock.acquire(Path.join(dir, "LOCK"), 0)
    {:os_pid, pid} = Port.info(port, :os_pid)
    TestVM.signal_kill(pid)
    assert_receive {^port, {:exit_status, _}}, 5_000
    refute Lock.held?(lock)
  end

  test "a read-only directory gives an error", %{tmp_dir: dir} do
    File.chmod!(dir, 0o500)
    on_exit(fn -> File.chmod!(dir, 0o700) end)
    assert {:error, {:lock_unavailable, %{output: output}}} = Lock.acquire(Path.join(dir, "L"), 0)
    assert output =~ "ermission"
  end

  test "rename replaces, hard links do not", %{tmp_dir: dir} do
    [a, b] = for name <- ~w(a b), do: Path.join(dir, name)
    File.write!(a, "new")
    File.write!(b, "old")
    assert {:error, :eexist} = :file.make_link(a, b)
    assert :ok = :file.rename(a, b)
    assert File.read!(b) == "new"
    refute File.exists?(a)
  end

  if System.find_executable("strace") do
    test "file and directory sync reach fsync(2)", %{tmp_dir: dir} do
      script = """
      dir = hd(System.argv())
      {:ok, file} = :file.open(Path.join(dir, "data"), [:raw, :binary, :append])
      :ok = :file.write(file, "x")
      :ok = :file.sync(file)
      {:ok, folder} = :file.open(dir, [:raw, :read, :directory])
      :ok = :file.sync(folder)
      """

      trace = Path.join(dir, "trace")
      paths = Enum.flat_map(:code.get_path(), &["-pa", List.to_string(&1)])

      code =
        "'Elixir.Application':ensure_all_started(elixir), [S | A] = init:get_plain_arguments(), 'Elixir.System':argv([list_to_binary(X) || X <- A]), 'Elixir.Code':eval_string(list_to_binary(S)), halt(0)."

      args =
        ["-f", "-y", "-e", "trace=fsync,fdatasync", "-o", trace, "erl"] ++
          paths ++ ["-noshell", "-noinput", "-eval", code, "-extra", script, dir]

      assert {_, 0} = System.cmd("strace", args)
      calls = File.read!(trace)
      assert calls =~ ~r{fsync\(\d+<#{Regex.escape(dir)}/data>\) += 0}
      assert calls =~ ~r{fsync\(\d+<#{Regex.escape(dir)}>\) += 0}
    end
  end
end

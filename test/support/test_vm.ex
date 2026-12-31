defmodule TempoDB.TestVM do
  @moduledoc false
  # Separate BEAM processes, for what one VM cannot show: exclusion, and sudden death.

  @doc "Runs a script to its end and returns its output and status."
  def run(script, args \\ []) do
    System.cmd(executable(), arguments(script, args), env: [{"ERL_CRASH_DUMP_BYTES", "0"}])
  end

  @doc "Starts a script whose lines arrive as `{port, {:data, {:eol, line}}}`."
  def start(script, args \\ []) do
    port =
      Port.open({:spawn_executable, executable()}, [
        :binary,
        :exit_status,
        :use_stdio,
        {:line, 65_536},
        env: [{~c"ERL_CRASH_DUMP_BYTES", ~c"0"}],
        args: arguments(script, args)
      ])

    {:os_pid, pid} = Port.info(port, :os_pid)
    %{port: port, os_pid: pid}
  end

  @doc "Waits for a line that starts with `prefix` and returns the lines before it, then it."
  def await_line(vm, prefix, timeout \\ 30_000, seen \\ []) do
    port = vm.port

    receive do
      {^port, {:data, {:eol, line}}} ->
        if String.starts_with?(line, prefix),
          do: {:ok, Enum.reverse(seen), line},
          else: await_line(vm, prefix, timeout, [line | seen])

      {^port, {:exit_status, status}} ->
        {:exit, status, Enum.reverse(seen)}
    after
      timeout -> {:timeout, Enum.reverse(seen)}
    end
  end

  @doc "Kills the VM with SIGKILL and waits until it is gone."
  def kill(%{port: port, os_pid: pid}) do
    signal_kill(pid)

    receive do
      {^port, {:exit_status, _}} -> :ok
    after
      10_000 -> raise "the VM #{pid} did not die"
    end
  end

  @doc "Sends SIGKILL. Uses the shell, because slim images have no `kill` of their own."
  def signal_kill(pid), do: {_, 0} = System.cmd("sh", ["-c", "kill -KILL #{pid}"])

  @doc "Polls until the function returns true, for up to thirty seconds, as machines with few CPUs are slow."
  def eventually(fun, tries \\ 3_000) do
    cond do
      fun.() ->
        true

      tries == 0 ->
        false

      true ->
        Process.sleep(10)
        eventually(fun, tries - 1)
    end
  end

  @doc "Counts the descriptors of this VM that point at a path or below it."
  def open_files(path) do
    for fd <- File.ls!("/proc/self/fd"),
        {:ok, target} <- [File.read_link("/proc/self/fd/" <> fd)],
        String.starts_with?(target, path),
        reduce: 0,
        do: (count -> count + 1)
  end

  @doc "Whether an instance has exactly those files open that wait for the next query, and no reader left one."
  def only_idle_files?(db, path) do
    {:ok, context} = TempoDB.Client.context(db)
    {_, %{open_files: idle}} = TempoDB.Catalog.current(context.epoch)
    open_files(path) == :ets.info(idle, :size)
  end

  def rss_kb do
    [_, kb] = Regex.run(~r/VmRSS:\s+(\d+) kB/, File.read!("/proc/self/status"))
    String.to_integer(kb)
  end

  defp executable, do: Path.join([:code.root_dir(), "bin", "erl"])

  # Starts `erl` itself, because `elixir` is a shell script and a signal would only reach that.
  defp arguments(script, args) do
    paths = Enum.flat_map(:code.get_path(), &["-pa", List.to_string(&1)])

    boot = """
    {ok, _} = application:ensure_all_started(elixir),
    'Elixir.Application':ensure_all_started(logger),
    'Elixir.Application':ensure_all_started(tempo_db),
    [Script | Args] = init:get_plain_arguments(),
    'Elixir.System':argv([unicode:characters_to_binary(A) || A <- Args]),
    try 'Elixir.Code':eval_string(unicode:characters_to_binary(Script)), halt(0)
    catch C:R:S -> io:format(standard_error, "~p ~p ~p~n", [C, R, S]), halt(1) end.
    """

    # Many of these run at once, so each gets few schedulers and none that spin.
    schedulers = ~w(+S 2:2 +SDcpu 2:2 +SDio 4 +sbwt none +sbwtdcpu none +sbwtdio none)
    schedulers ++ paths ++ ["-noshell", "-noinput", "-eval", boot, "-extra", script | args]
  end
end

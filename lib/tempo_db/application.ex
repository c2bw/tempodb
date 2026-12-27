defmodule TempoDB.Application do
  @moduledoc false
  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    with {:error, reason} when reason != :disabled <- TempoDB.Native.status() do
      Logger.warning(
        "TempoDB goes on without its native library, and is slower: #{inspect(reason)}"
      )
    end

    children = [
      {Registry, keys: :unique, name: TempoDB.Registry},
      # Partitioned, so that a slow recovery of one database does not delay opening another.
      {PartitionSupervisor, child_spec: DynamicSupervisor, name: TempoDB.Instances}
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: TempoDB.Supervisor)
  end
end

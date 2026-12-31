defmodule TempoDB.Backup do
  @moduledoc false
  # Copies of whole databases, while they are in use.

  alias TempoDB.{Client, Snapshot, Telemetry}
  alias TempoDB.Storage.{Copy, Disk, Layout, Recovery}

  # The lease keeps every file of the manifest. What is written meanwhile is not in the manifest.
  def create(server, destination) do
    with {:ok, context} <- Client.context(server) do
      started = System.monotonic_time()

      result =
        with :ok <- Client.call(context, :flush, 0, :infinity) do
          Snapshot.with_lease(context, :backup, fn %{root: root, manifest: manifest} = lease ->
            disk = %Disk{hook: context.options.fault_hook}
            # Queries go on beside it.
            options = [backup: true, readers: lease.readers + 1]

            with {:ok, destination} <- Copy.destination(root, destination),
                 {:ok, _, summary} <- Copy.run(disk, root, manifest, destination, options) do
              {:ok, summary}
            else
              error -> Snapshot.explain(error, lease)
            end
          end)
        end

      done = with {:ok, summary} <- result, do: summary, else: (_ -> %{})
      files = Map.get(done, :segments, 0) + Map.get(done, :rollup_files, 0)
      sizes = %{files: files, bytes: Map.get(done, :bytes, 0)}
      measurements = Map.put(sizes, :duration, Telemetry.since(started))
      about = %{result: Telemetry.result(result)}
      Telemetry.emit(context.options, [:backup, :stop], measurements, about)
      result
    end
  end

  def restore(backup, destination, disk \\ %Disk{}) do
    with {:ok, root} <- Layout.real_path(backup),
         {:ok, found} <- Layout.identify(root),
         :ok <- if(found.backup?, do: :ok, else: not_a_backup(root)),
         {:ok, destination} <- Copy.destination(root, destination),
         {:ok, manifest} <- Recovery.check(root),
         {:ok, _, summary} <- Copy.run(disk, root, manifest, destination, []),
         do: {:ok, summary}
  end

  defp not_a_backup(root), do: {:error, {:not_a_backup, %{path: root}}}
end

defmodule TempoDB.Telemetry do
  @moduledoc """
  The `:telemetry` events of an instance.

  Every event has the metadata `:name`, the name of the instance or `nil`, and `:path`. Durations
  are in native time units of the monotonic clock. `:result` is `:ok` or the first part of an error, as in
  `:busy` or `:schema_conflict`. Names and values of tags, and values of fields, are never part of
  an event.

  | Event | Measurements | Metadata |
  | --- | --- | --- |
  | `[:tempo_db, :write, :stop]` | `duration`, `points`, `bytes` | `result` |
  | `[:tempo_db, :query, :stop]` | `duration`, `rows_returned`, `rows_read`, `segments_considered`, `segments_pruned`, `segments_opened` | `measurement`, `kind`, `rollup`, `result` |
  | `[:tempo_db, :wal, :sync]` | `duration`, `bytes`, `writes` | `result` |
  | `[:tempo_db, :flush, :stop]` | `duration`, `points`, `segments` | `result` |
  | `[:tempo_db, :maintenance, :stop]` | `duration`, `files_read`, `files_written` | `kind`, `result` |
  | `[:tempo_db, :retention, :stop]` | `files`, `points` | |
  | `[:tempo_db, :recovery, :stop]` | `duration`, `replayed_points`, `replayed_batches`, `discarded_bytes` | |
  | `[:tempo_db, :backup, :stop]` | `duration`, `files`, `bytes` | `result` |

  `bytes` of a write is the estimated memory of its points. The `kind` of a query is `:points`,
  `:columns`, `:export`, `:aggregate`, `:downsample`, `:latest` or `:stream`, and `rollup` is the length of the windows used, in
  microseconds, or `nil`. A failed query has only its `duration`. A stream reports when it ends,
  with the time that its reader took. The `kind` of maintenance is `:compaction` or `:rollup`.

  A segment is the table of one measurement and day, and small ones share a file. The `segments` of a flush
  and the `files` of `:retention` count tables, and `files_read` and `files_written` count files.

  `TempoDB.import/4` reports each of its batches as a write.

  Writes that wait at the same time share a sync, and `writes` says how many did.

  Pressure shows as writes and queries with the result `:busy`.

  Handlers of `:write`, `:query` and `:backup` run in the calling process. All others run in the
  process of the instance, which does nothing else meanwhile, so they must be quick.
  """

  @doc false
  def emit(options, event, measurements, metadata \\ %{}) do
    from = %{name: options.name, path: options.path}
    :telemetry.execute([:tempo_db | event], measurements, Map.merge(metadata, from))
  end

  @doc false
  def write(options, started, points, bytes, result) do
    measurements = %{duration: since(started), points: points, bytes: bytes}
    emit(options, [:write, :stop], measurements, %{result: result(result)})
  end

  @doc false
  def result({:error, {code, _}}), do: code
  def result({:error, code}) when is_atom(code), do: code
  def result({:error, _}), do: :error
  def result(_), do: :ok

  @doc false
  def since(started), do: System.monotonic_time() - started
end

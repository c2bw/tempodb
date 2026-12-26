defmodule TempoDB.Options do
  @moduledoc """
  The options of `TempoDB.open/2` and `TempoDB.start_link/1`, and every limit with its default.

  ## Identity and time

    * `:path` - the directory of the database. Required by `start_link/1`.
    * `:name` - a name to register the instance under.
    * `:durability` - `:sync`, the only mode of this version. A write returns `:ok` once
      `fsync` of the log has succeeded.
    * `:clock` - a function that returns the current time in Unix microseconds. It supplies the
      timestamps that writes leave out.

  ## Flushing

  A flush starts when the first of these is reached. Points then move from memory to Vortex files.

    * `:flush_rows` - buffered points (50,000).
    * `:flush_bytes` - estimated bytes of buffered points (64 MiB).
    * `:flush_interval` - milliseconds since the first buffered point (300,000), or `:infinity`.

  ## Schema

    * `:schema_changes` - `:additive`, the default, lets a point bring new tags and fields and
      leave out known ones. With `:fixed`, the first point of a measurement decides, and any
      difference is an error.

  ## Maintenance

    * `:retention` - how long points are kept, by their own time, as in `{:days, 30}`. `:infinity`
      by default. Older points disappear from queries at once and cannot be written any more.
      Their files are deleted once no point in them is younger. **This deletes data**, and it
      goes by the clock of the system.
    * `:measurement_retention` - other values for some measurements, as in
      `%{"audit" => :infinity, "cpu" => {:days, 7}}`.
    * `:rollups` - summaries to keep, as `{"cpu", {:minutes, 5}}` or with a retention of their
      own, `{"cpu", {:hours, 1}, retention: {:days, 365}}`. See `TempoDB.Rollups`. The window
      must divide a day. A rollup stays, and is kept up to date, also when a later start leaves
      it out. `TempoDB.drop_rollup/3` removes it.
    * `:maintenance` - `:auto`, or `:manual` to merge and delete files only in
      `TempoDB.maintain/1`.
    * `:maintenance_interval` - milliseconds between checks for work (60,000), besides those after
      each flush.
    * `:compact_files` - files of one day that are merged at a time (8). They are next to each
      other in time and of about the same size.
    * `:compact_bytes` - the most bytes of files that are merged into one (64 MiB).

  ## Bounds

    * `:max_buffer_rows` (200,000) and `:max_buffer_bytes` (128 MiB) - the most points held in
      memory, with those being flushed and those waiting to be written. Beyond it, writes return
      `{:error, :busy}`.
    * `:max_batch_points` (10,000) and `:max_batch_bytes` (8 MiB, at most 64 MiB) - one batch.
    * `:max_pending_requests` - calls waiting for the instance (256). Beyond it they return
      `{:error, :busy}`.
    * `:max_measurements` (1,000), `:max_tags` (32) and `:max_fields` (256) - the schema.
    * `:max_name_bytes` - measurement, tag and field names (255, at most 65,535).
    * `:max_string_bytes` - one tag value or string field (65,536).
    * `:max_result_points` (100,000) and `:max_result_bytes` (64 MiB) - the result of one query.
    * `:max_readers` - queries that run at the same time (64).
    * `:max_open_segments` - overlapping files that one query may hold open (64). With 1, aggregates
      read one file after the other, in the calling process.

    * `:max_read_time` - milliseconds that a query or stream may keep its snapshot (300,000), or
      `:infinity`. After that its memory and files are given up, and it ends with the error
      `:snapshot_expired`.

  ## Lifecycle

    * `:lock_timeout` - milliseconds to wait for another owner of the directory (500).
    * `:close_timeout` - milliseconds that `TempoDB.close/1` waits for running queries (5,000).
  """

  @hard_batch_bytes 64 * 1024 * 1024

  @defaults [
    path: nil,
    name: nil,
    durability: :sync,
    clock: nil,
    flush_rows: 50_000,
    flush_bytes: 64 * 1024 * 1024,
    flush_interval: 300_000,
    schema_changes: :additive,
    retention: :infinity,
    measurement_retention: %{},
    rollups: [],
    maintenance: :auto,
    maintenance_interval: 60_000,
    compact_files: 8,
    compact_bytes: 64 * 1024 * 1024,
    max_read_time: 300_000,
    max_buffer_rows: 200_000,
    max_buffer_bytes: 128 * 1024 * 1024,
    max_batch_points: 10_000,
    max_batch_bytes: 8 * 1024 * 1024,
    max_pending_requests: 256,
    max_measurements: 1_000,
    max_tags: 32,
    max_fields: 256,
    max_name_bytes: 255,
    max_string_bytes: 65_536,
    max_result_points: 100_000,
    max_result_bytes: 64 * 1024 * 1024,
    max_readers: 64,
    max_open_segments: 64,
    lock_timeout: 500,
    close_timeout: 5_000,
    # For tests only: called at every step on disk, see TempoDB.Storage.Disk.
    fault_hook: nil
  ]

  defstruct @defaults

  @type t :: %__MODULE__{}

  @positive ~w(flush_rows flush_bytes max_buffer_rows max_buffer_bytes max_batch_points
               max_batch_bytes max_pending_requests max_measurements max_fields
               max_name_bytes max_string_bytes max_result_points max_result_bytes max_readers
               max_open_segments maintenance_interval compact_bytes)a
  @non_negative ~w(max_tags lock_timeout close_timeout)a
  @u32 0xFFFFFFFF

  @doc "The most bytes that one record of the log may ever have."
  def hard_batch_bytes, do: @hard_batch_bytes

  @doc "Checks options and fills in the defaults."
  @spec new(keyword()) :: {:ok, t()} | {:error, {:invalid_option, map()}}
  def new(opts) do
    with :ok <- known(opts, Keyword.keys(@defaults)) do
      options = struct!(__MODULE__, opts)
      options = %{options | clock: options.clock || (&system_clock/0)}

      Enum.find_value(checks(options), fn {option, valid?, expected} ->
        if !valid?, do: invalid(option, expected)
      end) || {:ok, normal(options)}
    end
  end

  defp normal(options) do
    %{
      options
      | measurement_retention:
          Map.new(options.measurement_retention, fn {k, v} -> {to_string(k), v} end),
        rollups: Enum.map(options.rollups, &(&1 |> TempoDB.Rollup.option() |> elem(1)))
    }
  end

  defp rollups?(rollups) when is_list(rollups) do
    checked = Enum.map(rollups, &TempoDB.Rollup.option/1)
    names = for {:ok, r} <- checked, do: {r.measurement, r.window}
    length(names) == length(rollups) and Enum.uniq(names) == names
  end

  defp rollups?(_), do: false

  @doc "Accepts only the given option names, each at most once."
  @spec known(term(), [atom()]) :: :ok | {:error, {:invalid_option, map()}}
  def known(opts, allowed) do
    if Keyword.keyword?(opts) do
      keys = Keyword.keys(opts)

      cond do
        unknown = Enum.find(keys, &(&1 not in allowed)) ->
          invalid(unknown, "only these options: #{inspect(allowed -- [:fault_hook])}")

        keys != Enum.uniq(keys) ->
          invalid(hd(keys -- Enum.uniq(keys)), "at most one value")

        true ->
          :ok
      end
    else
      {:error, {:invalid_option, %{expected: "a keyword list"}}}
    end
  end

  @doc false
  def invalid(option, expected),
    do: {:error, {:invalid_option, %{option: option, expected: expected}}}

  defp checks(o) do
    [
      {:path,
       is_binary(o.path) and o.path != "" and String.valid?(o.path) and
         not String.contains?(o.path, <<0>>), "a directory as a string"},
      {:name, name?(o.name), "an atom, {:global, term} or {:via, module, term}"},
      {:durability, o.durability == :sync, ":sync, the only mode of this version"},
      {:clock, is_function(o.clock, 0), "a function without arguments"},
      {:fault_hook, is_nil(o.fault_hook) or is_function(o.fault_hook, 2), "a function"},
      {:flush_interval, o.flush_interval == :infinity or integer?(o.flush_interval, 1),
       "milliseconds or :infinity"},
      {:max_read_time, o.max_read_time == :infinity or integer?(o.max_read_time, 1),
       "milliseconds or :infinity"},
      {:schema_changes, o.schema_changes in [:additive, :fixed], ":additive or :fixed"},
      {:maintenance, o.maintenance in [:auto, :manual], ":auto or :manual"},
      {:rollups, rollups?(o.rollups),
       "a list of {measurement, interval} or {measurement, interval, retention: duration}, " <>
         "each once, with intervals that divide a day"},
      {:compact_files, integer?(o.compact_files, 2) and o.compact_files <= 64, "from 2 to 64"},
      {:retention, retention?(o.retention), "a duration such as {:days, 30}, or :infinity"},
      {:measurement_retention,
       is_map(o.measurement_retention) and
         Enum.all?(o.measurement_retention, fn {name, value} ->
           match?({:ok, _}, TempoDB.Point.name(name, :measurement, %{max_name_bytes: 65_535})) and
             retention?(value)
         end), "a map of measurements to durations or :infinity"}
    ] ++
      Enum.map(@positive, &{&1, integer?(Map.fetch!(o, &1), 1), "a positive integer"}) ++
      Enum.map(@non_negative, &{&1, integer?(Map.fetch!(o, &1), 0), "a non-negative integer"}) ++
      [
        {:max_batch_bytes, o.max_batch_bytes <= @hard_batch_bytes, "at most 64 MiB"},
        {:max_name_bytes, o.max_name_bytes <= 65_535, "at most 65,535"},
        {:max_batch_points, o.max_batch_points <= o.max_buffer_rows, "at most :max_buffer_rows"},
        {:max_batch_bytes, o.max_batch_bytes <= o.max_buffer_bytes, "at most :max_buffer_bytes"},
        {:flush_rows, o.flush_rows <= o.max_buffer_rows, "at most :max_buffer_rows"},
        {:flush_bytes, o.flush_bytes <= o.max_buffer_bytes, "at most :max_buffer_bytes"}
      ]
  end

  defp retention?(:infinity), do: true
  defp retention?(value), do: match?({:ok, _}, TempoDB.Plan.duration(value, :retention))

  @doc "How long points of a measurement are kept, in microseconds."
  def retention(options, measurement) do
    case Map.get(options.measurement_retention, measurement, options.retention) do
      :infinity ->
        :infinity

      duration ->
        {:ok, length} = TempoDB.Plan.duration(duration, :retention)
        length
    end
  end

  defp integer?(value, least), do: is_integer(value) and value >= least and value <= @u32

  defp name?({:global, _}), do: true
  defp name?({:via, module, _}), do: is_atom(module)
  defp name?(name), do: is_atom(name) and not is_boolean(name)

  defp system_clock, do: System.system_time(:microsecond)
end

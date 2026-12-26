defmodule Dataset.Writer do
  @moduledoc "Writes a dataset as one Parquet file for each day of writing, and a manifest."
  alias Dataset.{Duck, Fleet, Generator, Settings}

  @day 8_640
  @day_us 86_400_000_000
  # More than a row takes, with room for DuckDB.
  @row_bytes 60

  @types %{
    "time" => "BIGINT",
    "node" => "VARCHAR",
    "container" => "VARCHAR",
    "container_id" => "VARCHAR",
    "cpu_percent" => "DOUBLE"
  }

  @doc """
  Writes into a new directory, which appears only when it is complete. `about` goes into the manifest, which is
  returned.
  """
  def write(trace, %Settings{} = settings, dir, about \\ %{}) do
    if File.exists?(dir), do: raise("#{dir} is there already")
    partial = "#{dir}.partial-#{System.pid()}"
    File.mkdir_p!(partial)
    room!(partial, settings)

    try do
      manifest = write_days(trace, settings, partial, about)
      File.write!(Path.join(partial, "manifest.json"), [:json.encode(manifest), "\n"])
      File.rename!(partial, dir)
      manifest
    after
      File.rm_rf!(partial)
    end
  end

  defp write_days(trace, settings, dir, about) do
    fleet = Fleet.new(trace, settings)
    duck = table(Duck.open())
    # Shared by all processes without copies. Two datasets can be written at the same time.
    shared = {__MODULE__, make_ref()}
    :persistent_term.put(shared, {settings, trace})
    states = Enum.map(fleet, &{&1, Generator.start(settings, &1)})
    days = Enum.chunk_every(0..(settings.rounds - 1), @day)
    hash = :crypto.hash_init(:sha256)

    {files, {_, hash}} =
      days
      |> Enum.with_index(1)
      |> Enum.map_reduce({states, hash}, fn {rounds, day}, {states, hash} ->
        {states, hash} =
          generate(duck, shared, states, List.first(rounds)..List.last(rounds), hash)

        # Late samples of the last day have no other file to go to.
        to = if day < length(days), do: settings.start + day * @day_us
        {copy(duck, dir, day, to), {states, hash}}
      end)

    :persistent_term.erase(shared)
    Duck.close(duck)

    settings
    |> Map.from_struct()
    |> Map.reject(fn {_, value} -> value == nil end)
    |> Map.merge(about)
    |> Map.merge(%{
      generator: 1,
      columns: Generator.columns(),
      files: files,
      rows: files |> Enum.map(& &1.rows) |> Enum.sum(),
      # Of the rows by container and day, before they are sorted.
      sha256: hash |> :crypto.hash_final() |> Base.encode16(case: :lower)
    })
  end

  defp generate(duck, shared, states, rounds, hash) do
    states
    |> Task.async_stream(
      fn {container, state} ->
        {settings, trace} = :persistent_term.get(shared)
        {rows, state} = Generator.rows(settings, trace, container, state, rounds)
        {rows, {container, state}, digest(rows)}
      end,
      max_concurrency: min(System.schedulers_online(), 8),
      timeout: :infinity
    )
    |> Enum.map_reduce(hash, fn {:ok, {rows, state, digest}}, hash ->
      if rows != [], do: Duck.append!(duck, "rows", rows)
      {state, :crypto.hash_update(hash, digest)}
    end)
  end

  def digest(rows), do: :crypto.hash(:sha256, :erlang.term_to_binary(rows, minor_version: 2))

  defp table(duck) do
    columns = Enum.map_join(Generator.columns(), ", ", &"#{&1} #{Map.get(@types, &1, "BIGINT")}")
    Duck.query!(duck, "SET threads = #{min(System.schedulers_online(), 8)}")
    Duck.query!(duck, "CREATE TABLE rows (written BIGINT, number BIGINT, #{columns})")
    duck
  end

  defp copy(duck, dir, day, to) do
    name = "day-#{day |> Integer.to_string() |> String.pad_leading(2, "0")}.parquet"
    path = Path.join(dir, name)
    where = if to, do: "WHERE written < #{to}", else: ""
    [[rows]] = Duck.query!(duck, "SELECT count(*) FROM rows #{where}")

    Duck.query!(duck, """
    COPY (SELECT * EXCLUDE (written, number) REPLACE (make_timestamp(time) AS time)
          FROM rows #{where} ORDER BY written, number, time)
    TO #{Duck.text(path)} (FORMAT parquet, COMPRESSION zstd)
    """)

    Duck.query!(duck, "DELETE FROM rows #{where}")
    %{name: name, rows: rows, bytes: File.stat!(path).size}
  end

  defp room!(dir, settings) do
    {out, 0} = System.cmd("df", ["--output=avail", "-B1", dir])
    free = out |> String.split() |> List.last() |> String.to_integer()
    need = settings.containers * settings.rounds * @row_bytes

    if free < need,
      do: raise("#{div(need, 1_000_000)} MB are needed, #{div(free, 1_000_000)} are free")
  end
end

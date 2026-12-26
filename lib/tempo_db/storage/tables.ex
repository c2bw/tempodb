defmodule TempoDB.Storage.Tables do
  @moduledoc false
  # Writes the tables of a flush, a merge or a refresh to the staging directory of a job, small ones
  # into packs and others into files of their own. Runs in a worker and publishes nothing.
  #
  # `to` has the `disk`, the `root`, the ID of the `job` and the `database_id`. A table is a map with
  # a `key`, and only tables with the same key share a pack. It has either
  #
  #   * `copy`, a small segment whose bytes are taken as they are, or
  #   * `schema`, `day`, `rollup` as for `Segment.stage/8`, `read`, a function that calls another one with
  #     the chunks of rows, `check`, which compares the new segment with what is known, and `size`:
  #     `:small`, `:large`, or `:unknown` if it is small unless it turns out to have many rows.

  alias TempoDB.{Pack, Segment}
  alias TempoDB.Storage.{Disk, Layout}
  alias TempoDB.Storage.Vortex, as: Adapter

  @doc "Returns `{:ok, staged}`, a list of `{segment, path}` and `{pack, path, tables}`."
  def write(to, tables) do
    {large, small} = Enum.split_with(tables, &(&1[:size] == :large))

    {alone, together} =
      small
      |> Enum.group_by(& &1.key)
      |> Enum.sort()
      |> Enum.map(&elem(&1, 1))
      |> Enum.split_with(&match?([%{read: _}], &1))

    single_files = Enum.concat([large | alone])

    with {:ok, files} <- collect_files(to, single_files),
         {:ok, packs} <- collect(together, &pack(to, &1)),
         do: {:ok, files ++ packs}
  end

  defp collect_files(to, items) when length(items) > 1 and to.disk.hook == nil do
    items
    |> Task.async_stream(&file(to, &1),
      max_concurrency: Adapter.parallel(1),
      timeout: :infinity
    )
    |> Enum.reduce_while({:ok, []}, fn
      {:ok, {:ok, staged}}, {:ok, done} -> {:cont, {:ok, done ++ staged}}
      {:ok, error}, _ -> {:halt, error}
    end)
  end

  defp collect_files(to, items), do: collect(items, &file(to, &1))

  @doc "The tables of staged files."
  def segments(staged) do
    Enum.flat_map(staged, fn
      {segment, _} -> [segment]
      {_, _, tables} -> tables
    end)
  end

  def packs(staged), do: for({pack, _, _} <- staged, do: pack)

  defp collect(items, fun) do
    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, done} ->
      case fun.(item) do
        {:ok, staged} -> {:cont, {:ok, done ++ staged}}
        error -> {:halt, error}
      end
    end)
  end

  defp file(to, table) do
    %{schema: schema, day: day, rollup: rollup} = table
    opts = Map.get(table, :write_opts, [])

    result =
      read(table, fn chunks ->
        Segment.stage(to.disk, to.root, to.job, to.database_id, schema, day, chunks, rollup, opts)
      end)

    with {:ok, segment, path} <- result,
         :ok <- table.check.(segment),
         do: {:ok, [{segment, path}]}
  end

  # Tables are made at the same time, but not with all threads of Vortex, which queries need too.
  # Each is written as soon as those before it are, so that only a few are in memory.
  defp pack(to, tables) do
    tables
    |> Task.async_stream(&{&1, make(to, &1)},
      max_concurrency: Adapter.parallel(2),
      timeout: :infinity
    )
    |> Enum.reduce_while({:ok, nil, [], []}, fn {:ok, {table, made}}, {:ok, pack, large, files} ->
      with {:ok, segment, bytes} <- made,
           {:ok, pack} <- add(to, pack, {table, segment, bytes}) do
        {:cont, {:ok, pack, large, files}}
      else
        :large ->
          {:cont, {:ok, pack, [table | large], files}}

        {:file, staged} ->
          {:cont, {:ok, pack, large, files ++ staged}}

        error ->
          with %{} <- pack, do: Pack.abort(pack)
          {:halt, error}
      end
    end)
    |> case do
      {:ok, pack, large, files} ->
        with {:ok, packed} <- finish(to, pack),
             {:ok, more} <- collect(Enum.reverse(large), &file(to, &1)),
             do: {:ok, files ++ more ++ packed}

      error ->
        error
    end
  end

  # A pack begins with its second table.
  defp add(_to, nil, first), do: {:ok, {:first, first}}

  defp add(to, {:first, {table, segment, bytes}}, second) do
    id = Layout.new_id()
    path = Path.join(Layout.job(to.root, to.job), id <> ".pack")
    {day, _, _} = table.key

    with :ok <- Disk.step(to.disk, :stage_pack, path, fn -> :ok end),
         {:ok, writer} <- Pack.create(to.disk, path, to.database_id, id, day),
         {:ok, writer} <- Pack.append(writer, segment, bytes),
         do: if(second, do: add(to, writer, second), else: {:ok, writer})
  end

  defp add(_to, writer, {_, segment, bytes}), do: Pack.append(writer, segment, bytes)

  defp finish(_to, nil), do: {:ok, []}
  defp finish(to, {:first, {%{read: _} = table, _, _}}), do: file(to, table)

  # A copy has no rows to write to a file, so it stays in a pack.
  defp finish(to, {:first, _} = first) do
    with {:ok, writer} <- add(to, first, nil), do: finish(to, writer)
  end

  defp finish(_to, writer) do
    with {:ok, pack, tables} <- Pack.finish(writer), do: {:ok, [{pack, writer.path, tables}]}
  end

  # The old table may still have readers, which know it by its ID.
  defp make(to, %{copy: segment}) do
    with {:ok, bytes} <- Segment.bytes(to.root, segment),
         do: {:ok, %{segment | id: Layout.new_id(), pack: nil, offset: 0}, bytes}
  end

  # Whether these rows are few shows only once they are there, and they can take long. Then the file is
  # written here, from the same rows. With a hook, one step comes after the other.
  defp make(to, %{size: :unknown} = table) when to.disk.hook == nil do
    read(table, fn chunks ->
      chunks = Enum.to_list(chunks)
      table = %{table | read: & &1.(chunks)}

      if chunks |> Enum.map(&length/1) |> Enum.sum() |> Pack.few?() do
        make_small(%{table | size: :small})
      else
        with {:ok, staged} <- file(to, table), do: {:file, staged}
      end
    end)
  end

  defp make(_to, table), do: make_small(table)

  defp make_small(table) do
    result =
      read(table, fn chunks ->
        chunks = if table.size == :unknown, do: few(chunks), else: chunks
        Segment.build(table.schema, table.day, chunks, table.rollup)
      end)

    with {:ok, segment, bytes} <- result,
         :ok <- table.check.(segment),
         do: if(Pack.small?(byte_size(bytes)), do: {:ok, segment, bytes}, else: :large)
  end

  defp few(chunks) do
    Stream.transform(chunks, 0, fn chunk, count ->
      count = count + length(chunk)
      if Pack.few?(count), do: {[chunk], count}, else: throw(:large)
    end)
  end

  defp read(table, fun) do
    table.read.(fun)
  catch
    :large -> :large
    {:merge, error} -> error
    {:rollup, error} -> error
  end
end

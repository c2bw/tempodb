defmodule TempoDB.StorageFixture do
  @moduledoc false
  # Databases as each version of the storage format left them, killed in the middle of work. They
  # are in test/fixtures and never change once a version was released: every later TempoDB must be
  # able to read them. `generate/1` made the newest one:
  #
  #     MIX_ENV=test mix run -e 'TempoDB.StorageFixture.generate("/some/dir/storage-v3")'
  #     tar -C /some/dir -czf test/fixtures/storage-v3.tar.gz storage-v3

  alias TempoDB.Reference

  @day 86_400_000_000
  @second 1_000_000
  @start 20_000 * @day

  @doc "Unpacks a fixture and returns its directory."
  def unpack(version, dir) do
    archive = Path.expand("../fixtures/storage-v#{version}.tar.gz", __DIR__)

    :ok =
      :erl_tar.extract(String.to_charlist(archive), [:compressed, cwd: String.to_charlist(dir)])

    Path.join(dir, "storage-v#{version}")
  end

  @doc "All points of a fixture in the order of writing."
  def points(3) do
    old = for n <- 1..20, do: {"old", @start - 3 * @day + n * @second, %{host: "a"}, %{n: n}}

    old ++
      for n <- 1..60, point <- [new_cpu(n), log(n)] do
        point
      end
  end

  defp cpu(n, tags, more) do
    fields = Map.merge(%{usage: n / 4, cores: if(rem(n, 5) != 0, do: n)}, more)
    {"cpu", @start - 20 * @second + n * @second, tags, fields}
  end

  # From the 31st on there is a new tag and a new field, and some have no host.
  defp new_cpu(n) when n <= 30, do: cpu(n, %{host: "h#{rem(n, 3)}"}, %{})
  defp new_cpu(n) when rem(n, 4) == 0, do: cpu(n, %{zone: "z"}, %{extra: "e#{n}"})
  defp new_cpu(n), do: cpu(n, %{host: "h#{rem(n, 3)}", zone: ""}, %{})

  defp log(n), do: {"log é", -n, %{}, %{text: "line #{n}", ok: rem(n, 2) == 0}}

  @doc "Options that the fixture was written with. The clock stands still at its end."
  def options(now \\ @start) do
    [
      clock: fn -> now end,
      maintenance: :manual,
      flush_interval: :infinity,
      measurement_retention: %{"old" => {:days, 1}},
      rollups: [{"old", {:hours, 1}}, {"cpu", {:minutes, 5}}]
    ]
  end

  @doc "Writes the fixture and kills this VM."
  def generate(dir) do
    {old, points} = Enum.split(points(3), 20)
    {:ok, db} = TempoDB.open(dir, options(@start - 3 * @day))
    :ok = TempoDB.write_batch(db, Reference.entries(old))
    :ok = TempoDB.maintain(db)
    :ok = TempoDB.close(db)
    # Now `old` has expired, and only its summary stays.
    {:ok, db} = TempoDB.open(dir, options())

    for {batch, n} <- points |> Enum.chunk_every(20) |> Enum.with_index(1) do
      :ok = TempoDB.write_batch(db, Reference.entries(batch))
      # Files of several sizes, and two batches that stay in the log.
      if n in [1, 2, 4], do: :ok = TempoDB.flush(db)
      if n == 2, do: :ok = TempoDB.maintain(db)
    end

    System.cmd("sh", ["-c", "kill -KILL #{System.pid()}"])
  end
end

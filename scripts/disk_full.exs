# Fills a real, small file system and checks that no acknowledged point is lost.
#
#     mix run scripts/disk_full.exs DIR
#
# DIR must be on a file system of a few MiB, such as `docker run --tmpfs /small:size=12m`.
[dir] = System.argv()
[size] = Regex.run(~r/(\d+)%/, elem(System.cmd("df", [dir]), 0), capture: :all_but_first)
IO.puts("#{size}% used before")
filler = Path.join(dir, "filler")
{:ok, db} = TempoDB.open(Path.join(dir, "db"), flush_interval: :infinity)
# Hard to compress, so that segments take space too.
text = fn n -> Base.encode64(:crypto.hash(:sha512, "#{n}")) end
write = &TempoDB.write(db, "m", %{n: &1, text: text.(&1)}, timestamp: &1)

for n <- 1..20_000//500, do: :ok = TempoDB.write_batch(db, for(i <- n..(n + 499), do: {"m", %{n: i, text: text.(i)}, timestamp: i}))
# Leaves less than a segment needs, but some room for the log.
System.cmd("sh", ["-c", "dd if=/dev/zero of=#{filler} bs=1k 2>/dev/null; truncate -s -400k #{filler}"])

{:error, {:flush_failed, reason}} = TempoDB.flush(db)
IO.puts("Flush on a full disk: #{inspect(reason)}")
{:ok, %{health: {:degraded, _}}} = TempoDB.info(db)

# Writes go on in the log until that is full as well.
{acknowledged, failed} =
  Enum.reduce_while(20_001..100_000, {20_000, nil}, fn n, {last, _} ->
    case write.(n) do
      :ok -> {:cont, {n, nil}}
      error -> {:halt, {last, error}}
    end
  end)

{:error, {code, %{reason: reason}}} = failed
IO.puts("#{acknowledged} points acknowledged, then #{code}: #{inspect(reason)}")
{:ok, points} = TempoDB.query(db, "m")
true = Enum.map(points, & &1.fields["n"]) == Enum.to_list(1..acknowledged)

File.rm!(filler)

healthy = fn healthy, tries ->
  {:ok, info} = TempoDB.info(db)
  if info.health == :ok or tries == 0, do: info, else: Process.sleep(100) && healthy.(healthy, tries - 1)
end

%{health: :ok} = healthy.(healthy, 400)
:ok = write.(acknowledged + 1)
:ok = TempoDB.close(db)
{:ok, db} = TempoDB.open(Path.join(dir, "db"))
{:ok, points} = TempoDB.query(db, "m")
true = Enum.map(points, & &1.fields["n"]) == Enum.to_list(1..(acknowledged + 1))
{:ok, checked} = TempoDB.verify(db)
:ok = TempoDB.close(db)
IO.puts("With space again: recovered by itself, all #{checked.points} points are there.")

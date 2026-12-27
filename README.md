# TempoDB

An embedded time-series database for Elixir. Open a local directory, write points, and query them.
There is no server. Sealed data is in [Vortex](https://github.com/c2bw/vortex) files that any
Vortex reader can open.

It keeps every point that it confirmed through crashes of the VM, answers charts from exact
summaries, lets old points expire, and makes backups while in use.

This is an early version. What it promises, where it was tested and where its limits are is in
[compatibility](docs/compatibility.md). It was not tested against loss of power.

## Installation

```elixir
def deps do
  [
    {:tempo_db, "~> 0.2.0"}
  ]
end
```

It needs Elixir 1.17 and OTP 27 or later, and Linux with `flock` from util-linux, which common
distributions have. TempoDB and Vortex come with precompiled native libraries for glibc and musl on x86-64 and
arm64, so you need no Rust. A dependency from Git builds that of TempoDB from source, which needs [Rust](https://rustup.rs).

## Start

```elixir
{:ok, db} = TempoDB.open("./metrics")
t = ~U[2026-12-24 12:00:00.000000Z]

:ok = TempoDB.write(db, "cpu", %{usage: 42.5}, tags: %{host: "server-01"}, timestamp: t)

{:ok, [point]} = TempoDB.query(db, "cpu", range: {t, DateTime.add(t, 60, :second)})
point.fields["usage"]
#=> 42.5

{:ok, latest} = TempoDB.latest(db, "cpu")
:ok = TempoDB.flush(db)
:ok = TempoDB.close(db)
```

An instance from `open/2` runs until `close/1`, even if the process that opened it ends.

In an application, put it under a supervisor and use its name:

```elixir
children = [
  {TempoDB, name: MyApp.Metrics, path: "./data/metrics"}
]

Supervisor.start_link(children, strategy: :one_for_one)

:ok =
  TempoDB.write_batch(MyApp.Metrics, [
    {"cpu", %{usage: 42.5}, tags: %{host: "server-01"}},
    {"memory", %{used_bytes: 8192}, tags: %{host: "server-01"}}
  ])
```

## Queries

```elixir
# One mean for each host and five minutes of the last day.
{:ok, windows} =
  TempoDB.query(db, "cpu",
    range: {:last, 24, :hours},
    aggregate: :mean,
    interval: {:minutes, 5},
    group_by: [:host],
    select: [:usage]
  )

hd(windows)
#=> %{timestamp: ~U[…], tags: %{"host" => "server-01"}, values: %{"usage" => 41.7}}
```

For a line chart of the points themselves, let the query choose the ones that matter. Peaks stay,
and all fields have their points at the same times:

```elixir
{:ok, stretches} =
  TempoDB.query(db, "hardware",
    range: {:last, 24, :hours},
    tags: [host: "server-01"],
    select: [:cpu, :memory, :disk],
    downsample: :multivariate,
    resolution: {:points, 1200},
    max_gap: {:minutes, 1},
    gap_policy: :strict,
    segments: true
  )
```

An outage of more than a minute starts a new list, so that no line is drawn across it. See
[downsampling](https://hexdocs.pm/tempo_db/TempoDB.Query.html#module-downsampling).

Queries as pipelines, and a stream for more than fits in memory:

```elixir
import TempoDB.Query

"cpu" |> new() |> last(24, :hours) |> tags(host: "server-01") |> TempoDB.all(db)

"cpu" |> new() |> TempoDB.stream(db) |> Enum.each(&export/1)
```

Many points for a calculation or an export are much faster as columns:

```elixir
{:ok, %{timestamps: times, fields: %{"usage" => usage}}} =
  TempoDB.columns(db, "cpu", range: {:last, 12, :hours}, tags: %{host: "server-01"})
```

`TempoDB.write_columns/4` takes points in the same form.

Aggregates are `:count`, `:sum`, `:min`, `:max`, `:mean`, and `:increase` for counters that start
again from zero. `TempoDB.Query` has the details.

## Old data

```elixir
{TempoDB,
 name: MyApp.Metrics,
 path: "./data/metrics",
 retention: {:days, 30},
 rollups: [{"cpu", {:minutes, 5}, retention: {:days, 365}}]}
```

Points expire after 30 days. Their count, sum, minimum and maximum for every five minutes stay for a
year. Queries use such rollups on their own when the answer is the same. See `TempoDB.Rollups`.

## DuckDB and other programs

```elixir
{:ok, %{points: _}} = TempoDB.export(db, "cpu", "/exports/cpu.vortex", range: {:last, 7, :days})
```

This writes one Vortex file with a column `time` and one for each tag and field. DuckDB reads it
with its extension (`INSTALL vortex; LOAD vortex;`):

```sql
SELECT time_bucket(INTERVAL 1 HOUR, time) AS hour, host, avg(usage)
FROM read_vortex('/exports/cpu.vortex') GROUP BY ALL ORDER BY hour;

COPY (SELECT * REPLACE (usage / 100 AS usage) FROM read_vortex('/exports/cpu.vortex') ORDER BY time)
TO '/exports/changed.vortex' (FORMAT vortex);
```

And back, best into a new database, because the points are added to those that are there:

```elixir
{:ok, %{points: _}} = TempoDB.import(new, "cpu", "/exports/changed.vortex", tags: ["host"])
```

Do not change files in the directory of a database, or read them there while it is open: TempoDB
refuses changed files, and the newest points are only in the log.

## Backups

```elixir
{:ok, _} = TempoDB.backup(MyApp.Metrics, "/backups/metrics-2026-12-24")
{:ok, _} = TempoDB.restore("/backups/metrics-2026-12-24", "./data/restored")
```

`TempoDB.Offline` checks a backup or a closed database, and saves what is intact in a damaged one.

In a clone of the repository, `mix run examples/demo.exs` shows writes, rollups, expiry and backups,
and then reads a file without TempoDB.

## What to know

- **`:ok` means synced.** A write returns after `fsync` of the log. A batch of 100 points took
  only twice as long as one point in our measurements, so write batches. Writes from several
  processes at once share a sync.
- **A batch is all or nothing**, also over several measurements.
- **The first value fixes the type** of a field. `1` is an integer and `1.0` a float, and they do not
  mix. Later points may bring new tags and fields and may leave out known ones.
- **Tags name series**, such as a host. Values that are different for every point belong in fields.
- **Late points and equal times are fine.** Nothing is overwritten. Results are in order of time,
  then of writing.
- **Ranges** include their start and exclude their end.
- **One VM at a time** can open a directory. Within it, any number of processes read and write.

## Errors

On failure, functions return `{:error, reason}` and never a partial result. A stream raises
`TempoDB.Error`, and `import/4` can stop after a part and says how far it got. Two errors need a
decision by you:

```elixir
case TempoDB.write_batch(db, points) do
  :ok -> :ok
  # Memory is full or too many calls wait. Nothing was written, so try again later.
  {:error, :busy} -> retry_later(points)
  # The disk failed or the call timed out. The points may be stored. Writing them again may
  # store them twice.
  {:error, {:unknown_outcome, _}} -> decide(points)
  {:error, reason} -> raise "rejected: #{inspect(reason)}"
end
```

`TempoDB` lists all reasons, and [troubleshooting](docs/troubleshooting.md) says what to do.

## What it does not do

- Delete or change single points, or rename columns.
- Join, compute expressions, or speak SQL. [Export](#duckdb-and-other-programs) to tools that do.
- Serve other machines, or share a directory between VMs.
- Return more than 100,000 rows at once, unless you raise `:max_result_points` or use a stream.
- Run on macOS or Windows, or on network file systems. It refuses those.

## More

- [Architecture](docs/architecture.md): how it survives crashes, and what that depends on
- [Storage format](docs/storage-format.md): every file, byte by byte
- [Compatibility](docs/compatibility.md): promises, tested systems and limits
- [Troubleshooting](docs/troubleshooting.md): what to do about each error
- [Benchmarks](https://github.com/c2bw/tempodb/blob/main/docs/benchmarks.md), and a
  [comparison](https://github.com/c2bw/tempodb/blob/main/docs/comparison.md) with SQLite, DuckDB and
  Postgres
- [Development notes](https://github.com/c2bw/tempodb/blob/main/docs/development.md): how it is tested

## License

MIT, see [LICENSE](LICENSE).

# Benchmarks

One run on one machine, for orientation. Nothing here is a promise. SQLite, DuckDB and
Postgres are compared in [comparison](comparison.md).

- `MIX_ENV=prod mix run bench/baseline.exs --hosts 10 --days 30` gives this report. CI runs one
  host and one day, as a smoke test.
- Points come from `bench/samples.exs` with a fixed seed and are made before the clock starts.
- Reads are warm. The page cache was not cleared, so there are no numbers for cold reads.
- **This disk syncs fast**: `fsync` after appending 80 bytes took 0.85 ms at p50 and 1.44 ms at p99.
  On a disk that needs 5 ms, no more than 200 single writes per second are possible, so batches
  matter more there. Whether this disk keeps its data without power is unknown.
- The values are regular, with two decimals. Noisier data takes more space than 2.3 bytes a point.
- Not measured: native allocations, open files over time, 100 hosts for 30 days, and a long soak.

The aim is a burst of 100 points every five seconds without a growing backlog. Here
100 processes with one point each took 4.58 ms, and one batch of 100 points 1.58 ms (p50).

- 2026-12-25 00:00:13Z, seed 20261224, 10 hosts, 30 days
- Intel(R) Xeon(R) Gold 5118 CPU @ 2.30GHz, 24 threads, Linux 7.0.0-48-generic, ext4
- Elixir 1.20.2, OTP 29, Vortex 0.1.5, default options

## 5,184,000 points, in batches of 10,000

| | |
| --- | --- |
| Rate with sync, including flushes | 187,538 points/s |
| Times that the buffer was full (`:busy`, tried again after 5 ms) | 0 |
| Segments | 133 |
| Segment bytes per point | 2.3 (11.4 MiB) |
| Whole directory | 11.5 MiB |
| Peak RSS of the VM, with making the points | 459.3 MiB |
| Peak memory of BEAM | 272.3 MiB |

## Reads, warm

Rows are what a query returns: points, or windows of an aggregate.

| Query | Rows | Files opened | p50 | p95 | p99 | Runs |
| --- | --- | --- | --- | --- | --- | --- |
| latest | 1 | 1 of 133 | 1.48 ms | 2.0 ms | 2.37 ms | 300 |
| last hour | 7,200 | 1 of 133 | 14 ms | 22 ms | 25 ms | 100 |
| one hour, in the middle | 7,200 | 1 of 133 | 15 ms | 23 ms | 28 ms | 100 |
| last 12 hours | 86,400 | 3 of 133 | 174 ms | 316 ms | 316 ms | 15 |
| latest of one host | 1 | 1 of 133 | 2.13 ms | 2.91 ms | 4.5 ms | 300 |
| last hour of one host | 720 | 1 of 133 | 3.38 ms | 4.7 ms | 6.75 ms | 100 |
| 24 hours of one host, mean of 5 minutes | 288 | 4 of 133 | 4.09 ms | 4.57 ms | 4.94 ms | 100 |
| 24 hours of all hosts, mean of 5 minutes | 2,880 | 4 of 133 | 9.69 ms | 13 ms | 20 ms | 100 |
| 30 days of all hosts, mean of 1 hour | 7,200 | 133 of 133 | 118 ms | 128 ms | 128 ms | 10 |
| the same, with rollups | 7,200 | 3 of 30 | 8.71 ms | 10 ms | 16 ms | 100 |
| 24 hours of all hosts, mean of 5 minutes, with rollups | 2,880 | 1 of 30 | 3.62 ms | 4.61 ms | 6.03 ms | 100 |

Making two rollups of everything, and merging 133 files into 30: 3531 ms. The rollups take 0.7 MiB, the points 11.6 MiB.

A stream of all 5,184,000 points: the first after 6.48 ms, all after 8675 ms.

Four readers of the last hour, during 120,000 new points with flushes: p50 25 ms, p95 31 ms, p99 41 ms (167 queries).

Opening this database again: 13 ms.

## Writes with sync

| Request | p50 | p95 | p99 | Points/s | Runs |
| --- | --- | --- | --- | --- | --- |
| one point | 0.9 ms | 1.28 ms | 1.54 ms | 1,042 | 3000 |
| 100 hosts, one batch | 1.58 ms | 2.11 ms | 2.81 ms | 60,643 | 1000 |
| 100 hosts, three measurements, one batch | 2.71 ms | 3.83 ms | 6.83 ms | 102,697 | 500 |
| 100 processes at once, one point each | 4.58 ms | 5.19 ms | 5.19 ms | 22,982 | 20 |

## Late points

One day of ten hosts, 5% of the points an hour late, flushes every 20,000 points.

| Query | Points | Files opened | p50 | p95 | p99 | Runs |
| --- | --- | --- | --- | --- | --- | --- |
| one hour | 7,223 | 1 of 9 | 16 ms | 23 ms | 27 ms | 100 |
| eight hours | 57,621 | 1 of 2 | 115 ms | 189 ms | 197 ms | 30 |

## Restart with a nearly full log

Recovery of 190,000 points from a log of 6.3 MiB: 449 ms. They then take 54.0 MiB by the estimate that limits memory.

## What to take from it

- **Rollups** make the chart of 30 days faster, 8.7 ms in place of 118 ms, and that of 24 hours 3.6 ms in place
  of 9.7 ms. Here a rollup row stands for 60 points or more. With points as rare as the windows
  there is nothing to gain.
- **Merging** made 30 files of 133, and they took about the same space, 11.6 MiB after 11.4 MiB. It is
  for fewer files to open, not for space.
- Loading takes 187,538 points/s, after 114,927 in an earlier build.
- Under "Late points", files were merged between the two queries, so the second finds 2 and not 9.

## Many measurements

`MIX_ENV=prod mix run bench/measurements.exs --count 100` prints one row. "Before" is the version without
[packs](design-packed-files.md). Each round is a flush of 60,000 points of one day, and there are 12, the last four with two
readers of charts and a writer of single points beside them. The machine was not entirely idle. Two runs each, in turns, and
this is the first one.

| Measurements | Code | Flush | The same beside charts and writes | Files after 8 | Bytes per point | Chart, fresh | Chart beside a flush, p50 / p99 | Longest write beside a flush | Merge | Rollups | Chart, merged | Peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | before | 0.15 s | 0.22 s | 8 | 2.2 | 12.2 ms | 86.3 ms / 0.12 s | 10.0 ms | 3.36 s | 0.26 s | 19.1 ms | 503 |
| 1 | now | 0.15 s | 0.19 s | 8 | 2.2 | 12.4 ms | 88.5 ms / 0.11 s | 10.6 ms | 3.4 s | 0.2 s | 20.9 ms | 545 |
| 10 | before | 0.28 s | 0.4 s | 80 | 3.1 | 6.0 ms | 17.5 ms / 31.3 ms | 17.4 ms | 5.12 s | 0.91 s | 5.8 ms | 390 |
| 10 | now | 0.11 s | 0.13 s | 8 | 3.0 | 5.9 ms | 19.9 ms / 27.3 ms | 12.3 ms | 2.85 s | 0.27 s | 5.9 ms | 500 |
| 100 | before | 1.18 s | 1.67 s | 800 | 12.9 | 5.6 ms | 10.6 ms / 16.8 ms | 61.4 ms | 22.18 s | 6.61 s | 4.0 ms | 374 |
| 100 | now | 0.22 s | 0.31 s | 8 | 12.2 | 4.9 ms | 10.6 ms / 21.3 ms | 11.2 ms | 3.03 s | 1.24 s | 2.8 ms | 457 |

- With 1,000 measurements a flush takes 1.4 s and merging 14 s. Each table then has 60 points, and the
  fixed cost of a Vortex table shows: 94 bytes per point, until merging.
- `--year` makes 36,500 tables in 365 packs. The manifest is 32 KiB, opening takes 0.8 s, and a flush of
  one point 24 ms.
- More memory at the peak and somewhat slower p99 of charts with 100 measurements were the price.

That table is with Vortex 0.1.4. **Vortex 0.1.5 needs much less memory** and is as fast. Three runs each, in turns:

| Measurements | Peak with 0.1.4 | with 0.1.5 | with 0.1.5 and `VORTEX_LOW_MEMORY=1` |
| --- | --- | --- | --- |
| 1 | 562 to 576 MiB | 408 to 445 MiB | 336 to 347 MiB |
| 10 | 629 to 647 MiB | 336 to 341 MiB | 338 to 361 MiB |
| 100 | 464 to 492 MiB | 309 to 328 MiB | 282 to 314 MiB |

Peaks depend on what else the machine does, so those with 0.1.4 differ from the table above. With 12 and 24
callers of charts at once, six runs each, both versions gave the same number of charts per second.

**Since points are merged within Vortex**, the row for 100 measurements, one run: merging takes 1.74 s, rollups 1.17 s, and the
peak was 320 MiB. The other columns are as above.

**Vortex 0.1.6 beside 0.1.5**, on 2026-12-25, in turns on a quiet machine. Averages of three runs each, and of two for export
and import:

| | 0.1.5 | 0.1.6 |
| --- | --- | --- |
| One hour of one host, 30 days stored | 3.00 ms | 2.47 ms |
| 24 h of one host, by 5 min | 5.04 ms | 4.91 ms |
| 24 h of all hosts, by 5 min | 10.1 ms | 10.4 ms |
| 30 days by hour, from points | 84.3 ms | 87.0 ms |
| Loading, points/s | 201,325 | 194,873 |
| Merging after loading 5.2 million points | 1.87 s | 1.61 s |
| Merging, 100 measurements | 1.72 s | 1.82 s |
| Rollups, 100 measurements | 1.18 s | 1.09 s |
| Export of 1 million points | 1.48 s | 1.14 s |
| Import of 1 million points | 5.41 s | 5.18 s |

Peaks of memory were about the same, as were writes, reads during writes and opening after a crash.

**Vortex 0.1.7 beside 0.1.6**, on 2026-12-25, in turns. Averages of three runs each:

| | 0.1.6 | 0.1.7 |
| --- | --- | --- |
| One hour of one host, 30 days stored | 1.91 ms | 1.90 ms |
| 24 h of one host, by 5 min | 4.81 ms | 4.24 ms |
| 24 h of all hosts, by 5 min | 9.82 ms | 6.87 ms |
| 30 days by hour, from points | 120 ms | 72 ms |
| Loading, points/s | 259,111 | 268,654 |
| Rollups and merging after loading 5.2 million points | 1.05 s | 0.91 s |
| Merging, 1 measurement | 1.26 s | 0.74 s |
| Merging, 100 measurements | 1.81 s | 1.53 s |
| Chart beside a flush, 1 measurement, p50 | 27.2 ms | 14.0 ms |
| Longest write beside a flush, 1 measurement | 11.6 ms | 13.7 ms |
| Import of 1 million points | 3.70 s | 3.91 s |

Memory, sizes of files, single points, queries that return points, exports and opening after a crash were about the same.

**Vortex 0.1.10 beside 0.1.9**, on 2026-12-31, in turns, with TempoDB after 0.2.0. Averages of three runs each, and of six with
60 queries each for the row with 30 days:

| | 0.1.9 | 0.1.10 |
| --- | --- | --- |
| Last hour of all hosts, 30 days stored | 4.09 ms | 3.59 ms |
| Last 12 hours of all hosts | 66 ms | 60 ms |
| One hour of one host | 1.53 ms | 1.48 ms |
| 24 h of one host, by 5 min | 3.77 ms | 3.68 ms |
| 24 h of all hosts, by 5 min | 6.00 ms | 6.13 ms |
| 30 days by hour, from points | 80.8 ms | 85.1 ms |
| Stream of 5.2 million points | 4.80 s | 4.98 s |
| Loading, points/s | 476,484 | 454,591 |
| Rollups, 1 measurement | 0.43 s | 0.34 s |
| Merging, 1 measurement | 0.71 s | 0.68 s |
| Merging, 100 measurements | 1.57 s | 1.71 s |

Most of these differences are within what runs of one version differ by. The 30 days by hour also took 5% more time of the
processors. Sizes of files, peaks of memory, single writes and charts beside a flush were about the same.

## Indexes on tags

`MIX_ENV=prod mix run bench/index.exs` compares three ways to find the points with one value of a tag:
no index, the exact sets that TempoDB keeps in the manifest, and a prototype of Bloom filters that
exists only in this script. Each day is one file. "First one after opening" includes comparing the
checksums of the files that it opens. The page cache was warm.

60 files, 600000 points, 2254 KiB of Vortex files.

| Index | Bytes per file | Time to build per file |
| --- | --- | --- |
| exact sets, all three tags | 135 | 5269 us |
| Bloom, `request` only, 10 bits per value | 2501 | 10714 us |

| Lookup | Index | Files opened | p50 | p95 | First one after opening |
| --- | --- | --- | --- | --- | --- |
| `host`, in every file | none | 60.0 of 60 | 257.9 ms | 290.8 ms | 292.2 ms |
| `host`, in every file | exact sets | 60.0 of 60 | 231.7 ms | 262.7 ms | 349.8 ms |
| `job`, in some files | none | 60.0 of 60 | 77.3 ms | 103.3 ms | 109.4 ms |
| `job`, in some files | exact sets | 4.5 of 60 | 40.5 ms | 56.5 ms | 40.6 ms |
| `job` that never was | none | 60.0 of 60 | 65.0 ms | 71.6 ms | 94.8 ms |
| `job` that never was | exact sets | 0.0 of 60 | 0.0 ms | 0.1 ms | 0.1 ms |
| `request`, in one file | none | 60.0 of 60 | 115.0 ms | 124.9 ms | 158.8 ms |
| `request`, in one file | exact sets | 60.0 of 60 | 122.3 ms | 137.6 ms | 135.9 ms |
| `request`, in one file | Bloom | 1.4 of 60 | 2.7 ms | 5.2 ms | 3.8 ms |
| `request` that never was | none | 60.0 of 60 | 59.1 ms | 67.7 ms | 88.2 ms |
| `request` that never was | exact sets | 60.0 of 60 | 57.0 ms | 68.7 ms | 91.0 ms |
| `request` that never was | Bloom | 0.4 of 60 | 0.1 ms | 1.7 ms | 0.2 ms |

What follows from it:

- **For a tag that is in every file, no index helps.** The differences there are noise.
- **Exact sets are worth it** where a value is only in some files. They are small, and a value that
  does not exist costs nothing to look up.
- **A Bloom filter would help** to find one of very many values, here about 40 times. TempoDB does not
  have one: tags are meant to name series, and a value of its own for every few points belongs in
  a field. If such lookups turn out to matter, this is the place to start, as an optional file
  beside each segment.

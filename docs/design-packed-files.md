# Design: packed files

Status: **built**, 2026-12-24. The prototype is `bench/packed.exs`, and `bench/measurements.exs` measures the
result, which is in [benchmarks](benchmarks.md#many-measurements). [How it went](#how-it-went) says what became
different. Below is the design as it was approved.

## The problem

Each flush writes one Vortex file for every measurement and day, one after the other. With one measurement
that is quick. With many it is not, and merging has the same problem:

| 60,000 points of one day in | Flush today | Packed, in the prototype |
| --- | --- | --- |
| 1 measurement | 0.09 s | 0.21 s, so this case stays as it is |
| 10 | 0.32 s | 0.07 s |
| 100 | 1.7 s | 0.13 s |
| 1,000 | 18.9 s | 0.77 s |

Most of the time goes into building a file, about 5 ms even for 60 points. The sync adds about 2.5 ms.

The manifest suffers too. It lists every file and is written as a whole at each commit, in the process
that accepts writes. 100 measurements over a year are at least 36,500 files:

| Files in the manifest | Size | Commit | Load |
| --- | --- | --- | --- |
| 1,000 | 0.3 MiB | 19 ms | 10 ms |
| 10,000 | 2.5 MiB | 120 ms | 121 ms |
| 36,500 | 9.2 MiB | 378 ms | 698 ms |

All numbers here are of one machine, partly while it had other work.

## The idea

- A **table** is what a file is today: the sorted points of one measurement and one day, or one rollup and one
  day, as a complete Vortex file.
- **Small tables share a file**, a **pack**, one after another. Large tables keep a file of their own.
- The manifest lists files. A pack has the **index** of its tables inside, and the manifest has the
  checksum of that index.
- Files never change once they are written, as today.

Queries see tables. Whether one is in a pack only matters where it is opened.

## On disk

```text
packs/2026-12-24/<id>.pack               small tables of one UTC day
segments/m000001/2026-12-24/<id>.vortex  a large table of points, as today
rollups/r000001/2026-12-24/<id>.vortex   a large table of a rollup, as today
```

A pack, with big-endian integers:

| Part | Content |
| --- | --- |
| Header | `TMPOPAK1`, 16 bytes database ID, 16 bytes pack ID, CRC-32 of those |
| Tables | complete Vortex files, one after another, without the metadata that the index has |
| Index | `u32` count, then for each table: `u64` offset, and all that the manifest has for a segment today: ID, measurement, schema version, rows, SHA-256, bounds of time and sequence, rollup, covered sequence, tag sets |
| End | `u64` offset and `u32` length of the index, its SHA-256, `TMPOPAKE` |

The tables of a pack are of one day. They are either all points or all rollups, and all have the same
retention. So they usually expire together, and then the whole file goes.

The manifest gets a second list beside the segments. An entry has the pack ID, day, size of the file, offset,
length and SHA-256 of the index, count of tables, and the offsets of **dropped** tables, which no longer
count although their bytes are still there. A year of 100 small measurements is then 365 entries once merged.

One table can be read without TempoDB:

```elixir
{:ok, file} = :file.open("….pack", [:read, :raw, :binary])
{:ok, bytes} = :file.pread(file, offset, length)
Vortex.read!({:binary, bytes}) |> Vortex.Array.to_rows!()
```

## Which tables are small

**Up to 512 KiB.** To read a packed table, all of it is loaded, while a file is read in parts. Warm reads took
the same time up to 540 KB, about 250,000 regular points. With 2.1 MB, means over the whole table took 136 ms in
a pack and 96 ms in a file.

- A flush builds tables of up to 16,384 rows in memory, and writes larger ones as files, as today. One
  that is over 512 KiB when it is done gets its own file too.
- A merge does the same if its inputs have up to 512 KiB together.
- A table that would be alone in its pack gets its own file. So a database with one measurement works as
  it does now.

These are constants and not options. A pack ends at `:compact_bytes`, and the next table begins another.

## Flush

Steps 2 and 3 of the [flush](storage-format.md#flush) change, and the commit does not:

1. Sort tables into small and large. Group the small ones by day and retention.
2. Build small tables in memory, several at once. Open each again from memory and compare its count
   and bounds, as is done with files now. Compute its checksum.
3. Append tables to the pack in `tmp/job-<id>/` as they are ready, then the index and the end. Sync once. Read
   the file back and compare all checksums.
4. Write large tables as today.
5. Link the files to their places, sync the directories, commit.

A crash at any point leaves what it leaves today: a job directory, or files that no manifest names.
Recovery removes both.

Building uses at most half of the Vortex threads, so that charts go on. The benchmark has to confirm that share.

## Reading

`Snapshot.open/3` finds out where a table is. For a packed one it reads the bytes, compares them with
the checksum the first time, and opens them from memory. All that follows, such as filters, groups, cursors and
downsampling, gets the same kind of handle as before.

The index of each pack is read when the database opens, and stays in memory. So leaving out tables by time and
tags works as it does now, and no query reads an index.

## Merging

One job takes packs of one day and retention and writes one new pack, with one commit. Today 100
measurements need 100 jobs and 100 commits.

- Packs are chosen as files are today: `:compact_files` of about the same size, or any when a day has 16.
- A measurement with **several** tables in them gets a merged one.
- A measurement with **one** table has its bytes copied as they are, after comparing the checksum.
- Dropped tables are left out.
- A merged table that has become large moves to a file of its own.

Files of large tables merge as today. `TempoDB.maintain/1` also merges a small table into the large one of its
measurement and day, so it still ends with one table each, within `:compact_bytes`.

Merging also makes tiny tables cheap. A Vortex file has about 5.4 KB of fixed cost, so 60 points take
90 bytes each, 600 points 12 and 6,000 points 3.

## Expiry and rollups

- When all tables of a pack have expired, the file is deleted as today, once no reader needs it.
- When only some have, because retention was changed or a rollup is behind, they are marked as dropped. Queries
  no longer see them. The pack is rewritten when over half of its bytes are dropped, and always in
  `TempoDB.maintain/1`.
- **Dropped points can stay on disk longer than now**, up to that rewrite.
- A refresh of rollups handles all of one day in one job and writes one pack. The tables that it replaces are
  dropped. There is still at most one table for a rollup and day.

## Recovery, backup and repair

- **Opening** checks that each pack is there with its size, then reads and checks its index. Checksums of tables
  are compared before first use, as now.
- **Leftovers**: a pack that no manifest names is deleted if its header has the ID of this database.
- **Backup and restore** copy packs as they are, and compare the index and every table that counts.
- **Verify** names the damaged table and its pack.
- **Salvage** loses only the damaged tables of a pack, marked as dropped in the new database. With a damaged
  **index** it loses the whole pack.

## Version

Storage version 3, the first one to be released. TempoDB refuses versions 1 and 2, and
`TempoDB.Offline.upgrade/2`, the code for old versions and their fixtures go. The version number and the refusal
stay, for the day when there is a version 4.

## What gets worse

- Damage to one index concerns many measurements of a day, not one.
- A packed table is in memory while it is read, up to 512 KiB for each open one.
- With different retentions, there are more packs, one per day for each.
- There are two ways to store a table, and each needs its tests.

## What was considered

- **The same files, several at once**: no new format, and 1.7 s became 0.31 s. But it keeps the many files and
  the large manifest.
- **One table with places for the columns of all measurements**: the fastest for 1,000 measurements, 0.25 s,
  and small for tiny tables. But points of one host took twice as long to read, and with 10 measurements it
  took more than twice the space.
- **One file for the whole database**, as DuckDB has: needs management of free space, and makes recovery and
  backups harder.
- **Files over several days**: not needed with packs, and expiry by day stays simple.
- **Lists of files in a log beside the manifest**: would make commits cheap too, but leaves the many files.

## Done when

Measured before and after, on a quiet machine, several runs in turns:

| | Goal |
| --- | --- |
| Flush of 60,000 points in 100 measurements | under 0.3 s |
| The same with 1 measurement | within 5% of today |
| Commit with 100 measurements over a year, merged | under 20 ms |
| Charts of old and of fresh data, 1 and 100 measurements | within 5% of today |
| Charts and longest write during flushes | not slower |
| Most memory, 1 and 100 measurements | not higher |

And all of these pass:

- golden bytes of a pack and of the manifest, and a fixture of version 3
- the crash test at every step of flush, merge and expiry with packs, and the tests with failing disks
- the model test with many measurements, small and large, late points and new columns
- a damaged table, a damaged index and a cut-off pack, in open, verify and salvage
- directories of versions 1 and 2 are refused and not changed
- readers that keep a snapshot while their pack is replaced

## Order of work

1. The pack: write, read, check. 2. Manifest 3, without the old versions. 3. Flush and reading. 4. Merging. 5. Expiry and
rollups. 6. Recovery, backup, verify, salvage. 7. Benchmarks and documentation.

Each step ends with all tests passing. Steps 1 to 3 already show whether the goals for flushes are met. If they
are not, we stop there and use the same files, several at once.

## How it went

| Goal | Result |
| --- | --- |
| Flush of 60,000 points in 100 measurements under 0.3 s | **met**: 0.22 s, from 1.2 s |
| With 1 measurement within 5% | **met** within the noise: 0.14 to 0.15 s, as before |
| Commit with 100 measurements over a year under 20 ms | **met**: 8 ms. A whole flush of one point takes 24 ms |
| Charts of old and fresh data within 5% | **met** within the noise of some runs |
| Charts beside flushes not slower | **not certain** with 100 measurements: p50 the same, but p99 was 21 to 27 ms, from 17 to 20 ms |
| Longest write beside a flush not slower | **met**: 11 ms, from 61 to 71 ms, with 100 measurements |
| Most memory not higher | **missed** with 10 and 100 measurements: about 80 to 100 MiB more. The same with 1 |

Tables are built on half of the Vortex threads, and memory comes with each thread in use. With two at once in
place of four, a flush took 0.38 s and needed about 40 MiB less. We kept four, since the goal for flushes came
first. Vortex 0.1.5 then lowered the peak to 309 to 328 MiB with 100 measurements, below that before packs.

What became different from the design:

- A pack does not end at `:compact_bytes`. A flush is bounded by the buffer, and a merge takes no more than
  that from its inputs.
- A copied table that is alone stays in a pack of one, since writing it to a file would mean building it again.
- Small files of their own are merged with packs, also those of different measurements.
- A refresh of rollups takes up to 8 days and about 128 tables in one job, not one day.
- With a long history, choosing what to merge took 0.3 s after each flush, in the process that takes all writes.
  It now looks only at days that may need work, and takes 1 ms.

## Not tested yet

Cold reads from packs, and anything over real months.

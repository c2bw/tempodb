# Changelog

## 0.2.2

**One query can return the charts of several series**, which is several times faster than a query for each if there are many.
The storage format and the results of all other queries are the same, so nothing has to change in applications. As before any
update, make a `TempoDB.backup/2`.

### Added

- **Charts of several series from one query**: `:downsample` takes `:group_by`, which returns a chart for each series, and
  `:select` takes lists of names, which are charts of their own. The points are found only once: four charts of a container
  with 40 IDs took 232 ms in place of 970 ms for a query each. See "Several charts at once" in `TempoDB.Query`.

## 0.2.1

**Databases with many files are many times faster**, for reads and writes. Functions and the storage format are the same, so
nothing has to change in applications. As before any update, make a `TempoDB.backup/2`.

Times are medians of three runs each beside 0.2.0, on a busy computer, with 3,000 tables on disk.

### Changed

- **Queries and writes no longer copy the metadata of the whole database**, only that of their measurement. The latest point of
  a host took 0.05 ms in place of 9 ms, a day of a small measurement 0.9 ms in place of 12.6 ms, and writing one point 1.3 ms in
  place of 3.3 ms, most of which is the sync.
- **Writes go on while a flush or maintenance commits**: two to three times as many get done beside a flush. The longest one
  takes as long as before.
- **Batches with points that lack known tags or fields** are fitted by the process that writes: 10,000 points took 25 ms in
  place of 109 ms.
- `write_columns/4` is as fast with atoms as names as with strings, and faster with absent tags.
- **Charts of several aggregates or fields, or beside points in memory**, took 96 ms in place of 323 ms for 28,800 rows. `:increase`
  from rollups took 209 ms in place of 442 ms.
- **Aggregates with `:limit` and `:interval` read only the windows that they need**: the newest ten took 3 ms in place of 118 ms. So
  they can succeed where the whole range would be `:result_too_large`. This is not so for `:increase`.
- **Queries for points with a small `:limit`** read only the first rows of a file: 2 ms in place of 21 ms for the first 100 of a host.
- **Files stay open between queries**, up to 64 that nobody reads.
- `columns/3` and large queries with `:tags` read up to four files ahead: 36 ms in place of 59 ms for ten days of a host.
- **Late points in memory** no longer make every later query sort their bucket anew.
- Large writes no longer make readers wait while they are checked, and flushes pack points with tags faster.
- **Refreshing a rollup** no longer takes longer as the day fills up, as windows without new points are copied as columns.
- **`verify`, `backup/2`, `restore/2` and `salvage/2`** check several tables at once: 1.5 s in place of 5.2 s for verifying.
- Opening a database with many packs reads their indexes at once.
- Needs Vortex 0.1.10.

## 0.2.0

**Large results, `:increase` and flushes are several times faster**, as points in memory are now in a native library of
TempoDB. Functions and the storage format are the same, so nothing has to change in applications on Linux with x86-64 or
arm64. As before any update, make a `TempoDB.backup/2`.

### Changed

- **Points in memory are in a native library of TempoDB**, no longer in ETS. Without it, `open/2` returns
  `{:error, {:native_unavailable, %{library: :tempo_db, reason: _}}}`. The package downloads it precompiled for Linux with
  x86-64 or arm64, with glibc or musl. Elsewhere TempoDB still compiles, with a warning.
- `:max_buffer_bytes` also counts what few points in each five minutes take beyond their estimate. Such points are flushed
  earlier than before.
- **Aggregates of points in memory are much faster**: over 20 times where nothing was kept from an
  earlier query, and about twice for live charts with windows of one minute.
- **Flushes of many points are faster**: 50,000 points with five fields took 57 ms in place of 245 ms. They also need far
  less memory of the VM.
- **`write_batch/3` is as fast with atoms as names and with `DateTime` as with strings and integers**: 10,000 points with five
  fields took 19 ms in place of 86 ms.
- **`:increase` is added up in the native library**: 13 ms in place of 304 ms for 120,000 points in memory. With other
  aggregates beside it, it took 40 ms in place of 201 ms for 100,000 points in a file.
- **Queries that return many points are about twice as fast**: 100,000 points with five fields from a file took 181 ms in
  place of 403 ms. Points of the same moment share its `DateTime`, so results with several series also take less memory.
- **Late points slow queries down less**: where files and memory share times, `columns/3` took 112 ms in place of 436 ms, and
  `:increase` 109 ms in place of 262 ms.
- **`columns/3` and downsampling are faster for points in memory**: `columns/3` took 84 ms in place of 372 ms for 120,000
  points with five fields, and a chart of 12,000 points 4 ms in place of 21 ms. From a file, `columns/3` took 32 ms in place
  of 148 ms for 100,000 points.
- `import/4` takes about two thirds of the time. The processes that read the file also prepare its points for the log,
  so other writes wait less for an import.
- A process that asks for a large result gets a heap in which it fits at once, unless it has a `max_heap_size`.
- Needs Vortex 0.1.9.

## 0.1.1

**Update from 0.1.0 because of the first fix.** Make a `TempoDB.backup/2` before: 0.1.0 cannot read rollups that this
version wrote.

### Fixed

- A query at the moment when a flush was committed could find the flushed points twice, in memory and in the new file.
  Counts and sums were then too high, and other queries returned points twice or failed with `:key_exists`. What was
  stored was always right.

### Changed

- **Rollups answer `:increase`**, so rates of counters over long ranges are faster, and stay after the points have expired.
  This about doubles what rollups need on disk. A rollup from 0.1.0 gets increases for a day when a new point comes to
  it. Until then such queries read the points. See `TempoDB.Rollups`.
- A refresh of a rollup only sums up the windows from the first new point to the last, and copies the others.
- Small files that are merged now follow each other in time, so that a query for a short range reads fewer of them.
- Queries for a short range read less of files with over a million rows.
- A file of expired points can stay a little longer, while an older point waits for a rollup.
- Needs Vortex 0.1.8.

## 0.1.0

The first release.

- **Durable writes**: `write/4`, `write_batch/3` and `write_columns/4` return `:ok` after the points are in a
  synced log. Writes that wait at the same time share a sync. After a crash, every confirmed point is there.
- **Storage as Vortex files**, storage format 3. Small tables of a day share a file. Formats 1 and 2 were only used
  during development, and are refused with `:unsupported_version`.
- **Queries** as options or as a pipeline with `TempoDB.Query`: ranges, filters on tags, selected fields, order and
  limits, with `query/3`, `all/2`, `stream/2` and `latest/3`. `columns/3` returns points as lists.
- **Aggregates** by window and group: `:count`, `:sum`, `:min`, `:max`, `:mean`, and `:increase` for counters.
- **Downsampling** for charts within a query, which keeps peaks and gaps. `TempoDB.Chart.reduce/3` does it for other rows.
- **Schemas that grow**: points may bring new tags and fields. `:schema_changes` can forbid it.
- **Retention and merging**: points expire, and small files are merged, on their own or with `maintain/1`.
  `expire/1` only deletes what has expired.
- **Rollups** that queries use on their own when the answer is the same, and that can outlive the points.
- **Export and import** of Vortex files, for DuckDB and other programs.
- **Backups** of an open database with `backup/2`, and `restore/2`. `TempoDB.Offline` lists, verifies and salvages a
  database that is not open.
- **Telemetry** events for writes, queries, syncs, flushes, maintenance, recovery and backups.

What was tested, and what stays the same in later versions, is in [compatibility](docs/compatibility.md).

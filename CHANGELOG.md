# Changelog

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
- **Rollups** that queries use on their own when the answer is the same, also for `:increase`, and that can outlive the points.
- **Export and import** of Vortex files, for DuckDB and other programs.
- **Backups** of an open database with `backup/2`, and `restore/2`. `TempoDB.Offline` lists, verifies and salvages a
  database that is not open.
- **Telemetry** events for writes, queries, syncs, flushes, maintenance, recovery and backups.

What was tested, and what stays the same in later versions, is in [compatibility](docs/compatibility.md).

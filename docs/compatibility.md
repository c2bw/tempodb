# Compatibility

What stays the same within 0.2.x, where TempoDB was tested, and where its limits are. A later 0.x, such
as 0.3, may change functions. The [changelog](../CHANGELOG.md) will say so.

## Functions

The public modules are `TempoDB`, `TempoDB.Query`, `TempoDB.Point`, `TempoDB.Options`,
`TempoDB.Rollups`, `TempoDB.Offline`, `TempoDB.Telemetry`, `TempoDB.Chart` and `TempoDB.Error`.
Anything that their documentation does not show can change at any time.

| Within 0.2.x | Stays | May change |
| --- | --- | --- |
| Functions, options, struct fields, Telemetry events | None is removed or renamed. No default changes in a way that loses points | New ones |
| Errors | The form, an atom or `{atom, map}`, and the meaning of each atom | New atoms, and new keys in the maps |
| Maps of `info/1` and `TempoDB.Offline`, Telemetry measurements | Existing keys | New keys |
| Queries | Which rows they return, and in which order | How long they take, and which files they open |

Because new errors may come, end a `case` with a clause for any `{:error, reason}`.

## Storage

The storage version is a number of its own, in the file `VERSION`. This is version 3, described in the
[storage format](storage-format.md).

- **Newer releases read older data.** Every 0.2.x opens the directories of 0.1.x and of an earlier 0.2.x.
- **Older releases may not read newer data.** They then refuse with `:unsupported_version`, or with an
  error about a damaged file, and never guess.
- **Other storage versions are refused**, and nothing in the directory is changed. Versions 1 and 2 were
  only used before the first release.
- **A later storage version** will come with a way to upgrade from version 3 by copying.

Make a `TempoDB.backup/2` before you change to a new release. The release that made a backup can restore it.

## Tested systems

| System | State |
| --- | --- |
| Linux 7.0, x86-64, glibc, ext4, Elixir 1.20.2, OTP 29.0.4 | All tests, benchmarks, and the package in a new application |
| The same kernel, Debian 12 container, overlayfs, Elixir 1.17.3, OTP 27.3.4 | All tests |
| tmpfs | Only a test with a full disk. It keeps nothing over a restart of the machine |
| ext2, ext3, xfs, btrfs, f2fs, zfs | Accepted, not tested |
| musl | Only the package in a new application, on Alpine with x86-64 and arm64. Alpine needs the package `util-linux`, because `flock` of BusyBox lacks options |
| arm64 | Only the package in a new application, on Debian and Alpine |
| Network and FUSE file systems | Refused |
| macOS, Windows | Refused |

**Loss of power was not tested on any of them.** What an acknowledged write rests on is in the
[architecture notes](architecture.md#what-durability-rests-on).

TempoDB and two dependencies have precompiled native libraries:

| Library | Tested | Used for |
| --- | --- | --- |
| TempoDB | NIF 2.16 | Everything. On other systems it compiles with a warning, and no database opens. `TEMPO_DB_BUILD_FROM_SOURCE=1` builds it with Rust |
| Vortex | 0.1.10, NIF 2.16 | All files with data |
| Downsampler | 0.2.1 | Queries with `:downsample` only. Needs glibc 2.34 or later, or musl. Without the library these queries return `:native_unavailable` |

## Limits

The largest test had 5.2 million points of 10 series over 30 days, on one machine. Billions of points,
100,000 series, or months of use were not tried. The numbers are in the
[benchmarks](https://github.com/c2bw/tempodb/blob/main/docs/benchmarks.md).

**Writing**

- One process checks, appends and syncs all writes. A single writer is as fast as the disk syncs.
  Several writers share syncs, and larger batches store more points in a second.
- Single points cannot be deleted or changed. Names and types of columns stay for ever.

**Memory**

- Points that are not in files yet are bounded by `:max_buffer_rows` and `:max_buffer_bytes`.
- Results are in memory, bounded by `:max_result_points`, except those of `stream/2`.
- An aggregate needs memory for each window and group.
- Merging has the points of a day in memory in parts of about 16 MiB.

**Files and rollups**

- The list of files is in memory, and is written as a whole at each commit. A year of 100 measurements,
  which is 36,500 tables in 365 packs, opened in 0.8 s. More was not tried.
- Files above `:compact_bytes` are not merged.
- Rollups have a row for each window and series, so they save little with very many series.
- A rollup with more than a million windows and series in one hour cannot be refreshed. Maintenance then
  fails with `:maintenance_failed`, and points do not expire until the rollup is dropped.

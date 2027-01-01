# Troubleshooting

**Never edit or delete files in the directory of a database, and never copy it while it is open.** Use
`TempoDB.backup/2`. To look into a problem, work on a copy of the closed directory.

`TempoDB.info/1` shows health, what is buffered, and what the last recovery did.
`TempoDB.verify/1` reads every segment and compares it with its checksum. For a database that does
not open, `TempoDB.Offline.inventory/1` and `TempoDB.Offline.verify/1` do the same without changing
anything.

| Error | Meaning and what to do |
| --- | --- |
| `:already_open` | Another VM, or another instance in this one, has the directory. `fuser <dir>/LOCK` names the process. The file `LOCK` itself means nothing, do not delete it. During a restart the old VM may need longer to end than `:lock_timeout`. |
| `{:lock_unavailable, _}` | `flock` or `sh` is missing, or the directory cannot be written. On Alpine install `util-linux`. |
| `{:native_unavailable, _}` | The library of Vortex did not load. Check that the platform is supported and that the build machine and the target have the same system. With `library: :downsampler`, only queries with `:downsample` are affected, and [its guide](https://hexdocs.pm/downsampler/native_backend.html) says more. With `library: :tempo_db` it is that of TempoDB itself, and no database opens. If the reason is `{:unsupported_system, _}`, compile with Rust and `TEMPO_DB_BUILD_FROM_SOURCE=1`. Otherwise see the [Vortex documentation](https://hexdocs.pm/vortex). |
| `{:unsupported_filesystem, _}` | The directory is on a file system without known guarantees, such as NFS. Use a local disk. |
| `{:is_backup, _}` | Restore it to another directory with `TempoDB.restore/2`. |
| `{:unsupported_version, _}` | Another version of TempoDB wrote it. Use that one. Nothing was changed. |
| `{:not_a_database, _}` | The directory holds other files. Choose an empty one. |
| `:busy` | Points arrive faster than they are flushed, or many calls wait. Write larger batches less often, or slow down. If it stays, look at `health`. |
| `{:unknown_outcome, _}` | A write failed at the disk, or timed out. It may be stored. If a second copy is harmful, query the time in question before writing again. |
| `{:unavailable, _}` | The log failed before, and is not repaired yet. The instance retries, up to every 30 seconds. |
| `{:flush_failed, _}`, health `degraded` | Often a full disk. Points stay in memory and in the log, and the flush is retried. Free some space. Writes go on until memory is full, then they get `:busy`. |
| `{:maintenance_failed, _}`, health `degraded` | Often a full disk: merging needs room for the new file beside the old ones. No point is lost. It is tried again after `:maintenance_interval`. |
| `{:expired, _}` | The point is older than the retention, so it would be gone at once. Check the clock of its source. If the clock of this machine was ahead once, points up to that time have expired for good. |
| `:snapshot_expired` | A query or stream ran longer than `:max_read_time`. It held back the deletion of files. Read in smaller ranges, or raise the option. |
| `{:overflow, _}` | A sum or mean of floats is beyond their range. |
| `{:result_too_large, _}` | Ask for a shorter range, give a `:limit`, or raise `:max_result_points`. With `:downsample`, it is `:max_result_bytes` that limits the points read. |
| `{:several_series, %{tags: [one, other]}}` | `:downsample` needs points with the same tags. Name in `:tags` the one that `one` and `other` differ in, or in `:group_by` for a chart of each. |
| `{:resolution_too_low, %{minimum: n}}` | There are more gaps than the points can show. Ask for `n` points, raise `:max_gap`, or leave out `gap_policy: :strict`. |
| `{:too_many_open_segments, _}` | Very many files overlap in time, from many late points and small flushes. Ask for a shorter range or raise `:max_open_segments`. |
| `{:corrupt_segment, _}` | A file is missing or changed. Other ranges can still be read when only the contents differ. A missing file, or one of another size, prevents opening. See [damage](#damage). |
| `{:corrupt_wal, _}` | The log is damaged beyond an unfinished last write. `offset` says where. |
| `{:corrupt_root, _}` | `VERSION`, `CURRENT` or the manifest is damaged. |

## Damage

Nothing repairs a database on its own. Keep the damaged directory and choose:

1. `TempoDB.restore/2` from a backup, which loses what came after it.
2. `TempoDB.Offline.salvage/2`, which writes a new database from all files that are intact and the
   log up to its first damage, and says what is lost. The damaged directory stays as it is.

```elixir
{:error, {:damaged, %{problems: problems}}} = TempoDB.Offline.verify("./metrics")
{:ok, %{lost: lost}} = TempoDB.Offline.salvage("./metrics", "./metrics-salvaged")
```

Without any manifest that can be read, neither helps but a backup. Vortex can still read single
files, see the [storage format](storage-format.md).

## Questions

**A directory with `.partial-` in its name.** A backup, restore or salvage was killed. It is
not complete and nothing uses it. Delete it.

**The disk does not get emptier after points have expired.** Files go as a whole, when their last
point has expired, so up to a day later. Files also wait for running queries and backups, and for
rollups that have not been refreshed. `info/1` shows `:stale?` for those.

**A chart of old data is empty.** After points have expired, only aggregates whose interval is a
multiple of the window of a rollup have data. See `TempoDB.Rollups`.

**Points are gone after a restart.** Look at `recovery.discarded_tail` in `info/1`. It describes a
write that was cut off, which was never confirmed. Its bytes are in `recovery/`.

**A schema conflict for a field that looks right.** `1` is an integer and `1.0` a float. Convert with
`x / 1` before writing.

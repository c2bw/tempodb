# Storage format, version 3

All integers are big-endian. `str16` is a `u16` length and that many bytes of UTF-8. Golden bytes
for the log and the manifest are in `test/unit/storage_format_test.exs`.

```text
metrics/
  VERSION                                 "tempodb-storage 3\n"
  BACKUP                                  only in a backup: "tempodb-backup 1\n"
  LOCK                                    empty, see the architecture notes
  CURRENT                                 which manifest counts
  manifests/000000000042.manifest         by generation
  wal/00000000000000000101.log            by the first sequence number in it
  segments/m000001/2026-12-24/<id>.vortex by measurement and UTC day of the points
  rollups/r000001/2026-12-01/<id>.vortex  by rollup and the first day of the month of the windows
  packs/2026-12-24/<id>.pack              small tables of one UTC day together, or summaries of a month
  tmp/                                    files that are not finished
  recovery/                               copies of cut-off log ends, the last 8
```

`<id>` is 128 random bits in lowercase hexadecimal. The directory must be on one file system.
Symbolic links inside it are refused, but the path to it may contain some.

## Sequence numbers

Each point gets the next number, from 1, in the order of its batch. Numbers are not in the public
API. The **checkpoint** is the number up to which every point is in a segment. It never goes down.

## CURRENT

| Bytes | Content |
| --- | --- |
| 8 | `TMPOCUR1` |
| 16 | database ID, random |
| 8 | `u64` generation |
| 32 | SHA-256 of the manifest file |
| 4 | CRC-32 (as in zlib) of the bytes before |

## Manifest

`TMPOMAN3`, a `u32` length of the body, the body, and the SHA-256 of all of that. At most 256 MiB.

The body:

- 16 bytes database ID, `u64` generation, `u64` checkpoint, `u32` next measurement ID
- `u32` count of schemas, then each **schema**: `u32` measurement ID, `u32` version, `str16`
  measurement, `u16` count of tags, each a `str16`, `u16` count of fields, each a `str16` and a
  type byte. Types: 1 int64, 2 float64, 3 string, 4 boolean. **All versions** of a schema are here,
  by ID and then by version from 1. Each has the columns of the one before, in the same places,
  and then the new ones.
- `u32` count of segments, then each: 16 bytes ID, `u32` measurement ID, `i32` day since
  1970-01-01, for a rollup the first of the month, `u32` schema version, `u64` rows, `u64` bytes, 32 bytes SHA-256, `i64` lowest and
  `i64` highest time, `u64` lowest and `u64` highest sequence, `u32` rollup ID, which is 0 for a
  file with points, `u64` sequence covered by a rollup file, and the **tag sets**
- `u32` count of [packs](#packs), then each: 16 bytes ID, `i32` day, `u64` bytes, `u64` offset and `u32` length of
  its index, 32 bytes SHA-256 of the index, `u32` count of tables, `u32` count of dropped tables and the
  `u64` offset of each, in order. Dropped tables do not count any more. At least one is left.
- `u32` count of floors, then each: `u32` measurement ID and an `i64` time. Points before it have
  expired for good.
- `u32` next rollup ID, `u32` count of rollups, then each: `u32` ID, `u32` measurement ID, `u64`
  length of a window in microseconds, which divides a day, `i64` time of the first window

The tag sets of a file are a `u16` count, which is 0 or the number of tags in its schema version,
and for each tag a `u16` count of values and the values as `u32` length and bytes, sorted. The
count `0xFFFF` stands alone and means that the values are not known. A set has **all** values of a
tag in the file, so a query can leave out a file whose set lacks the wanted one. Writers record at
most 32 values and 512 bytes for a tag. Null is not in the set.

The sequence bounds of a segment do not say that it holds every number in between.

Each commit writes the whole manifest. The generation before the current one is kept for diagnosis
only.

## Log

A file starts with 36 bytes: `TMPOWAL2`, the database ID, the `u64` first sequence, and a CRC-32 of
those. Then one frame per batch:

| Bytes | Content |
| --- | --- |
| 4 | `TPF1` |
| 4 | `u32` length of the payload, at most 64 MiB |
| 8 | `u64` sequence of the first row |
| 4 | `u32` count of rows, at least 1 |
| 4 | CRC-32 of the 20 bytes before |
| length | payload |
| 4 | CRC-32 of header and payload |

The checksum of the header makes the length reliable. That is how a frame that ends too early
differs from a damaged one.

The payload has a `u16` count of schemas and the schemas that this batch creates or extends, then
the rows. All rows of a batch have the columns of the schema after it. A row is a `u32` measurement
ID, an `i64` time, the tags as `u32` length and bytes, or the length `0xFFFFFFFF` alone for an
absent one, and the fields. A field is a zero byte for nil, or a one and the value: `i64`, IEEE 754 double, a
byte 0 or 1, or a `u32` length and bytes. Rows have no sequence, it follows from the frame.

## Segments

A Vortex file in edition `core2026.08.3`, with rows in order of time and then sequence. Columns:

| Name | Type | |
| --- | --- | --- |
| `ts_us` | `i64` | Unix microseconds |
| `seq` | `i64` | sequence number |
| `tag:<name>` | nullable `utf8` | null for a point without the tag |
| `field:<name>` | nullable `i64`, `f64`, `utf8` or `bool` | |

To read one without TempoDB:

```elixir
Vortex.read!("….vortex", columns: ["ts_us", "tag:host", "field:usage"]) |> Vortex.Array.to_rows!()
```

The metadata of the file names its origin: `tempodb.format`, `tempodb.database_id`,
`tempodb.segment_id`, `tempodb.measurement`, `tempodb.measurement_id`, `tempodb.schema_version`,
`tempodb.utc_day`, for rollups `tempodb.rollup_window_us` and `tempodb.rollup_covered`, and
`tempodb.columns` with one line `column⇥kind⇥type⇥name` for each tag and field.

A file has the columns of its schema version. Later ones are read as null.

### Rollup files

Each has one or more days in a row of one rollup and month, and no day is in two of them. A row is a window and a combination of all tags. `ts_us` is the start
of the window, `seq` counts the rows, and each field `f` with numbers has `field:f.count` (`i64`),
`field:f.sum`, `field:f.min` and `field:f.max`. The sum of integers is a `decimal(38, 0)`.

For increases of counters there are `field:f.first` and `field:f.last`, the first and last value that is not null, and `field:f.rise`,
the sum of what it rose from each value to the next within the window. A value that is lower than the one
before counts in full. It is null with fewer than two values, and a `decimal(38, 0)` for integers. `field:last_us` is the
time of the last point of the row, with or without values. All of these are null where they are not known. Files from before there were increases do
not have these columns, and are still valid.

A file sums up exactly the points of its days with a sequence number up to the covered one, also of days
between its first and last window that have no row. So the
answer for whole windows is always the file and the points with higher numbers together.

One segment is not a backup: points can also be in other segments and in the log.

## Packs

A file with several small tables of one day, or of summaries of one month. Each is a complete Vortex file as above, without the metadata,
since the index has the same.

| Bytes | Content |
| --- | --- |
| 8 | `TMPOPAK1` |
| 16 | database ID |
| 16 | pack ID |
| 4 | CRC-32 of the bytes before |
| | the tables, one right after another |
| | the index: `u32` count, then for each table its `u64` offset and what the manifest has for a segment |
| 8 | `u64` offset of the index |
| 4 | `u32` length of the index |
| 32 | SHA-256 of the index |
| 8 | `TMPOPAKE` |

All tables of a pack have points, or all are of rollups. There is at most one for
each measurement, and those of one rollup have different days.
To read one without TempoDB:

```elixir
{:ok, file} = :file.open("….pack", [:read, :raw, :binary])
{:ok, bytes} = :file.pread(file, offset, length)
Vortex.read!({:binary, bytes}) |> Vortex.Array.to_rows!()
```

`TempoDB.Offline.inventory/1` has the offset and length of each table.

## Creation

Directories, an empty log from sequence 1, manifest 1, `CURRENT`, and `VERSION` at the end. A
directory without `VERSION` is therefore not finished and has never taken a point. It is created
again, provided that it holds nothing beyond what creation makes.

## Write

1. Append the frame to the newest log. 2. Sync the log. 3. Add the rows to memory. 4. Answer.

## Flush

1. Create the next log durably, unless the current one is still empty, and seal the buffer. Its
   last sequence H becomes the checkpoint.
2. Write a table for each measurement and day to `tmp/job-<id>/`:
   - Tables of up to 16,384 rows and 512 KiB are built in memory, and their columns, count and bounds read back
     from there. Those of a day whose measurements are kept for the same time go into one pack. It is
     synced, and all of it is read back and compared with its checksums.
   - Others get a file of their own, and so does a small one that would be alone in its pack. Each is synced,
     its columns, count and bounds read back, and its checksum computed.
3. Create missing directories, each synced in its parent. Hard-link each file to its place, which
   fails if the name is taken. Sync the directories.
4. Write manifest N+1 to `tmp/`, sync, rename, sync `manifests/`.
5. Write the new `CURRENT` to `tmp/`, sync, rename. Sync the root. **This is the commit.**
6. Switch readers to the new state, answer those who wait, remove the job.
7. Delete each log whose successor starts at or before H+1, and the manifest N-1.

An error up to the sync of the new `CURRENT` leaves generation N. From the rename on, the outcome
is uncertain and the instance stops.

## Merges, expiry and rollups

They replace files, and commit like a flush, with the same checkpoint.

- Small tables, in packs or in files of their own, are merged together if they are of one day and their
  measurements are kept for the same time. One job writes one new pack. Several tables of a measurement
  become one, in the newest schema version. One that is alone is copied as it is, after comparing its
  checksum, and gets a new ID.
- Large tables are merged by measurement and day into a file of their own. So is a table that is
  over 512 KiB after a merge.
- Points expire when the clock passes their time and the retention. The floor in the manifest rises
  with each commit and never falls. A file goes once all of its points are before the floor **and**
  every rollup of the measurement covers it, the window of its last point is before the floor too, and no older point
  waits for a rollup.
- A refresh adds the points above the covered sequence to the table of a rollup that has their day, in a new
  one that replaces it, or makes one for a new day. Windows before the first and behind the last of these points are copied. The increase
  of a window with a late point is computed again from all of its points. One job does this for all rollups of some days, and small
  tables of a month share a pack.
- When no rollup needs a refresh, tables of a rollup and month that follow each other are combined, up to
  16,384 rows and 512 KiB. The new table covers everything up to the checkpoint. The two newest days of a
  rollup stay apart. A table of summaries goes once **all** of its windows have expired.

A table in a pack that is replaced or has expired is marked as dropped in the manifest. When that was the last
one of its pack, the pack goes too. A pack is written anew without them once they are over half of its bytes, and
always by `TempoDB.maintain/1`. **Until then, expired points can still be in the file.** A file that is not needed any more is deleted once no reader has a
snapshot from before.

## Backups

A backup is a complete directory with an empty log that starts after the checkpoint, and the file
`BACKUP`. It is written to `<name>.partial-<id>` beside its place: directories, segments, each synced and
compared with its checksum, log, manifest, `CURRENT`, `BACKUP`, `VERSION`. Then all is read back and
compared, the directory is renamed, and its parent synced. Restoring and salvaging do the
same without `BACKUP`. The database ID stays, so a restored database is the same one at an earlier time.

## Recovery

1. Lock. Check `VERSION`, `CURRENT` and the manifest it names. No other manifest is tried.
2. Check that each segment is there with its size, and read and check the index of each pack. Checksums of
   tables are compared before first use.
3. Find the last log that starts at or before checkpoint + 1. It must exist. Older ones are ignored.
4. Read that log and all later ones, and check every frame. Sequences must follow without a hole or
   overlap, and no frame may cross the checkpoint. Nothing has been changed on disk until here.
5. If the newest log ends within a frame, copy that end to `recovery/`, sync, and cut it off. An end
   is incomplete when fewer bytes are left than the header says, or fewer than a header and they
   begin like one. Anything else is `:corrupt_wal`.
6. Replay frames after the checkpoint. If they exceed the limits of the buffer, flush in between.
7. Remove leftovers: jobs, staged files, manifests outside N-1 and N, and segments and packs that no
   manifest names, if they carry the ID of this database. Other files stay and are counted in
   `info/1` as `unknown_files`.

A frame that was complete but never confirmed is replayed. Its writer was told `:unknown_outcome`,
or nothing at all.

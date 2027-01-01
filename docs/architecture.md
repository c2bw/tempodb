# Architecture

## Processes

Each instance has one coordinator, a `GenServer`. It owns the lock, the log, the buffers and the
manifest, and it alone accepts points and commits.

- **Writers** check and normalize points in their own process. The coordinator fits them to the
  schema, numbers them, appends one frame for each write to the log, syncs once for all that
  wait, and then makes them visible.
- **Flushes** run in a worker under a `Task.Supervisor`. It writes Vortex files to a directory of
  its own, which nobody else reads. Then they are published.
- **Commits** run in a process of their own, one after another, because each needs several syncs. The coordinator
  works out the manifest, goes on with writes, and changes what readers see once the commit is durable. So a flush
  stops writes only while it begins the next log, which takes two syncs. Beside flushes, two to three times as many
  writes get done as when the coordinator committed on its own. The longest one takes as long as before.
- **Maintenance** runs in such a worker too, one job at a time: merging files and refreshing
  rollups. Flushes go on beside it. Expiry only changes the manifest.
- **Readers** run in the process that asks. The coordinator lends them a snapshot: a list of
  files, and the buffers with the highest sequence number that counts. It watches the process, so
  the loan ends when that process does, whatever the reason.

Queries run in the caller and not in a worker. That saves copying results
between processes, and a query cannot outlive the one who wants it.

A crash of the coordinator ends its workers, its log handle and the lock. A supervised instance is
then started again and recovers. One from `open/2` stays closed.

What readers and writers need to know of the instance is in an ETS table that the coordinator publishes. A lookup
copies what it finds, so each measurement has rows of its own: its schema with the rollups, its files, and the files of its
rollups. While all of it was one row, every query and every write copied the metadata of the whole database, which took
24 ms with 36,500 tables. A change inserts the rows that differ and a new epoch at once. A reader looks at the
epoch before and after, and begins again if it has changed.

## Memory and pressure

Buffers are columns in a native library, `native/tempo_db_nif`, by measurement and bucket of five minutes. Rows are
only added, so a buffer together with a sequence number is a view that does not change. A flush seals the buffer and
starts another. The old one goes when its last reader has, or when the instance takes the snapshot of that reader back.
The [design](https://github.com/c2bw/tempodb/blob/main/docs/design-native-buffer.md) has the reasons and measurements.

The memory of a buffer is estimated by its points. That is above what they take, unless there are only a few in each
bucket: then the columns themselves need more than what is in them. So the buffer counts those too, and
`:max_buffer_bytes` is for both together. A flush also begins when both reach half of it, or `:flush_bytes` if that is more.

A call takes a slot before it sends its message. Without a free slot, or without room for the
points in memory, the answer is `:busy` at once. Mailboxes therefore stay short when the disk is
slow. `TempoDB.Options` lists each limit.

Under load, most of the memory is that of Vortex, whose threads keep some of what they freed for some
seconds. Version 0.1.5 keeps much less: writing 100 points every 10 ms beside four readers, with 5.2 million
points, took at most 403 MiB for the whole VM, after 523 with 0.1.4. A VM that only made the points took 183.

Setting `VORTEX_LOW_MEMORY=1` before the VM starts can lower the peak further. With one measurement it went from about
420 to 340 MiB at the same speed, and with many it made little difference.

Fewer threads save little since then, and slow down large charts. They are for the whole VM, so TempoDB
leaves the choice to the application, with `config :vortex, worker_threads: 4`:

| Threads | Peak loading | Peak of live charts | Live chart, p50 | 24 h chart alone | 30 days from points |
| --- | --- | --- | --- | --- | --- |
| 8, the default here | 305 and 310 MiB | 266 and 310 MiB | 44 and 46 ms | 16 ms | 93 ms |
| 4 | 307 and 311 MiB | 248 and 276 MiB | 45 and 46 ms | 21 ms | 151 ms |
| 2 | 319 and 322 MiB | 231 and 231 MiB | 44 and 45 ms | 25 ms | 253 ms |

These are of the [second comparison](https://github.com/c2bw/tempodb/blob/main/docs/comparison-live.md), with 5.2 million points and two short runs each. The
last two columns are a separate run with one caller. Loading and merging took the same time with all.
With 2 threads, four callers at once waited 13 ms for the latest point of a host in a file, after 3 ms
with 4 or 8.

A query merges sorted runs, from files and from memory. A file opens only when the merge gets to
its first time. Files that follow each other are thus open one after the other, and only
overlapping ones at once. Beyond `:max_open_segments` the query returns an error.

## Small reads

A filter in a scan of Vortex has a cost of its own, about a millisecond. For up to 16,384 rows it is quicker to read
them by their position and to filter them in memory. To know the position, TempoDB keeps the time of every 2,048th
row of a file, for files of up to 16 million rows. It reads those when a range first cuts through the file. For a day
of 172,800 points that is about 0.7 KiB. Longer ranges are streamed, with the filter in the scan, which starts and ends
at those rows.

With `:limit`, the first rows are read in the same way, if the limit should be reached within 16,384 of them. The sets of
tag values tell how many that takes, as if each value had as many points, and half as many again are read. If that was
not enough, a scan goes on from there. Backwards, reading starts with as many, but at least 2,048 unless all are wanted, and
takes four times as many whenever none of them is wanted, up to 32,768.

**The last point of a file is remembered** for each combination of tags and columns that somebody asked for, also when
there is none. Files never change, so this stays right until a merge or expiry removes one, and then all of it is
dropped. Points in memory and in newer files are always looked at first. There are at most 4,096 of these rows of up to
1 KiB. The next question after a flush reads the new file once.

**Files stay open** between queries, as opening one and reading its footer takes about as long as a small read. Up to 64
that nobody reads stay so, with about 0.1 MiB each. A query takes a file out of these and puts it back, so another one at
the same time opens it again, and nobody closes what others read. A file is closed before it is deleted, or its space
would not be free.

**Points in memory** are found by their bucket, and in it by their time. Late points are at the end of their bucket. The
first reader after them works out the order of its rows, which stays until more points come to it. A reader has the lock
of a bucket for at most 50,000 rows at a time, so that writes do not wait for long.

**Columns** for `TempoDB.columns/3` come from Vortex as they are, for each file that shares its times with no other file
or buffer. Only where times overlap are rows merged and turned into columns.

**Files are read ahead** with a filter on tags and no limit, for `TempoDB.columns/3` and queries with 2,000 points or more.
Finding the rows of one host takes a good part of the time, so Vortex does that for up to four files at once, while the
caller makes lists of an earlier one. Each may have up to 131,072 rows and 16 MiB. Beyond that, the rest is read file
by file. From four queries at a time on, nothing is read ahead, as with [aggregates](#aggregates-in-parallel). Without a
filter, nearly all of the time goes into the lists. One host over seven files took 29 ms in place of 43 ms.

**Large rows** are more than the 8 MiB that a step of reading may hold. Vortex counts whole blocks of a file for that,
of up to 8,192 rows, so fewer rows at once do not help. Reading then goes on behind the last row without that limit, 256
rows at a time. Up to Vortex 0.1.6 batches could not be much smaller: with 700 of them in one block, it ended the VM with
a stack overflow when their values were read. Vortex 0.1.7 fixed that.

## Export and import

An export has plain columns instead of those of a segment, and takes the same way as `TempoDB.columns/3`, a batch at a
time. We do not let other programs write to our files: the manifest has their checksums, times and tags, and rollups have
their sums. DuckDB could not change them in place either, as it only reads Vortex files and writes new ones.

An import goes through the log like any write, so all of that stays right. Points cannot be deleted one by one, which is
why it reads the file twice: several processes check every row first. A file of 3 million points with four columns
besides the time took 15 s to import and 4.4 s to export, with at most 470 and 421 MiB for the VM.
`bench/compare/duckdb_files.exs` checks both ways with DuckDB.

The processes that read the file for the second time also fit the points to the schema and encode them for the log. Only the
first batches of a new measurement, or of one that lacks a column of the file, leave that to the coordinator. This was
measured later and with other data: 345,600 points with five fields took 1.6 s in place of 2.5 s.

## Aggregates in parallel

Vortex sums up each file on its own, and the caller adds up the results. Several files are read at once,
in processes linked to the caller, so they end with it. If there are fewer files than threads, large
ones are read in ranges of time. A range always ends between two windows. Results are added in the
order of the files. Most windows of a long chart are in one file only, which the times of the files tell before
any is read. Only the others go through a map to be added up. So every window is added up in the same order as by one process, and the last
digits of float sums do not depend on the machine or its load.

For a chart in order of time, the windows of one file only also stay in columns, as Vortex returns them in their order,
until they become rows. Points in memory that a rollup does not have yet leave all but the windows they share with it as they are. The caller gets a heap at once in which
all of this fits, as for many points. The estimate goes by the windows, the sets of tag values and the points there are.

**With a limit**, the windows at the end that comes first are read on their own, about as many as the sets of tag values
say are enough. If they have too few rows, 16 times as many are, and then the whole range. Each of the two is only tried if it is
at most a quarter of the time that the data spans, so little is read twice where points are rare. The rollup is the one that the whole range
would take. A limit thus also avoids `:result_too_large` for windows that nobody sees. Increases still read everything, as
the last point before a window can be anywhere.

A query uses as many processes as Vortex has threads, divided by the queries that run when it starts,
and never more than `:max_open_segments`. We first split every query fully. With 60 callers that was
up to 21% slower than no splitting at all, because all threads were busy anyway.

Points in memory are added up in one pass, in order of time, while the files are read. Their sums
still come first when the results are added. The native library does that, for up to 50,000 rows of a
bucket at a time. It is fast enough that nothing is kept for the next query.

**Increases** depend on the order of the points, so files and memory that share no times are added up one after the
other, with the last values of each series in between. For 10,000 points or more in files, Vortex sorts them by series
and follows them, as for a rollup, in parts of up to a million points or 256 MiB. This is in a process of its own, whose
end frees that memory. Every window of a series then becomes a term. So points go row by row if there are fewer than
four for each, as far as the sets of tag values tell, and also if other aggregates are wanted beside `:count`. On one
machine, 172,800 points in windows of five minutes took 92 ms in place of 329 ms.

## Downsampling

A query with `:downsample` reads files as packed columns, several at once, and never makes rows of them.
Vortex decodes them, and finds which tags they have. Usually files and memory follow each other in time, and
their columns are joined. If they overlap, as with late points, Vortex sorts all of them by time and
sequence, which is the order of any other query. The native library of Downsampler then selects rows,
and only those become points. Points in memory still pass through Elixir one by one.

Three fields of one host, down to 1,200 points, with the data of three hosts:

| Range | Points | In the query | With rows, at first | All points, then selected in the application |
| --- | --- | --- | --- | --- |
| 24 h | 17,280 | 16 ms | 41 ms | 82 ms |
| 7 days | 120,960 | 24 ms | 241 ms | 631 ms |
| 30 days | 518,400 | 104 ms | 1,247 ms | 3,296 ms |

In another database of the same size, 30 days took 82 ms, and 201 ms with 52 late points that made it sort.

**Several charts** of one query share the reading. With `:group_by`, Vortex takes each batch apart by series. Points in
memory become a table of Vortex for that, as their tags are needed row by row. Each series is then joined
and selected on its own, for each list of `:select`. Four charts of a container that was created 40 times in seven days,
with the data of 25 containers, took 232 ms in place of 970 ms for 160 queries, four at a time, and a fifth of the CPU time.
For a container with one series it was 157 ms in place of 133 ms, with two thirds of the CPU time, as the four queries had
used four threads. This was on a busy computer.

## Decisions

### A helper process holds the lock

OTP cannot call `flock(2)`. The choices were a C or Rust library of our own, a Unix socket in the
abstract namespace, or `flock(1)`. A library needs a compiler or precompiled files for each
system. A socket belongs to a network namespace and not to a directory, so two containers could
open the same one. TempoDB therefore runs `flock(1)`, which becomes a shell that waits for the end
of its input. The kernel frees the lock when that process ends, which follows the end of the VM.

The cost: something could kill the helper alone. The coordinator then stops, but for some
milliseconds another VM could open the directory. The file `LOCK` stays for good and does not mean
that anyone holds it.

### Sync before every answer

A write returns after its frame is in the log and the log is synced. Writes that wait while
another one syncs are taken together: their frames are appended at once, and one sync serves them all.
Nothing waits for more writers to come, so a single one is as fast as without this. A group takes
no more along once its frames have reached 1 MiB, so that small writes do not wait for many large ones.

Each write keeps its own frame, and is stored whole or not at all. In memory, the rows of a group are added at once, or in
a few parts if a write in it changed a schema. Within a group each is checked
as if the ones before it were stored already. Nothing is visible and nobody gets an answer before the
sync. If it fails, all writers whose frames were in the group get `:unknown_outcome`. Those that had
been refused get `:unavailable`, because the reason may have been a write that does not exist now.

There is no mode without sync.

After a failed append or sync, the state of the file is unknown: a later `fsync` can succeed
although data was lost. TempoDB does not append to that file again. It cuts the file back to the
last frame that was confirmed, starts a new one, and refuses writes until both have worked.

### One manifest is the truth

A flush can touch many files over several days and measurements. They become visible together, by
replacing `CURRENT`, which names the manifest that lists them. Files are never found by looking
into directories. An error before that step leaves the old state, and the flush is tried again.
An error at that step can mean either state, so the instance stops and recovery finds out.

### Small tables share a file

A flush makes a table for each measurement and day. As files of their own, 100 of them took over a second, most
of it for building and syncing one after another, and the manifest grew with each. So small ones of a day go
into one pack, built several at a time and synced once. The native library hands the points over as packed columns, in
chunks of up to 8,192 rows or 4 MiB, and no row becomes a term of Elixir. The manifest has one entry for a pack, and its index
has the rest. The [design](https://github.com/c2bw/tempodb/blob/main/docs/design-packed-files.md) has the measurements and what else was considered.

### Nothing is guessed

If a file is damaged, opening or querying fails. In particular, recovery does not fall back to an
older manifest, because the log for it may be gone. The one exception is the end of the newest log:
a frame that is provably incomplete is a write that was never confirmed. It is cut off, and a copy
stays in `recovery/`.

### Files are only deleted without readers

Merges and expiry take files out of the manifest. A snapshot names the generation that it is from,
and a file goes once no snapshot is older than its removal. A reader that stays too long loses its
snapshot after `:max_read_time` and gets `:snapshot_expired`, so that it cannot hold back deletion for
ever. Backups have no such limit.

### Rollups are exact

A rollup file says up to which sequence number it has summed up its days. A query takes it and adds
the points with higher numbers, from files and memory. So there is no moment, before or after a
flush, a merge, a late point or a crash, in which a point is missing or counted twice, and no list
of windows to be refreshed that could get lost. Points are deleted only when all rollups have them.

Increases of counters depend on the order of points, so newer points cannot just be added. A query takes the rollup up to the
first point that it does not have, and all points from there on. A row has the first and last value of its window, which
join it to the windows beside it. A refresh adds points at the end of a window, and follows a window with a late point anew. That
needs all of its points, so a file also stays while an older point waits for a rollup. If a row does not know its increase, the
query reads the points.

Reading a table takes about as long for a day as for a month, so finished days are combined into one small
table per month. That is safe only while no rollup is stale: then a table with everything up to the checkpoint
says so for all of its days, also those without points. A late point in an old month means that its whole table
is written anew. That is why such a table is small, and why the two newest days, where most points come, stay apart.

Of a table that is written anew, only the windows between the first and the last new point are worked out. The others go from the
old file to the new one as columns, up to 8,192 rows at a time, and only get other row numbers. With 100 hosts and windows of a
minute, a day has 144,000 of them, and a refresh in the evening takes 0.4 to 0.5 s in place of 1.6 to 1.9 s. A small table that
may get more than 16,384 rows by the refresh is still copied row by row, as its rows are counted first.

Integer sums are exact beyond 64 bits. Float sums depend on the order of adding in their last
digits, which the layout of files decides.

### Sets of tag values, and no Bloom filter

The manifest has the exact values of each tag in each file, if there are few. A query for one value
skips files without it. We measured this and a prototype of Bloom filters for tags with many
values. The numbers, and why only the first was built, are in the [benchmarks](https://github.com/c2bw/tempodb/blob/main/docs/benchmarks.md#indexes-on-tags).

### Copies are built beside their place

Backups, and restored and salvaged databases, are complete before they get their name. No tool changes
its source.

### Tables are checked several at once

Verifying, backing up, restoring and salvaging compare every table with its checksum and statistics, on as many tables at once
as Vortex has threads. In an open database it is half as many or fewer, since queries need them too. Problems are reported in the
order of the manifest. Opening a database reads the indexes of eight packs at once.

### Neighbours are merged

Of the files of a day, those that follow each other in time are merged. Chosen by size alone, a file of the morning
could be merged with one of the evening, and a query for noon then read that one too. By the last time of each file, as
a few late points move only the first one. A little more is written again for it.

### Points are merged within Vortex

Merging files of points joins their columns and never makes Elixir terms of the values. Files that were written
one after another are in order once joined. That is checked by comparing each row with the next one, and
only if it is not so, they are sorted. After sorting, the order is checked, and the number of values and the
smallest and largest one of each column have to be as before. The new file is read back and compared as after a flush.

A day is cut into ranges of time of up to 16 MiB by the size that they have in memory when sorted, so memory does not
grow with the day. Points of a single microsecond that are more than that are merged row by row.

### Vortex behind one module

`lib/tempo_db/storage/vortex.ex` holds every call. What it relies on is tested against Vortex itself in
`test/spikes/vortex_contract_test.exs`. The edition of the file format is fixed in the code, so an
upgrade of Vortex does not change what old readers can open.

Three findings shaped the code:

- A dataset over files of different schemas opens without an error and fails on reading. TempoDB
  opens each file on its own and compares the columns.
- Aborting a writer removes its file a moment later. Staging directories are removed as a whole.
- The documentation does not promise the order of rows in a filtered stream. The merge checks it.

## What durability rests on

An acknowledged point survives the end of the process and of the VM at any moment. The tests kill a
VM at each step that TempoDB takes on disk to show this, with flushes, merges, expiry and rollups
under way.

Surviving a loss of power or a crash of the kernel also needs these, which TempoDB cannot check:

- `fsync` on a file and on a directory reaches storage that keeps its data, and the drive does not
  only claim so. **No test here cuts the power.**
- A rename within a file system is atomic.
- After a power loss, the end of a file holds a part of what was written there. Some file systems
  may leave zeros instead. TempoDB reports those as `:corrupt_wal`, because it cannot prove that
  they are an unfinished write.

A disk that returns wrong data is noticed by checksums: of a log frame on recovery, and of a segment
before its first use by an instance.

## Platforms

The tested and accepted systems are in [compatibility](compatibility.md#tested-systems).

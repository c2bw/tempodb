# Design: points in memory, in the native library

Approved on 2026-12-27. It replaces the ETS table of `TempoDB.Buffer` with columns in Rust. The library
itself, its build and its release are in [design-native](design-native.md).

## Why

A written point is made into terms in the process of the caller, copied to the coordinator, and copied into ETS. For
large batches that takes longer than the log with its `fsync`. A query then copies points out of ETS again to add them
up. The log payload that the caller makes already has everything, in a form that Rust can read at once.

A prototype measured this. Whole calls of `write_batch/3`, on ext4 with real `fsync`, medians of five runs:

| Batch | ETS | Native |
| --- | --- | --- |
| 100 points, 1 field / 5 fields | 1.7 / 1.8 ms | 1.4 / 1.7 ms |
| 1,000 points | 3.6 / 5.0 ms | 2.5 / 2.8 ms |
| 10,000 points | 26 / 48 ms | 6.8 / 15.8 ms |
| 1,000 points with 5 fields, 16 writers | 24 ms | 7.3 ms |

The buffer alone, with 100,000 points: sums that are not kept 10 to 29 times faster, rows 3 to 5 times, a flush about
4 times, decoding the log about 30 times, and 2.4 to 4 times less memory. The newest 10 rows took some microseconds
longer. The prototype left out much of what follows, so the real gains will be smaller.

## Goals

Measured against the last commit with ETS, on the same machine, in runs that alternate:

- `write_batch/3` with 10,000 points takes at most half the time, and with 100 points no longer than now.
- Sums over points in memory that are not kept take at most a fifth of the time. A live chart that asks again, and
  `latest/3`, take no longer than now.
- Results, errors, the log, the storage version and the public functions stay the same. So does the order in which
  floats are added, and with it the last digits of a sum.

Not goals: another format of the log, and new options. Increases and downsampling of points in memory in Rust were
none at first either, and came later, see [below](#after-the-steps).

What would make it a failure even if it is fast: an acknowledged point that is lost, a query that sees part of a
batch, or a reader that can hold up writes without a bound.

## Decisions

**The library is required.** Decided on 2026-12-27. Vortex is required too, and two buffers would have to be kept
equal for ever. The ETS buffer moves to `test/support`, where it is the reference that the native one is compared with.

- `TempoDB.open/2` returns `{:error, {:native_unavailable, %{library: :tempo_db, reason: _}}}` without the library.
- Compiling does not need it. TempoDB refuses to run on macOS, but applications that are deployed on Linux are compiled
  there. So a platform without a library gives a warning when it compiles, and the error when it opens.
- Libraries are built for Linux only: x86-64 and arm64, glibc and musl. This drops the one for macOS of the first plan.
- `config :tempo_db, native: false` and `TEMPO_DB_NATIVE` go away.

**Approaches to the buffer:**

| Approach | For | Against |
| --- | --- | --- |
| **Columns by bucket of 5 minutes**, filled from the payload (chosen) | Measured. Buckets are what queries already work with | Late points need an order of their own |
| One sorted tree of rows in Rust | Always in order, as ETS is | Rows are far apart in memory, so sums stay slow |
| ETS, with whole batches as binaries in it | No lock of ours, and safe by design | Each query decodes whole batches, and late points need a merge |

## Design

### What is in memory

A buffer is one resource. It has the buckets by measurement and time, a dictionary of tag values, and the types of the
columns. A bucket has columns for times, sequences, tags as numbers from the dictionary, and fields with their validity.
Strings are in one block for each bucket.

- **Rows are only added**, with rising sequences. As now, the highest sequence of a snapshot makes a view that does not
  change, and the coordinator publishes that number only after the rows are in.
- **Late points** go to the end of their bucket. It keeps the places of its rows by time, made by the first reader that
  needs them. When more rows come, the next reader makes the new order from the old one, where most rows are in
  place already. Rows of one time stay in the order of their sequences.
- **New columns.** A column that comes later begins at some row of a bucket, and rows before that have nil.

### Writing

There is one way in: a payload of the log with its first sequence. `Fit` and `write_columns/4` no longer make rows, and
callers send only the payload, which the VM does not copy. The slower way for new columns encodes its rows first, as it
does now, and adds that payload.

Two rare cases need rows, and decode the payload in Elixir: the index of an expired point for its error, and a schema
that changed on the way.

### Reading

`TempoDB.Buffer` keeps its functions and their meaning, so that `Merge`, `Columns` and `Snapshot` change little:

| Function | In Rust |
| --- | --- |
| `read/3` | Rows from a place on, with a limit on rows, in both orders, with wanted tags |
| `fold/8` | Stays for all that goes row by row, on top of `read/3` |
| new `sums/3` | Count, sum, min and max of several fields by window and group |
| `span/4`, new `size/1` | The first and last time, and the number of rows |
| `chunks/5` | For a flush: tables of Vortex from packed columns, with their sets of tag values, in the same chunks as now |

`sums/3` must give what Elixir gives:

- Sums of integers are exact beyond 64 bits. They are added up in 128 bits.
- A sum of floats beyond the largest one is `:infinity`, and stays so.
- Of equal values min and max keep the first, so that `0.0` and `-0.0` stay as they are.
- More groups than allowed stop it with the error of today, before all of them are made.

Sums that were kept for each bucket existed because ETS was slow. Step 3 measured live charts without them and removed
them. With 20,000 points in memory a chart that asks again took 0.5 to 1.2 times as long as before, and one after new
points 0.8 times. With 120,000 points, windows of 5 minutes took 0.75 times as long, of one minute half, and of one hour
up to 1.2 times, and of one host up to 1.3 times, which are at most 0.4 ms. Sums that had not been kept are 25 to 70 times as fast.

A sum of a whole bucket is still made on its own before it is added to the others, where windows and buckets fit into each
other. The last digits of a sum of floats depend on that, so it stays as it was.

Step 4 made the chunks of a flush packed columns, with the same ends as before. The tests compare the files with those
from rows: types, values, statistics and tag values are the same. In small files Vortex can also keep the bytes of
strings of up to 12 bytes that share a column with longer ones, which are not used. Flushes, without other load:

| Points | 1 field | 5 fields |
| --- | --- | --- |
| 10,000 | 48 → 38 ms | 70 → 35 ms |
| 50,000 | 100 → 77 ms | 245 → 57 ms |
| 200,000 | 342 → 87 ms | 690 → 138 ms |

With 1,000 points most of the time is for the disk, and nothing changed. The VM needed at most 3 MB more during a flush, and
up to 18 MB before.

### Locks and schedulers

The table has a lock for its buckets and dictionary, held for a lookup only. A write also holds it while it checks its
payload, but shared, so that readers go on. Only then it adds new tag values and buckets, for which readers wait. Each
bucket has a lock too, which a sum holds for that bucket. So a write can wait for one pass over one bucket. With eight
constant readers the longest wait of the prototype was 8 ms, and 51 ms with ETS.

- Large calls run on dirty CPU schedulers. Small ones run on normal schedulers, which must never wait for a lock:
  they only try to take it, and go to a dirty one if they cannot.
- Long calls take bounded pieces of a bucket, and let the lock go in between.
- Dirty CPU schedulers can all be busy with other work of the application. Writes then wait, which ETS did not. This is
  measured with all of them busy. If it is bad, writes of moderate size run on normal schedulers in pieces.

### The end of a buffer

A resource lives as long as anyone refers to it, but `:max_read_time` promises that a slow reader cannot keep memory.
So `Buffer.delete/1` empties it. Whoever reads after that gets the error that a deleted ETS table gives now, which
becomes `:snapshot_expired` or `:closed` as before. The library also watches the process that made a buffer, and empties
it when that process ends, as ETS does. So a killed instance leaves nothing behind.

### Recovery

Frames of the log go straight into the buffer. The payload has passed its checksum, and Rust still checks every length,
type and string, as `Codec` does, and returns the same reasons. A bad frame never panics. The size of the points is
counted on the way, for `:max_buffer_bytes`.

### Limits on memory

`:flush_bytes` and `:max_buffer_bytes` use an estimate that was measured for ETS. It stays, so that no instance flushes
at other times after an update. The columns take less than that, also for strings that are all different.

That is not so for sparse points. A bucket and its columns take some memory whatever is in them: with one point of 50
fields in each bucket, step 1 measured 8 KB for a point, and the estimate is 1.5 KB. So the buffer also counts what
its buckets and different tag values take, and `:max_buffer_bytes` limits both together. For points that share buckets
this adds next to nothing. A flush also begins when both reach half of that limit, or `:flush_bytes` if that is more.
Otherwise sparse points would reach the limit, and writes be refused, before a flush begins. What a batch adds is known
only once it is stored, so one group of writes can go beyond the limit.

### Safety

- No `unsafe` code: `unsafe_code = "forbid"`.
- A panic becomes an exception of the caller. In the coordinator it ends the instance after the log was synced, and
  the next start reads the points from the log. A lock that such a panic leaves behind gives an error, not old data.
- Memory that cannot be had ends the VM, as it does for the VM's own.

## Tests

- Random operations against the ETS reference: inserts, late points, equal times, new columns, nils, strings, views of
  older sequences, both orders, limits, wanted tags, and every sum with its special values.
- Damaged payloads, cut and changed at random, give the errors of `Codec`, and never end the VM.
- Readers and a writer at the same time see whole batches only.
- A reader that keeps its snapshot too long gets its error, and the memory is given back.
- The existing suite, with its 700 kills, and `scripts/consumer.sh`.

## Plan

Each step ends with the whole suite, and a commit.

1. **The buffer in Rust** with the functions of `TempoDB.Buffer`, compared with ETS in the tests. Nothing uses it yet.
2. **Writing and recovery** from payloads, and all reading, with sums still added up in Elixir. The switch from ETS.
3. **`sums/3`**, and a decision on the sums that are kept.
4. **Flushes** from packed columns.
5. **Measurements** against the goals. If a goal is missed, the work stops here for a decision.
6. **The release pipeline** of [design-native](design-native.md), for both functions.

All steps are done. The first release needs a run of the workflow, which only GitHub can do.

## Results of step 5

Against `363e0e8`, the last commit with ETS, which already fits large batches in Rust. Medians of five alternating runs
on ext4 with real `fsync`, with at least 88% of the processors idle before each. With 1 field / 5 fields:

| | ETS | Native | Goal |
| --- | --- | --- | --- |
| Write 100 points | 1.5 / 1.6 ms | 1.3 / 1.7 ms | no longer: met, 5 fields are equal within the noise |
| Write 10,000 points | 21 / 31 ms | 7.8 / 18 ms | half: met / **missed**, it takes 59% |
| Sums that are not kept, 120,000 points | 116 / 161 ms | 1.5 / 1.5 ms | a fifth: met |
| Live chart again, 5 minutes, 120,000 points | 6.0 / 6.4 ms | 3.9 / 3.9 ms | no longer: met |
| The same with 1 hour | 3.0 / 2.3 ms | 2.2 / 2.0 ms | no longer: met |
| `latest/3` | 26 / 18 µs | 16 / 15 µs | no longer: met |

Beside the goals: 16 writers of 1,000 points 21 / 27 → 7.6 / 11 ms, a flush of 120,000 points 188 / 296 → 70 / 93 ms, and
opening with as many in the log 280 / 411 → 39 / 71 ms.

**Why the goal is missed.** Of the 18 ms for 10,000 points with five fields, fitting and encoding takes 10, the buffer 5, and
the log with its `fsync` 3. The first and the last are the same in both versions, so the buffer alone cannot halve
the whole. Before anything was in Rust, at `eaed36a`, the same write took 60 ms, and 28 ms with one field.

**Writes under load.** With 8 constant readers, a write of 100 points took at most 8 to 14 ms, and 5 to 14 ms with ETS. With 48
processes that keep all dirty schedulers busy, its median was 34 ms and 37 ms with ETS. So it was no worse than before.

**Small batches** stay in Elixir below 100 points. For 10 points Rust takes longer, 10 to 15 µs in place of 4 to 10. For 50 it
would save 20 µs at most, of a write that takes over 1 ms.

## Left to the builder

The names and arguments of the native functions, the hash functions, how many rows a small call has, the size of the
pieces under a lock, and whether small batches are also fitted in Rust, see the results of step 5.

## After the steps

A profile showed three more slow ways, which are in the library now. Times are for 120,000 points with five fields and two
tags in memory, unless something else is said.

| | Before | Now |
| --- | --- | --- |
| `:increase` by host in windows of five minutes | 304 ms | 13 ms |
| `columns/3` | 372 ms | 84 ms |
| Downsampling of one host, 12,000 points | 21 ms | 4 ms |

- **Increases** (`increases/5`) follow the rows of one buffer in their order. They begin with what earlier files left, the
  last values of each series and the window that goes on, and return the same for what comes next.
- **`columns/3`** took most of its time for garbage, as each batch became lists that were copied into those of the result.
  So it only counts rows and bytes at first (`sizes/3`), for the limits. Then `prepend/4` reads the rows backwards and puts
  their values right in front of the lists of the result.
- **Downsampling** gets packed numbers (`packed/3`), as from files.

### Large results, also from files

With all of this, most of the time of large results went to garbage collection: the live part of a growing result is copied
again and again. For 100,000 points it was two thirds of 310 ms. More native code would not have changed that. So:

- **Room at once.** `TempoDB.Room` gives the caller a heap in which the result fits, for as long as it is built. It does nothing
  for small results, for processes that have such a heap already, and for those with a `max_heap_size`.
- **Points from columns** (`TempoDB.Points`), without a tuple for each row in between. Points of a moment share its `DateTime`.
- **Sources that share times are sorted by Vortex** in native memory, as for compaction, and then become columns.
- **Increases** put columns, from wherever they are, into a buffer of their own for one use (`with_rows/4`). Rows are
  added in the same order as before, so sums stay the same to the last bit.

| 100,000 points, five fields | Before | Now |
| --- | --- | --- |
| Points from memory | 385 ms | 173 ms |
| Points from a file | 403 ms | 181 ms |
| Points from a file, with 30,000 late ones in memory | 495 ms | 296 ms |
| `columns/3` from a file | 148 ms | 32 ms |
| `columns/3` with the late points | 436 ms | 112 ms |
| `:increase` by host from a file | 54 ms | 46 ms |
| The same with `:mean` and `:max` | 201 ms | 40 ms |
| `:increase` with the late points | 262 ms | 109 ms |

Below 2,000 points, rows are read and merged as before, and so are streams. The same goes for more than 500,000 rows that share
times, as they would need much memory. A struct made in the library would have its own copy of its keys, so points are
still made in Elixir.

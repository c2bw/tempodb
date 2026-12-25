# Beside SQLite, DuckDB and Postgres

The same points and the same questions, given to TempoDB and to three databases that people would
use instead. Runs on one machine, for orientation. Nothing here is a promise.

TempoDB was measured in builds from before the release of 0.1.0.

    cd bench/compare && mix deps.get
    MIX_ENV=prod mix run run.exs                    # 5.2 million points, about 10 minutes
    MIX_ENV=prod mix run run.exs --days 1 --quick   # about a minute

It is a Mix project of its own, so TempoDB does not depend on any of the drivers. Postgres needs
Docker, and its container and data are removed at the end.

## What to take from it

- **Space: TempoDB is the smallest on regular data**, 2.3 bytes a point after 3.8 for DuckDB, 37 for
  the better SQLite table and 130 for Postgres. On random digits DuckDB is smaller, 11.2 after 14.0.
- **Charts from raw points: faster than SQLite and Postgres, slower than DuckDB.** The mean of 30 days
  by hour took 0.10 s, SQLite and Postgres 5 to 8 s, DuckDB 0.04 s. For 24 hours of one host TempoDB
  and DuckDB are close, 5.7 and 5.0 ms.
- **Charts from summaries: TempoDB is the slowest**, 13 ms after 4 to 7 ms for the others. It was 34 ms in the full
  run, see [below](#merging-and-summaries-since-this-run). What
  it gives in return is that rollups stay correct with late points without any work. The summary tables
  here were made once and are not kept up to date.
- **Many writers: close to Postgres**, 29,046 after 32,333 writes/s, because both sync once for many
  commits. SQLite and DuckDB sync once for each write here, and store about 900.
- **One writer: about even**, since the sync is most of the time.
- **Loading: TempoDB was the slowest**, 120,000 points/s in the full run. It has 212,000 since
  then, see below, which is more than Postgres and close to SQLite. Merging files afterwards takes another
  1.7 s, after 10 to 13 s in earlier versions. DuckDB loads over three times as fast.
- **Finding a few points: SQLite and Postgres are faster**, with a B-tree on `(host, ts)`. One hour of a host takes
  2.4 ms after 0.6 to 1.1 ms. The latest point takes 0.08 ms once somebody has asked for it, and about 2 ms the first
  time after a flush. See [below](#small-reads-since-this-run).

## What is the same for all

- **Every commit is synced.** For 100 commits one after the other, `strace` counted 100 syncs for each of
  TempoDB, SQLite and DuckDB, and `pg_stat_wal` counted 100 for Postgres.
- **The same answers.** Results are compared, rounded to six decimals, and the run fails if they differ.
- Points are made, and turned into the form that a driver wants, before the clock starts. It stops when
  Elixir has the rows of a query.
- Statements are prepared, and reads are warm.
- The databases run one after the other, on an otherwise idle machine.

Chosen after trying: 5,000 rows in one `INSERT` for SQLite, 8 threads for DuckDB, `COPY` for the large
batches of Postgres.

## What it does not show

- Reads while writing, deleting old data, recovery and memory. They are in the
  [second round](comparison-live.md).
- Cold reads, or more than 10 hosts.
- TimescaleDB, which would be the closer relative of Postgres here.
- How well each could be tuned. TempoDB runs with its defaults and the others with sensible settings,
  but the author knows TempoDB best.
- **This disk syncs fast**, in about 0.85 ms. On a slower one, sharing a sync matters even more.
- Space is measured after merging, `VACUUM` and checkpoints. For Postgres it is the table with its
  indexes, without the log.
- The time for loading leaves out what a database does in the background after its last batch.
  "Work after loading" has the part that was asked for.
- "Noisy data" is 5 days of random digits and uneven times, about the worst case for compression.

## Many writers, since writes share a sync

One day of data, both in the same run: TempoDB 24,944 writes/s with 100 writers of one point each, and
Postgres 31,496. Old and new code in turns, two runs each:

| Writers | One sync for each write | Shared |
| --- | --- | --- |
| 1 | 924 and 975/s | 926 and 1,019/s |
| 10 | 1,012 and 965/s | 6,521 and 4,659/s |
| 100 | 980 and 1,022/s | 28,606 and 19,662/s |
| 200 | 968 and 964/s | 19,693 and 14,394/s |

With 100 writers, half of all writes took less than 101 and 97 ms before, and less than 3.5 and 4.7 ms
after. Batches of 10,000 points, six runs each, went from 111,946 to 108,669 points/s on average, which
is within what single runs differ by.

## Charts, since queries read in parallel

Thirty days, old and new code one after the other on the same files. Throughput is of all callers
together:

| Chart | Callers | Before | Since |
| --- | --- | --- | --- |
| 24 h by 5 min, raw points | 1 | 34/s, p50 29 ms | 57/s, p50 17 ms |
| | 60 | 253/s, p50 232 ms | 322/s, p50 174 ms |
| 30 days by hour, summaries | 1 | 11/s, p50 92 ms | 30/s, p50 34 ms |
| | 60 | 89/s, p50 660 ms | 125/s, p50 473 ms |
| 30 days by hour, raw points | 1 | 2/s, p50 545 ms | 11/s, p50 94 ms |
| | 60 | 15/s, p50 3,801 ms | 16/s, p50 3,680 ms |

## Small reads, since this run

Few rows are read by their position, the last point of a file is remembered, and points are built with less
work. Old and new code one after the other on the same 30 days, 2026-12-25, p50:

| | Before | Now |
| --- | --- | --- |
| Latest point of a host, asked again | 1.86 ms | 0.06 ms |
| Latest point before some time, not remembered | 3.25 ms | 1.99 ms |
| The last 100 points of a host | 2.04 ms | 1.91 ms |
| One hour of a host, 720 points | 4.10 ms | 2.81 ms |
| One hour of all hosts, 7,200 points | 17.4 ms | 10.1 ms |
| 12 hours of all hosts, 86,400 points | 208 ms | 165 ms |

These ask for a different hour each time. The benchmark asks for hours of its own, and has 2.39 ms for one hour of a host.

### As columns

`TempoDB.columns/3` returns the same points as lists, without a struct for each. The same 30 days, p50 of the better of two runs:

| | As points | As columns |
| --- | --- | --- |
| One hour of a host, 720 points | 2.7 ms | 1.6 ms |
| One hour of all hosts, 7,200 points | 8.8 ms | 2.5 ms |
| 12 hours of a host, 8,640 points | 11.3 ms | 4.5 ms |
| 12 hours of all hosts, 86,400 points | 145 ms | 28 ms |

## Merging and summaries, since this run

Points are merged within Vortex, finished days of summaries share a table for each month, and results go
to the caller as plain columns. TempoDB alone with 30 days, before in the run of 2026-12-24 with Vortex 0.1.5, and now
at 2026-12-24 23:58Z:

| | Before | Now |
| --- | --- | --- |
| 30 days by hour, from summaries | 30.2 ms | 12.7 ms |
| 24 h of all hosts, by 5 min | 15.4 ms | 10.2 ms |
| 30 days by hour, from points | 98.6 ms | 89.0 ms |
| Merging after loading | 10.0 s | 1.7 s |
| Making hourly summaries | 2.6 s | 1.0 s |

Merging 60 files of one day that all overlap, with 3 million points, went from 15.4 to 5.9 s. The peak of memory there
went from 378 to 445 MiB. The latest point, one hour of a host, writes and loading take as long as before.

## Loading, since points take less work to check

A run of TempoDB alone with 30 days, after the full run below: 211,854 points/s in batches of
10,000, in place of 119,876. The other databases were not run again. In a second test with 400,000
points, old and new code in turns, four runs each, it was 139,356 and 194,105 points/s on average.

Over half of the time went into checking points in the calling process, and little into the disk. Several
processes that load at once reached about 220,000 points/s in total, so there is little to gain
from more of them.

## Full run

- 2026-12-24 18:11:11Z, 10 hosts, 30 days, 5184000 points
- 24 threads, Elixir 1.20.2, OTP 29
- TempoDB before 0.1.0, exqlite 0.44.0, duckdbex 0.7.2 with DuckDB v2.0.1, postgrex 0.23.1
- Times are p50 / p95. All gave the same answers to 730 queries.

- **TempoDB**: defaults, `fsync` on every write
- **SQLite, index**: WAL, `synchronous=FULL`, 256 MiB cache, index on `(host, ts)`
- **SQLite, clustered**: the same, but `PRIMARY KEY (host, ts) WITHOUT ROWID`. Cannot hold two equal times
- **DuckDB**: 8 threads, which was faster here than all 24, no index. Batches through the appender
- **Postgres 17**: in a container on the host network, 1 GB `shared_buffers`, `synchronous_commit=on`, index on `(host, ts)` and BRIN on `ts`. Batches as arrays through `unnest`, the large ones through `COPY`

### Writing and space

| Database | One point | 100 in a batch | 100 writers, one point each | Load, batches of 10,000 | Bytes per point | Noisy data |
| --- | --- | --- | --- | --- | --- | --- |
| TempoDB | 0.95 ms / 1.17 ms | 1.71 ms / 2.32 ms | 29,046/s | 119,876/s | 2.3 | 14.0 |
| SQLite, index | 1.04 ms / 1.64 ms | 3.29 ms / 8.68 ms | 897/s | 244,022/s | 67.8 | 67.3 |
| SQLite, clustered | 1.06 ms / 1.51 ms | 3.24 ms / 7.42 ms | 960/s | 215,348/s | 36.8 | 37.3 |
| DuckDB | 1.59 ms / 2.05 ms | 3.07 ms / 3.98 ms | 863/s | 718,171/s | 3.8 | 11.2 |
| Postgres 17 | 0.66 ms / 0.99 ms | 1.52 ms / 2.47 ms | 32,333/s | 152,564/s | 130.2 | 130.3 |

### Reading

| Database | Latest of one host | One hour of one host | 24 h of one host, by 5 min | 24 h of all hosts, by 5 min | Everything, by hour | The same from summaries |
| --- | --- | --- | --- | --- | --- | --- |
| TempoDB | 2.19 ms / 3.02 ms | 4.13 ms / 5.54 ms | 5.70 ms / 6.98 ms | 15.96 ms / 20.33 ms | 101 ms / 113 ms | 33.74 ms / 46.55 ms |
| SQLite, index | 0.02 ms / 0.03 ms | 0.97 ms / 2.14 ms | 20.67 ms / 29.24 ms | 221 ms / 303 ms | 7863 ms / 8434 ms | 7.29 ms / 13.88 ms |
| SQLite, clustered | 0.06 ms / 0.07 ms | 0.62 ms / 1.33 ms | 12.74 ms / 14.87 ms | 137 ms / 154 ms | 5371 ms / 8124 ms | 6.18 ms / 14.22 ms |
| DuckDB | 4.08 ms / 5.43 ms | 2.14 ms / 2.83 ms | 5.00 ms / 6.23 ms | 10.03 ms / 13.23 ms | 42.16 ms / 47.40 ms | 6.76 ms / 9.91 ms |
| Postgres 17 | 0.17 ms / 0.37 ms | 1.05 ms / 1.66 ms | 11.18 ms / 16.92 ms | 158 ms / 218 ms | 4725 ms / 5101 ms | 4.12 ms / 6.47 ms |

### Work after loading

| Database | Merging, statistics, checkpoint | Making hourly summaries |
| --- | --- | --- |
| TempoDB | 12152 ms | 2730 ms |
| SQLite, index | 663 ms | 8092 ms |
| SQLite, clustered | 444 ms | 5792 ms |
| DuckDB | 32.49 ms | 63.31 ms |
| Postgres 17 | 3317 ms | 1923 ms |

Each call to Postgres 17 includes a round trip, 0.09 ms for `SELECT 1`.

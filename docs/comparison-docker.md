# Containers in TempoDB, DuckDB, SQLite and Postgres

The [dataset of containers](docker-dataset.md), and the questions of graphs about them. One run on one machine, for
orientation. The [first comparison](comparison.md) has 10 hosts with one value each, and says what is the same for all:
synced commits, checked answers, prepared statements and warm reads.

    cd bench/compare && mix deps.get
    MIX_ENV=prod mix run docker.exs ../tmp/docker/eventful-14d                      # about 30 minutes
    MIX_ENV=prod mix run docker.exs ../tmp/docker/eventful-14d --days 2 --quick     # about 3 minutes

## What to take from it

- **Space: TempoDB is the smallest**, 42 bytes a row of 12 fields and 3 tags, after 58 for DuckDB, 70 for SQLite and
  187 for Postgres.
- **One container: SQLite and DuckDB are faster.** 24 hours by minute take TempoDB 24 ms, SQLite 7 ms, DuckDB 11 ms and
  Postgres 63 ms. One hour takes TempoDB 11 ms, the slowest here, and SQLite 0.4 ms.
- **All containers over a day: TempoDB is far ahead of SQLite and Postgres**, 52 ms after about 2 s, and behind DuckDB
  with 21 ms. An index on time alone could help SQLite, and was not tried.
- **A dashboard during writes** takes TempoDB 83 ms, DuckDB 24 ms, SQLite 28 ms and Postgres 101 ms. It asks three
  questions one after the other.
- **Writing a round of 200 samples**: TempoDB and Postgres are the fastest in the median, 5.5 and 6.4 ms. The longest
  write of SQLite took 952 ms.
- **Loading**: 107,000 rows/s, close to Postgres, after 136,000 for DuckDB. Merging takes another 19 s.

SQLite and Postgres have the tags in a table of their own, as one would do there. With the ID of 64 characters in each
row they would be larger.

## Where the time of one container goes

**The machine may not have been idle** during the run below. Benchmarks of another project were found running on it
later the same day, and an earlier version of this section had times from then that were two to five times too high. Its
conclusion, that a minute costs as much as an hour, was wrong. The run should be repeated on a quiet machine.

Measured since, on one day of `plain`, with the old and new code in turns, three times each. Medians in ms, from the
lowest to the highest of the three:

| One container | Before | With a scan of only the rows in the range |
| --- | --- | --- |
| 1 minute | 3.3 to 4.4 | 3.3 to 3.5 |
| 1 hour, at 03:00 | 9.0 to 9.6 | 7.0 to 7.8 |
| 1 hour, at 15:00 | 11.9 to 13.2 | 11.6 to 12.5 |
| 6 hours | 15.6 to 16.7 | 13.4 to 13.6 |
| Mean by minute, 24 hours | 23.5 to 25.8 | 23.4 to 24.2 |

- **Scans now start and end at the rows of the range**, which TempoDB knew but did not use for more than 16,384 rows. In
  Vortex alone, an hour went from 6.4 to 4.3 ms. Aggregates gained nothing from it and are as before.
- **15:00 was slower for two reasons**, and both are changed since. Merging chose files by size alone, so the two files
  of that day overlapped from 06:22 to 19:06. It now chooses files that follow each other. And files of more than a million
  rows had no index of times, so a short range in one was searched for in all of it. Now files of up to 16 million have one.

  One day of `eventful`, as merged before and now, both read by the new code, in turns, three times each, in ms. The
  machine was not idle:

  | | Before | Now |
  | --- | --- | --- |
  | 1 minute at 12:00 | 7.3 to 7.4 | 6.4 |
  | 1 hour at 12:00 | 10.7 to 11.0 | 9.0 to 9.5 |
  | 1 hour at 15:00 | 9.0 to 10.2 | 5.8 to 6.3 |
  | 6 hours from 09:00 | 20.2 to 22.9 | 17.8 to 19.6 |
  | All containers now, at 12:00 | 10.3 to 10.9 | 8.3 to 9.4 |
  | 1 hour at 03:00, mean by minute of a day, top 10 | | about the same |
- **It is not mainly the number of containers.** With 200 in place of 50, the same graphs took 1.2 to 1.5 times as long, in one
  run on the busy machine.

## Results

- 2026-12-26 15:07:36Z, `eventful` e7fdd73bcfd7, 200 containers, 13 days, 22455693 rows of 12 fields
- 24 threads, Elixir 1.20.2, OTP 29
- Times are p50 / p95. All gave the same answers to 541 queries.

- **TempoDB**: defaults, one measurement with three tags
- **DuckDB**: 8 threads, one table with the tags as text, which it compresses, no index
- **SQLite**: WAL, `synchronous=FULL`, 256 MiB cache, tags in a table of their own, `PRIMARY KEY (series, ts) WITHOUT ROWID`
- **Postgres 17**: in a container, 1 GB `shared_buffers`, `synchronous_commit=on`, tags in a table of their own, `PRIMARY KEY (series, ts)` and BRIN on `ts`. Large batches through `COPY`

### Loading and space

| Database | Rows a second | Merging, statistics, checkpoint | Bytes a row |
| --- | --- | --- | --- |
| TempoDB | 106,599 | 18827 ms | 41.9 |
| DuckDB | 136,459 | 41.2 ms | 58.2 |
| SQLite | 66,950 | 15053 ms | 70.4 |
| Postgres 17 | 108,846 | 5783 ms | 187.1 |

### One container

| Database | 1 h, points | 24 h by minute | All days by 15 min | Rates, 24 h by 5 min |
| --- | --- | --- | --- | --- |
| TempoDB | 10.8 ms / 19.7 ms | 24.0 ms / 34.7 ms | 108 ms / 131 ms | 72.3 ms / 119 ms |
| DuckDB | 2.89 ms / 3.83 ms | 10.7 ms / 13.5 ms | 46.6 ms / 58.7 ms | 22.1 ms / 27.8 ms |
| SQLite | 0.44 ms / 0.75 ms | 7.46 ms / 12.3 ms | 87.6 ms / 145 ms | 28.5 ms / 31.0 ms |
| Postgres 17 | 4.79 ms / 6.69 ms | 62.8 ms / 88.9 ms | 774 ms / 902 ms | 63.8 ms / 84.2 ms |

### All containers

| Database | Now | Busiest 10 of 1 h | Nodes, 24 h by 5 min |
| --- | --- | --- | --- |
| TempoDB | 11.4 ms / 16.6 ms | 6.33 ms / 9.73 ms | 51.8 ms / 64.2 ms |
| DuckDB | 6.97 ms / 10.0 ms | 5.31 ms / 5.99 ms | 20.7 ms / 60.0 ms |
| SQLite | 3.52 ms / 5.64 ms | 11.3 ms / 17.4 ms | 1800 ms / 2180 ms |
| Postgres 17 | 10.2 ms / 23.5 ms | 90.7 ms / 109 ms | 2277 ms / 2636 ms |

### A dashboard while samples are written

| Database | Dashboard | Seen | Write of 200 samples | Longest |
| --- | --- | --- | --- | --- |
| TempoDB | 82.8 ms / 114 ms | 251 | 5.51 ms / 15.0 ms | 51.7 ms |
| DuckDB | 23.5 ms / 29.3 ms | 837 | 9.04 ms / 11.5 ms | 13.5 ms |
| SQLite | 28.4 ms / 42.1 ms | 652 | 14.7 ms / 258 ms | 952 ms |
| Postgres 17 | 101 ms / 150 ms | 196 | 6.38 ms / 8.71 ms | 16.8 ms |

## What it does not show

- One run. The short run with one day gave TempoDB higher times for one container, 37 ms for an hour. Why is not known.
- `eventful` has invented restarts, outages and late samples.
- Live writes are 100 times as fast as real ones, for 20 seconds, with one dashboard.
- Rollups of TempoDB, summary tables of the others, cold reads and memory.

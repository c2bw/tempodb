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
- **One container: SQLite and DuckDB are faster.** 24 hours by minute take TempoDB 27 ms, SQLite 7 ms, DuckDB 10 ms and
  Postgres 88 ms. One hour of points takes TempoDB 7.6 ms, Postgres 6.9 ms, DuckDB 2.9 ms and SQLite 0.4 ms.
- **All containers over a day: TempoDB is far ahead of SQLite and Postgres**, 40 ms after about 2 s, and behind DuckDB
  with 27 ms. An index on time alone could help SQLite, and was not tried.
- **All containers now, and the busiest of an hour**: TempoDB and DuckDB are close, 5 to 8 ms.
- **A dashboard during writes** takes TempoDB 59 ms, DuckDB 25 ms, SQLite 26 ms and Postgres 106 ms. It asks three
  questions one after the other.
- **Writing a round of 200 samples**: TempoDB is the fastest in the median, 4.5 ms, and its longest took 13 ms. The
  longest write of SQLite took 853 ms.
- **Loading**: 103,000 rows/s, after 145,000 for DuckDB and 136,000 for Postgres. Merging takes another 17 s.

SQLite and Postgres have the tags in a table of their own, as one would do there. With the ID of 64 characters in each
row they would be larger.

## Where the time of one container goes

Measured on one day of `plain`, with the old and new code in turns, three times each. Medians in ms, from the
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

With Vortex 0.1.8. Other work on the machine was recorded meanwhile. There was none during the questions and live writes of
TempoDB, DuckDB and Postgres. Those of SQLite, and parts of loading TempoDB, SQLite and Postgres, ran beside tests of
another project that mostly took one or two of the 24 threads.

- 2026-12-26 17:08:17Z, `eventful` e7fdd73bcfd7, 200 containers, 13 days, 22455693 rows of 12 fields
- 24 threads, Elixir 1.20.2, OTP 29
- Times are p50 / p95. All gave the same answers to 541 queries.

- **TempoDB**: defaults, one measurement with three tags
- **DuckDB**: 8 threads, one table with the tags as text, which it compresses, no index
- **SQLite**: WAL, `synchronous=FULL`, 256 MiB cache, tags in a table of their own, `PRIMARY KEY (series, ts) WITHOUT ROWID`
- **Postgres 17**: in a container, 1 GB `shared_buffers`, `synchronous_commit=on`, tags in a table of their own, `PRIMARY KEY (series, ts)` and BRIN on `ts`. Large batches through `COPY`

### Loading and space

| Database | Rows a second | Merging, statistics, checkpoint | Bytes a row |
| --- | --- | --- | --- |
| TempoDB | 103,348 | 17088 ms | 41.9 |
| DuckDB | 145,233 | 45.9 ms | 58.2 |
| SQLite | 70,554 | 12666 ms | 70.4 |
| Postgres 17 | 135,839 | 3700 ms | 187.1 |

### One container

| Database | 1 h, points | 24 h by minute | All days by 15 min | Rates, 24 h by 5 min |
| --- | --- | --- | --- | --- |
| TempoDB | 7.62 ms / 14.4 ms | 26.9 ms / 36.2 ms | 104 ms / 131 ms | 64.8 ms / 78.6 ms |
| DuckDB | 2.89 ms / 3.61 ms | 10.2 ms / 13.7 ms | 48.2 ms / 67.3 ms | 23.3 ms / 30.3 ms |
| SQLite | 0.41 ms / 0.47 ms | 6.69 ms / 7.69 ms | 86.5 ms / 109 ms | 29.0 ms / 48.2 ms |
| Postgres 17 | 6.87 ms / 37.2 ms | 88.1 ms / 625 ms | 1476 ms / 2799 ms | 75.5 ms / 178 ms |

### All containers

| Database | Now | Busiest 10 of 1 h | Nodes, 24 h by 5 min |
| --- | --- | --- | --- |
| TempoDB | 5.75 ms / 8.31 ms | 4.70 ms / 6.33 ms | 40.4 ms / 139 ms |
| DuckDB | 7.50 ms / 9.06 ms | 5.50 ms / 7.46 ms | 26.8 ms / 68.0 ms |
| SQLite | 3.58 ms / 4.87 ms | 11.5 ms / 16.1 ms | 1779 ms / 2052 ms |
| Postgres 17 | 26.1 ms / 35.4 ms | 98.6 ms / 123 ms | 2511 ms / 3363 ms |

### A dashboard while samples are written

| Database | Dashboard | Seen | Write of 200 samples | Longest |
| --- | --- | --- | --- | --- |
| TempoDB | 58.7 ms / 90.1 ms | 347 | 4.54 ms / 9.59 ms | 12.8 ms |
| DuckDB | 24.7 ms / 30.7 ms | 792 | 9.78 ms / 13.1 ms | 41.6 ms |
| SQLite | 25.6 ms / 40.1 ms | 690 | 14.7 ms / 163 ms | 853 ms |
| Postgres 17 | 106 ms / 134 ms | 192 | 6.96 ms / 9.68 ms | 16.2 ms |

### Compared with the run before

An earlier run of the same day had Vortex 0.1.7, and TempoDB before the changes above. The machine may have been busy then.
Medians of TempoDB in ms:

| | Before | Now |
| --- | --- | --- |
| 1 h of one container | 10.8 | 7.6 |
| 24 h by minute | 24.0 | 26.9 |
| All days by 15 min | 108 | 104 |
| Rates, 24 h by 5 min | 72 | 65 |
| All containers now | 11.4 | 5.8 |
| Busiest 10 of 1 h | 6.3 | 4.7 |
| Nodes, 24 h by 5 min | 52 | 40 |
| Dashboard during writes | 83 | 59 |

Postgres shows how much runs can differ without any change: all days by 15 min took it 774 ms before, and 1476 ms now.

## What it does not show

- One run for each database.
- `eventful` has invented restarts, outages and late samples.
- Live writes are 100 times as fast as real ones, for 20 seconds, with one dashboard.
- Rollups of TempoDB, summary tables of the others, cold reads and memory.

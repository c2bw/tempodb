# Beside SQLite, DuckDB and Postgres, second round

Reads during writes, deleting old points, recovery and memory. The [first round](comparison.md) has
single writes and reads, loading and space, and says what is the same for all databases. One run on
one machine, for orientation. Nothing here is a promise.

    cd bench/compare
    MIX_ENV=prod mix run round2.exs                     # 30 days, about 20 minutes
    MIX_ENV=prod mix run round2.exs --days 3 --quick    # a short look

## What to take from it

- **Charts slow down during writes in TempoDB**, from 25 to 68 ms for 24 hours of all hosts, and to
  158 ms at p99. The others hardly change. DuckDB is the fastest in both cases. Since this run it is
  about 40 ms, see [below](#charts-during-writes-since-this-run).
- **The latest point is faster during writes**, 1.0 after 3.4 ms, because it is still in memory.
- **Every database kept up** with 10,000 points a second and four readers.
- **Deleting a day is quick and does not hold up writers**: 45 ms, with no write over 3 ms. DuckDB and
  Postgres with a partition for each day need 10 ms. `DELETE` in SQLite made a write wait for 83 to 193 ms.
- **Space comes back on its own** in TempoDB and with partitions. SQLite and Postgres need a `VACUUM` that
  writes the table anew, for 2 to 13 s. Without it they use the space again for new points.
- **Opening after a crash takes 114 ms**, 218 ms at most. SQLite needs 5 to 16 ms, DuckDB about as long as
  TempoDB, Postgres 0.5 to 0.8 s. No database lost a confirmed point.
- **TempoDB needs much memory for what it does**: at most 643 MiB for the whole VM, of which making the
  points takes up to 189. DuckDB needs 274. SQLite has 441 to 599, and was allowed a cache of 256 MiB
  for each of its connections. With Vortex 0.1.5 the same run of TempoDB took
  at most 403 MiB, see [memory](architecture.md#memory-and-pressure). The others were not run again.

## How it is measured

- **Reads during writes**: one process writes 100 points every 10 ms, in order of time. Four others ask
  in turn for the latest point of a host, one hour of a host, and the chart of the last 24 hours. Each
  part takes 20 s. Every answer has to contain what was confirmed before the question.
- A write that is due while the one before still runs counts from when it was due, so a pause shows.
- **Deleting**: the oldest of 30 days, while another process writes ten points every 20 ms. For Postgres
  the time includes the `VACUUM` after a `DELETE`.
- **Recovery**: a process of its own writes 60,000 to 430,000 points in batches of 1,000 and is killed with
  SIGKILL, seven times. The time is from opening to the first answer. For Postgres one process of the server
  is killed, and the time is from the log of the server, without that first answer.
- **Memory** is what the kernel counts as anonymous memory of the VM, sampled every 10 ms. For
  Postgres the server is counted apart, with the shared memory that it has touched.

What to know about the others:

- exqlite uses the memory allocator of Erlang by default, and then four readers wait for each other. The
  benchmark sets `disable_erlang_allocator: true`, as its documentation describes, which made these charts
  about twice as fast. They still hinder each other: a single reader takes about 0.2 s for this chart.
- Postgres with partitions had one phase with writes of up to 268 ms, which did not come back in the next.
  We did not look for the reason.

## Charts during writes, since this run

Points in memory took too much work each, and readers waited for each other at the lock of the table.
Both are better now. With 2 days of data and parts of 8 s, old and new code on the same day:

| Runs | 24 h chart during writes, p50 | p99 |
| --- | --- | --- |
| Before, three | 69, 76 and 75 ms | 161, 151 and 170 ms |
| Now, two | 40 and 39 ms | 77 and 75 ms |

It is still slower than without writes, 25 ms, and than DuckDB.

The readers of the benchmark never pause, so faster charts also mean more of them. With charts and
reads at a fixed pace, three runs each, medians of p50:

| | Before | Now |
| --- | --- | --- |
| 24 h charts | 74 ms | 40 ms |
| One hour of a host, beside them | 7.3 ms | 7.3 ms |
| 3 h charts, which start among the points in memory | 50 ms | 36 ms |
| One hour of a host, beside those | 7.1 ms | 7.5 ms |

Writes took the same time in all of them. The tables below are from before.

## Since merging and charts got faster

TempoDB alone, 30 days, old and new code in turns on 2026-12-25, medians of p50 and all peaks:

| | Before, two runs | Now, three runs |
| --- | --- | --- |
| 24 h chart, alone | 25 ms | 17 ms |
| 24 h chart, during writes | 35 ms | 29 ms |
| Most memory during reads and writes | 413 and 459 MiB | 447, 502 and 528 MiB |

Later that day small reads got faster too, in one run: the latest point alone 0.20 ms after 3.0, and one hour alone 3.5 ms after
5.1. During writes both took as long as before, 0.8 and 7.8 ms, and the peak was 520 MiB.

Those reads were slow because of the points still in memory, not because of the writes. Reading them went from row to row, and each
step took the lock that all readers share. ETS now searches for the wanted rows itself. In one run on 2026-12-25,
during writes: the latest point 0.24 ms after 0.83, one hour of a host 3.98 ms after 7.82, charts as before,
and at most 485 MiB. About one read in twenty still waits up to 2 ms, for the process that is storing points.

The readers never pause, so faster charts are also more charts. Whether that is the reason for the higher peaks
was not examined. While loading, the peak is the same.

## Results

- 2026-12-24 19:06:35Z, 10 hosts, 30 days, 5184000 points at first
- 24 threads, Elixir 1.20.2, OTP 29
- 6 databases had the same points in the end, and no read missed a confirmed one.


### Reads, alone and during writes (p50 / p99)

| Database | Latest, alone | during writes | One hour, alone | during writes | 24 h chart, alone | during writes |
| --- | --- | --- | --- | --- | --- | --- |
| TempoDB | 3.39 ms / 8.54 ms | 0.96 ms / 4.06 ms | 5.76 ms / 12.1 ms | 8.00 ms / 17.8 ms | 25.3 ms / 36.9 ms | 68.1 ms / 158 ms |
| SQLite, index | 0.19 ms / 2.92 ms | 1.41 ms / 3.34 ms | 2.15 ms / 6.91 ms | 2.75 ms / 5.21 ms | 939 ms / 1476 ms | 936 ms / 1188 ms |
| SQLite, clustered | 0.13 ms / 0.53 ms | 0.87 ms / 2.27 ms | 1.74 ms / 4.96 ms | 1.17 ms / 3.93 ms | 681 ms / 905 ms | 630 ms / 859 ms |
| DuckDB | 4.45 ms / 7.81 ms | 6.89 ms / 11.2 ms | 2.58 ms / 4.92 ms | 2.96 ms / 5.58 ms | 15.4 ms / 25.6 ms | 18.0 ms / 25.4 ms |
| Postgres 17 | 0.42 ms / 3.24 ms | 0.88 ms / 5.46 ms | 1.19 ms / 5.74 ms | 1.96 ms / 10.3 ms | 148 ms / 464 ms | 191 ms / 387 ms |
| Postgres 17, partitions | 1.42 ms / 8.81 ms | 2.93 ms / 10.5 ms | 1.25 ms / 8.97 ms | 3.26 ms / 8.35 ms | 137 ms / 366 ms | 133 ms / 340 ms |

### Writes of 100 points, alone and during reads

| Database | p50 / p99, alone | longest | p50 / p99, during reads | longest | Points/s, wanted 10,000 |
| --- | --- | --- | --- | --- | --- |
| TempoDB | 2.32 ms / 4.06 ms | 15.3 ms | 2.61 ms / 5.35 ms | 22.7 ms | 10001 |
| SQLite, index | 2.96 ms / 7.04 ms | 14.2 ms | 3.35 ms / 5.73 ms | 12.2 ms | 10003 |
| SQLite, clustered | 2.83 ms / 6.68 ms | 7.91 ms | 3.02 ms / 4.62 ms | 6.21 ms | 10003 |
| DuckDB | 3.52 ms / 5.74 ms | 39.9 ms | 4.00 ms / 6.69 ms | 16.9 ms | 10003 |
| Postgres 17 | 2.37 ms / 4.60 ms | 20.0 ms | 4.80 ms / 31.0 ms | 50.6 ms | 10003 |
| Postgres 17, partitions | 6.23 ms / 222 ms | 268 ms | 4.62 ms / 11.1 ms | 24.7 ms | 10002 |

### Deleting the oldest day

| Database | Time | Longest write meanwhile | MiB before | after | Giving space back | MiB after that |
| --- | --- | --- | --- | --- | --- | --- |
| TempoDB | 44.7 ms | 2.90 ms | 12.3 | 12.0 | – | 12.0 |
| SQLite, index | 220 ms | 193 ms | 361 | 372 | 4699 ms | 336 |
| SQLite, clustered | 91.2 ms | 82.8 ms | 196 | 200 | 1912 ms | 171 |
| DuckDB | 9.66 ms | 10.2 ms | 21.5 | 22.8 | 9.79 ms | 21.5 |
| Postgres 17 | 568 ms | 29.4 ms | 693 | 693 | 13044 ms | 521 |
| Postgres 17, partitions | 10.3 ms | 28.9 ms | 695 | 674 | – | 674 |

### Opening

| Database | After SIGKILL, median | longest | After a clean close, all days |
| --- | --- | --- | --- |
| TempoDB | 114 ms | 218 ms | 15.8 ms |
| SQLite, index | 6.00 ms | 15.9 ms | 1.00 ms |
| SQLite, clustered | 5.32 ms | 9.51 ms | 0.85 ms |
| DuckDB | 107 ms | 178 ms | 38.7 ms |
| Postgres 17 | 505 ms | 794 ms | – |

### Memory in MiB, without the page cache

| Database | Most while loading | Most during reads and writes | Server after loading | Server after reads and writes |
| --- | --- | --- | --- | --- |
| None, only making the points | 189 | – | – | – |
| TempoDB | 457 | 643 | – | – |
| SQLite, index | 509 | 599 | – | – |
| SQLite, clustered | 350 | 441 | – | – |
| DuckDB | 219 | 274 | – | – |
| Postgres 17 | 145 | 187 | 704 | 753 |
| Postgres 17, partitions | 163 | 191 | 712 | 762 |

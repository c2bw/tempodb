# Design: a dataset of Docker containers

Status: **approved**, 2026-12-26, with 200 containers in place of 300, and **built** the same day. The
results are in [the dataset](docker-dataset.md). Below is the design with what became [different](#what-became-different).

## Why

TempoDB is meant to store the hardware stats of hundreds of Docker containers and to draw graphs from
them. The [comparison](comparison.md) with other databases uses 10 hosts with one float each, a sine wave
with noise. That says little about this use: real containers are mostly idle, repeat values, and have many
fields. This changes both the space that they take and the time of queries.

**Goals**

- 200 containers, one sample every 10 seconds, 14 days. Also 7 days, and 1 day for a quick look.
- Values that behave as in a real recording: idle times, bursts, repeats, and fields that move together.
- The same seed gives the same rows, for every database and on every machine.
- A check that says how close the result is to the recording, with numbers.

**Not goals**

- Changing `bench/compare` for this data. Its engines know one table with one value, so they need wide rows
  and new queries. That is the next project, and [the queries](#what-the-queries-need) here prepare it.
- Predicting real load, or a model of what each service does.

**What would make it a failure**: a dataset that favours TempoDB, or invented behaviour that is presented as
measured.

## The recording

A TempoDB database with one measurement, `container`. All its checksums are right.

| | |
| --- | --- |
| Time | 17.7 hours, from 20:03 to 13:43 UTC |
| Points | 762,840, with 120 containers at any time on 8 nodes |
| Tags | `node`, `container`, `container_id` |
| Fields | `cpu_percent` as float. As integers: `cpu_time_ns`, `cpu_throttled_ns`, `cpu_count`, `memory_used_bytes`, `memory_cache_bytes`, `memory_limit_bytes`, `network_rx_bytes`, `network_tx_bytes`, `disk_read_bytes`, `disk_write_bytes`, `pids` |

What the dataset has to keep:

| Found | Numbers |
| --- | --- |
| Mostly idle | `cpu_percent` is 0 in 32% of samples, the median is 0.06, the 99th percentile 6.1, the highest 392 |
| A few heavy ones | The first container has 20% of all CPU use, the first 20 have 70% |
| Short bursts | 1.5% of samples, 1.5 samples long on average |
| Unchanged since the last sample | Memory 61%, cache 94%, received 38%, sent 50%, read from disk 99.9%, written to disk 89%, pids 96% |
| Uneven times | 98% of intervals are between 9.0 and 11.0 s. Containers hardly ever share a timestamp |
| Missing fields | 5 containers have no network values |
| Units | Memory and disk are multiples of 4,096, CPU time of 1,000 |
| Long tags | A container ID has 64 characters, a name 15 in the median and up to 35 |

`cpu_percent` is not the change of `cpu_time_ns` over the interval (their correlation is 0.56), so neither can be computed
from the other, and both are kept.

What it cannot show:

- **Not a whole day**, so no daily or weekly rhythm.
- **No counter that starts again**, no throttling, one gap of about 28 s, and one replacement of 9
  containers.

## Approaches

| | For | Against |
| --- | --- | --- |
| **Remix the recording (chosen)** | Keeps real bursts, repeats and links between fields | Others need a file with the trace. Content repeats over 14 days |
| Fit statistics and draw from them | A small file, nothing of the recording in it | Loses detail, so sizes on disk are easy to doubt |
| Repeat the recording as it is | The least work | Exact copies, and no more than 120 containers |

## How it works

    recording (private) --> trace (no names) --> generator --> files, one for each day
                                                    ^
                                        seed, size, scenarios

### 1. The trace

A script reads the recording and writes one Parquet file, about 12 MB by a first test.

- It has the 120 containers that were there to the end. The 26 minutes of the 9 that were replaced are left out.
- Counters become **increases** since the last sample, so lifetime totals are not in it. The first sample of
  each container only serves for that.
- Times become a round number and the distance from an even 10 s grid, without the slow drift of the collector. No dates remain.
- Containers and nodes become numbers. Names and IDs are not in it, only the length of each name.

### 2. Containers

- The generator goes through all 120 in an order from the seed, and starts again when it needs more. So 200
  are one whole copy of the cluster and two thirds of a second, with about the same share of idle and heavy ones.
- A copy has nodes of its own.
- Names are made up, such as `web-017`, as long as the real ones. IDs are 64 hexadecimal digits from the
  seed.
- Each container gets a fixed place within the 10 seconds.

### 3. Time

- Each copy of the cluster is a chain of **blocks of 1 to 3 hours** from the trace, chosen by the seed. All
  containers of a copy use the same blocks, so what moved together still does. Each container changes to the next
  block up to 5 minutes earlier or later, so that not all jump at once.
- A sample is taken as a whole, with all its fields.

### 4. Values

Without changes, 14 days would hold each sample about 19 times in each copy, and a database could gain
from that. So:

| Fields | Change |
| --- | --- |
| `cpu_percent`, `cpu_time_ns` | One factor for both, 0.8 to 1.25 for each block |
| Network, disk | A factor for each block and field, 0.8 to 1.25 |
| `memory_used_bytes`, `memory_cache_bytes` | A factor for each container, 0.8 to 1.25, and up to 0.5% more or less for each block |
| `pids`, `cpu_count`, `memory_limit_bytes` | None |

- **Zero stays zero, and an unchanged value stays unchanged** within a block.
- Results are rounded to the units above. CPU stays below `cpu_count * 100`, memory below its limit.
- Counters are added up from the increases, from a start value of a container that has run for a while.
- Missing network fields stay missing.

### 5. Scenarios

**These are invented, not measured.** Each has its own setting, and all can be switched off. The defaults:

| Scenario | Default |
| --- | --- |
| Restart: counters start again from 0, same ID | Once a week for each container |
| Redeploy: a new ID, counters from 0 | Once a week for each container, a whole group with one name prefix at once |
| Node away: no samples | Once in 14 days for each node, 5 to 30 minutes |
| Late samples: written up to an hour after their time | 0.5% |
| Daily rhythm of CPU and network | 30% of containers, up to 40% more by day and less by night |
| Memory leak that ends in a restart | 3% of containers |
| CPU limit with throttling | 5% of containers |

There are two variants, and results must name theirs:

- **`plain`**, without scenarios. For space on disk, and for the comparison with the recording.
- **`eventful`**, with the defaults. For queries, rates of counters, late writes and expiry.

### 6. Files

- One Parquet file with zstd for each day of writing, with rows **in the order of writing**. Late samples therefore are where
  they arrive. Every database can load it, and none has its own format as the source.
- `manifest.json` has the seed, all settings, the hash of the trace, the version of the generator, the
  number of rows, and a hash over the rows. The hash is of values and not of files, because another version of DuckDB may
  write other bytes.
- Dates begin on Monday, 2026-11-02, 00:00 UTC.
- Random numbers come from `:rand` with a fixed algorithm. Functions such as `sin` can differ between machines and
  are not used, so the daily rhythm is a triangle.

| | Rows | Values | Parquet, estimated | TempoDB, estimated |
| --- | --- | --- | --- | --- |
| 1 day | 1.7 million | 21 million | 50 MB | 0.1 GB |
| 7 days | 12.1 million | 145 million | 0.3 GB | 0.5 GB |
| 14 days | 24.2 million | 290 million | 0.7 GB | 1.0 GB |

These sizes are those of the recording, 27 and 40 bytes a row, times the rows. The generator checks for free space before it starts.

## How we know that it is good

**The check does not see its own source.** The trace of the first 12 hours makes a test dataset, which is
compared with the last 5.7 hours of the recording. The published dataset then uses all of it.

Compared for each container, and over all:

- shares of zeros and of unchanged values, for each field
- quantiles of values and increases, and the share of the heaviest containers
- number and length of bursts
- similarity of a sample to those 1, 6 and 30 samples before
- how fields of one container, and containers of one node, move together
- intervals
- **bytes per row in TempoDB, DuckDB and Parquet**, for as many rows of each

Real hours differ too. So the measure is how much windows of 5.7 hours within the recording differ from each other: the dataset
passes when it is no further from the held-out hours than they are. A result outside of that is written down, and not hidden by a
wider limit.

Tests of the generator: the same seed gives the same hash, another seed another one. Times of a container
increase, counters fall only at a restart or redeploy, values keep their units and limits, `plain` has
exactly containers x rounds rows, and no real name or ID is in the trace or the files.

## What the queries need

The dataset must support these, which the next project will measure:

1. One container over 1 hour, 24 hours and 14 days, several fields, about 1,200 points on the screen.
2. The latest sample of every container.
3. The 10 containers with the most CPU in the last hour.
4. Network and disk rates, from counters that start again.
5. CPU and memory by node, by 5 minutes, over 24 hours.
6. A dashboard that asks 1 to 3 again every 10 seconds, while samples of all containers are written.

## Where things go

| | |
| --- | --- |
| Scripts and generator | `bench/docker/`, a Mix project of its own as `bench/compare` is, with DuckDB for the files |
| Recording, trace, results | `bench/tmp/`, which git ignores |
| How close it is | `docs/docker-dataset.md`, with the results of the check |

## Limits to state with every result

- All of it comes from one group of 8 nodes over 17.7 hours. It is not "a typical Docker host".
- 14 days are remixed from less than one. Rare events and slow trends of real weeks are missing.
- Memory can jump where blocks meet, about once in 700 samples.

## What became different

- The trace starts after the 9 containers were replaced, for all containers. It has 6,199 rounds without a gap, 17.2 hours, and
  the check holds back the last 5.2 of them.
- The large factors, 0.8 to 1.25, belong to a container and stay. For each block there is a smaller one, 0.9 to 1.11. With large
  ones for each block, CPU looked smoother than it is.
- Memory is moved by an amount and not multiplied, so that its small steps keep their size. For each block it moves by up to
  10% of the range that the container has anyway, so that flat memory stays flat.
- Containers of a node have places within about a second of each other, as in the recording.

## Open

- **Publishing the trace.** Without it nobody else can make the same dataset. It has no names, but the
  sizes and patterns of use are those of real systems. It stays in `bench/tmp/` until the owner says
  otherwise.
- **A longer recording.** With 48 hours or more, the daily rhythm could come from data and not from a
  scenario, and the check would be stronger. The generator takes any length, so this can come later.

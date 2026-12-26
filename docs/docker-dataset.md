# The dataset of Docker containers

200 containers, a sample every 10 seconds, 14 days, 12 fields. It is made from 17 hours of a real recording, and
[the design](design-docker-dataset.md) says why and how. The code is in `bench/docker`.

It can be downloaded from the [release `docker-dataset-v1`](https://github.com/c2bw/tempodb/releases/tag/docker-dataset-v1),
which is what others need to repeat the [comparison](comparison-docker.md):

    mkdir -p bench/tmp/docker && cd bench/tmp/docker
    url=https://github.com/c2bw/tempodb/releases/download/docker-dataset-v1
    curl -LO $url/SHA256SUMS -LO $url/docker-plain-14d.tar -LO $url/docker-eventful-14d.tar
    sha256sum -c SHA256SUMS && tar -xf docker-plain-14d.tar && tar -xf docker-eventful-14d.tar

The trace that it is made from is private. With it, these make and check the dataset:

    cd bench/docker && mix deps.get
    MIX_ENV=prod mix run trace.exs <closed database> ../tmp/docker/trace.parquet
    MIX_ENV=prod mix run generate.exs ../tmp/docker/trace.parquet ../tmp/docker/plain-14d
    MIX_ENV=prod mix run generate.exs ../tmp/docker/trace.parquet ../tmp/docker/eventful-14d --variant eventful
    MIX_ENV=prod mix run check.exs ../tmp/docker/trace.parquet                   # about a minute
    mix test                                                                     # needs no trace

The dataset has no real names, IDs or dates. It does have the memory and number of processors of the 8 real nodes.

## Files

One Parquet file for each day of writing, with rows in the order of writing, and `manifest.json` with the
settings and a hash of all rows. Columns: `time`, the tags `node`, `container` and `container_id`, and the
fields of the recording. `network_rx_bytes` and `network_tx_bytes` are null for some containers. Counters can start again
from 0 in `eventful`, and never do in `plain`.

- **`plain`** has only what the recording has. Use it for space.
- **`eventful`** has restarts, new IDs, nodes that are away, late samples, a daily rhythm, leaks and CPU limits. **Their
  numbers are invented.** Use it for queries and writing.

As made on 2026-12-26 with the default seed, each in a little over two minutes and with 1.6 GB of memory:

| | Rows | Size | Hash of the rows |
| --- | --- | --- | --- |
| `plain` | 24,192,000 | 613 MB | `4f4d6aba781e419f88c315f1315fe87d55681e194779a37c310d05c58b5a6e47` |
| `eventful` | 24,181,926 | 627 MB | `e7fdd73bcfd72f47c0d2158f7aa88bd5121df360edc846c93c697369bebf24c6` |

In `eventful`, counters start again 734 times, 316 of them with a new ID. Throttling shows in 10 containers.

## How close it is

The generator was given the first 12 hours of the trace, and its result compared with the 5.2 hours after them. "Real
windows" are two others of that length from the recording: the larger of their two distances from the same hours is the
limit. Of three seeds, the middle one is shown.

**How to read it.** The limit is strict. Data as good as real would be outside of it about once in three times, by chance,
because it is compared with the worse of only two windows. Without changes to values, mixing blocks alone has 39 of 53
within.

- **Space is close**: TempoDB 0.3% off, DuckDB 2.1%, Parquet 4.9%.
- **Repeats are close**: shares of zeros and of unchanged values differ about as much as between real hours.
- **Levels are off on purpose.** Each container uses up to 25% more or less than its donor. That moves the
  quantiles of memory, CPU and network.
- **Bursts of CPU are a bit too short**, 1.3 samples after 1.5. Mixing blocks without other changes gives the
  same, and real windows differ by up to 8%.
- **Reads from disk are not reliable.** Only 0.1% of samples have any, so a few of them decide, also between
  real windows.

After the first run of this check the changes to values were made smaller within a container and larger between containers,
because CPU and memory looked smoother than they are. The held-out hours were seen for that decision.

Compiling 3 files (.ex)
| Measure | Held-out | Generated | Generated is off by | Real windows are off by | |
| --- | --- | --- | --- | --- | --- |
| bytes a row, TempoDB | 39.463 | 39.347 | 0.3% | 0.6% | within |
| bytes a row, DuckDB | 55.859 | 57.022 | 2.1% | 0.0% | **outside** |
| bytes a row, Parquet | 24.838 | 23.625 | 4.9% | 1.2% | **outside** |
| share of zeros, cpu_percent | 0.324 | 0.322 | 5.2% | 5.1% | **outside** |
| share unchanged, cpu_percent | 0.298 | 0.297 | 6.1% | 6.0% | **outside** |
| share unchanged, memory_used_bytes | 0.62 | 0.609 | 3.7% | 4.2% | within |
| share unchanged, memory_cache_bytes | 0.932 | 0.937 | 1.0% | 1.6% | within |
| share unchanged, pids | 0.959 | 0.957 | 0.4% | 0.4% | **outside** |
| share unchanged, cpu_time_ns | 0.095 | 0.094 | 0.4% | 0.4% | **outside** |
| share unchanged, network_rx_bytes | 0.379 | 0.381 | 0.8% | 1.2% | within |
| share unchanged, network_tx_bytes | 0.499 | 0.501 | 1.0% | 1.4% | within |
| share unchanged, disk_read_bytes | 0.999 | 0.999 | 0.1% | 0.1% | within |
| share unchanged, disk_write_bytes | 0.891 | 0.886 | 1.5% | 2.4% | within |
| increase of cpu_time_ns, 50% of those above 0 | 14880000 | 14566000 | 2.1% | 1.5% | **outside** |
| increase of cpu_time_ns, 90% of those above 0 | 112446200 | 115242500 | 2.5% | 4.8% | within |
| increase of cpu_time_ns, 99% of those above 0 | 841059520 | 687758200 | 18.2% | 20.1% | within |
| increase of network_rx_bytes, 50% of those above 0 | 522.0 | 501.0 | 4.0% | 1.5% | **outside** |
| increase of network_rx_bytes, 90% of those above 0 | 20534 | 19727 | 3.9% | 2.6% | **outside** |
| increase of network_rx_bytes, 99% of those above 0 | 163358 | 132843 | 18.7% | 13.3% | **outside** |
| increase of network_tx_bytes, 50% of those above 0 | 2820 | 2326 | 17.5% | 8.5% | **outside** |
| increase of network_tx_bytes, 90% of those above 0 | 24728 | 23049 | 6.8% | 3.8% | **outside** |
| increase of network_tx_bytes, 99% of those above 0 | 5203286 | 621443 | 88.1% | 91.4% | within |
| increase of disk_read_bytes, 50% of those above 0 | 122880 | 110592 | 10.0% | 46.7% | within |
| increase of disk_read_bytes, 90% of those above 0 | 992870 | 9686221 | 875.6% | 221.5% | **outside** |
| increase of disk_read_bytes, 99% of those above 0 | 35185132 | 94905958 | 169.7% | 152.9% | **outside** |
| increase of disk_write_bytes, 50% of those above 0 | 57344 | 53248 | 7.1% | 14.3% | within |
| increase of disk_write_bytes, 90% of those above 0 | 425984 | 356352 | 16.3% | 15.4% | **outside** |
| increase of disk_write_bytes, 99% of those above 0 | 3866624 | 3009741 | 22.2% | 20.1% | **outside** |
| cpu_percent, 50% of those above 0 | 0.178 | 0.189 | 6.0% | 7.5% | within |
| cpu_percent, 90% of those above 0 | 1.259 | 1.329 | 5.6% | 1.9% | **outside** |
| cpu_percent, 99% of those above 0 | 10.124 | 7.662 | 24.3% | 34.2% | within |
| memory_used_bytes, 50% of those above 0 | 93884416 | 83107840 | 11.5% | 1.6% | **outside** |
| memory_used_bytes, 90% of those above 0 | 321495040 | 345047040 | 7.3% | 1.4% | **outside** |
| memory_used_bytes, 99% of those above 0 | 3280331162 | 2941612892 | 10.3% | 0.2% | **outside** |
| memory_cache_bytes, 50% of those above 0 | 10313728 | 10702848 | 3.8% | 7.3% | within |
| memory_cache_bytes, 90% of those above 0 | 118046720 | 129159168 | 9.4% | 4.7% | **outside** |
| memory_cache_bytes, 99% of those above 0 | 5266497536 | 8507359232 | 61.5% | 61.3% | **outside** |
| pids, 50% of those above 0 | 20.0 | 20.0 | 0.0% | 0.0% | within |
| pids, 90% of those above 0 | 47.0 | 47.0 | 0.0% | 0.0% | within |
| pids, 99% of those above 0 | 186.0 | 186.0 | 0.0% | 0.0% | within |
| share of CPU, first container | 0.164 | 0.219 | 5.5% | 7.4% | within |
| share of CPU, first 20 | 0.734 | 0.702 | 3.2% | 4.8% | within |
| share of samples in bursts | 0.023 | 0.019 | 0.4% | 0.4% | **outside** |
| length of bursts, samples | 1.509 | 1.291 | 14.5% | 7.7% | **outside** |
| cpu_percent, like 1 sample before | 0.067 | 0.082 | 1.5% | 1.7% | within |
| cpu_percent, like 6 samples before | 0.299 | 0.324 | 2.5% | 0.3% | **outside** |
| cpu_percent, like 30 samples before | 0.221 | 0.235 | 1.4% | 0.4% | **outside** |
| memory, like 30 samples before | 0.512 | 0.616 | 10.4% | 16.2% | within |
| CPU time together with network | 0.306 | 0.262 | 4.5% | 3.0% | **outside** |
| CPU time together with cpu_percent | 0.34 | 0.36 | 2.0% | 3.1% | within |
| CPU of two containers of a node together | 0.09 | 0.109 | 1.8% | 0.7% | **outside** |
| seconds between samples, 1% | 8.981 | 8.982 | 0.0% | 0.1% | within |
| seconds between samples, 99% | 11.018 | 11.018 | 0.0% | 0.0% | within |

25 of 53 are within.

## Limits

- All comes from 8 nodes and 17 hours. It is not a typical Docker host.
- 14 days hold each sample about 19 times for each donor, with changed values. Slow trends and rare events of real weeks are
  missing.
- The recording has no throttling and no counter that starts again, and does not cover a whole day.
- Memory can jump where blocks meet, about once in 700 samples.

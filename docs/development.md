# Development notes

How TempoDB is tested, which decisions are not obvious from the code, and what nobody has verified yet.

    mix test                                # everything, about two minutes on 24 threads
    mix test test/spikes                    # only what TempoDB relies on in Vortex and the file system
    scripts/consumer.sh                     # builds the package and uses it in a new application
    mix run scripts/disk_full.exs           # see the top of the file for what it needs

| What | Where |
| --- | --- |
| No confirmed point is lost | `crash_test`, `recovery_test`, `fault_test`, `scripts/consumer.sh` |
| Queries equal a pure list model | `query_test`, `model_test` against `test/support/reference.ex` |
| Readers and crashes during deletion | `maintenance_test`, workload "maintain" of `crash_test` |
| Rollups equal the points | `rollup_test`, `model_test`, contract in `TempoDB.Rollups` |
| Backup and restore | `backup_test`, `scripts/consumer.sh` |
| Storage format and public functions | `storage_format_test`, `compatibility_test` |

## Failure matrix

`crash_test.exs` kills a VM with SIGKILL at every step on disk, over 700 of them, of three workloads.
One has two days, two measurements, late points, and writes during a flush. The other adds columns,
merges files, refreshes rollups and lets points expire, with tables that share packs. The third has several writers that share a
sync. After each kill it checks that
all confirmed batches are there, whole and once, and at most those that were under way: one, or a
group of four. Then it writes, flushes,
verifies and reopens.

| Interrupted at | Test |
| --- | --- |
| Before a complete frame | `append:half` in `crash_test`; every kind of cut in `recovery_test` |
| Within a group of writes that share a sync | `group: append:half` in `crash_test`; `group_test` |
| After sync, before the answer | `wal_synced` in `crash_test` |
| After the answer, before a flush | `crash_test`, `fixture_test` |
| After the first of several segments | `segment_linked` in `crash_test` |
| After the manifest, before CURRENT | `manifest_durable`, `current_staged` |
| During the replacement of CURRENT | `current_renamed`; uncertain commits in `fault_test` |
| After CURRENT, before logs are deleted | `current_durable`, `logs_reclaimed` |
| Late rows during a flush | the workload of `crash_test`, `model_test` |
| Merging, expiry, refresh of a rollup | workload "maintain" of `crash_test`, `maintenance_test` |
| The same with packs | `packed_test`, `packed_maintenance_test`, with random histories |
| Backup and restore | `backup_test` makes every step fail once |
| Disk full, failed sync | `fault_test`; `scripts/disk_full.exs` on a real full file system |

## Bugs worth remembering

`model_test` found this: after a crash during a flush, recovery holds an empty log that the flush had
begun. A flush right after recovery created that log again and listed it twice. Deleting the
"older" of the two deleted the log in use, and later writes would have been lost. Now an empty
log is kept. The test is "a flush right after recovery keeps the empty log that it found".

**Dropping a rollup started other work** under `maintenance: :manual`. Found by review, fixed with a test.

## Decisions

- **Queries run in the calling process**, not in a supervised worker. Leases still end with the
  process. See `architecture.md`.
- **The lock uses `flock(1)` in a helper process.** Reasons and the remaining gap are in `architecture.md`.
- **A file is named by its position in the log or by random ID.** The coordinator links staged files
  into place, because a hard link cannot replace a file and a rename can.
- **Each flush writes one table per measurement and day**, and small ones of a day share a file. The buffer
  bounds their size, so there is no further splitting. See `design-packed-files.md`.
- **A supervised instance does not flush when it stops.** The log has everything, and shutdown stays short.
- **Rollups carry the sequence number that they cover**, in place of a list of dirty windows. Files
  and newer points always add up, so nothing has to be marked and no mark can get lost.
- **Summaries of a month share a table** once their days are over. A chart of 30 days reads 3 or 4 tables in place of 30.
  Expired summaries can stay on disk for up to a month longer in return. Queries do not return them.
- **Rollups have increases of counters** as the first value, the last value and the rise between them. This doubled what a
  rollup needs on disk, from 9% to 17% of the points for windows of 5 minutes and samples every 10 seconds.
- **Points wait for rollups before they are deleted**, so a rollup that fails holds back expiry.
- **Tag values are in the manifest** and not in optional files. A damaged set is a damaged manifest, and
  a missing one means that the file is read.
- **No Bloom filters**, although the prototype was faster for one kind of lookup. See `benchmarks.md`.
- **Repairs only copy.** There is no repair in place.
- **Waiting writes are taken from the mailbox** by the pattern that `GenServer.call` sends, for which
  OTP has no function. If that ever changed, writes would sync one by one, and `group_test` would fail.
- **The buffer estimate is conservative**: with what buckets and columns take, it is above what the native library uses, see
  `buffer_test.exs`. A batch is counted for the latter only once it is stored, so one group of writes can go beyond the limit.
- **The number of series is not limited**, because nothing is kept per series.

## Not verified

- Loss of power, crash of the kernel, and drives that ignore `fsync`.
- arm64, xfs, btrfs, f2fs and zfs. On musl only the package in a new application.
- The release workflow on GitHub, and the libraries for arm64, which only it can build.
- Behavior over days of real time, with thousands of files, or with very many series.
- Cold reads, meaning without the page cache.
- Backups to network or removable file systems.

## The native library, and releases

A checkout builds the library from source, for which it needs Rust. The package from Hex downloads it from the release on
GitHub and compares it with the checksums in the package. `lib/tempo_db/native_build.ex` decides that.

To release a version:

1. Set `@version` in `mix.exs`, and rename "Unreleased" in `CHANGELOG.md` to the version. If the crates changed, run
   `python3 scripts/third_party_notices.py`.
2. Push that, and start the Release workflow by hand if the build has changed. It does all but the release.
3. Push the tag, such as `v1.2.3`. The workflow runs the tests, builds the four libraries, installs the package with them on
   Debian and Alpine without Rust, makes the release, and installs it again as users will.
4. Take `checksum-Elixir.TempoDB.Native.exs` from the artifact "package" of that run into a clean checkout of the tag, and run
   `mix hex.publish`. Remove the file afterwards, or the checkout does not build its library from source. Hex refuses
   to make a package without it.

An archive of a release must never change, because published packages have its checksum. After a mistake, release a
new version.

The parts also run here, with Docker, but only for the processor of the machine:

    scripts/build_library.sh x86_64-unknown-linux-musl DIR
    elixir scripts/checksums.exs DIR                # needs the libraries of all four systems
    scripts/consumer_in_docker.sh elixir:1.20-otp-29-alpine PACKAGE.tar DIR

## Seeds

ExUnit prints its seed, and `mix test --seed N` repeats a run. `model_test` derives its seeds from it.
The benchmark uses 20261224.

# Plan: the dataset of Docker containers

**Goal:** build what [the design](design-docker-dataset.md) describes. **Not** in it: changing `bench/compare`.

**Architecture:** `bench/docker` is a Mix project of its own. A trace without names is made once from the recording. A
pure generator turns trace, seed and settings into rows for each container and day. A writer sorts them by time of writing
into Parquet. A check compares generated and held-out hours.

**Constraints:** Elixir 1.17, OTP 27. Seeded `:rand` (`:exsss`) only, no `sin` or `exp`. No real name, ID or date in
trace, files, tests or docs. Everything large goes to `bench/tmp/`.

**Likely to go wrong, so tested:** late samples across midnight and at the end; values that round to zero; values
above a limit; more containers than the trace has; settings without scenarios that still change something.

| Task | Files | Done when |
| --- | --- | --- |
| 1. Trace | `lib/dataset/{duck,trace}.ex`, `trace.exs` | 120 x 6,199 rounds, no gaps, sums of increases equal those of the recording, no text columns |
| 2. Fleet: containers, nodes, blocks, events | `lib/dataset/fleet.ex` | Same seed, same fleet. Names and IDs are unique. Blocks cover all rounds and stay inside of the trace |
| 3. Generator | `lib/dataset/generator.ex` | Units, limits, zeros and unchanged values stay. Counters fall only at events. `plain` has containers x rounds rows |
| 4. Files | `lib/dataset/writer.ex`, `generate.exs` | Files read back equal to the rows, sorted by writing. Same seed, same hash |
| 5. Check | `lib/dataset/check.ex`, `check.exs`, `docs/docker-dataset.md` | Table of measures against the held-out hours, whatever it says |
| 6. The datasets | `bench/tmp/docker/` | `plain` and `eventful`, 14 days, 200 containers |

Tests use a small made-up trace, so they need no recording.

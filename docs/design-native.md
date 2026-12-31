# Design: a native library for TempoDB

Approved on 2026-12-27, and changed on the same day: the library will be required, and there is none for macOS, where
TempoDB does not run. See [design-native-buffer](design-native-buffer.md#decisions). This document says why TempoDB gets Rust code of its own, and how that is built, tested and released.

## Why

`write_batch/3` checks each point, puts its values in the order of the schema and encodes them for the log. In
Elixir that is a large part of the time of a big batch. It is the first of several parts that may move to Rust, so the
library and its release are made to hold more than one function.

## Goals

- `write_batch/3` takes at least 1.3 times less time for 10,000 points, measured with whole calls. If not, the work
  stops after step 1.
- Nobody needs Rust on a supported platform.
- The log, the files, the results and the errors stay exactly the same.

Not a goal: small writes. They wait for `fsync`, which no code of ours makes faster.

## Approaches

| Where | For | Against |
| --- | --- | --- |
| **A crate in this repository** (chosen) | The code changes in the same commit as the format of the log | Needs a pipeline for releases |
| In the crate of Vortex | It has such a pipeline | The format would live in two repositories, and each change would need two releases |
| Only Elixir | Nothing to build | Remains as slow as it is |

## Design

- **One crate**, `native/tempo_db_nif`, behind `TempoDB.Native`. It has no `unsafe` code.
- **The Elixir code for a batch stays**, for small batches, and for every batch with something unusual in it: new columns,
  wrong types. Names as atoms and a `DateTime` were left to it too, until a profile showed that 10,000 such points took
  86 ms and others 19. Now both ways take them. The same goes for points that lack known columns, if the schema may change:
  one of them made a batch of 10,000 several times slower, and the coordinator did that work. So only Elixir makes errors, and
  only Rust's answers for good batches must equal those of Elixir.
- **Without the library no database opens**, since [points in memory](design-native-buffer.md) are in it. The module
  itself loads, and the application logs a warning.
- **Schedulers.** The function runs on dirty CPU schedulers, as a batch can take milliseconds.
- **The clock** can be a function of the user. Rust does not call it, but asks Elixir for the time.
- **Limits** come from Elixir with each call, so that no number is in two places.

## Plan

1. **The function, built from source.** Tests first: random batches must give equal bytes and rows in both ways. Then
   the whole suite with and without the library, and measurements of `write_batch/3`.
2. **Precompiled libraries.** `rustler_precompiled` for x86-64 and arm64 Linux with glibc and musl.
   CI checks the format, Clippy, and the suite. A tag of a version builds the libraries,
   attaches them to a release on GitHub, writes the checksums, and installs the package where there is no Rust.
   Publishing on Hex stays a step by hand.

## Result of step 1

Whole calls of `write_batch/3` with 10,000 points, on ext4 with real `fsync`, as medians of eight runs that alternated:

| Points | Elixir | Library | |
| --- | --- | --- | --- |
| 2 tags, 5 fields | 53.6 ms | 31.6 ms | 1.69 times faster |
| 1 tag, 1 field | 26.6 ms | 21.8 ms | 1.22 times faster, **below the goal of 1.3** |

With 1,000 points and fewer, whole calls took about as long as before, so batches of less than 100 stay in Elixir.
Reading tuples without an allocation, which needs `unsafe`, did not help. Step 2 comes after the native buffer, which gains
more and needs the same pipeline.

## Result of step 2

The pipeline is `.github/workflows/release.yml`, described in [development](development.md). It installs the package with the new
libraries before it makes the release, and again from the release. On x86-64 all its parts were run by hand, with glibc and
musl, also with a damaged archive, which is refused. The workflow itself and arm64 have not run yet.

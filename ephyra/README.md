# t4 on ephyra

`t4-ephyra` runs Unix-only store-transparency property tests (`tests/store_transparency.rs`, delegating to submodules `tests/store_transparency/deletes.rs`, `provenance.rs`, and `requests.rs`; `#![cfg(unix)]`, so 0 tests run on Windows) using [ephyra](https://github.com/datadog-labs/ephyra). Ephyra generates inputs, shrinks failing cases, and prints the command line that replays them. CI runs these tests on a fixed seed for each PR that changes code (`rust-ci.yml`). It also runs them on a fresh seed for 25 minutes nightly (`fuzz.yml`), plus an extended 100,000-case fixed-seed sweep in `mq-deep-verify` (`rust-ci.yml`).

The suite verifies that `T4Caching` returns the same responses and errors as the underlying `ObjectStore`. Scenarios interleave conditional reads, `HEAD` requests, `get_ranges`, and listings with writes, restarts, `open_listed` calls, retained `FileHandle` probes, canceled reads and writes, `with_zero_copy_min_bytes`, request `Extensions` checks, and quoted-comma strong ETags (`"v1,{seq}"`; `known_files::unit_tests` covers quoted-whitespace strong ETags). Write and invalidation coverage includes `put_opts`, `put_multipart_opts`, `PutOverPieceLimit`, `copy_opts`, `rename_opts`, `delete`, `delete_stream` (with input errors, per-key `NotFound` and lost `Batch` faults, partial drops, and `InFlightDeletes` overflow past `32,768` distinct paths), `invalidate`, and `invalidate_all`. An `If-Match` read on a file opened with `open_listed` may return empty attributes if the cache answered without querying the underlying store.

All writes in this suite go through the cache. The `cache_equivalence` target in `fuzz/` covers direct store writes that bypass the cache, canceled reads, process kills, and scripted policies.

```bash
cargo test --locked -p t4-ephyra
```

Run a longer search with an explicit seed that continues past the first failure:

```bash
EPHYRA_SEED=7 EPHYRA_TESTS=1000000 EPHYRA_BUDGET_MS=60000 EPHYRA_FAILURES=10 cargo test --locked -p t4-ephyra
```

Each process writes roughly 250 MB/s of cache files to `TMPDIR`. For an hour-long run, point `TMPDIR` at a RAM disk (such as `/dev/shm` on Linux).

To collect coverage for `t4` and generate an HTML report (requires `cargo install ephyra-cli`), set `LLVM_PROFILE_FILE` so build scripts do not leave profile files in the repository:

```bash
export LLVM_PROFILE_FILE=$PWD/target/profraw/%m_%p.profraw EPHYRA_COVERAGE_FILTER=t4
ephyra test --dir target/ephyra -p t4-ephyra
ephyra visualize --dir target/ephyra
```

ephyra saves failing cases in `ephyra/.ephyra/regressions/` (ignored by git) and replays them first on the next run. Copy regressions worth keeping permanently into a standard unit or integration test.

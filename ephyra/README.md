# t4 on ephyra

`t4-ephyra` runs Unix-only store-transparency property tests with [ephyra](https://github.com/datadog-labs/ephyra). The suite lives in `tests/store_transparency.rs` with submodules `deletes.rs`, `provenance.rs`, `requests.rs`, and `versioned_memory.rs`. It enables `t4`'s `__verify` feature (`t4::__internal::CacheVerifier`) for at-rest checks and uses `#![cfg(unix)]`, so zero tests run on Windows. Ephyra generates inputs, shrinks failing cases, and prints the replay command line. CI runs these tests on a fixed seed for each PR that matches the `.#workspace` path filter (`rust-ci.yml`). It also runs a 25-minute fresh-seed sweep nightly (`fuzz.yml`) and a 100,000-case fixed-seed sweep in `mq-deep-verify` (`rust-ci.yml`).

The suite verifies that `T4Caching` returns matching metadata, attributes, non-`HEAD` body bytes, and error variants against the underlying `ObjectStore`. Scenarios interleave conditional reads, `HEAD` requests, `get_ranges`, `FileHandle::read_ranges`, and listings with writes, restarts, `open_listed` calls, retained `FileHandle` probes, and canceled reads or writes. They also cover all four `t4::ReadIntent` variants (including `ReadIntent::Bypass`), `with_zero_copy_min_bytes`, `with_write_through(limit)`, request `Extensions`, quoted-comma strong ETags (`"v1,{seq}"`), weak ETags (`W/...`), and `VersionedMemory` timestamp progression. `known_files::unit_tests` covers quoted-whitespace strong ETags separately.

Write and invalidation coverage includes `put_opts`, `put_multipart_opts`, `PutOverPieceLimit`, `copy_opts`, `rename_opts`, `delete`, `delete_stream`, `invalidate`, and `invalidate_all`. `delete_stream` coverage tests input errors, per-key `NotFound`, lost `Batch` faults, partial drops, and `InFlightDeletes` overflow past `32,768` distinct paths. An `If-Match` read on a file opened with `open_listed` can return empty attributes and omit `version` if the cache answers without the store.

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

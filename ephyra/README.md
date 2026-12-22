# t4 on ephyra

Property tests on [ephyra](https://github.com/datadog-labs/ephyra), which generates inputs, shrinks
a failing one and prints the line that replays it. CI runs them on a fixed seed for each PR that
changes code (`rust-ci.yml`), and on a fresh one for 50 minutes a week (`fuzz.yml`).

`tests/store_transparency.rs` checks that `T4Caching` answers each `ObjectStore` read as the store
under it does, errors included: conditional reads, HEADs, `get_ranges` and listings, between writes
of every mode, restarts and `open_listed` calls. An `If-Match` read of a file so opened may lack its
attributes, if the cache holds its bytes and nothing told it of them. All writes go through the
cache. `fuzz/`'s `cache_equivalence` covers writes behind it, given-up reads, kills and scripted
policies.

```bash
cargo test -p t4-ephyra
```

A longer search on a seed of its own, going on past the first failure:

```bash
EPHYRA_SEED=7 EPHYRA_TESTS=1000000 EPHYRA_BUDGET_MS=60000 EPHYRA_FAILURES=10 cargo test -p t4-ephyra
```

Each process writes about 250 MB/s of cache files to `TMPDIR`: for a run of an hour, point it at a
RAM disk (`/dev/shm` on Linux).

With coverage of t4, then a page to browse it (`cargo install ephyra-cli`). `LLVM_PROFILE_FILE` keeps
build scripts from leaving profiles in the repository:

```bash
export LLVM_PROFILE_FILE=$PWD/target/profraw/%m_%p.profraw EPHYRA_COVERAGE_FILTER=t4
ephyra test --dir target/ephyra -p t4-ephyra
ephyra visualize --dir target/ephyra
```

A failure is kept in `ephyra/.ephyra/regressions/`, which git ignores, and is tried first on the next
run. Copy one worth keeping into a plain test.

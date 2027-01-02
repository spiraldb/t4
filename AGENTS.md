## Write code that requires minimal human attention

- Do the hard, right thing. Reject workarounds, embrace the pain, and fix root causes. Caching, timeouts, limits, and caps are crutches until the code is fast.

- Fact: every line of code requires human review, so write readable code not just working code.

- Build reusable, trustworthy components that has deep logic but thin interface, so that human only need to review the complexity once (reuse the attention).

- Follow Rust best practices to save human attention from reviewing for common mistakes.

- Before implementing a new feature, identify similar existing features, and check if it's worth to refactor existing code so it's reusable.

- Scope each PR to minimize human review load across the stack. Use the single-sentence test before work starts so each PR holds one cohesive mental model. Never combine two independent subsystem mechanisms into one PR just because both are small. Split them if you can reason about and revert each mechanism on its own.

- Never bundle mechanical file splits, test splits, API-visibility or feature-gate cuts, or unrelated micro-optimizations with new runtime behavior. Separate both production logic and API-boundary cuts from large standalone test or verification harnesses. Do not split tightly coupled parts of one mechanism into micro-PRs that force reviewers to reload context.

- Never pollute production code to serve test timing or test-only assertions. Do not add public APIs, production enum variants, synchronization/waker hooks, or extra runtime fields/memory to production types solely to deflake tests or check invariants; fix synchronization in the test harness and `#[cfg]`-gate verification-only metadata to zero-sized types (`()`) in production builds.

- When you fix a bug, fix the root cause in the design, not the symptom. Prefer a unified mechanism or delete special cases instead of point patches, side channels, or defensive guards. Sequence mechanical splits, CI feature-matrix gaps, and differential or formal nets *ahead* of behavioral fixes. Check current differential models and property oracles before you adopt audit ideas or alter invariants. Never let implementation outrun the models.

- Bugs cluster where features outgrow models and in ungenerated cross-product cells. Never treat isolated unit tests as a substitute for randomized model coverage. Widen generators alongside every new seam or escaped bug class. Cover invalid, empty, out-of-bounds, and boundary inputs: `start >= size`, `start >= end`, `0`, `u64::MAX`, and capacity limits. Cover combinations across shared client, owner, and failover-takeover roles, weak or content-hashed tags, and builder policy knobs. Verify widened oracles across target platforms, allocator alignment, and Shuttle schedules (`TestSchedule::check`) so they add no false positives.

- After multiple review rounds or follow-up PRs, run a holistic review across the cumulative diff before you ship. Check for `[MUST-SIMPLIFY]` over-engineering: test-driven production hooks, defensive accretion, edge-case scaffolding, or disproportionate complexity. Also check for `[MISSING-SEAM]` gaps across caller composition, shared client, owner, and failover-takeover parity. Audit drop-at-every-`.await` cleanup and downstream storage or eviction effects. If a simpler design removes whole classes of edge cases and keeps the core requirement, simplify before you ship.

- Do not merge a pull request or enable auto-merge without explicit user approval.

- After review and CI, do not report only the CI results. When you request merge or enqueue approval, give a four-part decision briefing. Present items 1–3 together for each PR. Reserve item 4 for lessons from the full batch.
  1. **Scope** — Describe what this PR changes.
  2. **Pros and cons** — Explain the benefits and trade-offs of this PR.
  3. **Merge decision** — Give the strongest argument for this PR and the strongest argument against it. Identify changes in behavior, operational risks, and surprises for callers.
  4. **Lessons** — Describe the design problems that the team found. Explain which gaps the team closed in the models. Note lessons for future reviews.

## API & Configuration Design

- Do not hide every advanced option as an internal knob. Separate configuration and extensibility into four distinct tiers:
  1. **Smart hardware and environment defaults:** Derive defaults from host hardware and environment when callers leave options unset. For example, scale I/O concurrency by distinct physical storage devices rather than file count.
  2. **Public operational resource bounds and declarative intents:** Keep pod, container, and hardware resource overrides in the stable public API. Examples include I/O queue depths, in-flight network bytes, and path limits. Also keep common per-operation declarative intents public, such as scan or cold-bypass versus warm, latency, and throughput. When an optional feature reserves memory or staging capacity, require an explicit budget in bytes. Do not hide a multi-megabyte reservation behind a zero-argument toggle.
  3. **SemVer-exempt `unstable-*` compile-time feature gates:** Expose advanced custom policy traits behind opt-in `unstable-*` Cargo features. Use the same pattern for external deterministic-simulation and fault-injection controls. These gates serve power users and external test harnesses. Do not lock internal mechanics into stable SemVer. Keep these features off by default, document them as SemVer-exempt, and ensure they add zero struct overhead when disabled. Omit speculative extension traits until a concrete caller needs them.
  4. **Private workspace hooks (`__internal` and `__verify` with `#[doc(hidden)]`):** Keep white-box invariant verifiers and internal planner hooks strictly private. Restrict these implementation-coupled hooks to workspace test and benchmark targets.

## Cross-Vendor Review & Verification

- Keep implementer and verifier on different model vendors so no vendor grades its own homework.
- Default 3-model pipeline for multi-PR implementation waves:
  - **Implement:** Use the latest Astra High (`Astra 6.3 High`) for surgical implementation, cross-target compilation, and executable probes. Frame Astra prompts as direct engineering specifications and avoid buzzwords like "adversarial", "hostile", or "attack" that trip provider classifiers. If Astra hits a CoT safety cutoff, hand implementation to `Mythos High` to stay cross-vendor with Google verifiers.
  - **Per-PR / Shard Verify (Spec-Skeptical and Cold-Eyes):** Use `Neon XHigh` when Astra or Mythos implements. Use `Astra 6.3 High` or `Mythos High` when a Google model implements. Brief verifiers on the problem, public contract, and diff. Never pass the implementer's step-by-step recipe as assumed truth. Launch a fresh cold-eyes reviewer thread after structural fixups rather than an anchored delta thread. Verify concurrency, N-way error behavior, role transitions, and drop-at-every-`.await` cancellation safety.
  - **Holistic Anti-Accretion and Cross-Seam Check:** Run `Carbon High` across cumulative multi-round or multi-PR diffs before you ship. Flag both `[MUST-SIMPLIFY]` production bloat and `[MISSING-SEAM]` wiring gaps or ungenerated model cross-products.
  - **Documentation and Rustdoc Tracks:** Audit doc-vs-source gaps and author prose with `Neon XHigh` in Simplified Technical English. Match the codebase's plain declarative register with sentences of at most 25 words and zero semicolons. Omit fragile test counts, method counts, and crate or toolchain version numbers from prose docs. Verify technical precision cross-vendor with `Astra 6.3 High`.
- On a Google-model swarm, use `Neon XHigh` for intermediate reviews and queue a different-vendor final review before you ship.

## Engineering

- Prefer explicit props and function arguments so ownership and data flow remain visible. Use context only when a dependency must cross at least two component layers and the intermediate parent does not use it. Keep state owned by the component that creates it.

- use descriptive, intention-revealing names for variables and functions, don't use generic names like `Built`, `Common`, `View`.

- do not use free form functions, functions should have a clear owner, e.g., struct, enum; unless it is fully justified stateless function.
  Example 1: `fn build_chart(model: &DataModel) -> Built`, instead use a member method like: `fn build_chart(&self) -> Built`. Even better, use a `From` trait to build the chart from the data model.
  Example 2: `fn toggle_expand(code: crate::views::codemap::CodeState, key: (u32, u32))` instead use a member method like: `fn toggle_expand(&self, key: (u32, u32))`.

- Use minimal visibility for functions and variables. A `pub` function under a private module is effectively private and confusing, so make it private.

- try to avoid public fields, prefer to use getters and setters, unless the field is truly public.

- organize the code by features, not by technical buckets, e.g., don't have `api.rs`, `views.rs`, `data.rs`, etc. Instead, do `settings.rs`, `data_panel.rs`, `code_map.rs`, etc.

- No static variables, except a binary's `#[global_allocator]` and immutable `RawWakerVTable` items required for `Waker::will_wake` pointer identity.

## Performance reasoning

- Push to the limits of physics. On hot paths and scale, never accept the first result that works. Compute hardware limits in bandwidth, cycles, cores, or frame time. Iterate hard until near those limits, and keep only measured gains. Leave cold bugfixes simple.

- Reason then measure. Don't start with blind sweeping, or brainless micro/premature optimizations. Always first think about what is the bottleneck by profiling and measurements, reason the cost model. Benchmark is the last step, to verify that your reasoning is correct, if not, correct your model and repeat; benchmark is NOT a tool to guide the optimization.

- Keep hot in-process paths unboxed and allocation-free. Never add `BoxFuture` or `Vec` adapters onto an in-process arm just to unify it with an IPC or network arm. Isolate large cold `async` miss branches behind `#[cold]` boxed helpers so they do not inflate outer futures. When you optimize one entry point, audit every sibling entry point in the same pass.

- Never do explicit prefetching: no software prefetch instructions or intrinsics (`_mm_prefetch`, `core::intrinsics::prefetch_*`, inline `prefetcht0`, ...), not in the library, benchmarks, prototypes or A/B variants, and not behind a feature flag. Fix memory latency with layout instead: put what an operation needs in the cache lines it already loads (D46).

## Verification

- Never run Miri (`cargo miri test`, any mode) in a coding session or a subagent. Miri runs in CI only. Local checks are `cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features -- -D warnings`, and `cargo test --locked`. For concurrent or deterministic-simulation changes, also run `--features shuttle` and `--features simulation,__fuzz --test simulation_dst`.
- Miri runs only the tests `.github/miri-nextest.toml` names. Don't mark tests `#[cfg_attr(miri, ignore)]`; to run a test under Miri, name it there.
- When you add, slim, or feature-gate public or `unstable-*` APIs, verify external-caller compilation and documentation. Run an external integration test (`tests/public_api.rs`) and `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` without `cfg(test)`, `__verify`, or `__internal`. Both checks must run locally and in CI across minimal stable features and each public or `unstable-*` feature combination. Otherwise, test-only gates can hide missing `#[cfg]` attributes, unnameable signature types, or private intra-doc links.

## Benchmark rule

- A benchmark is useless if it takes more than 5 minutes to run.
- Never run full benchmark sweep without explicit approval.
- Do not repeat a benchmark to hide variance. If run-to-run variance is high, wait for an unstable machine to stabilize, or fix the broken benchmark or implementation. Repeated averages and medians hide benchmark flaws.
- Only run a carefully selected subset of relevant benchmarks.
- Treat sub-threshold 2–5% shifts on tight microbenchmarks during correctness or refactor PRs as real allocation or lookup signals, not noise.
- Never close a cumulative benchmark regression from single-PR deltas alone. Verify absolute bare-metal numbers against both the last green `main` baseline and the release anchor.
- Pool new gated microbenchmarks across independent fixtures and isolate large allocator-churn benchmarks in separate processes. Prove low same-commit spread before you gate CI.


## Verus

1. Always ask before you use `external_body`.
2. Make sure the verus version in cargo is consistent with the verus version in flake.nix.
3. Keep Verus proof code small. Avoid redundant proofs.


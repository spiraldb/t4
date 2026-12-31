## Write code that requires minimal human attention

- Fact: every line of code requires human review, so write readable code not just working code.

- Build reusable, trustworthy components that has deep logic but thin interface, so that human only need to review the complexity once (reuse the attention).

- Follow Rust best practices to save human attention from reviewing for common mistakes.

- Before implementing a new feature, identify similar existing features, and check if it's worth to refactor existing code so it's reusable.

- Scope each PR to minimize total human review cognitive load across the stack. Use the single-sentence test upfront—before implementation or pushing—to keep each PR to one cohesive mental model. Never combine two independent subsystem mechanisms into one PR just because both are small (if they can be reasoned about and reverted independently, split them), never bundle mechanical file/test splits or unrelated micro-optimizations with behavioral fixes, and separate production logic from large test or verification harnesses. Do not split tightly coupled parts of one mechanism into micro-PRs that force a reviewer to reload the same context.

- Never pollute production code to serve test timing or test-only assertions. Do not add public APIs, production enum variants, synchronization/waker hooks, or extra runtime fields/memory to production types solely to deflake tests or check invariants; fix synchronization in the test harness and `#[cfg]`-gate verification-only metadata to zero-sized types (`()`) in production builds.

- When you fix a bug, fix the root cause in the design, not the symptom. Prefer a unified mechanism or deletion of special cases over point patches, side channels, or defensive guards. Sequence mechanical splits, CI feature-matrix gaps, and differential/formal nets *ahead* of behavioral fixes. Check existing differential models and property oracles before adopting audit suggestions or changing invariants so implementation never outruns the models. Bugs cluster where features outgrow models and where generators pre-clamp inputs to the happy path. Widen generators across invalid, empty, out-of-bounds, and boundary inputs alongside every new seam or escaped bug class. Cover edge cases such as `start >= size`, `start >= end`, `0`, `u64::MAX`, and capacity ceilings. Verify widened oracles themselves across target platforms, allocator alignment, and multi-schedule concurrency (`TestSchedule::check` / Shuttle) so they do not introduce false positives.

- Whenever a change takes more than one round of review or spans multiple follow-up PRs, step back before opening follow-up PRs or shipping and run a holistic anti-accretion review across the cumulative diff for over-engineering (test-driven production hooks, defensive accretion, edge-case scaffolding, or complexity disproportionate to the problem). If a simpler design eliminates whole classes of edge cases without sacrificing the core requirement, simplify before shipping.

- Do not merge a pull request or enable auto-merge without explicit user approval.

## Cross-Vendor Review & Verification

- Keep implementer and verifier on different model vendors so no vendor grades its own homework.
- Default 3-model pipeline for multi-PR implementation waves:
  - **Implement:** latest Astra High (currently `Astra 6.3 High`) — surgical implementation, cross-target compilation, and executable probes. Frame Astra prompts as direct, neutral engineering specifications (avoid security/exploit buzzwords such as "adversarial", "hostile", or "attack" that falsely trip provider safety classifiers). If an Astra run on a protocol-validation or fault-injection track hits a provider CoT safety cutoff, hand off implementation to `Mythos High` so implementer and Google verifiers stay cross-vendor.
  - **Per-PR / Shard Verify:** `Neon XHigh` when Astra implements (or `Astra 6.3 High` / `Mythos High` when a Google model implements) — line-by-line concurrency, state-machine, preemption-schedule, and invariant verification.
  - **Holistic Anti-Accretion Check:** `Carbon High` across cumulative multi-round or multi-PR diffs to strip production pollution, scope creep, and unnecessary complexity before shipping.
- When running a swarm on Google models, intermediate review passes may use `Neon XHigh`, with a final third-party (different-vendor) review queued at the end before shipping.

## Engineering

- Prefer explicit props and function arguments so ownership and data flow remain visible. Use context only when a dependency must cross at least two component layers and the intermediate parent does not use it. Keep state owned by the component that creates it.

- use descriptive, intention-revealing names for variables and functions, don't use generic names like `Built`, `Common`, `View`.

- do not use free form functions, functions should have a clear owner, e.g., struct, enum; unless it is fully justified stateless function.
  Example 1: `fn build_chart(model: &DataModel) -> Built`, instead use a member method like: `fn build_chart(&self) -> Built`. Even better, use a `From` trait to build the chart from the data model.
  Example 2: `fn toggle_expand(code: crate::views::codemap::CodeState, key: (u32, u32))` instead use a member method like: `fn toggle_expand(&self, key: (u32, u32))`.

- try to use minimal visibility for functions and variables, e.g., a pub function under a private mod is essentially private, but it is confusing, prefer to make it private.

- try to avoid public fields, prefer to use getters and setters, unless the field is truly public.

- organize the code by features, not by technical buckets, e.g., don't have `api.rs`, `views.rs`, `data.rs`, etc. Instead, do `settings.rs`, `data_panel.rs`, `code_map.rs`, etc.

- No static variables, except a binary's `#[global_allocator]`, which Rust takes only as a static.

## Performance reasoning

- Reason then measure. Don't start with blind sweeping, or brainless micro/premature optimizations. Always first think about what is the bottleneck by profiling and measurements, reason the cost model. Benchmark is the last step, to verify that your reasoning is correct, if not, correct your model and repeat; benchmark is NOT a tool to guide the optimization.

- Never do explicit prefetching: no software prefetch instructions or intrinsics (`_mm_prefetch`, `core::intrinsics::prefetch_*`, inline `prefetcht0`, ...), not in the library, benchmarks, prototypes or A/B variants, and not behind a feature flag. Fix memory latency with layout instead: put what an operation needs in the cache lines it already loads (D46).

## Verification

- Never run Miri (`cargo miri test`, any mode) in a coding session or a subagent. Miri runs in CI only. Local checks are `cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features -- -D warnings`, and `cargo test --locked` (plus `--features shuttle` and `--features simulation,__fuzz --test simulation_dst` for concurrent or deterministic-simulation changes).
- Miri runs only the tests `.github/miri-nextest.toml` names. Don't mark tests `#[cfg_attr(miri, ignore)]`; to run a test under Miri, name it there.

## Benchmark rule

- A benchmark is useless if it takes more than 5 minutes to run.
- Never run full benchmark sweep without explicit approval.
- It's meaningless to repeat a benchmark, if the run to run variance is high, either the machine is not stable -- then wait for it to stabilize, or the benchmark/implementation is broken -- then fix it. Repeating and taking average/median is for losers to cover benchmark flaw.
- Only run a carefully selected subset of relevant benchmarks.


## Verus

1. Always ask before using `external_body`.
2. Make sure the verus version in cargo is consistent with the verus version in flake.nix.
3. Keep verus proof code small, avoid redundant proofs.


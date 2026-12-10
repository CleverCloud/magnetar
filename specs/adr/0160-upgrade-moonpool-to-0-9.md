# ADR-0160 — Upgrade to Moonpool 0.9

- **Status**: Accepted
- **Date**: 2026-12-10
- **Decider**: Florentin Dubois
- **Tags**: dependencies, moonpool, simulation, determinism
- **Supersedes**: [ADR-0078](0078-adopt-moonpool-0-8-native-deterministic-runtime.md)

## Context

[ADR-0078](0078-adopt-moonpool-0-8-native-deterministic-runtime.md) moved Magnetar to Moonpool 0.8 and made the provider boundary authoritative throughout the Moonpool engine.

Moonpool 0.9.0 was published on 2026-12-08.
`cargo update -p moonpool-core -p moonpool-sim` moves `moonpool-core`, `moonpool-sim`, `moonpool-explorer` and `moonpool-assertions` from 0.8.0 to 0.9.0, adds `moonpool-buggify` 0.9.0, `moonpool-tla` 0.9.0 and `linkme` 0.3.38 through `moonpool-sim`, and drops `parking_lot` 0.12, which `moonpool-sim` 0.8 had required beside the workspace's direct 0.13 ([ADR-0124](0124-raise-msrv-to-rust-1-95.md)).
The new crates reach only development dependencies; `cargo deny check` passes with them.

Moving the workspace to 0.9.0 surfaced three API changes, all in simulation-only code; the compiler reported the first two, and the third showed as three unit tests that never finished:

- `SimulationBuilder::run` returns `Result<SimulationReport, SimulationError>`.
  Failing seeds are still reported inside `SimulationReport`; an `Err` means the builder cannot run as configured and no seed ran (`SimulationError::InvalidConfiguration`, for example a fault injector registered without `chaos_duration`).
- `SimWorld::network_provider` takes the `IpAddr` the provider is scoped to.
- `SimNetworkProvider::bind` and `connect` now wait out the configured simulated latency before they return, where 0.8 scheduled the event and returned at once.
  A test that awaits them on a Tokio runtime without stepping the world parks forever; `SimWorld::drive` steps the world while it polls such a future.

The provider traits Magnetar depends on keep their 0.8 shape: `NetworkProvider`, `TimeProvider`, `TaskProvider` and the `Providers` bundle are still `Clone + Send + Sync + 'static`, provider futures are still `Send`, `TaskProvider::spawn_task` on `TokioProviders` still uses `tokio::spawn`, and streams still implement `futures::io::{AsyncRead, AsyncWrite}`.
0.9 adds local (non-`Send`) provider traits beside them and a `System` slot (`SystemProvider`, CPU and disk counters) to the `Providers` bundle.

The `moonpool-sim` 0.9.0 changelog also records changes to what a seed does, which no compiler error reveals: a seed no longer passes on a stall, a cut sleep or a noisy check, a failing `Workload::check()` counts as a failed run, a partitioned send stalls instead of being dropped, the simulator draws from one shared random stream, and a restarted process no longer rewinds it.
A `(commit, seed)` pair recorded against Moonpool 0.8 therefore does not replay the same schedule under 0.9.

`moonpool-sim` 0.9.0 needs a newer compiler than the Rust 1.95 floor; [ADR-0161](0161-raise-msrv-to-rust-1-98.md) raises it.

## Decision

Upgrade `moonpool-core` and `moonpool-sim` together to the published crates.io 0.9 line, and adopt nothing else from it.

- Require `moonpool-core = "^0.9.0"` and `moonpool-sim = "^0.9.0"`; `Cargo.lock` resolves 0.9.0.
- Every `SimulationBuilder::run` call ends in `.expect("valid simulation configuration")`, so a configuration error fails the test instead of passing with no seed run; each test's report assertions are unchanged.
- The in-crate `SimWorld` unit tests scope their single network provider to `127.0.0.1` and await `bind`, `connect` and `accept` through `SimWorld::drive`; their assertions are unchanged.
- Carry ADR-0078's provider boundary forward unchanged:
  - spawn Moonpool runtime work through `TaskProvider::spawn_task`;
  - drive runtime sleeps and timeouts through `TimeProvider`;
  - use `moonpool_core::select!` in provider-generic Moonpool code so branch order follows the simulation seed;
  - run `SimProviders` workloads on Moonpool's deterministic executor without an ambient Tokio runtime;
  - keep `TokioProviders` for runs that intentionally use real Tokio networking and wall-clock time;
  - keep provider-owned deadline functions in private `Client` / `Consumer` runtime state;
  - emit constant-name `tracing` events with flat fields inside an actor span carrying `ip`, query them through `TraceQuery`, and compare `TraceEvent::seq` across event names.
- Use none of the 0.9 additions in this change: no local provider trait, compio backend, `moonpool-walk`, new fault family or `moonpool-tla` model.
- Keep caret requirements in `Cargo.toml`; `Cargo.lock` plus `--locked` validation remains the reproducibility anchor for a reviewed `(commit, seed)` pair.

## Consequences

- The Moonpool engine, its tests and the differential harness build against 0.9; the upgrade itself changes no production code path, and the production-source edits that land beside it are the behaviour-preserving Clippy rewrites of [ADR-0161](0161-raise-msrv-to-rust-1-98.md).
- Seeds discovered on 0.8 no longer name the schedule they were discovered on.
  The known-failing-seed registry ([ADR-0047](0047-failing-seed-registry-per-pr-replay.md)) and every pinned `set_debug_seeds` list now select 0.9 schedules; an entry that passes or fails under 0.9 says nothing about the 0.8 defect it recorded.
- Tests whose verdict depends on 0.8 timing can change verdict.
  Measured on 2026-12-10 with the tests' own pinned seeds, three simulation tests that pass on Moonpool 0.8 at `6b358ee0` failed under 0.9, the same seeds failing on every run. Both causes are 0.9's simulated connection latency, and this change adapts the tests:
  - `lookup_deadline_during_backoff_returns_last_error_without_reissue` (seeds 1 and 2) and `partition_metadata_service_not_ready_retries_then_succeeds` (seed 11) in `crates/magnetar-runtime-moonpool/tests/lookup_error_propagation.rs` set a 5 ms `operation_timeout`. 0.9 makes `accept` wait out a latency of 1 to 6 ms, 0.8 returned at once, and [ADR-0052](0052-initial-connect-timeout-retry.md) bounds the post-dial handshake by `operation_timeout`, so the deadline expired before the fake broker had read CONNECT (accept waits of 5.07 to 5.88 ms on the failing seeds). Both deadlines move to 10 ms, still under the 50 ms backoff they must expire in; every assertion is unchanged. The tokio mirror keeps 5 ms, its duplex handshake costing no virtual time.
  - `scalable_aggregate_runs_on_sim_providers_across_seeded_schedules` in `crates/magnetar-runtime-moonpool/tests/scalable_topic.rs` (three of its four schedules, `aggregate receive failed: Err(Elapsed)`) used a fixed `ReceiverBudget::bytes(16 MiB)`, which holds one FLOW permit. Under 0.9 the two segments open at distinct instants: the first receives the permit back while the second is still opening, the second then parks in `OpenBlocked(Budget)`, and nothing frees the permit. That starvation is the residual `ReceiverBudget::bytes` documents for explicit budgets and [ADR-0141](0141-default-stream-consumer-budget-grows-per-assigned-segment.md) lists as not fixed; it is a model property, not a Moonpool defect, and it is not fixed here. The test moves to `ReceiverBudget::growing_bytes(16 MiB)`, so it no longer covers a fixed budget.
  With both adapted, `cargo run -p xtask -- check-known-failing-seeds` no longer reports open registry seeds as reproduced by these tests.
- `magnetar-runtime-moonpool` names `moonpool-core` types in its public API (`Client<P: moonpool_core::Providers>` and the provider-generic handles), and `magnetar-driver` exposes them under its `moonpool` feature (`MoonpoolEngine<P: moonpool_core::Providers>`, `pub use magnetar_runtime_moonpool as runtime_moonpool`).
  Code that names a `moonpool-core` 0.8 type no longer satisfies those bounds, and a downstream `Providers` implementation must add the `System` slot.
  [ADR-0066](0066-release-1-0-0-first-stable.md) requires a major version for a breaking change to a stable surface and excludes the Moonpool engine from that promise until it graduates; no later record graduates it.
  Under that rule the release that ships this change states the break in its upgrading notes and needs no major version for it; a release that treats the engine as stable needs a major version, as 2.0.0 did for `apache-avro` 0.23 in the feature-gated `AvroSchema` signature.
- [ADR-0078](0078-adopt-moonpool-0-8-native-deterministic-runtime.md) is superseded; its provider-boundary rules stay binding through this record, so [ADR-0039](0039-pulsar-proxy-multi-broker-connection-model.md)'s amended implementation note and [ADR-0139](0139-spawn-and-pace-facade-helper-tasks-through-the-clients-providers.md)'s application of the boundary to the façade are unaffected.
- [ADR-0036](0036-moonpool-seed-sweep-daily-random.md) remains in force: the daily random-seed cadence and the lockfile-based replay contract are unchanged.

## References

- `Cargo.toml` — `moonpool-core = "^0.9.0"` and `moonpool-sim = "^0.9.0"`.
- `Cargo.lock` — resolved Moonpool 0.9.0 crates.
- `crates/magnetar-runtime-moonpool/tests/` and `crates/magnetar-differential/tests/` — `SimulationBuilder::run` call sites.
- `crates/magnetar-runtime-moonpool/src/driver.rs`, `crates/magnetar-runtime-moonpool/src/transport.rs` — `SimWorld::network_provider` and `SimWorld::drive` unit-test call sites.
- [`docs/moonpool-engine.md`](../../docs/moonpool-engine.md) — current engine and simulation contract.
- [Moonpool changelogs](https://github.com/PierreZ/moonpool/blob/main/crates/moonpool-sim/CHANGELOG.md) — 0.9.0 release notes.
- [ADR-0161](0161-raise-msrv-to-rust-1-98.md) — the compiler floor this upgrade requires.
- Supersedes [ADR-0078](0078-adopt-moonpool-0-8-native-deterministic-runtime.md).

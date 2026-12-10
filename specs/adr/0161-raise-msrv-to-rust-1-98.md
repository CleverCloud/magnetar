# ADR-0161 — Raise the MSRV to Rust 1.98

- **Status**: Accepted
- **Date**: 2026-12-10
- **Decider**: Florentin Dubois
- **Tags**: toolchain, msrv, dependencies, moonpool
- **Supersedes**: [ADR-0124](0124-raise-msrv-to-rust-1-95.md)

## Context

[ADR-0124](0124-raise-msrv-to-rust-1-95.md) set the workspace minimum supported Rust version (MSRV) to Rust 1.95 for direct `parking_lot` 0.13 use.

[ADR-0160](0160-upgrade-moonpool-to-0-9.md) moves `moonpool-core` and `moonpool-sim` to the published 0.9 line.
`moonpool-sim` 0.9.0 calls `Option::map_or_default` in twelve places (for example `src/sim/world.rs:660`, `src/runner/context.rs:266`, `src/network/sim/engine.rs:339`).
Measured on 2026-12-10:

- `cargo +1.95.0 check -p magnetar-runtime-moonpool --tests --locked` fails in `moonpool-sim` with twelve `error[E0658]: use of unstable library feature result_option_map_or_default`.
- A one-line program calling `Option::map_or_default` fails with the same `E0658` on Rust 1.95.0 and compiles on Rust 1.98.0, 1.100.0 and 1.100.1.
  Rust 1.96 and 1.97 were not tested, so this record does not claim that 1.98 is the lowest release that would build.
- `moonpool-core` 0.9.0 itself compiles with the Rust 1.95.0 compiler: on the upgraded tree, before the Clippy rewrites listed under Decision, `cargo +1.95.0 build --workspace --all-features --locked` succeeds, because that command builds no development dependency and `moonpool-sim` is one.
- `cargo +1.98.0 build --workspace --all-features --locked` and `cargo +1.98.0 check --workspace --all-features --tests --locked` both succeed.

Neither Moonpool crate declares a `rust-version`, so Cargo's MSRV-aware resolver could not keep 0.9.0 out of a Rust 1.95 lockfile.

The workspace MSRV describes the compiler that builds and tests the whole workspace, not only its published library targets.
Keeping Rust 1.95 would leave the declared floor unable to compile the Moonpool test suite and the differential harness, which are where the simulation engine is exercised.
The alternatives were to keep Moonpool 0.8, or to declare a floor that only the library targets meet.
The project chooses neither.

## Decision

Raise the workspace MSRV from Rust 1.95 to Rust 1.98.

- Set `[workspace.package] rust-version = "1.98"` in `Cargo.toml`.
- Set `msrv = "1.98"` in `clippy.toml`.
- Pin the CI MSRV job to `dtolnay/rust-toolchain@1.98.0` and keep building the whole workspace with all features there.
- Keep `rust-toolchain.toml` on the rolling `stable` channel for development; the exact CI job remains the minimum-version proof.
- Apply the Clippy suggestions the new floor enables (`map_unwrap_or` towards `Option::map_or_default` and `Result::map_or_default`, `manual_bit_width` towards `usize::bit_width`) instead of allowing the lints.
- Update public, architecture and contributor documentation to state Rust 1.98.

## Consequences

- Contributors and downstream source builds require Rust 1.98 or newer.
- Clippy now proposes APIs stabilised up to Rust 1.98.
  The rewrites it required in this change are behaviour-preserving replacements of the same expression: 32 `.map(f).unwrap_or_default()` chains become `.map_or_default(f)` (12 in the sources of `magnetar-runtime-tokio`, `magnetar-runtime-moonpool`, `magnetar-differential`, `magnetar-fakes` and `magnetarctl`, 20 in tests and `xtask`), and `zstd_window_log` in `magnetar-proto` computes `usize::BITS - window.leading_zeros()` as `window.bit_width()`.
- The CI MSRV job still builds without development dependencies, so it proves the library floor but not the test-suite floor; the test-suite claim above rests on the measured `--tests` check.
- [ADR-0124](0124-raise-msrv-to-rust-1-95.md) is superseded; its `parking_lot` and Rust 1.95 rationale remains historical context, and the direct `parking_lot = "^0.13.0"` requirement is unchanged.

## References

- `Cargo.toml` — workspace `rust-version = "1.98"`.
- `clippy.toml` — Clippy MSRV policy.
- `.github/workflows/ci.yml` — exact Rust 1.98 MSRV build.
- `moonpool-sim` 0.9.0 `src/sim/world.rs`, `src/runner/context.rs`, `src/runner/run_loop.rs` — `Option::map_or_default` call sites that establish the new floor.
- [ADR-0160](0160-upgrade-moonpool-to-0-9.md) — the Moonpool upgrade that requires it.
- Supersedes [ADR-0124](0124-raise-msrv-to-rust-1-95.md).

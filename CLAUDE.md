# CLAUDE.md — magnetar workspace memory

Quick orientation for Claude when working in this repo.
Stacks additively on top of `~/.claude/CLAUDE.md` and `GUIDELINES.md`; when they disagree, `GUIDELINES.md` (the binding spec) wins.

## What this is

**Magnetar** is a from-scratch Apache Pulsar client driver in Rust.
The architecture is **sans-io + multi-engine**:

- `magnetar-proto` — pure state machine.
  No I/O, no `tokio`, no `async`, no sockets.
  `quinn-proto`-style API: `handle_bytes`, `poll_transmit`, `poll_event`, `poll_timeout`.
- `magnetar-runtime-tokio` — production tokio engine.
- `magnetar-runtime-moonpool` — deterministic-simulation engine over `moonpool_core::Providers`.
- `magnetar` — top-level façade.
  `PulsarClient<E: Engine = TokioEngine>` is generic over an `Engine` marker trait that selects per-engine storage.
  Engine-specific methods live in concrete `impl PulsarClient<TokioEngine>` / `impl PulsarClient<MoonpoolEngine<P>>` blocks.
  Published on crates.io as **`magnetar-driver`** (the `magnetar` name is taken); the library/import name is still `magnetar`, so `use magnetar::*` is unchanged.
  The CLI ships as **`magnetarctl`** (binary command `magnetarctl`).
  See [ADR-0067](specs/adr/0067-publish-facade-as-magnetar-driver-cli-as-magnetarctl.md).

The user-visible parity target is the Apache Pulsar Java client.
The parity matrix lives in [`README.md#java-client-parity-matrix`](README.md).

## Workspace layout

The workspace ships 12 crates plus `xtask/`.
See [`ARCHITECTURE.md#crate-topology`](ARCHITECTURE.md#crate-topology) for the full breakdown — the canonical listing of crate roles, layering constraints, and which crates depend on which.
The two engines (`magnetar-runtime-tokio`, `magnetar-runtime-moonpool`) sit behind the `Engine` trait selected on `PulsarClient<E>`; sans-io state lives in `magnetar-proto` (zero I/O deps, ADR-0004).

## Non-negotiable invariants

These are the **workspace-wide rules**. The protocol-correctness subset (CRC32C, no-panics-in-proto, schema parity, etc.) overlaps with [`GUIDELINES.md`](GUIDELINES.md), which is the binding spec for wire-format and code rules; the test-policy + lock-ordering items here are workspace-process additions enforced via xtask.

1. **No channels.** `tokio::sync::{mpsc,broadcast,watch,oneshot}`, `std::sync::mpsc`, `crossbeam-channel`, `flume`, `async-channel`, `kanal`, `postage`, `tachyonix`, `thingbuf` — banned everywhere.
   Replace with `Arc<parking_lot::Mutex<...>>` + `tokio::sync::Notify` + `core::task::Waker` slabs inside the state machine.
   ([ADR-0003](specs/adr/0003-no-channels-rule.md))
2. **`magnetar-proto` has zero I/O deps.** No `tokio`, no `mio`, no `socket2`, no `async-trait`.
   Enforced via `cargo run -p xtask -- check-no-io-deps`.
   ([ADR-0004](specs/adr/0004-sans-io-protocol-core.md))
3. **Sans-io clock injection.** `Instant` is passed in via `now: Instant` parameters on every user-driven entry; `SystemTime` via the `wall_clock: Arc<dyn Fn() -> SystemTime + Send + Sync>` provider.
   Engines snapshot the host clocks at the call site; moonpool plugs in virtual clocks.
   `Instant::now()`, `SystemTime::now()` and `.elapsed()` are all forbidden in `magnetar-proto/src/**` outside `#[cfg(test)]`, with **no** file allowlist; `Instant` arithmetic goes through `saturating_duration_since` / `crate::time::deadline_with_clamp` so it cannot panic (invariant #6).
   Two documented **non-time** leaks remain (uuid in chunked emit, env::var in `TokenAuth` bootstrap); both are listed in [`ARCHITECTURE.md`](ARCHITECTURE.md#known-non-determinism-leaks-documented), which is their sole inventory — the gate has never scanned for either.
   ([ADR-0011](specs/adr/0011-clock-injection-sans-io.md), [ADR-0086](specs/adr/0086-inject-now-into-proto-latency-recording.md))
4. **CRC32C verify or drop.** Frames with magic `0x0e01` must pass CRC32C; mismatch → `ChecksumMismatch` event + drop.
5. **`rustls` only.** No `native-tls`.
   `openssl` / `openssl-sys` are admitted only as transitive deps of `rustls-openssl` under the `crypto-openssl` feature ([ADR-0035](specs/adr/0035-pluggable-crypto-provider.md)); the active rustls crypto provider is picked at compile time via the façade's mutually-pluggable `crypto-aws-lc-rs` (default) / `crypto-ring` / `crypto-openssl` / `crypto-fips` features.
   Enforced via `deny.toml`'s scoped `wrappers = ["rustls-openssl"]` carve-out.
   ([ADR-0005](specs/adr/0005-rustls-only-tls.md) amended, [ADR-0035](specs/adr/0035-pluggable-crypto-provider.md))
6. **No panics in `magnetar-proto`** except inside `#[cfg(test)]`.
   All code paths return `Result` or `Option`.
7. **Schema canonicalisation.** AVRO/JSON/PROTOBUF go through the broker canonical form; PROTOBUF_NATIVE + KeyValue must be byte-identical to Java output.
8. **No silent `#[ignore]`.** Tests are fixed, not papered over.
   E2e tests carry no dedicated `e2e` feature. The exact-name quarantine exceptions and their reactivation criteria live in the canonical [test-quarantine register](docs/test-quarantine.md) under [ADR-0123](specs/adr/0123-quarantine-exact-intermittent-test-scenarios.md); the ACK/NACK exception remains separate, and issue #462's e2e `#[ignore]` is the one instance [ADR-0126](specs/adr/0126-narrow-external-defect-e2e-ignore-carveout.md)'s five-condition external-defect carve-out authorizes, with its removal still owed. Feature-specific targets still use their owning product feature, and `cargo test --all-features` activates all of them on every CI push.
   `#[ignore]` for the bug-hide cases ADR-0021 §2 covers is still forbidden; the surface-and-wait protocol (ADR-0021 §4) is unchanged.
   ([ADR-0021](specs/adr/0021-no-silent-test-ignore-or-remove.md), [ADR-0046](specs/adr/0046-e2e-tests-as-casual-no-feature-flag-no-ignore.md))
9. **Cross-runtime test + coverage policy.** Every behavioral change (runtime behavior, public API, wire format) and every change inside `magnetar-proto` ships with **all four** test layers in the same commit: (a) `magnetar-proto` unit test, (b) `magnetar-runtime-tokio` integration test, (c) `magnetar-runtime-moonpool` integration test, (d) `magnetar-differential` equivalence test asserting tokio ↔ moonpool `EventStream` parity, plus an end-to-end test under `crates/magnetar/tests/e2e_*.rs`.
   Patch coverage is **100% on the diff** across two isolated hard evidence domains (`cargo run -p xtask -- check-sim-coverage`): Moonpool+differential owns shared/proto/Moonpool/differential/façade/fakes/auth source, while a fresh Tokio unit/integration+differential run owns only Tokio adapter source (ADR-0121).
   The Moonpool report owns seven packages: `magnetar-proto`, `magnetar-runtime-moonpool`, `magnetar-differential`, `magnetar-auth-athenz`, `magnetar-auth-sasl`, `magnetar-driver` (directory `crates/magnetar`), and `magnetar-fakes`; the disjoint Tokio report owns only `magnetar-runtime-tokio`.
   The original six-crate widening measured 63 `SF:` records on 2026-07-31 (`magnetar-proto` 28, `magnetar-runtime-tokio` 12, `magnetar-runtime-moonpool` 12, `magnetar-auth-athenz` 5, `magnetar-differential` 4, `magnetar-auth-sasl` 2); ADR-0120 adds the façade and fakes through `magnetar-differential`'s public aggregate tests without inventing a later record total. The measurement runs at `opt-level = 0` ([ADR-0094](specs/adr/0094-measure-sim-coverage-unoptimized.md)), overriding the workspace's `[profile.test] opt-level = 1` for its duration.
   Above zero the MIR inliner folds a callee into its caller and the callee's coverage counter never fires, so the report shows zero hits for a line a passing test provably executed — and, in the other direction, can credit a line that never ran.
   Because inlining follows codegen-unit partitioning that verdict was not even stable: the same commit produced 63, 70 and 81 `SF:` records warm, cold and on CI, with three different uncovered sets, which is why the record counts above are historical rather than a target to reproduce.
   Moonpool execution still runs only `magnetar-runtime-moonpool` + `magnetar-differential`, so proto/shared lines require sim evidence; Tokio execution separately runs that crate's own unit and integration tests for adapter evidence.
   One locked, invocation-owned scratch root contains separate Moonpool and Tokio Cargo/llvm-cov targets outside cached storage; profiles, objects, profdata, and reports never cross domains, LCOV is output-only, and injected artifact flags fail closed ([ADR-0118](specs/adr/0118-isolate-sim-coverage-current-pass-artifacts.md), [ADR-0121](specs/adr/0121-isolate-moonpool-and-tokio-coverage-evidence.md)). The runner still attempts fresh reports for both domains after a test failure, publishes only valid reports from that invocation, and keeps test/infrastructure/collection failures fatal; the 100% diff threshold is unchanged ([ADR-0123](specs/adr/0123-quarantine-exact-intermittent-test-scenarios.md)).
   **The uncovered-line verdict is enforced**: `SIM_COVERAGE_ENFORCES_UNCOVERED` is `true`, so an uncovered added line inside the reported scope is printed in full with a count and **fails** the check.
   It ran advisory from ADR-0090 until [ADR-0092](specs/adr/0092-enforce-sim-coverage-and-gate-every-pull-request.md), which flipped the constant and gave the gate a per-PR home in the same changeset — a flip alone would have changed nothing, because the scheduled `main` run diffs `main` against itself and short-circuits with "nothing to verify".
   `.github/workflows/ci.yml` now runs `check-sim-coverage --enforce` on every `pull_request`, so the verdict reaches every change rather than only a local run — though `main` carries no branch protection as of 2026-08-01, so a red job does not yet mechanically block a merge (ADR-0092 § Required check records the admin step that would).
   `--enforce` is redundant since that flip — it only ORs into the constant — and is retained so existing invocations keep working and so the CI job states its own intent.
   ADR-0120's record-less-file rule remains: a gated file with no `SF:` record hard-fails when its crate is absent or it contains a production function body; module/export/constant/bodyless-declaration-only files remain advisory. Executable `unreachable!`, `unimplemented!`, and `todo!` lines are gated. Detecting a missing `DA:` mapping inside an otherwise recorded file remains unresolved; this tick makes no parser-free hard claim about it.
   The façade library and `magnetar-fakes` are now measured because `magnetar-differential` declares both as dev-dependencies and its tests exercise the public aggregate; the façade's Docker-bound `crates/magnetar/tests/e2e_*.rs` targets do not run in either domain.
   What stays ungated is everything those roots never compile — `magnetar-admin`, `magnetarctl`, `magnetar-auth-oauth2`, `magnetar-messagecrypto`, and similar packages — plus generated `crates/magnetar-proto/src/pb/`, which is excluded outright.
   Those additions print as `not gated` and do **not** fail the check, `--enforce` included; the ungated report is a scope limit, not a verdict ([ADR-0088](specs/adr/0088-sim-coverage-gate-scope-report-ungated-additions.md), [ADR-0090](specs/adr/0090-widen-sim-coverage-report-to-compiled-closure.md), [ADR-0120](specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md)).
   `magnetar-runtime-tokio` and `magnetar-runtime-moonpool` keep a **strict 1:1 test count** (`cargo run -p xtask -- check-runtime-test-parity`).
   Both `check-runtime-test-parity` and `check-sim-coverage` are hard-failing in the local + CI validation chain.
   Exemptions: docs-only, comment-only, formatter-only, and dependency bumps with no functional impact — justify in the commit message.
   The gate excludes `xtask/`, `.github/`, `docs/`, `specs/`, `tasks/`, `.claude/`, `crates/magnetar-proto/src/pb/` and every `/tests/`, `/benches/`, `/examples/` path, so a change confined to those short-circuits before it builds anything.
   ([ADR-0024](specs/adr/0024-cross-runtime-test-and-coverage-policy.md), [ADR-0088](specs/adr/0088-sim-coverage-gate-scope-report-ungated-additions.md), [ADR-0090](specs/adr/0090-widen-sim-coverage-report-to-compiled-closure.md), [ADR-0092](specs/adr/0092-enforce-sim-coverage-and-gate-every-pull-request.md), [ADR-0118](specs/adr/0118-isolate-sim-coverage-current-pass-artifacts.md), [ADR-0120](specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md))
10. **Lock-ordering: global → per-slot, never the reverse.** `Connection` is wrapped in a `parking_lot::Mutex` by the runtime engines; every `ProducerSlot` / `ConsumerSlot` carries its own `parking_lot::Mutex`.
    A holder of `slot.state.lock()` MUST NOT then take the connection-wide mutex.
    The hot path (`Producer::send` → `ProducerSlot::queue_send`) takes only the per-slot mutex; the driver merges per-slot staged frames into the connection buffer under the global lock via `poll_transmit`.
    The reverse acquisition order deadlocks under contention.
    The client-wide `MemoryLimitController`'s waiter mutex sits below both as a leaf lock: nothing is acquired while it is held, no waker runs under it, and a memory reservation is never dropped under a per-slot mutex.
    The one place two connection mutexes are held together is `relocate_handle`, which re-homes an established handle to another broker connection: it locks both in ascending address order, takes per-slot mutexes only after both, and wakes wakers only after releasing them.
    The engine-side `HandleBinding` and the client-wide binding registry are leaf locks; nothing else may hold two connection guards, which each engine's `only_relocate_handle_holds_two_connection_guards` test enforces.
    ([ADR-0038](specs/adr/0038-split-connection-mutex.md), [ADR-0111](specs/adr/0111-share-one-memory-limit-controller-per-client.md), [ADR-0157](specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md))

## Workflow

Always use `wt` for edits.
The pre-edit hook blocks direct work on `main`/`master`/`trunk`/`develop`.

```
wt switch --create feat/<scope> -y
# edit
wt step diff -- --stat
wt merge -y     # after Florentin confirms
```

Conventional commits, signed-off + GPG-signed:

```
git commit -s -S -m "feat(scope): subject"
```

No "Generated by Claude" trailers.
Anywhere.
Ever.
([ADR-0012](specs/adr/0012-no-claude-attribution.md))

## Markdown style

All `*.md` files in the repo are formatted with **Prettier** and follow **semantic line breaks** (one sentence per line, no column limit).

- Config: [`.prettierrc.json`](.prettierrc.json) — `proseWrap: preserve` + `printWidth: 100000`.
  Prettier never re-wraps paragraphs; it only normalises code blocks, tables, links, and emphasis style.
- Ignore: [`.prettierignore`](.prettierignore) — excludes `target/`, `Cargo.lock`, `node_modules/`, and `AGENTS.md` (symlink to `CLAUDE.md`).
- One-shot reformat: [`scripts/markdown-sembr.py`](scripts/markdown-sembr.py) joins hard-wrapped paragraphs / list items / blockquotes and re-splits at sentence boundaries.
  Run it on edited files when adding new prose, then `prettier --write` to normalise the rest.

Authoring rules:

- Write one sentence per line.
  Long sentences stay on one long line — there is no 80-column hard limit.
- Backtick `snake_case` identifiers (function names, filenames) when they sit next to italic emphasis on the same line.
  Prettier's emphasis normaliser is non-idempotent on `*italic*` adjacent to `snake_case` underscores in plain prose; backticking the identifier sidesteps it (this is how `ARCHITECTURE.md:422` and `specs/adr/0050-swizzle-clog-workload.md:18` are written).
- Code fences, YAML frontmatter, tables, headings, horizontal rules, HTML blocks, and reference-link definitions are passed through untouched by both the script and Prettier.

Validation:

```
find . -name '*.md' -not -path './target/*' -not -path './.git/*' -not -name AGENTS.md \
  -print0 | xargs -0 npx prettier --check
```

## Validation chain

Run before declaring a task done (in this order):

> **Linux + FIPS note**: every `--all-features` command pulls in `crypto-fips`, which builds `aws-lc-fips-sys`.
> Its `delocate` step requires clang-emitted assembly, and a gcc-emitted `.data.rel.ro.local` section aborts it with `.data section found in module`.
> That is not a gcc-version threshold: it reproduced on gcc 14.4.0 on 2026-07-31, and whether a given build trips it depends on which aws-lc sources cargo's feature unification pulls into `bcm.c`.
> A Linux FIPS build therefore pins the C/asm toolchain to clang whatever the host gcc version is.
> Prefix the build / test / clippy commands below with `CC=clang CXX=clang++ ASM=clang AR=llvm-ar RANLIB=llvm-ranlib` on Linux.
> `cargo run -p xtask -- check-crypto-matrix` (for its `crypto-fips` cells) and `cargo run -p xtask -- check-sim-coverage` (for its `--all-features` coverage run) set those five variables themselves, so neither takes the manual prefix.

```
cargo +nightly fmt --all
cargo build --workspace --all-features
cargo clippy --workspace --all-features --all-targets -- -D warnings
# no-buggify axis of the moonpool engine — the seed-replay/sweep cell;
# --all-features cfg-strips its stubs, so this is the only lint pass over it
cargo clippy -p magnetar-runtime-moonpool --all-targets --no-default-features --features crypto-aws-lc-rs --locked -- -D warnings
# default-feature axis — `--all-features` always turns the opt-in `schema-avro` on (ADR-0117),
# so these are the only lint and doc passes over a build without it; one package per command
cargo clippy -p magnetar-proto --all-targets --locked -- -D warnings
cargo clippy -p magnetar-driver --lib --locked -- -D warnings
cargo doc -p magnetar-proto --no-deps --locked
cargo doc -p magnetar-driver --no-deps --locked  # also catches links to admin/moonpool items, which resolve only under --all-features
# the façade library with no engine, then its unit-test target — --all-features
# never cfg-strips the tokio-only items, so it cannot see what they leave dead
cargo clippy -p magnetar-driver --no-default-features --lib --locked -- -D warnings
cargo clippy -p magnetar-driver --no-default-features --lib --profile test --no-deps --locked -- -D warnings
cargo test --workspace --all-features
# Moonpool seed sweep — catches seed-dependent flakiness in the
# deterministic-simulation suite. CI replays open registry seeds on each PR
# and runs a separate daily 128-random-seed sweep.
for seed in $(seq 1 32); do
  MOONPOOL_SEED=$seed cargo test -p magnetar-runtime-moonpool \
    --no-default-features --features crypto-aws-lc-rs \
    --locked -- --quiet \
    || { echo "seed $seed FAILED"; exit 1; }
done
cargo deny check
RUSTDOCFLAGS="-D warnings" \
  cargo doc --workspace --all-features --no-deps --locked
# xtask gates — invoke via `cargo run -p xtask --` (there is no `cargo xtask` alias).
cargo run -p xtask -- check-no-channels         # banned-channel grep
cargo run -p xtask -- check-no-io-deps          # magnetar-proto = zero I/O deps
cargo run -p xtask -- check-no-internal-clock   # no Instant::now() / SystemTime::now() / .elapsed() in proto
cargo run -p xtask -- check-log-fields          # error!/warn!/info! carry ≥1 structured field (ADR-0054)
cargo run -p xtask -- check-e2e-fixture         # Pulsar e2e containers only via the shared fixture, which caps PULSAR_MEM; its tags and the pulsar: axis match CI, FIXTURE_TAGS and the PIP-33 compose pin (ADR-0115, ADR-0116, docs/testing.md)
cargo run -p xtask -- codegen --check           # proto codegen drift
cargo run -p xtask -- check-sim-coverage        # enforcing isolated Moonpool/shared + Tokio-adapter patch coverage (ADR-0121)
cargo run -p xtask -- check-runtime-test-parity # tokio ↔ moonpool 1:1 test count (ADR-0024)
cargo run -p xtask -- check-known-failing-seeds # replay every open registry seed — the local mirror of CI's per-PR `seed-replay` job (ADR-0047 §5, landed by ADR-0097)
cargo run -p xtask -- check-crypto-matrix       # per-provider build matrix (ADR-0035)
```

Per [ADR-0046](specs/adr/0046-e2e-tests-as-casual-no-feature-flag-no-ignore.md) the e2e suite is **already included** in `cargo test --workspace --all-features` above (no separate command, no `--features e2e`, no `--include-ignored`).
The local run still needs Docker + the published Pulsar images the e2e tests use reachable.
Every e2e suite boots its broker through the one shared fixture, [`crates/magnetar/tests/common/pulsar.rs`](crates/magnetar/tests/common/pulsar.rs) ([ADR-0115](specs/adr/0115-share-one-version-agnostic-pulsar-e2e-fixture.md)); its `DEFAULT_TAG` / `V4_LTS_TAG` / `SCALABLE_TAG` constants are the only place an image tag appears in the Rust tests, and `cargo run -p xtask -- check-e2e-fixture` fails any other `apachepulsar/` image reference there.
A suite selects a `Broker` (`Default`, `V4Lts`, `Scalable`), never a tag: `Default` is the matrix broker (`4.2.5`, [ADR-0116](specs/adr/0116-run-the-e2e-suite-on-a-pulsar-version-matrix.md)) that `MAGNETAR_PULSAR_IMAGE_TAG` overrides, `Scalable` is pinned to Pulsar `5.0.0` GA (PIP-460) and takes `MAGNETAR_PULSAR_SCALABLE_IMAGE_TAG`, and `V4Lts` is pinned (to `4.2.5`) with no override.
CI runs the whole e2e suite on `4.2.5` and `5.0.0` for every pull request and on `4.0.14` nightly, through the reusable `.github/workflows/e2e-pulsar.yml`; a suite uses `Broker::Default` unless it truly needs a 4.x-only or 5.x-only broker, so it runs on every axis.
An axis lands green: no `continue-on-error`, no per-version `#[ignore]`, and no skipped suite/target except `e2e_replicated_subscriptions` on non-`4.2.5` axes because its PIP-33 compose is a `4.2.5` fixture (ADR-0116 decision 4). The exact test quarantine exceptions are listed in [test-quarantine.md](docs/test-quarantine.md); the ACK/NACK exception remains separate, and #462's ignore is carved out by [ADR-0126](specs/adr/0126-narrow-external-defect-e2e-ignore-carveout.md). The seek-per-partition diagnostic runs on Pulsar 5.0.0 for PRs, pushes to `main`, and manual CI dispatch, not the 4.0.14 nightly.
`MIN_SUPPORTED_TAG` (`4.0.14`) in `common/pulsar.rs` is the minimum supported broker; the gate requires a workflow other than `ci.yml` to run it.
Changing a broker version means changing the constants, the `pulsar:` axis of `ci.yml` / `e2e-nightly.yml`, the literal `docker pull` pins of `e2e-pulsar.yml`, `FIXTURE_TAGS` in `scripts/performance_campaign.py` and the PIP-33 compose pins together; the gate fails until all agree.
A new e2e test never writes an image, a tag, `PULSAR_MEM` or a startup log wait: it calls `Pulsar::new(Broker::…)` and adds only its own `.config(…)` / `.flag(…)` / `.pre_start(…)`.
The PIP-33 two-cluster tests additionally require the `crates/magnetar/tests/fixtures/docker-compose.replicated-subs.yml` fixture to be up before `cargo test` — CI brings it up automatically.
Locally that is **two** steps, not one: `docker compose -f docker-compose.replicated-subs.yml up -d` **and then** `./configure_replicated_subs.sh`.
`up -d` alone leaves both brokers healthy but not registered as each other's peers, and the replicated-subscription tests then have nothing to replicate between.

The auto-format hook handles `cargo fmt` / `gofmt` / `ruff format` on edited files; lints and tests stay manual.

`check-runtime-test-parity` and `check-crypto-matrix` run locally and on every pull request in [`.github/workflows/xtask-gates.yml`](.github/workflows/xtask-gates.yml), which also retains daily cron and `workflow_dispatch`.
The crypto gate checks 16 isolated build cells; it does not execute a crypto test matrix.
`check-sim-coverage` runs in [`ci.yml`](.github/workflows/ci.yml) for pull requests targeting `main`, and in `xtask-gates.yml` for other pull-request targets, daily cron and manual dispatch.
Every pull request gets the existing 180-minute sim budget; cron/manual retain 90 minutes. The sim diff uses the PR target as its comparison base; scheduled/manual runs use `main`.
It is a diff gate, so its scheduled `main` run short-circuits ("nothing to verify"), and so does any PR whose added production `.rs` lines are all excluded — that is why a job this heavy can sit on every pull request.
The bail is keyed on the exclusion lists, **not** on the gated crates: a PR touching only `magnetar-admin`, `magnetarctl`, or another uncompiled package still pays the full instrumented build and then prints those files as advisory `not gated`; façade and fakes changes are now gated through the differential aggregate tests (ADR-0120).
Every invocation now enforces, the chain entry above included; `--enforce` is redundant and kept only as an explicit override.

## Common slash workflows

Project layers on top of the global skill set:

| Command      | Use                                            |
| ------------ | ---------------------------------------------- |
| `/ask`       | Strategic / architectural questions.           |
| `/search`    | "Where is X?" / cross-file lookups.            |
| `/review`    | Review a branch or PR.                         |
| `/audit`     | Final pre-merge audit pass.                    |
| `/triage`    | New issue or stack-trace triage.               |
| `/loop`      | Recurring or self-paced background work.       |
| `/commit`    | Conventional + signed-off + GPG-signed commit. |
| `/worktrunk` | Worktree maintenance.                          |

For 4+ parallel agents, use the **supervisor pattern** — one `guidelines:supervisor` tracks progress, validates against source, and retries failed sub-agents up to 2× (`CLAUDE_CODE_EXPERIMENTAL_AGENT_TEAMS=1`).

## Reading order for a new session

1. This file.
2. [`GUIDELINES.md`](GUIDELINES.md) — binding rules.
3. [`ARCHITECTURE.md`](ARCHITECTURE.md) — sans-io rationale, driver loop, protocol state machine, schemas, trackers.
4. [`README.md`](README.md) — public-facing usage + parity matrix.
5. The crate you're working in — start at its `lib.rs`.

## Documentation + ADRs

[`docs/`](docs/) — reference documentation, indexed at [`docs/README.md`](docs/README.md).
The load-bearing ones for everyday work:

- Architecture: [`ARCHITECTURE.md`](ARCHITECTURE.md) (Overview section is the 10-minute read), [`memory-limit.md`](docs/memory-limit.md), [`moonpool-engine.md`](docs/moonpool-engine.md).
- Testing + simulation: [`testing.md`](docs/testing.md), [`moonpool-engine.md`](docs/moonpool-engine.md) (engine surface + appendix on TigerBeetle / FDB patterns).
  Moonpool version (observed 2026-12-10): the workspace requires `moonpool-core` and `moonpool-sim` `^0.9.0` and `Cargo.lock` resolves 0.9.0 ([ADR-0160](specs/adr/0160-upgrade-moonpool-to-0-9.md)); `moonpool-sim` 0.9 sets the Rust 1.98 floor ([ADR-0161](specs/adr/0161-raise-msrv-to-rust-1-98.md)).
  The upgrade adopts nothing new from 0.9: `moonpool-walk` (a seeded, coverage-driven random walk over sans-I/O state machines, a candidate for `magnetar-proto`), the compio backend, the local (non-`Send`) provider traits, and the new storage, network and per-process clock fault families stay unused until a change of their own.
  Seed verdicts are stricter and the random stream changed, so a seed recorded against 0.8 does not replay its 0.8 schedule: read the per-crate changelogs ([`moonpool-sim`](https://github.com/PierreZ/moonpool/blob/main/crates/moonpool-sim/CHANGELOG.md), [`moonpool-core`](https://github.com/PierreZ/moonpool/blob/main/crates/moonpool-core/CHANGELOG.md), [`moonpool-walk`](https://github.com/PierreZ/moonpool/blob/main/crates/moonpool-walk/CHANGELOG.md)) and the [fault catalogue](https://pierrez.github.io/moonpool/) before interpreting one.
- Status + roadmap: [`README.md#java-client-parity-matrix`](README.md#java-client-parity-matrix) (canonical parity matrix + engine-by-engine coverage), [`follow-ups.md`](docs/follow-ups.md).
- PIP features + auth: [`pip-features.md`](docs/pip-features.md) (V5 / PIP-466, shadow-topics / PIP-180, replicated-subs / PIP-33, scalable-topics / PIP-460 experimental, Athenz), [`cli.md`](docs/cli.md).

[`specs/adr/`](specs/adr/) — Architecture Decision Records, one binding decision per file.
Index at [`specs/README.md`](specs/README.md).
When you change a load-bearing decision, add the corresponding ADR in **the same** changeset that lands the code, and update the index in [`specs/README.md`](specs/README.md).
Old ADRs flip to `Superseded by ADR-NNNN`; they are never edited in place.

This repo has no production credentials, no broker URLs, no PII; do not add any.
The e2e suite runs against a local container.

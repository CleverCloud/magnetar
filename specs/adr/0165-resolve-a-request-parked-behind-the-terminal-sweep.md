# ADR-0165 — Resolve a request whose waiter parks behind the terminal sweep

- **Status**: Accepted (amends [ADR-0059](0059-terminal-fast-fail-new-ops.md) § 2 and § 3)
- **Date**: 2026-12-17
- **Decider**: Florentin Dubois
- **Tags**: resilience, runtime, sans-io, terminal-exit, issue-953

## Context

[ADR-0055](0055-bit-flip-survivability-model.md) §1 answers every operation pending when a connection's driver exits for good: `Connection::fail_all_pending` records `OpOutcome::Terminal` for it and wakes its waiter.
[ADR-0059](0059-terminal-fast-fail-new-ops.md) refuses a new operation once the engine has latched `no_driver`, through the `fail_if_no_driver` guard at the entry points.
Two windows sit between the two, on both engines:

1. **Between the sweep and the latch.** The driver task runs `fail_all_pending` under the global connection mutex, releases it, and only then stores `no_driver` (ADR-0059 § 2 sets it after the sweep on purpose).
   A request admitted in between passed the guard and is not swept.
2. **Between the guard and the admission.** `fail_if_no_driver` and the admission are two critical sections.
   A caller that reads `no_driver` unset, then admits after the driver swept and latched, is not swept either.

Such a request has no driver left to answer it.
Its waiter parks on the proto waker slab, which nothing wakes again, until the operation deadline fires.

[Issue #953](https://github.com/CleverCloud/magnetar/issues/953) is that case.
The daily Moonpool sweep caught `plain_connection_in_flight_ops_fail_fast_on_terminal_drop` (`crates/magnetar-runtime-moonpool/tests/terminal_exit.rs`) returning `Other("topic lookup exceeded operation_timeout")` after 30 s instead of `PeerClosed`.
`Producer::send` queues its frame eagerly, so the scripted broker can see the `CommandSend` and drop the socket before the concurrent `subscribe` admits its lookup; that lookup then lands behind the sweep.
The test runs over `TokioProviders` on a real socket, so the seed only names the run: the interleaving is the host's.
Driving the window by hand under a paused clock reproduces the exact error on both engines.

The proto state machine already holds the latch that closes both windows.
`fail_all_pending` sets `terminal_admission_reason` under the global mutex before it sweeps, documented as keeping later admissions from entering behind the sweep, but only the consumer close and unsubscribe admissions read it.

Alternatives considered:

- **Latch `no_driver` inside the sweep's critical section and move every guard into the admitting critical section.**
  It closes both windows, but every request entry point of both engines (lookup, partitioned metadata, schema, transaction, topic list, close, seek, …) has to repeat it, and a new one that forgets reopens the hole.
- **Refuse at every proto admission.**
  The same reach inside `magnetar-proto`: about twenty sites register a pending request, each with its own bookkeeping.
- **Resolve where the waiter parks (chosen).**
  Every request waiter of both engines (the client, producer and consumer `RequestFut`s, the Moonpool driver's `LookupRetryFut`) calls `take_outcome` and then `Connection::register_waker` under the global mutex before it returns `Pending`.
  One check there covers all of them.

## Decision

`Connection::register_waker` resolves a request waiter that parks behind the terminal sweep.
When the key is a `PendingOpKey::Request`, no outcome is recorded for it, and `terminal_admission_reason` is set, it removes the request from `pending_requests`, records `OpOutcome::Terminal` with the sweep's reason, and wakes the waker at once.
The future takes that outcome on its next poll, and each engine maps it to `ClientError::PeerClosed` exactly as it maps the sweep's own.

- **Sound.** Only `fail_all_pending` sets the latch, and nothing clears it.
  It runs on a genuinely terminal exit only: a plain driver's exit, a supervisor's give-up, or the user's close.
  No driver will ever answer a request on that connection.
  A supervised reconnect resets and never sweeps, so transparent reconnect is untouched.
- **Atomic.** The latch, the sweep and `register_waker` all run under the global connection mutex.
  A request is either pending when the sweep runs, and the sweep answers it, or its waiter parks after the sweep, and this answers it.
- **`Send` keys are unchanged.** The sweep closes every producer slot (ADR-0059 § 1), so no publish can be admitted behind it.
- **ADR-0059's guards stay.** They refuse a doomed operation before it encodes a frame; this covers the windows they cannot see.

## Consequences

- A subscribe, lookup, partitioned-metadata, transaction or any other request admitted in either window fails with `PeerClosed` at once on both engines, instead of after its operation timeout with a misleading timeout error.
- A request admitted behind the sweep has still encoded its frame into an outbound buffer that no driver will flush.
  Only a request admitted inside one of the two windows can do so, and the buffer dies with the connection.
- `register_waker` is no longer a pure registration for request keys on a terminal connection; it can record an outcome.
  Every caller already takes the outcome first and re-polls on a wake, so none needs to change.

## References

- `crates/magnetar-proto/src/conn.rs` — `Connection::register_waker`, `fail_all_pending`, `terminal_admission_reason`; unit test `request_parked_after_terminal_sweep_resolves_terminal`.
- `crates/magnetar-runtime-tokio/src/client.rs`, `crates/magnetar-runtime-moonpool/src/client.rs` — `subscribe_admitted_behind_the_terminal_sweep_fails_fast`, which runs the driver's sweep by hand, leaves `no_driver` unset and subscribes under a paused clock.
- `crates/magnetar-differential/tests/terminal_sweep_admission_equivalence.rs` — the window on both engines' `ConnectionShared`.
- `crates/magnetar/tests/e2e_terminal_exit.rs` — `e2e_plain_client_subscribes_racing_an_outage_fail_fast` and its `_moonpool` twin: subscribes staggered across an outage against a real broker.
- [ADR-0055](0055-bit-flip-survivability-model.md), [ADR-0059](0059-terminal-fast-fail-new-ops.md), [ADR-0129](0129-bound-and-fast-fail-pip-31-transaction-requests.md), [ADR-0152](0152-retire-the-waiter-of-a-request-whose-future-was-dropped.md).

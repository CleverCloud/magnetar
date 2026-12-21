# ADR-0166 — Classify a send rejected behind the terminal sweep as a peer loss

- **Status**: Accepted (amends [ADR-0059](0059-terminal-fast-fail-new-ops.md) § 3)
- **Date**: 2026-12-21
- **Decider**: Florentin Dubois
- **Tags**: resilience, runtime, sans-io, terminal-exit, issue-956

## Context

[ADR-0059](0059-terminal-fast-fail-new-ops.md) § 1 has `Connection::fail_all_pending` close every producer slot, so a send issued after a terminal drop is rejected with `ProducerError::Closed` instead of registering a doomed publish.
§ 3 has each engine map that rejection to `ClientError::PeerClosed` only once its `no_driver` latch is set, and to the user-close `ClientError::Closed` otherwise.
§ 2 sets the latch after the sweep, and the sweep wakes the in-flight sends from inside its own critical section.

So a caller whose in-flight send was just answered with `PeerClosed` can send again before the driver task stores the latch.
That send is rejected by the slot the sweep closed, the latch reads unset, and the caller gets `Closed`, the outcome ADR-0059 reserves for a close the caller asked for.
`Producer::is_terminal` reads the same latch and still reports `false` in that instant.

[Issue #956](https://github.com/CleverCloud/magnetar/issues/956) is that case.
The daily Moonpool sweep caught `new_ops_after_terminal_drop_fail_fast` (`crates/magnetar-runtime-moonpool/tests/terminal_exit.rs`) failing with "post-terminal send must fast-fail with PeerClosed, got Err(Closed)".
The test awaits the in-flight send and then sends again on a two-worker runtime, so the second send can run on the other worker between the sweep and the latch.
It runs over `TokioProviders` on a real socket, so the seed only names the run: the interleaving is the host's.
The Tokio engine maps the rejection the same way and has the same window.
Running the sweep by hand and leaving the latch unset reproduces it on both engines.

[ADR-0165](0165-resolve-a-request-parked-behind-the-terminal-sweep.md) closed the same window for requests and noted that no publish can be admitted behind the sweep.
That still holds: the send is rejected, never parked.
Only its classification depends on the latch.

Alternatives considered:

- **Latch `no_driver` before the sweep, or inside its critical section.**
  The sweep wakes the in-flight sends while it runs, so the latch would have to precede it, and ADR-0059 § 2 orders it after the sweep on purpose: a fresh operation that sees the latch must find the slots closed and the outcomes in place.
- **Read the connection's `terminal_admission_reason` when a send is rejected.**
  That takes the global connection mutex on the producer send path, which ADR-0038 and ADR-0059 § 1 keep to the per-slot mutex, and it reads whichever connection the producer is bound to at that moment rather than the one that closed the slot.
- **Fix the test alone by waiting for the latch, as `txn_ops_after_terminal_drop_fail_fast` does.**
  It would hide a classification an application sees: the in-flight send fails with `PeerClosed` and the next one with `Closed`, which reads as "I closed it" when the connection died under it.
- **Mark the slot from the sweep (chosen).**
  The sweep already takes each slot's mutex to close it; the same acquisition can record why.

## Decision

`ProducerState` gains `closed_by_terminal_sweep`, set by `Connection::fail_all_pending` in the same per-slot critical section that sets `closed`, and never cleared.
`ProducerSlot::closed_by_terminal_sweep` reads it under the slot mutex.

Both engines treat a slot the sweep closed exactly like a latched connection:

- the shared send-rejection mapping (`rejected_send_error`, used by the fast path and the memory-reserving path) returns `ClientError::PeerClosed` when `no_driver` is latched **or** the slot is marked; a broker-terminal slot keeps its typed `Terminated` failure first, and a slot only the user closed keeps `Closed`;
- `Producer::is_terminal` is `true` when the slot is marked, as well as on a typed terminal failure or a latched connection.

- **Sound.** Only `fail_all_pending` sets the marker, and it runs on a genuinely terminal exit only: a plain driver's exit, a supervisor's give-up, or the user's close of the client.
  A supervised reconnect resets and never sweeps, so transparent reconnect is untouched.
- **Atomic with the rejection.** The marker and `closed` are written under one slot-mutex acquisition, so a send rejected for `closed` by the sweep always sees the marker.
- **Only the sweep's own closes.** A producer the user closed is not marked: the sweep answers a close still pending and drops that slot before it closes the others, and an acknowledged close dropped it earlier.
- **Lock order unchanged.** The marker rides the sweep's existing global-then-slot acquisition; the send path reads only the slot mutex (ADR-0038).

## Consequences

- A send issued between the sweep and the latch fails with `PeerClosed` on both engines, like the in-flight send the sweep answered and like every send after the latch.
- `Producer::is_terminal` is `true` as soon as the sweep has closed the slot, without waiting for the driver task to store the latch.
- `Producer::is_closed` and `Producer::state` are unchanged: a swept slot still reads closed, and `HandleState::Closed`.
- A producer the user closed carries no marker and keeps the latch-based mapping of ADR-0059: `Closed` before the latch, `PeerClosed` after it.
  That residual concerns only a handle its user already closed, and is unchanged by this decision.

## References

- `crates/magnetar-proto/src/producer.rs` — `ProducerState::closed_by_terminal_sweep`, `ProducerSlot::closed_by_terminal_sweep`.
- `crates/magnetar-proto/src/conn.rs` — `Connection::fail_all_pending`; unit test `terminal_sweep_marks_the_producer_slots_it_closes`.
- `crates/magnetar-runtime-tokio/src/producer.rs`, `crates/magnetar-runtime-moonpool/src/producer.rs` — `rejected_send_error`, `Producer::is_terminal`; unit test `send_rejected_behind_the_terminal_sweep_is_peer_closed`, which runs the sweep by hand, leaves `no_driver` unset and sends again.
- `crates/magnetar-differential/tests/terminal_sweep_send_equivalence.rs` — the window on both engines, through the fast path and the memory-reserving path, before and after the latch.
- `crates/magnetar/tests/e2e_terminal_exit.rs` — `e2e_plain_client_sends_racing_an_outage_are_peer_closed` and its `_moonpool` twin: sends back to back across an outage against a real broker.
- [ADR-0038](0038-split-connection-mutex.md), [ADR-0055](0055-bit-flip-survivability-model.md), [ADR-0059](0059-terminal-fast-fail-new-ops.md), [ADR-0165](0165-resolve-a-request-parked-behind-the-terminal-sweep.md).

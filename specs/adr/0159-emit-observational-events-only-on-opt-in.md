# ADR-0159 — Emit observational connection events only when the caller opts in

- **Status**: Accepted
- **Date**: 2026-12-10
- **Decider**: Florentin Dubois
- **Tags**: proto, memory, events, sans-io, issue-942

## Context

[Issue #942](https://github.com/CleverCloud/magnetar/issues/942): on a long-lived consumer, live heap grows with every received message for hours, then plateaus at tens of MB per consumer connection, and is freed only on reconnect.

The mechanism, verified at `bc67d3c7`:

- `Connection` queues seven _observational_ `ConnectionEvent` variants through `push_observational_event`: `Message` and `MessageReceivedFromShadow` (one clone of every delivered `IncomingMessage`), `SendReceipt`, `SendError`, `AckResponse`, `PartitionedMetadataResponse`, and a terminal (`Connect` / `Failed`) `LookupResponse`.
  Each one is queued _after_ its operation has been settled through its own state: a message is taken with `pop_message`, and every operation outcome is recorded for `take_outcome` and its waker woken.
- No runtime code drains them.
  The tokio engine takes events only through `poll_event_if` filters that never match these variants (`ConnectedFut` and `EventWaitFut` in `crates/magnetar-runtime-tokio/src/client.rs`, and the allow-list of `handle_pending_events` in `crates/magnetar-runtime-tokio/src/driver.rs`).
  The moonpool engine does the same (`handle_pending_events` in `crates/magnetar-runtime-moonpool/src/driver.rs`, `ProducerReadyFut` in `producer.rs`, `SubscribeAckedFut` in `consumer.rs`).
  Every other `poll_event` call in the two engines, the façade, `magnetar-fakes` and `magnetarctl` is inside `#[cfg(test)]`.
  The differential `EventStream` is built from the public runtime API (`receive`, send and ACK results), not from `Connection` events.
  The only readers are tests, and callers that reach the sans-io connection through `Client::shared()` (public on the runtime clients, `#[doc(hidden)]` on the façade).
- [PR #415](https://github.com/CleverCloud/magnetar/pull/415) (issue #413) bounded the queue at `EVENT_QUEUE_OBSERVATIONAL_CAP = 4096` by dropping _new_ observational events once it is full.
  That turned an unbounded leak into a bounded but permanent one: the first 4096 events stay queued until the session reset clears the queue on reconnect.
- A queued `Message` clone keeps its payload `Bytes` alive, and the payload is a zero-copy slice of the frame cut from the read buffer.
  The driver splits every read off one 64 KiB block (`read_buf.split()` leaves `read_buf` holding the _same_ block's unused tail, not a fresh allocation, contrary to the comment the tokio driver carried), so a retained message pins its whole block.
  The issue measured about 3.7 KB of live heap per 1.5 KB message on loopback and 15-19 KB over a real network, so up to 65-80 MB per consumer connection at the plateau.
  With the cap patched to `0`, live heap stays flat.

PR #415 and PR #423 both named "emit these events only when someone listens" as the follow-up.

Alternatives considered:

1. **Opt-in on the proto `Connection`, default off** (chosen).
2. **Keep the proto default on, and have each engine turn it off.**
   Every construction path would then have to remember to switch it off: `ConnectionShared::new` of both engines, the façade builder, every supervised re-dial, and the public `Client::from_socket` / `Client::connect` with a caller-built `ConnectionConfig`.
   Any path that forgets leaks again, and the default would describe a configuration no production connection uses.
3. **Have the tokio driver discard them right after `handle_bytes_owned`.**
   It keeps the per-message clone and the allocation, adds a scan of the queue under the connection lock on every read, and has to be repeated in the moonpool driver to keep the engines equivalent.
4. **Queue smaller events** (a handle and message id instead of the `IncomingMessage`, or a `Bytes::copy_from_slice` copy).
   It fixes the read-buffer pinning but keeps a queue of up to 4096 events per connection that nothing reads, and changes the shape of a public enum variant.
5. **A sliding window** (drop the oldest instead of the newest).
   Still up to 4096 retained events per connection, and still pure cost for the engines.

## Decision

Observational events are emitted only when the caller opts in.

- `ConnectionConfig` gains `pub emit_observational_events: bool`, **default `false`**.
- `push_observational_event` returns without queuing or counting when the knob is off.
  `deliver_to_consumer` reads the knob before it builds the per-message events, so with the knob off no `IncomingMessage` is cloned at all.
- Delivery and outcomes are unchanged either way: the message is still taken with `pop_message`, every outcome is still recorded for `take_outcome` and its waker still woken, before the event would be queued.
- Driver-facing events are unchanged: lookup redirects, lifecycle (`Connected`, `ProducerReady`, `SubscribeAcked`, …), auth challenges, watchers, markers, migrations and stall reports are queued whatever the knob says.
- With the knob on, `EVENT_QUEUE_OBSERVATIONAL_CAP` stays as the backstop it was: past the cap a new observational event is dropped and counted.
- `dropped_observational_events()` counts only events dropped at the cap while the knob is on.
  An event that is never emitted is not a drop, so a default connection always reports `0`, and a nonzero value keeps its meaning: an opted-in caller is not draining.
- Neither engine and neither façade sets the knob, so every production connection — tokio or moonpool, initial dial or re-dial — queues none of these events.
  The two engines stay behaviourally identical.
- Tests and harnesses that observe these events set `emit_observational_events: true` in the `ConnectionConfig` they build (or on the connection's config in proto unit tests).
- The misleading read-buffer comment in the tokio driver is corrected, and the moonpool driver carries the same explanation.
  The read-buffer strategy itself is unchanged: a message the application keeps alive still pins its read block.

## Consequences

- A long-lived consumer or producer connection no longer accumulates up to 4096 events, nor the read blocks their messages slice, until the next reconnect.
  The per-message `IncomingMessage` clone and the event push are gone from the receive hot path.
- **Behaviour change for direct sans-io callers.**
  A caller that drives `Connection` itself, or reads `Client::shared().inner` of a runtime client, and relied on `poll_event` yielding `Message`, `SendReceipt`, `AckResponse` and the other observational variants by default must now set `emit_observational_events: true`.
  The events were already lossy past the cap, so nothing could rely on them for delivery or completion.
- Adding a public field to `ConnectionConfig` breaks a caller that builds it with a struct literal without `..Default::default()`, as every earlier field addition did.
- The PIP-180 shadow classification (`MessageReceivedFromShadow`) is observable only with the knob on, as it was in practice before: no runtime consumer read it.
  `subscribe_shadow_aware` still primes the consumer's shadow metadata.
- A message the application holds still pins the read block it was sliced from.
  Copying small payloads out of the read buffer, or giving the next read a fresh block once a slice escapes, stays a possible follow-up; the right trade-off needs a measurement, since one 64 KiB block per read would cost more memory for a sparse consumer, not less.
- Some events outside the observational set are also pushed with a bare `push_back` and never drained: `TxnResponse` (ADR-0138 records it), `GetSchemaResponse` (uncapped, carrying the fetched schema bytes), lifecycle events emitted with no waiter parked such as `ProducerReady` on an ADR-0157 in-place re-attach, and the rarer `TopicListSnapshot` and `ReachedEndOfTopic`.
  None of them carries a message payload or pins a read block, so they are out of this decision's scope and stay a follow-up (`docs/follow-ups.md` §38).

## References

- `crates/magnetar-proto/src/conn_types.rs` — `ConnectionConfig::emit_observational_events`.
- `crates/magnetar-proto/src/conn.rs` — `push_observational_event`, `deliver_to_consumer`, `EVENT_QUEUE_OBSERVATIONAL_CAP`, `dropped_observational_events`, test `observational_events_are_off_by_default_and_nothing_is_retained`.
- `crates/magnetar-runtime-tokio/tests/observational_event_retention.rs`, `crates/magnetar-runtime-moonpool/tests/observational_event_retention.rs` — the real driver loop past the cap retains nothing.
- `crates/magnetar-differential/tests/observational_event_retention_equivalence.rs` — both engines, same `EventStream`, nothing retained.
- `crates/magnetar/tests/e2e_ack_event_cap.rs` — real broker: a default connection retains nothing; an opted-in one keeps the bounded cap.
- `crates/magnetar-runtime-tokio/src/driver.rs`, `crates/magnetar-runtime-moonpool/src/driver.rs` — corrected read-buffer comment.
- Issues #413, #423, #942; PR #415.
- [ADR-0003](0003-no-channels-rule.md), [ADR-0004](0004-sans-io-protocol-core.md), [ADR-0024](0024-cross-runtime-test-and-coverage-policy.md), [ADR-0040](0040-vectored-io-transmit-enum.md), [ADR-0138](0138-forget-abandoned-transaction-requests-and-reclaim-unfinishable-coordinator-entries.md).

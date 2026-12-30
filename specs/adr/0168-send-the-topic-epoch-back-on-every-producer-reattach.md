# ADR-0168 — Send the topic epoch back on every producer re-attach

- **Status**: Proposed (amends [ADR-0106](0106-reattach-broker-closed-producer-in-place.md) § Consequences)
- **Date**: 2026-12-27
- **Decider**: Sébastien Brunat
- **Tags**: producer, recovery, sans-io, pip-68, java-parity

## Context

PIP-68 gives a topic an epoch that moves on with each new exclusive producer.
The broker returns it in `CommandProducerSuccess.topic_epoch`, and the vendored `PulsarApi.proto` says of `CommandProducer.topic_epoch` that the client leaves it empty the first time and then always carries the same epoch on the subsequent reconnections.
`AbstractTopic.handleTopicEpochForExclusiveProducer` refuses with `ProducerFenced` a producer whose epoch is older than the topic's, "because a new producer had been present in between", and increments the epoch for a producer that sends none.

`Connection::emit_command_producer` sent `topic_epoch: None` on every open.
[ADR-0106](0106-reattach-broker-closed-producer-in-place.md) § Consequences recorded it, with parity with Java unverified.
Java does send it: `ProducerImpl.connectionOpened` passes its `topicEpoch` field to `Commands.newProducer`, and overwrites that field with the epoch of each success.

Without it the broker takes a stale producer for a new one.
Reproduced against Pulsar 5.0.2 with two `ExclusiveWithFencing` producers: after `topics unload`, the successor opened the topic during the former producer's 2 s retry backoff; the former producer then re-attached, fenced the successor out, and had 149 publishes acknowledged behind the successor's.

Alternatives considered:

- **Terminalize an exclusive producer on any broker close.** An unload would end every exclusive producer, although nobody replaced it. Not Java's behaviour.
- **Re-attach with `Exclusive` once a fencing producer has attached.** The broker would refuse a producer whose own former registration is still there, for example after a dropped connection it has not noticed. Not Java's behaviour.

## Decision

- `ProducerState` gains `topic_epoch: Option<u64>`, `None` until the first attachment.
- The `CommandProducerSuccess` arm overwrites it with the epoch of the success, whatever the access mode, as Java does.
- `emit_command_producer`, the one place that builds `CommandProducer`, sends it. The first open therefore still carries none; the in-place re-attach, the retry leg and the rebuild on a new session all carry the last one.

A stale producer gets `ProducerFenced`, already a terminal failure of an established producer ([ADR-0157](0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md)): its sends fail with `Terminated`, and `TerminalFailure::is_fenced` is `true`.

## Consequences

- An exclusive producer that lost its topic can no longer take it back by re-attaching.
- An exclusive producer that nobody replaced re-attaches as before, at the same topic epoch instead of a new one.
- The broker ignores the epoch of a `Shared` producer.
- **The successor can still be disconnected once.** For `ExclusiveWithFencing`, released brokers up to 5.0.2 close the current producer before they compare the epochs, so the refused re-attach closes the successor too. Apache Pulsar's `branch-5.0` compares them first. The Java client has the same exposure.

## References

- `crates/magnetar-proto/src/producer.rs` — `ProducerState::topic_epoch`.
- `crates/magnetar-proto/src/conn.rs` — `emit_command_producer`, the `ProducerSuccess` arm; unit test `every_reattach_sends_back_the_topic_epoch_of_the_last_success`.
- `crates/magnetar-runtime-tokio/tests/producer_broker_close_reattach.rs`, `crates/magnetar-runtime-moonpool/tests/producer_broker_close_reattach.rs` — `stale_exclusive_producer_is_fenced_on_reattach`.
- `crates/magnetar-differential/tests/broker_close_producer_reattach_equivalence.rs` — the topic epoch on the wire on both engines.
- `crates/magnetar/tests/e2e_producer_partition_unload_reattach.rs` — a stale producer and an unreplaced one against a real broker.
- [ADR-0106](0106-reattach-broker-closed-producer-in-place.md), [ADR-0157](0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md).

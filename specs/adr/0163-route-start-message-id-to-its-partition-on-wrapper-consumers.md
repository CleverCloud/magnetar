# ADR-0163 — Route `start_message_id` to its own partition on the partitioned and multi-topics consumers

- **Status**: Accepted
- **Date**: 2026-12-10
- **Decider**: Florentin Dubois
- **Tags**: facade, partitioned-consumer, multi-topics-consumer, start-message-id, issue-945

## Context

[Issue #945](https://github.com/CleverCloud/magnetar/issues/945), part 1: `ConsumerBuilder::start_message_id` exists, but `PartitionedConsumerBuilder` and `MultiTopicsConsumerBuilder` have no equivalent, so a client resuming from saved cursors on a partitioned topic has to re-implement the partition fan-out (one `client.consumer("<topic>-partition-<n>")` per partition, plus the merged receive) to give each partition its start id.

A message id names its partition (`MessageId::partition`: the broker stamps the partition index on every id it delivers from `<topic>-partition-<n>`, and `-1` on a non-partitioned topic and on the `EARLIEST` / `LATEST` sentinels), but not its topic.
pulsar-rs 6.9.1 sent the one start id to every partition, which positions every other partition at a ledger and entry of a different ledger.
The Java client accepts only `MessageId.earliest` / `MessageId.latest` for a multi-topics reader (`MultiTopicsConsumerImpl.isIllegalMultiTopicsMessageId`) and has no consumer-side `startMessageId`.

The broker honours a `CommandSubscribe.start_message_id` only for a non-durable subscription, when it creates that subscription's cursor (`PersistentTopic.getNonDurableSubscription`, inclusive of the id's entry); a durable subscription starts from its persisted cursor, or from its initial position when new.
On a reconnect the runtime re-sends a consumer's original start id unless its subscription is durable and was already attached (ADR-0096, ADR-0099; `Connection::consumer_reattach_start_message_id`).
The single-topic builder's rustdoc said the id is "only honoured for fresh subscriptions", which overstated it for a new durable subscription.

`PartitionedConsumerBuilder::subscribe` already resolves the partition count and delegates to `MultiTopicsConsumerBuilder` with the explicit `<topic>-partition-<n>` list; `MultiTopicsConsumer::add_topic` (the path a caller drives after `refresh_partitions` reports growth) and the initial subscribe both build each child through the shared `ConsumerTemplate`.

Alternatives considered:

1. **Key every id to a topic and resolve each child by name, in the shared template** (chosen).
   The partitioned builder keys its ids to its base topic; the multi-topics builder exposes the keyed form.
   One rule, applied by the template at every child subscribe, covers the initial fan-out and `add_topic`.
2. **Send the one id to every partition**, as pulsar-rs did.
   Wrong for every partition but one.
3. **Accept only the sentinels on a partitioned topic**, as the Java multi-topics reader does.
   Safe, but it leaves the issue's resume use case to a hand-written fan-out.
4. **A separate per-partition API** (`start_message_ids(Vec<MessageId>)` or `partition_start_message_id(n, id)`).
   The partition is already in the id, so a second index could only disagree with it; calling `start_message_id` once per partition gives the same result.
5. **Ignore an id naming a partition the topic does not have.**
   A silently dropped cursor restarts that partition from its initial position, so the id is rejected instead.

## Decision

- `PartitionedConsumerBuilder::start_message_id(id)` may be called several times.
  - `id.partition >= 0`: only partition `id.partition` subscribes at `id`; for one partition the last call wins.
  - `id.partition < 0` (the sentinels, or an id from a non-partitioned topic): every partition without a partition-specific id subscribes at `id`.
  - A partition with neither keeps the builder's `initial_position`.
  - On a non-partitioned topic (0 partitions), the id (the last one given) is forwarded as-is to the single subscribe.
  - An id naming a partition the topic does not have fails `subscribe()` with `PulsarError::Config` before any partition subscribes.
- `MultiTopicsConsumerBuilder` gains two methods, mirroring the single-topic name for the common case:
  - `start_message_id(id)`: every child with no topic-keyed id; an id naming a partition (`id.partition >= 0`) fails `subscribe()` with `PulsarError::Config`, since it cannot say which topic it belongs to.
  - `topic_start_message_id(topic, id)`: keyed to `topic`, spelled as in `topics(…)`. If `topic` is itself subscribed its child starts at `id` as given; else a partition id reaches `<topic>-partition-<id.partition>` and a sentinel every subscribed `<topic>-partition-<n>`, exactly as on the partitioned builder, which is implemented as this call keyed to its base topic.
    A keyed id that reaches no subscribed topic fails `subscribe()` with `PulsarError::Config` before any child subscribes.
  - Precedence: an exact topic, then a partition id, then a sentinel, then the all-topics id; among equals the last call wins.
- The rule lives in `ConsumerTemplate::start_message_ids` (`StartMessageIds`), resolved per child topic name, so a partition opened later with `add_topic` after the topic grew takes its sentinel (a partition-specific id must name an existing partition at subscribe time).
  The pattern consumer's template carries none.
- Each child is an ordinary consumer whose `SubscribeRequest.start_message_id` is its own resolved id, so its re-subscribe after a reconnect follows the single-topic rule unchanged: a non-durable child sends its id again, a durable child that was attached sends none.
- The rustdoc of the three builders states that the broker honours a start id only for a non-durable subscription; the single-topic builder's "fresh subscriptions" wording is corrected.
- No `magnetar-proto` or runtime change.

## Consequences

- A client resuming a partitioned topic from saved ids calls `start_message_id` once per partition on `client.partitioned_consumer(topic)` and keeps the partition discovery, the merged receive and the auto-update machinery.
- A partitioned consumer given an id from another topic, or one naming a partition the topic lost, now fails to subscribe rather than starting silently elsewhere.
- Within one partition the id behaves exactly as on the single-topic consumer, including inclusivity and the non-durable re-send on reconnect (a reconnecting non-durable child starts again from its original id, ADR-0099).
- Topic names are matched as spelled: a multi-topics key must use the same form as the subscribed topic, and a partitioned builder's partitions are `<topic as given>-partition-<n>`.
- `add_topic` of a partition that did not exist at subscribe time can only take a sentinel or the all-topics id; extending it to ids saved for a future partition would need validation to accept an id it cannot yet route.

## References

- `crates/magnetar/src/consumer_template.rs` — `StartMessageIds` (`for_topic`, `validate`) and `ConsumerTemplate::apply`.
- `crates/magnetar/src/partitioned_consumer.rs` — `PartitionedConsumerBuilder::start_message_id`.
- `crates/magnetar/src/multi_topics.rs` — `MultiTopicsConsumerBuilder::start_message_id` / `topic_start_message_id`.
- `crates/magnetar/src/builders.rs` — `ConsumerBuilder::start_message_id` rustdoc.
- `crates/magnetar-runtime-tokio/tests/partition_start_message_id.rs`, `crates/magnetar-runtime-moonpool/tests/partition_start_message_id.rs` — per-partition children re-send their own id on reconnect.
- `crates/magnetar-differential/tests/facade_partition_start_id_equivalence.rs` — both builders over both engines, first subscribe and re-subscribe.
- `crates/magnetar/tests/e2e_partitioned_start_message_id.rs` — a real broker resumes partition 0 from a saved id while partition 1 keeps its initial position.
- [ADR-0096](0096-reconnect-batch-and-durable-cursor-safety.md), [ADR-0099](0099-nondurable-reattach-cursor-safety.md), [ADR-0162](0162-keep-broker-error-codes-typed-on-engine-generic-facade-paths.md).

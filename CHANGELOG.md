# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- An exclusive producer that re-attaches after a bundle unload or a reconnect now sends back the topic epoch the broker gave it, as the Java client does ([ADR-0168](specs/adr/0168-send-the-topic-epoch-back-on-every-producer-reattach.md)).
  Previously, a producer that another `ExclusiveWithFencing` or `Exclusive` producer had replaced in the meantime could take the topic back, and its publishes were acknowledged; it now fails with `ProducerFenced`.

## [2.4.2] - 2026-12-28

### Fixed

- A `Reader`, a `TableView` and any non-durable `Exclusive` or `Failover` consumer no longer lose messages when they re-attach after a reconnect, a topic unload or a move to another broker ([#958](https://github.com/CleverCloud/magnetar/issues/958), [#959](https://github.com/CleverCloud/magnetar/pull/959), [ADR-0167](specs/adr/0167-resume-a-non-durable-ordered-consumer-behind-its-last-message.md)).
  They used to re-send their original start position, so one that started at the latest message, the default, silently skipped everything published since its last message, and its prefetched messages too.
  They now resume behind the last message handed to the application, or at the target of the last seek, and discard what the broker repeats.
  A consumer that started at the earliest message or at an explicit id therefore no longer reads everything again after a reconnect, and a message waiting for redelivery at that moment is not sent again, as with the Java client.
  Moved to a cluster that holds the topic under lower ledger ids, they read it from its first message, unless they started at the latest one.
  Messages can still be skipped for a non-durable `Shared` or `Key_Shared` consumer that starts at the latest message, for a consumer at the latest message that has not received any message yet or moves to such a cluster, and for a chunked message whose first chunks expire during the outage.
- `start_message_rollback_duration` is sent only until such a consumer has received a message or been moved by a seek.
  The broker applied it again on every re-attach, overriding the position the consumer resumed from.
- Such a consumer no longer receives messages twice after an awaited seek.
  Both engines asked for a redelivery right after re-attaching it, and the broker answered by sending again what it had just sent.
- A send issued just after the driver of a plain connection stopped now fails with `PeerClosed`, on both Tokio and Moonpool.
  It could be reported as `Closed`, as if the application had closed the producer ([#956](https://github.com/CleverCloud/magnetar/issues/956), [#957](https://github.com/CleverCloud/magnetar/pull/957), [ADR-0166](specs/adr/0166-classify-a-send-rejected-behind-the-terminal-sweep-as-peer-closed.md)).

## [2.4.1] - 2026-12-17

### Fixed

- On both Tokio and Moonpool, a request racing with the shutdown of a plain connection now receives the terminal connection error immediately.
  Previously, a request registered just after the driver had failed pending operations could wait until its operation timeout, for example during topic lookup when subscribing ([#953](https://github.com/CleverCloud/magnetar/issues/953), [#955](https://github.com/CleverCloud/magnetar/pull/955)).

## [2.4.0] - 2026-12-11

### Upgrading from 2.3

- The changes below alter public API (a new `PulsarError` variant, the Moonpool 0.9 provider bound, the Rust 1.98 floor), so this release is a minor bump, as 2.3.0 was.
- The façade's `PulsarError` gains a `Broker { code, message }` variant.
  An exhaustive `match` on it needs a new arm.
- `PartitionedProducer::send` / `close` / `flush`, `PulsarClient::partitions_for_topic`, `PartitionedProducerBuilder::create`, `PartitionedConsumerBuilder::subscribe`, `ProducerBuilder::create` and `ConsumerBuilder::subscribe` no longer turn an engine error into a stringified `PulsarError::Other`.
  On the tokio engine they return `PulsarError::Client` (a broker refusal is `ClientError::Broker`, a rejected publish `ClientError::SendRejected`); on the moonpool engine a broker refusal is `PulsarError::Broker`.

### Added

- **`start_message_id` on the partitioned and multi-topics consumers** ([#945](https://github.com/CleverCloud/magnetar/issues/945), [ADR-0163](specs/adr/0163-route-start-message-id-to-its-partition-on-wrapper-consumers.md)).
  `PartitionedConsumerBuilder::start_message_id(id)` sends an id only to the partition it names (`id.partition`), so calling it once per partition resumes each partition from its own saved id; a sentinel (`MessageId::EARLIEST` / `LATEST`) goes to every partition without its own id, and on a non-partitioned topic the id is forwarded as-is.
  `MultiTopicsConsumerBuilder` gains `start_message_id(id)` for every topic and `topic_start_message_id(topic, id)` for one topic or its partitions.
  An id that no subscribed partition or topic would carry fails `subscribe()` with `PulsarError::Config` instead of being dropped.
  Each partition re-sends its own id when it re-subscribes after a reconnect, as a single-topic consumer does; the broker honours a start id only for a non-durable subscription.

### Changed

- **BREAKING for `moonpool`:** `magnetar-runtime-moonpool`, and `magnetar-driver` under its `moonpool` feature, now bound their public provider parameters (`magnetar_runtime_moonpool::Client<P>`, `MoonpoolEngine<P>`, `PulsarClient::from_moonpool_with_providers`) by `moonpool-core` 0.9's `Providers` trait instead of 0.8's ([ADR-0160](specs/adr/0160-upgrade-moonpool-to-0-9.md)).
  Code that passes `moonpool-core` 0.8 providers such as `TokioProviders` must move to 0.9, and a downstream `moonpool_core::Providers` implementation must add 0.9's `System` slot.
  Seeds recorded against Moonpool 0.8 do not replay the same schedule under 0.9.
- **Dependencies and MSRV:** moved `moonpool-core` and `moonpool-sim` 0.8.0→0.9.0 and raised the workspace compiler floor from Rust 1.95 to 1.98, because `moonpool-sim` 0.9.0 calls `Option::map_or_default`, which Rust 1.95 rejects ([ADR-0161](specs/adr/0161-raise-msrv-to-rust-1-98.md)).
  The exact-version MSRV CI job, Clippy policy, and public documentation now state Rust 1.98, and the Clippy rewrites the new floor enables (`map_or_default`, `usize::bit_width`) are applied.
  `Cargo.lock` gains `moonpool-buggify`, `moonpool-tla` and `linkme` through `moonpool-sim`, and loses the transitive `parking_lot` 0.12.
- **The partitioned producer, the partition lookup and the per-partition opens keep the broker's error code** ([#945](https://github.com/CleverCloud/magnetar/issues/945), [ADR-0162](specs/adr/0162-keep-broker-error-codes-typed-on-engine-generic-facade-paths.md)).
  A caller using `client.partitioned_producer(topic)` or `client.partitioned_consumer(topic)` directly can now tell a transient refusal (`ServiceNotReady`, `TooManyRequests`) from a permanent one (`TopicNotFound`, `AuthorizationError`, `TopicTerminatedError`) without parsing a message.
  `PulsarError::server_error_code()` and `server_error()` read the code from every shape on either engine; pass it to `magnetar::proto::is_retryable_broker_error` for the client's own per-operation classification.
  `PulsarError::from_engine_error` (and, with the `moonpool` feature, `from_moonpool`) lifts a runtime error the same way.

### Fixed

- **A scalable-topic `StreamConsumer` on a fixed receive budget no longer parks a segment forever when the budget holds fewer FLOW permits than there are assigned segments** ([#946](https://github.com/CleverCloud/magnetar/issues/946), [ADR-0164](specs/adr/0164-reclaim-idle-flow-permits-and-prioritise-opening-siblings.md)).
  With an explicit `ReceiverBudget::bytes(16 MiB)` (one permit) over two segments, the only permit could go back to the segment that had just received while its sibling was still opening, and the sibling waited in `OpenBlocked(Budget)` with no event and no error.
  A permit left unused for the reclaim delay (1 s by default, backing off up to eight-fold while nothing arrives) while a sibling waits for budget is now reclaimed: its segment drains, closes once its deliveries settle, and reopens at the same position, handing the permit to the waiting sibling.
  A sibling still opening also takes the next permit before the segment served last, for at most one reclaim delay.
  `ReceiverBudget::with_idle_permit_reclaim(delay)` changes the delay (floor 10 ms) and `without_idle_permit_reclaim()` turns both rules off; the default growing budget holds a permit per segment, so neither rule fires on it.
  A holder whose deliveries the application keeps unsettled still blocks a sibling without a permit until it settles them.

## [2.3.0] - 2026-12-10

### Upgrading from 2.2

- The two changes below alter public API and default behaviour, so this release is a minor bump, not a patch: `ConnectionConfig` is not `#[non_exhaustive]`, so the new public field breaks struct-literal construction, and `poll_event` changes its default output.
- `ConnectionConfig` gains a public `emit_observational_events: bool` field (default `false`).
  A `ConnectionConfig` built with a struct literal needs the field or `..Default::default()`.
- A caller that drives `magnetar-proto`'s `Connection` itself, or reads `Client::shared().inner` of a runtime client, no longer gets `ConnectionEvent::Message`, `MessageReceivedFromShadow`, `SendReceipt`, `SendError`, `AckResponse`, `PartitionedMetadataResponse` or a terminal `LookupResponse` from `poll_event` by default.
  Set `emit_observational_events: true` to keep them; they stay bounded by `EVENT_QUEUE_OBSERVATIONAL_CAP`.
  Messages are still taken with `pop_message` / `receive()`, and every operation outcome still resolves its future, either way.

### Fixed

- **A long-lived connection no longer keeps up to 4096 received messages, and the read buffers they slice, alive until it reconnects** ([#942](https://github.com/CleverCloud/magnetar/issues/942), [ADR-0159](specs/adr/0159-emit-observational-events-only-on-opt-in.md)).
  Every delivered message was cloned into the connection's event queue as an observational `ConnectionEvent::Message`, and every send receipt, ACK response, partition-metadata response and terminal lookup queued an event too, but neither runtime engine ever drains those events.
  Under the cap #415 added, the first 4096 stayed queued until the next reconnect and every later one was dropped; each queued message pinned its payload and the 64 KiB read block the payload is a zero-copy slice of, so a consumer connection's live heap grew for hours and plateaued at tens of MB.
  These events are now emitted only when `ConnectionConfig::emit_observational_events` is set, which no engine does, and the per-message clone is skipped entirely when it is off.
  `dropped_observational_events()` counts only drops at the cap of an opted-in connection, so it stays `0` by default.
  The tokio driver's comment claiming `read_buf.split()` leaves a fresh allocation is corrected in the tokio driver; the moonpool driver gains the same explanation. A message the application holds still pins its read block (`docs/follow-ups.md` §38).
- **`serde` 1.0.229 → 1.0.230 and `serde_json` 1.0.154 → 1.0.157** in `Cargo.lock`: serde 1.0.229 is yanked and serde_json 1.0.154 is affected by RUSTSEC-2026-0649, RUSTSEC-2026-0650 and RUSTSEC-2026-0659, which `cargo deny` reports.

## [2.2.1] - 2026-12-05

### Changed

- **A broker close that names a new owner now logs at `WARN` instead of `DEBUG` when an established consumer is re-subscribed in place** ([#936](https://github.com/CleverCloud/magnetar/issues/936), [ADR-0158](specs/adr/0158-bound-a-pending-consumer-subscribe-by-operation-timeout.md)).
  The log line carries the consumer handle, topic, subscription, request id and the assigned URL, so an Extensible-Load-Manager unload leaves a trace.
  The routine URL-less same-broker close keeps its `DEBUG`, and a close whose in-place re-subscribe is refused now logs a `DEBUG` of its own.
  A log-level change only: no behaviour or public API changes.

### Fixed

- **An established consumer whose re-subscribe the broker never answers no longer stays silent for the life of the connection** ([#936](https://github.com/CleverCloud/magnetar/issues/936), [ADR-0158](specs/adr/0158-bound-a-pending-consumer-subscribe-by-operation-timeout.md)).
  A `CommandSubscribe` sent to re-attach a consumer that had attached before (a `CommandCloseConsumer` naming an assigned broker, as an Extensible-Load-Manager unload sends, a same-broker close, a reconnect rebuild, a retry or the re-subscribe that follows a seek) had no deadline.
  If the broker never answered it, `receive()` waited forever with no error and every later broker close left the consumer detached, until the transport dropped.
  The request now expires `operation_timeout` after the first connection tick that follows its emit, on the injected clock, and goes through the same re-attach policy as a `CommandError`: one more retry leg and a `SubscribeFailedTransient`, and a terminal `Terminated` only under the opt-in `established_reattach_limit` (or for a scalable `segment://` child, which keeps its bounded retry budget).
  A reply that arrives for an expired request is ignored.
  An expiry logs at `DEBUG`: the retry leg that follows owns the `WARN`, once on the first failure, on every power-of-two attempt and on every change of broker code, so a broker that stays silent does not add a `WARN` per consumer per `operation_timeout`.
  A first subscribe is unchanged: the client's open loop already bounds it.
  One re-attach stays unbounded: the connection-owned post-seek re-subscribe (a forgotten seek, or a rejected or timed-out seek that found the consumer torn down) of a zero-queue consumer, which is tracked in `docs/follow-ups.md` §35.
  No public API changed: the fix adds only private items to `magnetar-proto` and updates documentation on two public items (`ConnectionConfig::operation_timeout` and `ReattachFailureSource::OpenTimeout`), so it is a patch release.
- **`pin-project-lite` 0.2.18 → 0.2.19** in both tracked lockfiles: 0.2.18 is yanked, which `cargo deny` reports and a `--locked` install resolves with a warning.

## [2.2.0] - 2026-12-02

### Upgrading from 2.1

- `ClientError` of `magnetar-runtime-tokio` and of `magnetar-runtime-moonpool`, and the façade's `PulsarError`, gain a `Terminated(TerminalFailure)` variant.
  An exhaustive `match` on any of them needs a new arm.
- `OperationRetryConfig::max_retries` no longer bounds a producer or consumer that has attached once; it keeps bounding first creates and subscribes, lookups and partition metadata.
  To keep a bound on re-attaching handles, set `ClientBuilder::established_reattach_limit(n)` (or `Client::with_established_reattach_limit(Some(n))` on a runtime client).
- A send or receive on a handle the broker terminally failed now returns `ClientError::Terminated` / `PulsarError::Terminated` instead of `ClientError::Protocol`, `ClientError::Other`, `ClientError::PeerClosed`, `ClientError::Closed` or a stringified `PulsarError::Other`.
  Match the typed `TerminalFailure` (`kind`, `code`, `message`) instead of the error text.
  A connection-level failure (a driver exit or a supervisor give-up) still returns `PeerClosed` on send and `Closed` on receive.
- A send on a clone of a producer the user closed now returns `ClientError::Closed` on both engines, instead of `ClientError::Protocol(InvariantViolation)` on tokio and `ClientError::Other` on moonpool.
- Producer and consumer ids on the wire come from one client-wide sequence, so ids on pool connections are no longer per-connection.

### Added

- **`HandleState` and typed terminal failures** ([ADR-0157](specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md)).
  `Producer::state()`, `Consumer::state()`, `TypedProducer::state()`, `PartitionedProducer::partition_states()` and `MultiTopicsConsumer::child_states()` / `PatternConsumer::child_states()` report `Ready`, `Reattaching { attempts, last_error }`, `Terminated(TerminalFailure)` or `Closed`.
  `terminal_failure()` and `is_terminal()` on the producers, and `terminal_failure()` on the consumers, return the broker's refusal as a `TerminalFailure` of kind `TopicNotFound`, `TopicTerminated`, `ProducerFenced`, `ReattachLimitExceeded` or `Rejected`.
  A producer's `is_terminal()` is also `true` when its connection is gone for good with no driver left to reconnect it; `terminal_failure()` is then `None` and sends return `PeerClosed`.
  `ProducerApi` and `ConsumerApi` gain these as provided methods, so external implementors need no change.
  `TerminalFailure`, `TerminalFailureKind` and `HandleState` are re-exported from `magnetar`.
- **`ClientBuilder::established_reattach_limit(u32)`** and `Client::with_established_reattach_limit(Option<u32>)` on both runtime clients bound how many failed re-attaches an established handle survives; the default is unbounded.

### Changed

- **An established producer or consumer re-attaches until it is closed, as in the Java client** ([ADR-0157](specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md), [#935](https://github.com/CleverCloud/magnetar/issues/935)).
  Only `TopicNotFound` (and, for a producer, `TopicTerminatedError` or `ProducerFenced`) or the opt-in limit ends it; every other refusal, including `ServiceNotReady`, authorization errors and `IncompatibleSchema`, is retried.
  Pending sends keep queueing and fail only on their own `send_timeout`.
  Scalable `segment://` children keep the bounded `max_retries` policy, because their controller re-assigns them.
- **An established handle follows its topic to the owning broker.** Each retry resolves the owner through an authoritative lookup with redirect chase, and a handle whose owner is another broker is re-homed to that broker's connection with its id, its queued and in-flight sends, its receive queue and its waiters.
  A close that names an assigned broker URL makes the first retry immediate.
  `is_connected()` keeps describing the shared connection; use `is_ready()` or `state()` for one handle.
- Re-attach failures log at WARN on the first failure, every power of two and every change of error code (DEBUG otherwise), with `attempts` and `next_delay_ms`; a re-home logs one INFO naming the old and new broker.

### Fixed

- **Established producers and consumers no longer die after a bundle unload** ([#935](https://github.com/CleverCloud/magnetar/issues/935)).
  An unloaded bundle terminalized every established handle after `max_retries` refused re-attaches (about 50 s with the default policy), after which every send failed with `send: producer rejected send` and the application had to rebuild the producer; a bundle moved to another broker was retried against the old owner until then.
- A retry-leg lookup that ended in an unexpected outcome (such as a connection reset mid-lookup) no longer strands the handle without any further retry.
- A `CommandCloseConsumer` naming an assigned broker URL no longer leaves an established consumer detached for good: it resubscribes in place, as a close without a URL already did.

## [2.1.0] - 2026-11-24

### Upgrading from 2.0

- External implementations of `ConsumerApi` must implement `is_terminal`.
  Implementations of `SubscribeApi` or `CreateProducerApi` must also implement the new `BackgroundApi` supertrait.
- External implementations of `BrokerMetadataApi` must implement both deadline-based watcher methods and accept a watcher ID in `poll_topic_list_change`.
  Code that destructures topic-list events or outcomes must account for the watcher ID.
  For ongoing runtime deltas, register a watcher with `watch_topic_list`.
  `PulsarClient::topic_list_snapshot` now closes its watcher after returning the snapshot.
- Struct literals for `SubscribeRequest`, `StreamConsumerOptions` or `SegmentConsumerOptions` must initialize `max_uncompressed_message_size`.
  Builders and `Default` supply the 5 MiB default.

### Added

- `ConsumerBuilder::max_uncompressed_message_size(bytes)` sets the per-consumer decompressed-payload ceiling, defaulting to 5 MiB independently of the wire-frame limit.
  The option is also available on reader and V5 consumer builders.
  Bounded codec output and the aggregate batch-memory budget still apply.
  Uncompressed payloads retain the normal wire-frame limit.
  See [#914](https://github.com/CleverCloud/magnetar/pull/914).
- **`Consumer::is_terminal()` on both runtime consumers, surfaced as `ConsumerApi::is_terminal()`, and `WrapperReceiver::is_terminal()`** ([ADR-0130](specs/adr/0130-tell-a-terminal-receive-error-from-a-message-error-in-push-delivery.md)).
  `Consumer::is_terminal()` evaluates the gate `receive()` itself resolves `Err(Closed)` on, which is broader than `is_closed()`: a per-handle terminal subscribe failure never sets `closed`.
  `ConsumerApi::is_terminal` is a required method of that trait, so an external implementor must add it.
  `WrapperReceiver::is_terminal` has a default of `false`; an implementation whose `wrapper_receive` can fail for good must override it.
- **`BackgroundApi`, a supertrait of `SubscribeApi` and `CreateProducerApi`** ([ADR-0139](specs/adr/0139-spawn-and-pace-facade-helper-tasks-through-the-clients-providers.md)).
  It gives each runtime client the two `#[doc(hidden)]` methods the façade starts its helper tasks with, `spawn_background` and `background_sleeper`, and is implemented for the Tokio client and for the Moonpool `Client<P>` for every `P`.
  It is a required supertrait, so an external implementor of `SubscribeApi` or `CreateProducerApi` must add it.
- **`PatternConsumerBuilder::subscribe_with_listener_and_consumer()`, a listener terminal that returns the `PatternConsumer` next to the `MessageListenerHandle`** ([ADR-0140](specs/adr/0140-return-the-pattern-consumer-next-to-its-listener-handle.md), a proposal for the maintainers to arbitrate).
  `subscribe_with_listener()` builds the consumer inside the call, moves it into the poller and returns the handle alone, and discovery after the first snapshot is driven only by `PatternConsumer::update` (directly or through `start_auto_reconcile`), which its caller holds nothing to call on: a pattern push consumer built through the builder stayed on the topics matched at subscribe.
  The new terminal hands a clone to the poller and returns the consumer itself, so a topic created after subscribe reaches the listener once the caller's `update` on that consumer has subscribed it.
  Discovery stays caller-driven: nothing reconciles on its own.
  The caller must not call `receive()` on the returned consumer while the handle is live, and closes the handle before the consumer, because `PatternConsumer::close` closes nothing while the poller's clone is alive.
  `subscribe_with_listener()` keeps its signature and its behaviour.
  The ADR records the two alternatives the arbitration can still pick: an auto-reconcile interval started inside the terminal, and a documentation-only correction.

### Changed

- Raised the workspace dependency floors to `clap` 4.6.9 and `anyhow` 1.0.105.
  The fuzz workspace now requires `bytes` 1.12.2 and `prost` 0.14.6.
  The workspace and fuzz lockfiles were refreshed.

- **PIP-145 topic-list deltas are addressed to their watcher: `Client::poll_topic_list_change` and `BrokerMetadataApi::poll_topic_list_change` take a `watcher_id`, `TopicListChange` (both runtimes) gains a `watcher_id` field, and the hidden deadline seam `watch_topic_list_with_operation_deadline` / `BrokerMetadataApi::watch_topic_list_with_deadline` resolve to `(watcher_id, topics)`** ([ADR-0132](specs/adr/0132-address-pip-145-topic-list-deltas-to-their-watcher.md)).
  `ConnectionEvent::TopicListChanged` and `OpOutcome::TopicListSnapshot` carry the id too, and `watch_topic_list_with_deadline` no longer has a default body (a default cannot know the id), so an external `BrokerMetadataApi` implementor must add it.
  `Client::watch_topic_list` still registers a persistent watcher, and `Client::next_topic_list_change` can still read events from any watcher.

### Security

- Updated `url` to 2.5.9 to address [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592.html).

### Fixed

- **Long-lived connections reclaim closed handles and abandoned results.**
  Both runtimes release closed producer and consumer slots and discard results whose futures were dropped.
  The protocol bounds observation-only events while continuing to settle operations and deliver events needed by the driver.
  See [#913](https://github.com/CleverCloud/magnetar/pull/913).

- **A seek the broker never answers no longer freezes the consumer for the life of the connection.**
  `Connection::seek` freezes the consumer until the broker's reply lifts it, and `handle_timeout` bounded a pending ack and a pending producer open by a deadline but not a seek.
  A reply that never came (a lost `CommandSuccess`/`CommandError`, or a broker that tore the consumer down mid-seek and went quiet) therefore left the consumer dropping every delivery, granting no flow, invisible to the stall watchdog and refused every re-attach, and parked the `seek_*` future forever, whether the future was still awaited or had been dropped.
  A pending seek now has the connection's `operation_timeout` as its deadline (`poll_timeout` arms it, `handle_timeout` sweeps it) and its expiry is a rejection the broker never sent: the awaiting future fails with `ClientError::Broker { code: -1, message: "seek timeout" }`, and the rejected-seek recovery restores the queue and flow window, delivers the dispatches held meanwhile, or re-attaches a consumer the broker had closed.
  The deadline runs from the instant the runtime issued the seek (`Connection::seek_at`, a new public entry; `Connection::seek` keeps its signature and falls back to the last decoded frame), because a seek is user-driven and never re-issued, so a baseline up to one keepalive interval old would fail a healthy seek.
  A broker reply that arrives after the expiry is ignored.
  Both engines run the same `Connection` code and behave identically ([ADR-0153](specs/adr/0153-bound-a-pending-seek-by-operation-timeout.md)).

- **A closed or dropped `PatternConsumer`, and a finished `topic_list_snapshot`, no longer leave a PIP-145 topic-list watcher behind.**
  Nothing ever sent `CommandWatchTopicListClose`: each `PatternConsumer` and each `PulsarClient::topic_list_snapshot` call left a watcher at the broker and an entry in the connection's registry for the life of the connection, and since ADR-0136 every reconnect registered each of them again.
  The broker pushed a `CommandWatchTopicUpdate` for every matching topic change to each, and both runtimes queued every one on a per-client queue with no bound that only `poll_topic_list_change` and `next_topic_list_change` drain.
  A watcher the broker refused kept its registry entry too, and a snapshot future that was dropped or hit its deadline cancelled the registry entry but not the registration already on the wire.
  `Connection::close_topic_watcher(watcher_id)` now forgets a watcher and stages one `CommandWatchTopicListClose` (nothing for an id it does not track, and nothing for a watcher a reset took down and that has not been registered again); `cancel_request` calls it for a watch still pending, and a refused watch loses its entry without a frame.
  Each runtime's `Client::watch_topic_list_leased_with_operation_deadline` returns a `TopicWatcherLease` that closes the watcher when dropped, from the moment the registration is staged, so an error, a deadline, a dropped future and a reply that landed unread all close it; the persistent `Client::watch_topic_list` keeps its watcher for the life of the connection as before.
  A `PatternConsumer` holds the lease until its last handle is closed or dropped, a failed child subscribe in the builder closes it too, and `topic_list_snapshot` drops it before it returns.
  A `start_auto_reconcile` task holds a clone, so the watcher closes once that task ends or is aborted and the last clone drops.
  The connection already queued a `TopicListChanged` only for a watcher it tracks ([ADR-0132](specs/adr/0132-address-pip-145-topic-list-deltas-to-their-watcher.md)), so the delta queue stops growing once a watcher is closed.
  Both engines run the same `Connection` code and behave identically.
  `BrokerMetadataApi` gains the required method `watch_topic_list_leased_with_deadline`, which an out-of-tree implementor must add, and `topic_list_snapshot` is a one-shot: on the moonpool façade a caller that read its deltas through `runtime_client().next_topic_list_change()` must register its own watcher with the runtime client's `watch_topic_list`.
  Still open: deltas already queued at the close, and the growth of the queue for as long as a live pattern consumer's watcher is registered and nothing drains it, which `subscribe_with_listener` gives its caller no way to do (`subscribe_with_listener_and_consumer` returns the consumer to call `update` on) (`docs/follow-ups.md` §31, [ADR-0156](specs/adr/0156-close-a-topic-list-watcher-with-its-last-user.md)).

- **`Producer::flush()` can no longer miss the wake-up that follows the last receipt.**
  `flush` read the producer's unacknowledged count and only then created the `Notified` it parks on.
  The driver ends every inbound packet with `driver_waker.notify_waiters()`, which stores no permit, so a pulse that landed between the read of a non-zero count and the creation of that `Notified` was lost: a flush that had just read `1` parked with nothing left to acknowledge and stayed pending until the next inbound frame, up to a keep-alive interval.
  Both engines now create the `Notified` before they read the count, so a pulse that follows the read is observed by the first poll.
  The future is deliberately not `enable()`d before the read, because `enable()` takes a stored `notify_one` permit that belongs to the driver, which the early return of a flush with nothing to wait for would otherwise discard.
  Both engines run the same shape and behave identically; no public API changed ([ADR-0155](specs/adr/0155-create-the-flush-notified-before-it-reads-the-unacknowledged-count.md)).

- **A failed or cancelled `republish_dead_letters` no longer strands the dead letters it did not reach.**
  `Consumer::republish_dead_letters` and `republish_dead_letters_with_properties` took the whole dead-letter buffer before their first await, then published and acked the messages one by one.
  The first failing DLQ publish or ack, or a dropped future, discarded the rest of the taken messages: they were in no queue and no unacked tracker, so a retry saw an empty buffer and returned `Ok(0)` while the broker kept every one of them unacked against the consumer, out of the application's reach, until the next reconnect or the close.
  Both engines now keep the taken messages in a guard and put back, at the front of the buffer and in their original order, whatever the call had not republished, the message whose publish failed or was in flight included.
  A message whose publish succeeded is not put back when its ack then fails, and nothing is put back after a session reset, which empties the buffer while the broker redelivers the unacked messages (putting them back would publish each of them to the DLQ twice).
  A publish that was in flight when the future was dropped may still reach the DLQ, so that one message can be republished twice; the pipeline is at-least-once.
  The restored messages are not routed through the dead-letter classification again, so their flow permit is not refunded a second time and `total_msgs_dead_lettered` does not count them twice.
  Both engines run the same `Connection` code and behave identically; `magnetar-proto` gains the public `Connection::restore_dead_letter`, and `drain_dead_letter` and the façade APIs are unchanged ([ADR-0154](specs/adr/0154-put-back-the-dead-letters-a-failed-republish-did-not-reach.md)).

- **A request whose future was dropped no longer leaves an outcome behind.**
  A `Producer::close()` under a `timeout`, a cancelled `get_schema()` or `Consumer::last_message_id()` left the request pending, so the broker's reply was recorded in the connection's `outcomes` map and nothing could ever take it: one permanent entry per cancelled call, kept for the life of the connection.
  The producer's `RequestFut` did not even discard an outcome that had landed just before the drop, and a reply to a last-message-id request that `cancel_request` had retired was recorded all the same.
  The request futures of both engines now hand the request to the connection when they drop (`Connection::abandon_request_waiter`): a pending close is retagged as a forgotten close, so its acknowledgement still fails the sends the producer had in flight, and a schema lookup and a last-message-id request are retired; a pending ack keeps being relinquished (`Connection::abandon_ack`) and a seek stays with its own drop guard.
  The `GetLastMessageIdResponse` arm answers only a request that is still pending.
  A session reset also stopped recording `SessionLost` for a pending producer open and a pending consumer subscribe, which nothing awaits through the outcome slab and which cost two permanent entries per reset.
  Both engines run the same `Connection` code and behave identically; the façade and runtime APIs are unchanged, and `magnetar-proto` gains the public `Connection::abandon_request_waiter` ([ADR-0152](specs/adr/0152-retire-the-waiter-of-a-request-whose-future-was-dropped.md)).

- **A send the client gave up on is no longer written afterwards.**
  A producer stages the frame of each send in its slot until the connection drains it, and the drain is held while the broker has not acknowledged the (re-)attachment: after a broker-initiated `CommandCloseProducer`, which the client re-attaches in place, and during a reconnect rebuild.
  The `send_timeout` sweep removed an expired send's pending op and resolved its caller with `send timeout` but left the frame staged, so the broker's `CommandProducerSuccess` for the re-attach reopened the drain and wrote a message the caller had been told failed; a caller that retried published it twice, under two sequence ids that broker deduplication cannot match.
  A batching producer with no publish delay kept a timed-out message in its batch container in the same way, and the next flush published it.
  The sweep now drops the staged frame of every expired send (every chunk of a chunked send, and a flushed batch frame together with its first member) and discards the unflushed batch container as a unit, as Java does, failing the container's other members with the same send-timeout error; the members of a dropped batch frame that had not expired fail at their own deadline.
  A frame already written to the connection is out of reach and is left to the broker.
  Both engines run the same `Connection` code and behave identically; no public API changed ([ADR-0151](specs/adr/0151-withdraw-what-a-given-up-send-and-a-closed-producer-still-have-staged.md)).

- **A producer's close is no longer followed by its own staged sends.**
  `Connection::close_producer` encoded `CommandCloseProducer` into the connection buffer while the producer's staged `CommandSend` frames stayed in its slot, so the wire carried the close and then the sends; the broker rejects such a send, or closes the whole shared connection, with every producer and consumer on it, when the frame lands after it has removed the producer.
  Sends staged while the drain gate is open are now written ahead of the close, as Java writes a send when it is issued, and are receipted as usual; those staged behind a shut gate, or while an authentication challenge is unanswered, are dropped and fail with the rest when the broker acknowledges the close.
  A `CommandProducerSuccess` answering an open that was sent before the close no longer replays the producer's pending frames and reset snapshots or reopens its drain gate; the reset snapshots are failed there instead, as a rebuild fails them for a producer it does not re-attach.
  Both engines run the same `Connection` code and behave identically; no public API changed ([ADR-0151](specs/adr/0151-withdraw-what-a-given-up-send-and-a-closed-producer-still-have-staged.md)).

- **A closed producer no longer leaves its batch-flush deadline armed in the past.**
  A batching producer with a `batching_max_publish_delay` arms `first_added_at + delay` as soon as its first message sits in the batch, and `Connection::poll_timeout` reports that deadline for every producer slot.
  Closing the producer keeps the unflushed batch in place until the broker acknowledges the close, and `flush_batch` returns at once for a closed producer without clearing `first_added_at`, so once the delay had elapsed `handle_timeout` selected the slot as due and flushed nothing, and `poll_timeout` kept answering the same instant.
  Each driver turned that into a zero sleep, took its timer arm, locked the connection and looped, until the close acknowledgement, a reset or `fail_all_pending` emptied the batch; the broker answers a close only once the producer's earlier publishes are persisted, so the loop lasted as long as that took.
  The delay is opt-in and the loop ends with the close, so the severity is low.
  `ProducerState::next_batch_deadline` now returns `None` for a closed producer, which also makes `batch_deadline_elapsed` false for it, so neither `poll_timeout` nor the `handle_timeout` batch sweep considers a closed producer's batch; an open producer's deadline is unchanged.
  Both engines run the same `Connection` code and behave identically; no public API changed.

- **A transport reset now forgets the raw scalable-topic watches that lived on the dead session.**
  A DAG session, a namespace scalable-topics watch and a TC-assignment watch live at the broker only as long as the TCP connection that carried their subscribe command, and nothing in the client writes that command again (`watch_scalable_topics` sends "a fresh subscribe, not a reconnect resync").
  `Connection::reset()` cleared the events, the outbound buffer and the scalable subscribe requests but kept `scalable_sessions`, `scalable_topic_watches` and `tc_assignment_watches` registered, so after a supervised reconnect `dag_snapshot`, `scalable_resolved_topic_name` and `scalable_topics_snapshot` kept reporting the layout and the topic set of the dead session as if the watch were live, and a later close staged a close frame for an id the new session never opened.
  A watch opened while the connection was `Failed` survived the reset too, although the reset wiped the outbound buffer that held its subscribe frame.
  A parked `next_scalable_event` already ended with `None` on a disconnect, so the effect was on a caller that polls the accessors or was not parked, on the raw surface of a default-off feature.
  `reset()` now clears the three registries; the session and watch id counters are not reset, so an old id is never handed to a new registration, and the owned `StreamConsumer`, which opens its own session under a fresh id after a reconnect, is unaffected.
  Both engines run the same `Connection` code and behave identically; no public API changed ([ADR-0150](specs/adr/0150-forget-the-raw-scalable-registrations-on-a-reset.md)).

- **`close()` and drop no longer hang on a `StreamConsumer` whose replacement DAG watch is waiting for its epoch alignment.**
  When the broker closed the retained DAG watch, the control loop of both runtimes (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) re-resolved it inline and awaited the alignment of the replacement with the controller assignment without racing the aggregate's close.
  If the replacement baseline was at a layout epoch the assignment had not reached, that wait needed an assignment push from the broker, and `close()` itself removes the controller registration that receives it, so the push could never arrive: `close()` joined the control task forever, and a dropped aggregate kept the task, the DAG session and the controller route alive until the physical connection died.
  The alignment now races the aggregate's close, as the reconnect loop's alignment already did, and the control task ends when the aggregate begins closing, which releases the replacement watch.
- **A `StreamConsumer` acknowledgement dropped after the broker confirmed it no longer strands the segment close it started.**
  `execute_acknowledgement` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) commits the model's settlement as soon as the broker confirms the acknowledgement, then ran the follow-up actions inline in the caller's future: completing the acknowledged segments, closing a drained segment (`CloseChild`, a broker round trip) and granting flow.
  A caller that timed out or `select!`ed away while the close was in flight dropped that future with the actions half done: the model child stayed `Closing`, the runtime child stayed registered, its flow grant was lost, and the next resynchronization emitted nothing for a `Closing` child, so the control loop waited for the stuck child until `close()`.
  The follow-up work now runs inline as before, and a caller dropped before it finishes hands the unfinished work to an owned task that `close()` joins, so the close, the child's removal and the flow grants complete.
  A failure of that work, which no caller is left to receive, requests a resynchronization as every other owned action task does.
  The two transactional acknowledgement failure paths that run settled actions after a cancellation share the same guard.
- **A `StreamConsumer` transaction that spans a resynchronization still settles its live acknowledgements when it commits or aborts.**
  `propagate_transaction_outcome` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) removed every retained authority of the transaction from its list and then settled them one by one, returning on the first refusal.
  A resynchronization retires every authority admitted before it, which the model refuses as `InvalidAggregatePhase` while the aggregate is fenced and as `StaleAcknowledgementAuthority` once it reconnected, yet the runtime list outlives the resynchronization, so a retired authority ahead of a live one, or alone while the aggregate was fenced, aborted the propagation.
  The live authorities admitted after the reconnect were dropped unsettled, so their deliveries stayed leased, the children never settled their transactional acknowledgements, no `TransactionOutcome` event was reported, and a retry found an empty list.
  The facade only logs that failure, so `commit_transaction` still returned `Committed`.
  The propagation now skips an authority the model refuses for either of those two reasons, because a retired authority has nothing left to settle, and settles the rest; any other refusal still fails it.
- **A long-lived transactional `StreamConsumer` no longer keeps one outcome record per transaction until it closes.**
  `StreamConsumerInner::transaction_outcome` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) inserted an outcome completion, with its checkpointed work and its notifier, for every transaction the aggregate took part in, and only `close()` and the drop guard ever removed one, so the map grew by one record per `commit_transaction` or `abort_transaction` for the life of the consumer.
  The aggregate now keeps the records of its 1,024 most recently propagated transactions and evicts the oldest first.
  A repeated outcome for a transaction inside that window is still answered from its record, so a duplicate neither propagates again nor repeats the resynchronization an unknown outcome installs; a record whose propagation failed is never evicted, because its checkpoint is what a retry resumes (the facade keeps that transaction's entry for the same reason), so only failures, not transactions, add to what the consumer retains until it closes.
- **A `StreamConsumer` seek abandoned before it was awaited no longer leaves a reply nobody can take in the connection.**
  `execute_actions` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) stages every child seek before it awaits any, and when an earlier seek failed or its caller was dropped it abandoned the seeks it had staged but not yet awaited without cancelling them, so each broker reply was stored as an `OpOutcome` that no one ever takes, one small entry per occurrence for the life of that child connection.
  A staged aggregate seek now cancels its request when it is dropped before it is awaited; once awaited, a dropped seek is handed to the connection as before (ADR-0133), which records no outcome for it.
  An ordinary `Consumer::seek_*` future keeps its previous behaviour, and a cancelled transaction registration already leaves nothing behind (ADR-0129).
- **A segment whose topic ends while a chunk chain is still open completes, so a `StreamConsumer` no longer stalls its descendants.**
  The end of the topic could find the child holding a chunk chain whose remaining chunks never arrive, still charged for the chain's assembly and its continuation permit, and `StreamConsumerModel::observe_terminal` (`magnetar-proto`) gave back only the permit.
  The child's pre-terminal reservation count therefore never reached zero, `complete_segment` failed with `SegmentNotComplete` on every attempt and the runtimes swallowed it, so the segment's descendants stayed blocked behind it, an ownership drain waiting on it never closed, and the chain's budget stayed pinned.
  The end of the topic now abandons every chain the child holds: `observe_terminal` releases each assembly with the permit, and `StreamReceiveState::observe_terminal` drops the chunks those chains retained, which both runtimes call when a child's stream ends.
  The broker sends nothing after the end of the topic and the child hands over every entry it received first, so no chain that could still finish is abandoned.
  The broker reports the end of a topic only once every entry is acknowledged, so this covers a chain whose first chunk a cumulative acknowledgement of a later entry already covered.
  A chain whose first chunk stays unacknowledged, which is what a producer that died mid-message leaves, still keeps the broker from ending the topic and the segment from completing, because nothing expires, abandons or acknowledges it; on a live segment it is held until the child closes or the aggregate resynchronizes, as before.

- **A scalable-topic watch the client itself refuses is now closed at the broker.**
  A DAG session, a namespace scalable-topics watch and a TC-assignment watch each live at the broker until the client sends `CommandScalableTopicClose`, `CommandWatchScalableTopicsClose` or `CommandWatchTcAssignmentsClose` (ADR-0093 § D2 for the DAG session; the upstream `PulsarApi.proto` for the two watches).
  When `Connection` rejected an update because it was unusable (a bodyless update on any of the three, or a forward-epoch DAG layout that failed whole-snapshot validation), it dropped the watch from its registry and queued the `*WatchClosed` event but encoded no close frame, and every later close was a no-op because the watch was already gone.
  The broker kept the watch, and kept pushing on it, for the life of the TCP connection.
  The aggregate's reconnect path re-opens the DAG session through `retry_control_plane_error`, which has no attempt cap and sleeps 100 ms, so a layout that stayed rejectable abandoned one more broker-side session on every pass.
  The rejection arms now stage the matching close frame, through the same encoder as the explicit close, for every rejection except a failure the broker itself reported (`DagError::Broker`, `TopicsWatchError::Broker`, an update carrying `error`), which ended that watch at the broker and needs no close; the events are unchanged.
  Only a non-conformant broker, or a client validator stricter than the broker, sends an unusable update, and `scalable-topics` is default-off, so the severity is low.
  Both engines run the same `Connection` code and behave identically; no public API changed ([ADR-0149](specs/adr/0149-close-a-scalable-topic-watch-the-client-rejects-at-the-broker.md)).

- **A `CommandSendReceipt` is now applied in time bounded by the producer's own in-flight sends, not by a number the broker wrote.**
  The `SendReceipt` arm fanned a batch receipt out by counting `lowest..=highest` one sequence id at a time, with `highest` taken from the broker's `highest_sequence_id` and bounded only by `highest >= lowest` and `highest != u64::MAX` (the Java `-1` sentinel).
  A receipt claiming a range far wider than anything the producer sent kept the thread in that loop for as long as the range was long, with the connection mutex and the producer slot lock both held, so every other operation of the client waited behind it and no timeout or heartbeat could fire on the same thread.
  Only a non-conformant or hostile broker or proxy can send such a frame (TCP guarantees command-frame integrity in production, and the in-repo brokers echo a one-byte range), so the severity is low.
  The arm now walks `ProducerState::pending_sequence_ids_in(lowest, highest)`, the pending sends whose id lies in the range, so the cost is the producer's in-flight count whatever the receipt claims; a genuine batch receipt still resolves every member it names, and an id in the range that is not pending was skipped before as well.
  Both engines run the same `Connection` code and behave identically.
  The new `ProducerState::pending_sequence_ids_in` is crate-private, so no public API changed.

- **`CommandProducerSuccess` no longer moves `Producer::last_sequence_id_published` backwards.**
  `ProducerState::set_initial_sequence_id` stamps the counter with `initial_sequence_id - 1` so the producer reports its resume point until the first receipt, and `apply_receipt` advances it to the highest acknowledged id.
  The `CommandProducerSuccess` arm then overwrote it unconditionally with the broker's `last_sequence_id`, on the first attach and on every re-attach.
  A broker that keeps no deduplication state answers `-1`, so the resume point was gone before the `Producer` handle was returned, and an acknowledged id moved backwards each time the producer re-attached after a reconnect.
  The broker's value now only raises the counter, so a fresh producer still adopts the id a broker with deduplication state persisted for its name, and a resume point or an acknowledged id survives every attach.
  Both engines run the same `Connection` code and behave identically; `ConnectionEvent::ProducerReady::last_sequence_id` still carries the broker's raw value.

- **A `receive()` or `next_active_change()` woken after a sibling already resolved no longer evicts the sibling's new waker.**
  `ConsumerState` parked every in-flight `receive()` on a `Slab<Waker>` and handed the future the raw slab key; a message arrival, a close or a reset drains the whole slab, and `Slab::drain` rewinds its next key to `0`, so the first registration after a drain received key `0` again while every woken future still held the key it was given before.
  `cancel_receive_waker` removed whatever occupied a key, and `ReceiveFut::poll` cancels its stored key on an empty re-poll, after a successful pop and on `Drop`: with two concurrent `receive()` calls on clones of one consumer, a woken future that polled after its sibling had popped the message and started a new `receive()` removed that new waker.
  The next arrival then woke only the evictor, and the sibling's task stayed parked for good (for the life of the consumer, once the evictor stopped receiving) while messages sat in the queue.
  `next_active_change()` parks on the mirrored `active_change_wakers` slab and had the same eviction.
  Both sets are now a `ParkedWakers`, keys from a counter that only moves forward (the rule ADR-0111 gave the client-wide memory waiters), so a drained key is never handed out again and cancelling it, once or twice, removes nothing ([ADR-0148](specs/adr/0148-never-reissue-a-consumer-waker-registration-key.md)).
  Both engines run the same `Connection` code and behave identically; the key is still a `usize`, so `register_consumer_receive_waker`, `cancel_consumer_receive_waker` and their active-change twins keep their signatures.
  `ConsumerState::receive_wakers` and `active_change_wakers`, public fields, change type from `Slab<Waker>` to the new `magnetar_proto::consumer::ParkedWakers`, which keeps `len`, `is_empty` and `drain` and drops the `Slab`-only methods.

- **An `Auto` consumer that has been through a few windows of messages is no longer left unable to refill after its target grows.**
  `adjust_receiver_queue` sized a growth grant as `new_target - granted_permits`, and `granted_permits` is the cumulative grant record: every `maybe_flow` refill adds to it, so after a few windows of pops it exceeds the window the broker holds.
  A growth tick then saturated to a zero delta and emitted no `CommandFlow`, while the target and the refill threshold (`target / 2`) rose anyway.
  Two doublings later the threshold was above the window, `maybe_flow` could never fire again, and the balance stayed at zero with the broker holding no permit; the stall watchdog needs a positive balance and the starvation gate is read only at the two `initial_flow` sites, so nothing rescued it, and once the byte-budget cap was at or below `granted_permits` (the messages consumed since the last reconnect or seek) it was permanent.
  A growth tick now grants the `new_target - previous_target` the target gained, which is the window the broker holds, so the ramp of 100, 200, 400, 800 is unchanged and a consumer that popped four windows first is topped up from 100 to 200 instead of wedging ([ADR-0147](specs/adr/0147-size-auto-growth-against-the-broker-window-and-shrink-it-on-refunds.md)).
  Both engines run the same `Connection` code and behave identically.

- **An `Auto` shrink under memory pressure now brings the broker window down.**
  When the buffered bytes reached the budget the target halved, but the broker window did not: a shrink emitted nothing and `maybe_flow` refunded every popped unit one for one, so only the refill threshold moved and the window stayed at its peak until a reconnect or seek re-seeded it, which left the out-of-memory guard unable to bound the bytes it exists to bound.
  A shrink now records the permits the broker cannot take back as `ConsumerState::window_surplus`; `maybe_flow` retires owed refunds against it instead of granting them, and a growth tick absorbs it before granting, so the window converges to the new target as the application pops and a growth right after a shrink may emit no `CommandFlow` at all.
  A consumer whose target never moves is unaffected, and a broker that dispatches past its window is still repaid in full.
  `window_surplus` is `pub(crate)`; no public API changed ([ADR-0147](specs/adr/0147-size-auto-growth-against-the-broker-window-and-shrink-it-on-refunds.md)).

- **A reset no longer leaves the dropped messages counting toward `Auto`'s out-of-memory guard.**
  `Connection::reset` cleared every consumer's receiver queue and zeroed the permit mirrors but not `queued_bytes`, the counter `flow_stats` reports as `in_flight_bytes`.
  Each transport reset therefore left the bytes of the messages it dropped counted forever, the redelivered copies were added on top, and once the stale total plus the live bytes reached the per-partition budget the guard took its shrink branch on every tick and pinned the target at `min`.
  `reset` now zeroes `queued_bytes` with the queue, as `begin_seek` already did.

- **A cumulative ack now releases every delivery it covers from the ack-timeout and nack trackers.**
  `apply_local_ack_state` removed only the ids a `CommandAck` named, and the trackers had no way to drop a range.
  After `acknowledge_cumulative`, every earlier delivery stayed tracked, and when `ack_timeout` closed (or a nack delay elapsed) the sweep sent a `CommandRedeliverUnacknowledgedMessages` for messages the application had already acknowledged; on an Exclusive or Failover subscription the broker ignores the id list and rewinds, redelivering the in-flight messages above the acknowledged position as duplicates.
  `UnackedMessageTracker::remove_through` and `NegativeAcksTracker::remove_through` now drop every tracked id the horizon covers: each earlier `(ledger, entry)`, and in the horizon's own entry every member for a horizon without a batch index or the members up to and including its index otherwise.
  With `scalable-topics` the complete ids parked beside the nack entries go with them.
  An individual ack still releases only the ids it names, and a transactional cumulative ack releases on commit as before.
  Both engines run the same `Connection` code and behave identically.
  `UnackedMessageTracker::remove_through` and `NegativeAcksTracker::remove_through` are new public methods; nothing existing changed signature.

- **An ack after an empty ack-timeout bucket was reaped now releases its id.**
  `UnackedMessageTracker::poll` removes the buckets whose deadline has passed from the front of its list, which shifts every surviving bucket down, but rebuilt the id-to-bucket index only when something was emitted.
  A bucket reaped empty (every delivery in it acknowledged in its window, the healthy steady state) with an arrival after its deadline and before the timer-driven sweep left the survivor's index pointing one bucket too high, so the ack of that arrival found no bucket, released nothing, and the id was redelivered when its own window closed.
  The index is now rebuilt whenever any bucket was reaped.

- **A `send_timeout` sweep that expires only the oldest sends no longer misroutes the wakers of the sends that survive it.**
  `ProducerState` keeps a `sequence id -> position` index beside its queue of in-flight sends, and `apply_receipt` and `apply_send_error` shift it after every removal.
  `drain_timed_out_sends` popped the front of the queue and dropped only the popped keys, so each survivor's recorded position stayed too high by the number of sends the sweep expired.
  `register_waker` and `clear_waker` address the queue by that position without checking the sequence id, and `Connection::register_waker` skips the connection-wide slab on a `true` return, so a send future polled for the first time, or re-polled, after the sweep parked its waker on the send behind it and overwrote that send's own waker; a `Connection::unregister_waker` call for a survivor cleared the waker of the send behind it the same way.
  The receipt then woke the wrong waker: when the two sends were awaited by different tasks, the victim's task was never woken, so a send that completed stayed pending on a healthy connection, and once the op left the queue no later sweep could find its waker (awaited by one task, it was only a late or spurious wake).
  The sweep now moves every surviving position forward by the number of expired sends, in one pass that is skipped when nothing expired.
  Both engines run the same `Connection` code and behave identically.

- **`Consumer::resume` releases the flow a pause withheld.**
  `pause()` stops the automatic flow refill, so a receive loop that drains the whole window while paused leaves the broker holding zero permits and the client owing it the whole window.
  `resume()` only stored `paused = false` and woke the driver; nothing ran `maybe_flow`, whose only callers are the arrival of a message and a pop.
  The broker has nothing it may dispatch, the stall watchdog skips a consumer with no permits, and a `receive()` parked on the empty queue before the resume is woken by arrivals only, so with a fixed receiver queue the consumer stayed parked until it was closed.
  `Connection::set_paused` now runs `maybe_flow` after storing the flag and stages the `CommandFlow` it returns, and both engines' `Consumer::resume` call it under the connection lock (global → per-slot, as `pending_count` does since ADR-0137) before waking the driver; a pause, a resume with nothing owed and a second resume stage nothing ([ADR-0146](specs/adr/0146-release-the-withheld-flow-when-a-consumer-resumes.md)).
  `Connection::set_paused(handle, false)` is the only observable change in the `magnetar-proto` API: it can now stage an outbound `CommandFlow`.

- **A broker error for a batched send now fails every member of the batch.**
  A batching producer folds its messages into one `CommandSend` carrying the range `[lowest, highest]`, and the broker validates and rejects that frame against its highest sequence id, so a rejection before the entry is persisted (`MetadataError` "Messages must be encrypted", `ChecksumError`, a closed producer's `PersistenceError`) names one member.
  The `SendError` arm resolved only that member: the receipt arm fans out over the range, the error arm had no equivalent, and no receipt ever follows for the others, so each kept its future and its bytes against the client-wide `memory_limit` until `send_timeout` (forever with `send_timeout: None`) and then failed with the synthetic "send timeout" instead of the broker's error.
  A batching producer without encryption on a topic that requires it left N-1 of every N sends hanging that way.
  Each batched `OpSend` now records the lowest sequence id of its frame, and `ProducerState::apply_send_error` fails every pending op that shares it with the broker's code and message and releases their bytes, on both engines ([ADR-0145](specs/adr/0145-fail-every-member-of-a-batch-the-broker-rejects.md)).
  A single or chunked publish still fails alone.
  `magnetar_proto::producer::ProducerState::apply_send_error` now returns a `Vec<(OpSend, i32, String)>` (every removed op, oldest first) instead of an `Option`; the `magnetar` façade is unchanged.

- **The connection no longer keeps a record of every transaction it ever opened.**
  `TxnClient::handle_new_txn_response` registers one `TransactionMetadata` (ids, state, timeout, and the topics and subscriptions registered under the transaction) per `CommandNewTxn`, and a `CommandEndTxnResponse` only rewrote its state to `Committed`, `Aborted` or `Errored`.
  The one remover, `TxnClient::forget`, had no caller outside its unit test, and the `Connection` is built once and reused across every supervised reconnect, so an exactly-once client gained one record per transaction for as long as it ran.
  Nothing reads a record after the transaction has ended: the outcome handed to the caller already carries the final state.
  The `EndTxnResponse` arm now forgets the transaction once the broker has answered its `CommandEndTxn`, whether it committed, aborted or refused it, so `TxnClient::len()` counts only transactions still open, and `Connection::txn_client().transaction(id)` returns `None` once the reply to that transaction's `CommandEndTxn` has been handled.
  Both engines run the same `Connection` code and behave identically.
  A transaction the application never ends, or whose `CommandEndTxn` reply a reset swallowed and that the application never ends again, still keeps its record, since `TxnClient` has no timeout policy; the request and waker entries of a transaction call in flight at a reset are not touched here either.

- **A dropped `commit` no longer lets a following `abort` put a second, conflicting `CommandEndTxn` on the wire.**
  `Connection::end_txn` refuses a second end of a transaction with `TxnError::AlreadyEnding`, but the fence read only the runtime waiter lease.
  Dropping the `Client::end_txn` future releases that lease through `release_end_txn_waiter` and deliberately keeps the request, so the `CommandEndTxn(Commit)` stays in flight and the transaction coordinator still applies it.
  An `end_txn(txn, Abort)` issued after the drop therefore passed the fence, overwrote the transaction's local state with `Aborting` and staged a second `CommandEndTxn` behind the first on the same transaction; the Java client refuses that abort locally.
  The coordinator, not the client, then arbitrated the pair, and the second end could surface to the caller as a broker status error that misdescribes what happened to the transaction.
  `Connection::end_txn` now also refuses the opposite action for as long as the other action's request is unresolved, that is until its outcome is consumed or the request is cancelled, with `AlreadyEnding` naming the action in flight, and leaves the local state at the end in flight.
  The same action still resumes the canonical request id.
  Both engines run the same `Connection` code and behave identically; no public API changed.
  A transaction whose cancelled end was answered but never consumed (a refusal, or a reset's `SessionLost`) refuses the opposite action until the same action is called again and consumes that outcome, the same as for an unanswered one.

- **A topic-list snapshot reply that lands after its caller gave up no longer leaves the topic list behind.**
  `Connection::cancel_request` is what a dropped or timed-out `topic_list_snapshot` (and pattern-subscribe) future calls, and documents that "a late broker reply is ignored".
  The `CommandWatchTopicListSuccess` arm recorded a `TopicListSnapshot` outcome holding the broker's full topic list regardless, nobody was left to take it, and `reset()` does not clear `outcomes`, so each abandoned snapshot that was answered afterwards cost one such outcome for the life of the connection.
  The arm now records the outcome, wakes the waiter and queues the `TopicListSnapshot` event only while the request is still pending as a topic watcher; a reply for any other request id is ignored.
  A late `CommandError` for the same request was already ignored, because the request kind is gone.
  Both engines run the same `Connection` code and behave identically.

- **`Producer::flush` no longer returns `Ok` while sends are still owed a receipt across a reconnect.**
  `Connection::reset()` moves every replayable in-flight publish out of the producer's `pending` queue into the connection's reset snapshot bucket, and they return to `pending` only when the broker acknowledges the producer's re-attachment.
  Both engines' `flush` looped on the live queue alone, so a `flush()` issued in that window — or parked across the socket drop and re-checked after the new `CONNECTED` frame — read zero and resolved `Ok(())` with no send acknowledged; the documented `flush().await` then `close()` (or process exit) recipe could complete while publishes were still unacknowledged.
  `Producer::pending_count` read the same queue and reported `0` for the same sends, and a timed-out `flush_with_timeout` said "0 sends still pending".
  `flush`, `pending_count` and the `flush_with_timeout` message now count the live queue plus the relocated sends through the new `Connection::producer_unacknowledged_count`, in both runtimes, so `flush` resolves only after the replayed sends' receipts.
  `pending_count` and the `flush` probe now take the connection lock, then the slot lock, instead of the slot lock alone (global → per-slot; `Producer::send` is unchanged), and `pending_count` can exceed `ProducerStats::pending_queue_size`, which still reports the live queue.
  A `flush` parked while the `send_timeout` sweep fails its last send is re-checked at the next inbound packet rather than at the sweep, as it already was for the live queue (`docs/follow-ups.md` §32, [ADR-0137](specs/adr/0137-count-the-reset-snapshot-in-producer-flush-and-pending-count.md)).

- **A pattern consumer keeps discovering topics after a reconnect.**
  The broker keeps a PIP-145 topic-list watcher per connection, so it dies with the session, and the new session pushes no `CommandWatchTopicUpdate` until the client sends `CommandWatchTopicList` again.
  `Connection::reset()` replaced the whole watcher registry and the supervisors re-attached only producers and consumers, so after the first supervised reconnect every `PatternConsumer` stopped seeing new or deleted topics, with no error and no log; its existing children kept working, which hid the loss.
  `reset()` now keeps the watchers the broker had acknowledged and `rebuild_consumers()` — which both supervisors already call after the handshake — sends their `CommandWatchTopicList` again with the same watcher id, namespace and pattern and the last topics hash the broker reported, in ascending watcher id order.
  A watcher still awaiting its first reply is not kept: its caller is told `SessionLost`.
  Nobody awaits the re-registration, so its reply is consumed in place (no `OpOutcome`, no event), a refusal is logged with a `warn!` and retried by the next rebuild, and a registration the broker never answered is owed again after the next reset.
  The returned `Vec<RequestId>` of `rebuild_consumers()` is unchanged: it lists the re-subscribed consumers only.
  The topic list the broker returns for the re-registration is not forwarded, so a topic created or deleted while the connection was down is still not reported; and no watcher was deregistered yet, so the ones `topic_list_snapshot` left behind were registered again on every reconnect, which [ADR-0156](specs/adr/0156-close-a-topic-list-watcher-with-its-last-user.md) ends by closing a watcher with its last user (`docs/follow-ups.md` §31, [ADR-0136](specs/adr/0136-register-acknowledged-topic-list-watchers-again-after-a-reconnect.md)).

- **A send relocated by a reconnect no longer hangs when its producer is closed before the rebuild.**
  `Producer::close()` and the last-clone drop guard mark the producer closed and leave its unacknowledged sends pending until the broker acknowledges the close.
  A close issued after `Connection::reset()` had moved the sends into the reset snapshots, and before the rebuild, left the producer out of the rebuild, and `rebuild_producers()` discarded its snapshots without resolving them; the close acknowledgement, which arrives after the rebuild, then found nothing to fail, so each `SendFut` stayed pending until the whole client shut down, and `send_timeout` could not reach it because the send was in no queue and no snapshot.
  `rebuild_producers()` now fails the snapshots of every producer it does not re-attach with `OpOutcome::Terminal` (`producer closed before the send was acknowledged`), releasing their memory reservations as before, so the futures resolve with `PeerClosed`; a close acknowledgement that lands afterwards finds no bucket and drains nothing twice.
  A close still unacknowledged when the session resets already failed its sends in `reset()`, and `Producer::close()` itself still returns `ClientError::Other` for a close that the reset severed ([ADR-0135](specs/adr/0135-fail-the-sends-of-a-producer-closed-across-a-reset-at-the-rebuild.md)).

- **`Client::close()` no longer hangs, and no longer reconnects, when a socket failure or a late handshake frame races it.**
  `Connection::close()` records the user's intent only as the handshake state `Closing`, and the supervised driver's one stop signal is `is_user_closed()`.
  A transport failure while the close was still draining its write queue (a read error, an EOF, a decode error, or the ADR-0083 write deadline against a broker that stopped reading) called `mark_disconnected()`, which turned `Closing` into the redialable `Failed`.
  The supervisor then reconnected, re-attached every producer and consumer and replayed their in-flight publishes, and `close().await` never returned — a zombie session on the broker for the life of the process, since the default `max_attempts` is unbounded.
  A user close is now sticky in `magnetar-proto`: `mark_disconnected()` and the broker's `CommandConnected` and `CommandAuthChallenge` leave `Closing` / `Closed` alone, because an answered challenge moves the connection back to `Connected` just as a late CONNECTED does ([ADR-0134](specs/adr/0134-make-a-user-close-sticky-in-the-connection-state-machine.md)).
  An unsupervised connection is unchanged: it never redialled, and its driver exits as before.

- **A batched receive no longer drops the good messages it already popped when a later member fails.**
  `Consumer::receive_batch` / `receive_batch_with_bytes_cap` take the first message through `receive()` and pop the rest under the connection lock into a local accumulator.
  A member after the first that failed post-processing — decryption under the default `CryptoFailureAction::Fail`, a consumer with no decryptor, an unknown compression code, a decompress error — returned `Err` straight from that loop and dropped the accumulator, so up to `max_messages - 1` good messages were never shown, acked or nacked and stayed unacknowledged at the broker (with the default `ack_timeout` of `None`, until a reconnect), with no indication of which.
  The batch now ends at the failing member and returns the good prefix in `Ok`; the failure is parked on the consumer, shared by every clone, and returned by the next `receive`, `receive_with_timeout` or `receive_batch*` call, ahead of every message still queued, so each failing message still yields exactly one error and arrival order is kept.
  Parking the failure also wakes any `receive()` already parked on the empty queue, in the connection-lock section those futures read the parked failures and register their waker in, so a receive on another clone cannot sleep on a known failure until the next arrival.
  The failing message itself is neither acked nor nacked, as for a failing `receive()`; `CryptoFailureAction::Discard` and `Consume` are unchanged, and a failure of the first message is still returned at once.
  The tokio and moonpool runtimes behave identically, and `magnetar-proto` is untouched (no message is pushed back into its queue, so no flow permit is granted twice).
  `TypedConsumer::receive_batch*` still returns the first schema-decode error of a batch and drops the members of that batch, as documented; only the post-processing failure of the runtime batch is covered here.

- **A `TableView`, or a `PartitionedProducer`, `MultiTopicsConsumer` or `TableView` with `auto_update_partitions_interval`, no longer needs a Tokio runtime under `MoonpoolEngine<SimProviders>`** ([ADR-0139](specs/adr/0139-spawn-and-pace-facade-helper-tasks-through-the-clients-providers.md)).
  The `TableView` drain and the auto-update partition ticker were started with `tokio::spawn` and paced with `tokio::time::interval`, which panic ("there is no reactor running") on the seeded simulation executor and would read the host clock if a runtime were present, outside ADR-0078's provider boundary.
  They are now spawned on the client's own `TaskProvider` and wait on its `TimeProvider` (Tokio's for `TokioEngine`), so the ticker fires on virtual time and replays from the seed.
  Teardown is a cooperative stop on both engines instead of `JoinHandle::abort`: dropping the surface stops its tasks at the next poll, as before, and `TableView::close` still waits for both to end.
  Not changed: the push-delivery pollers and `PatternConsumer::start_auto_reconcile` still spawn with `tokio::spawn`.
- **A session reset no longer leaves the `TxnClient` entries of the ended session's transaction requests behind** ([ADR-0138](specs/adr/0138-forget-abandoned-transaction-requests-and-reclaim-unfinishable-coordinator-entries.md)).
  `Connection::reset` resolved every pending request with `SessionLost` but never touched the embedded `TxnClient`, whose per-request maps and waker slots are emptied only by the matching response, which a dead session never sends.
  Every reconnect therefore left, for the life of the connection, one entry for each `new_txn`, `add_partition_to_txn`, `add_subscription_to_txn` or `end_txn` pending at the reset, and one for each request cancelled earlier on that session, such as one whose operation deadline fired during the outage before the supervisor redialled.
  A reset now retires every per-request entry of the `TxnClient` (`TxnClient::forget_all_requests`).
  Unchanged: an `EndTxn` outcome kept after a reset is still retained for a retried commit or abort, which never reads the `TxnClient` entry; on a live session the late reply of a cancelled request still reaches the `TxnClient` (ADR-0129), and a cancelled request whose reply never comes keeps its entry until its session ends.
- **The client's transaction coordinator no longer keeps the entry of a confirmed transaction for ever when the participant that refused its outcome is dropped** ([ADR-0138](specs/adr/0138-forget-abandoned-transaction-requests-and-reclaim-unfinishable-coordinator-entries.md)).
  A scalable aggregate closed while its handle is alive refuses the committed or aborted outcome, and the coordinator keeps the entry so a retried commit resumes without a second `EndTxn`; once the handle was dropped nothing could accept the outcome and nothing removed the entry either, because dead participants were pruned only by a further `commit_transaction` on that transaction.
  `new_transaction` now reclaims every `Committed` or `Aborted` entry with no end in flight whose remaining participants are all dropped.
  A retried commit or abort on a transaction swept that way answers `UnknownTransaction`, like a retry after a fully successful end; open, closing, issued and `Unknown` transactions are never swept, and a transaction the application never ends keeps its entry.
- **The documentation of `PatternConsumerBuilder::subscribe_with_listener()` no longer tells a caller to use a consumer the terminal does not return** ([ADR-0140](specs/adr/0140-return-the-pattern-consumer-next-to-its-listener-handle.md)).
  It promised that topics matched after subscribe inherit the listener and advised holding a `PatternConsumer` clone "before `subscribe_with_listener`", which cannot be done: the builder consumes itself and no consumer exists before the call.
  That documentation, `README.md` and `ARCHITECTURE.md` now say that this terminal delivers the topics matched at subscribe and only those, and point to `subscribe_with_listener_and_consumer()`.
- **The tokio supervisor closes a socket it abandoned instead of holding it open through the redial delay.**
  `supervised_driver_loop` lent its transport to `driver_loop_inner` as `&mut` and kept it in a local, so after an exit the client decided on its own (`CommandTopicMigrated` with no allow-list, an unanswerable auth challenge, an undecodable frame, a write or handshake deadline) the peer was still alive and the stream stayed open, unread, through the anti-thrash cooldown, the backoff sleep and the dial, and was dropped only when the replacement was assigned.
  For that whole delay (up to `max_backoff` plus `connect_timeout`, 60 s plus the dial budget by default) the broker kept the connection and its producers and consumers registered, and kept dispatching to a client that no longer read.
  `driver_loop_inner` now takes the socket by value, as the moonpool engine's does, so the transport is closed the moment the loop returns.
- **The anti-thrash cooldown sleep is no longer counted as the dead socket's lifetime.**
  Both supervisors read the previous socket's lifetime after the ADR-0028 cooldown had slept, so with a cooldown longer than `drop_grace` (30 s against 500 ms by default) a socket that died milliseconds after its re-attach read as stable and the loop reset both the backoff schedule and the ADR-0061 give-up budget on every cooldown.
  An attach-then-drop storm therefore never reached `max_attempts` for a client that opts into the detector and a finite budget.
  The lifetime is now read as soon as `driver_loop_inner` returns, before the drop record and the cooldown, on both engines.
- **The anti-thrash detector trips for a connection that re-attaches two or more handles per socket.**
  The ring holds one entry per re-attached handle but the drivers record one connection-wide drop per socket loss, and `AntiThrashState::record` stamped only the newest open entry, so every older handle's entry stayed unstamped and `evaluate` never saw `successful_attaches` dropped entries: the opt-in cooldown silently did nothing unless the connection held a single handle.
  A drop is now paired with every open entry attached within `drop_within` of it, so `successful_attaches` counts handle attaches, as ADR-0028 describes.
- **`Reader::has_message_available` answers for the position a seek leaves the reader at, and a moonpool `Reader` has seek wrappers that can move it.**
  `Reader` answered by comparing the broker's last message id with the id of the last message `read_next` returned, and `seek_to_earliest`, `seek_to_latest`, `seek_to_message` and `seek_to_timestamp` forwarded to the consumer without touching that cursor.
  After a seek it kept answering for the position the reader had left: `false` after rewinding a topic read to its end, so a `while has_message_available { read_next }` replay loop exited at once and skipped the replay, and `true` after `seek_to_latest` from the middle of a topic, so the same loop called `read_next` and waited for a message that might never come.
  Each wrapper now rewrites the cursor once the broker has accepted the seek.
  `seek_to_earliest`, `seek_to_message` with a real id and `seek_to_timestamp` clear it, so the answer is whether the topic holds any message: exact after `seek_to_earliest`, exact after `seek_to_message` whenever the sought message is on the topic and the broker replays from it, and an over-report after `seek_to_timestamp` to a time later than the newest message, because the broker does not say which message the timestamp resolved to.
  A seek to the head (`seek_to_latest`, `seek_to_message(MessageId::LATEST)`) asks the broker for the head and makes it the cursor, and never stores the empty-topic head (entry id `-1`), which compares above every real id and would answer `false` for ever.
  That answer for a reader with no cursor, which every seek except a seek to the head leaves it with, also changes for an empty topic: it compared the head with `MessageId::EARLIEST` as a whole value, which a head decoded from a frame that carries no batch size never equals (the decoder fills `-1` where `EARLIEST` holds `0`), so it read `true`; it now tests the entry id `-1` alone, so an empty topic reads `false` whatever ledger id the broker reports beside it.
  That costs `seek_to_latest` one more request, and it returns `PulsarError::Other` with the cursor cleared when that request fails after the seek took effect.
  A message published between the broker accepting the seek and the head answering counts as already passed, until the next publish or the next `read_next`.
  A moonpool reader had no seek wrapper at all, so its callers seeked through `Reader::consumer()`, which cannot reach the cursor; `Reader<magnetar_runtime_moonpool::Consumer<P>>` now has the same four methods, with errors stringified into `PulsarError::Other` like its other generic methods.
- **Two `PatternConsumer`s on one client no longer apply each other's PIP-145 deltas** ([ADR-0132](specs/adr/0132-address-pip-145-topic-list-deltas-to-their-watcher.md)).
  Every pattern consumer opens its own broker-side topic-list watcher, but the connection dropped the watcher id when it turned the broker's `CommandWatchTopicUpdate` into an event and the driver appended every event to one buffer per client, so whichever consumer called `update` first popped the other's deltas.
  It then subscribed its own template to a topic outside its pattern, which is a durable subscription created on the broker, and the owner of the delta never saw it: discovery is delta-only after the first snapshot and the broker announces a topic once.
  The event now carries the id, `update` takes only the deltas addressed to the watcher its builder opened, and a delta for a watcher the connection does not hold (a snapshot cancelled after its frame went out) is dropped instead of being queued for the life of the connection.
  The deltas of a watcher nobody polls (a `topic_list_snapshot`, a dropped `PatternConsumer`) are now never taken from the buffer (nothing clears `topic_list_changes`) instead of being applied by another consumer; the broker keeps pushing them because no `CommandWatchTopicListClose` is sent, which this change does not address.
- **`commit_transaction` and `abort_transaction` no longer hang when the last admitted acknowledgement settles just before the end waiter's first poll** ([ADR-0120](specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md)).
  `prepare` read the gate's decision under the transaction entry's lock and released the lock before the end waiter's first poll took it again, and that first poll trusted the `Wait { pending }` it had been handed.
  On a multi-thread executor the acknowledging task can settle in that gap: it drains `waiters` while the end waiter is not yet registered, admission is closed so no later settle can happen, and the first poll then parked a waker nothing would ever wake, until the caller cancelled the commit.
  The first poll now asks the gate again under the lock it registers the waker under whenever the carried decision is a `Wait`; an `IssueCommit`, `IssueAbort` or `TransactionPoisoned` already reached under the lock is still taken as final.
- **A push listener or a `TableView` no longer stops for good on one message that fails to decrypt or decompress** ([ADR-0130](specs/adr/0130-tell-a-terminal-receive-error-from-a-message-error-in-push-delivery.md)).
  `subscribe_with_listener`, the multi-topic, partitioned and pattern listeners, and the `TableView` drain read any `receive()` error as "the consumer is closed" and exited.
  `receive()` also resolves `Err` for a single message the consumer could not decrypt or decompress under the default `CryptoFailureAction::Fail`, while it stays open, so one such message closed a builder push consumer, left the healthy topics of a wrapper undrained, or froze a `TableView` while `is_connected()` stayed `true`.
  The loops now end only when the consumer is terminal, and otherwise log the error at `debug!`, leave the message unacked and read the next one.
- **`remove_topic` and a pattern removal no longer end push delivery for the topics that remain.**
  The child the wrapper had just closed resolved `Err(Closed)` under the parked poller, and the poller read it as the whole consumer closing.
- **`MultiTopicsConsumer::receive` and `PatternConsumer::receive` no longer get stuck on one terminal child** ([ADR-0130](specs/adr/0130-tell-a-terminal-receive-error-from-a-message-error-in-push-delivery.md)).
  A child that is terminal (closed, a terminal subscribe failure, or its connection lost for good) resolves `receive()` with an error on its first poll, forever, so it won every round in which no earlier child had a message.
  `MultiTopicsConsumer` advanced its cursor only on success, so once a sweep started at that child every call returned its nameless error and the live topics were unreachable; `PatternConsumer` had no cursor, so a terminal child hid every child after it.
  The sweep now leaves a terminal child out once its queued messages are delivered and keeps waiting on the live ones, so a terminal child among live ones is invisible to a pull caller (`is_connected()` still reports it) and a topic removed under a parked `receive()` no longer surfaces as an error.
  `receive()` fails only once every child is terminal, and an error from a wrapper now names its topic (`receive: {topic}: {error}`, `PulsarError::Other`).
  `WrapperReceiver::is_terminal` of both wrappers is therefore "every child", not "some child", so a push listener keeps delivering the live topics when a sibling dies.
- **`PatternConsumer::update` no longer loses topics when a subscribe fails or the call is dropped, and applies the broker's deltas in the order it sent them.**
  `update` moved every pending topic-list delta out of the connection into locals before it applied any, then stopped at the first failed subscribe (`?`) or at cancellation, so every topic not yet subscribed was gone: the next call found the queue empty, and discovery is delta-only after the first snapshot, so nothing announced it again.
  It also merged the deltas into one added list and one removed list and applied the removals first, so a topic the broker created and then deleted between two calls was subscribed after its deletion.
  The consumer now keeps its own backlog of steps in arrival order and a step leaves it only once it has taken effect: a refused subscribe keeps its topic for the next call while the steps behind it still run (one refused topic does not hold up the others, and `update` returns the first error once the walk is done), a dropped call leaves every unfinished step, and a removal drops a still-waiting addition of the same topic, so a deleted topic is never retried.
  Calls to `update` are serialised, because they walk the backlog in place.
- **`PatternConsumer::receive` no longer starves its later children behind a busy first one.**
  It handed `select_all` the children in snapshot order, which returns the first ready future in input order, so while child 0 had a backlog children 1..n were never polled: their receiver queues filled, no refill credit went out, and their topics stalled until child 0 ran dry, and so did its push poller.
  `MultiTopicsConsumer::receive` has had the round-robin cursor that fixes this since `9347c39`; the pattern consumer now carries it too.

- **A `Client::close()` that lands while a supervisor redial is dialling is no longer erased when that dial succeeds.**
  The supervisor checked `is_user_closed()` before the dial but not after it, so a dial that succeeded afterwards ran `Connection::reset()`, which snaps `Closing` back to `Uninitialized` and drops the queued `Closed` event; the supervised client then reconnected, re-attached every producer and consumer on the replacement socket, and `Client::close().await`, which joins the driver, never returned while the broker stayed reachable.
  Both engines now re-check `is_user_closed()` under the same lock acquisition as the `reset()`, and a close seen there drops the freshly dialled transport and ends the driver like the checks before the dial.
- **The moonpool engine's `connect_timeout` bounds the caller's DNS resolver and the TLS handshake, not only the TCP connect.**
  A TLS peer that accepted the TCP connection and then never answered the ClientHello (a black-holed backend behind an L4 pass-through, a partition right after accept) parked the rustls handshake forever, and a caller-supplied `DnsResolver` that never answered parked the dial the same way.
  The initial `connect_tls` / `connect_tls_supervised` therefore never returned, and the supervisor's redial sat inside the same unbounded dial, so `Client::close().await`, which joins the driver, waited on it for good; the tokio engine already abandoned both after `connect_timeout`.
  Each blocking step of a dial attempt (the resolver, every candidate's TCP connect, the handshake) now runs under its own `connect_timeout` and fails as `Io(TimedOut)`, which `connect_max_retries` re-dials and the supervisor backs off from.
  A plaintext dial without a resolver is unchanged, and a resolver that answers at once arms no timer.
- **A TLS-supervised moonpool redial verifies the PIP-121 failover target's certificate against that target's own hostname.**
  `connect_tls_supervised` kept the bootstrap hostname as the rustls server name for every redial, so once a `ServiceUrlProvider` switched the client to a cluster with another name, the backup's certificate was rejected on every attempt and, with the default unbounded `max_attempts`, the failover never completed; the tokio supervisor already verified against the provider URL's host.
  The retained name now applies only while the redial target is the bootstrap `host:port` (no provider, an unparseable provider URL, or a provider still returning the bootstrap address), so a caller that dials a physical address under a logical name keeps working.
  A failover cluster must present a certificate for the host its URL carries.
- **`AutoClusterFailover` fails over from a primary that drops packets.**
  The prober computed one absolute deadline per tick and handed it to every URL probed in turn, so a blackholed primary (SYN dropped, the connect ends only at the deadline) spent the whole budget and every standby was probed with an already-past deadline, read unhealthy without a real attempt, and left the active URL on the dead primary on every tick.
  A fast refusal or a DNS failure left budget and worked, which is why the failure only showed in a region outage.
  Each URL's probe now gets its own deadline of one `interval` counted from its own start, on both engines; a tick over `n` URLs that all blackhole lasts up to `n * interval`.
- **A driver that ends on `CommandTopicMigrated` or an unanswerable auth challenge no longer leaves the connection reporting `Connected`.**
  The two `handle_pending_events(..)?` exits of the driver loop (the inbound-bytes arm and the timer arm) ran neither `mark_disconnected()` nor `wake_close_waiters`, unlike every other error exit, and the terminal wrapper's `fail_all_pending` does not touch the handshake state.
  An unsupervised connection (the façade default) therefore kept `is_connected()` true and `is_closed()` false after its driver was gone, so the ADR-0059 fast-fail never armed, lookups and opens waited out `operation_timeout`, and a parked `next_topic_list_change` / `next_replicated_subscription_marker` was never woken.
  Both engines now take the same teardown as a transport drop before the error propagates.
- **The graceful driver exit wakes parked `next_topic_list_change`, `next_replicated_subscription_marker` and scalable-topic waiters.**
  A local `close()` (the moonpool `DriverHandle::abort` is exactly that) ends the driver through an `Ok(())` exit that pulsed none of the per-client-buffer `Notify`s those waiters sleep on, so a waiter parked on a `&Client` stayed pending until its task was dropped.
  The terminal wrapper of every driver spawn, plain and supervised on both engines, now calls `wake_close_waiters` after latching the no-driver signal.

- **An owned scalable route is recorded in every build profile, so a build without debug assertions can open a `StreamConsumer`.**
  `ScalableRouteRegistry::claim_at_epoch` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) performed its two registry inserts inside `debug_assert!`, whose operand is not evaluated when debug assertions are off, as in an ordinary `--release` build.
  The claim then returned a route it never stored: `publish` found no owner, so every owned control-plane event fell through to the raw queue and the owner's waiter ran into `operation_timeout`; `notify_waiters` and `close_all` iterated an empty map as well.
  No such build could open one since the assignment-driven `StreamConsumer` shipped in 1.8.0.
  The inserts now run unconditionally and only the "no previous owner" checks stay debug-only.
- **A `StreamConsumer` whose transaction outcome is unknown can receive again after it resynchronizes.**
  The unknown-outcome path of `propagate_transaction_outcome` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) fenced the model and closed every child but left the messages already queued for `receive` in place, still bound to the closed child generations.
  `receive` and `receive_batch` then failed on the first queued message (`InvalidAggregatePhase`, and `StaleChildGeneration` or `UnknownChild` once the children reconnected), without requesting a resynchronization, and every newer message queued behind it was unreachable until the consumer was closed or an unrelated resynchronization cleared the queue.
  The unknown outcome now resets the receive queue, the chunk-reassembly state and the permit debt exactly as `request_resync` does, so `receive` waits for the resynchronized children; redelivery of the discarded messages is the broker's, as for any resynchronization.
- **A cumulative or vector acknowledgement after a `StreamConsumer` seek is no longer a silent no-op below the pre-seek watermark.**
  `StreamConsumerModel::begin_seek` (`magnetar-proto`) rewound the broker cursor but kept each child's confirmed cumulative-acknowledgement watermark from before the seek.
  A cumulative acknowledgement (`acknowledge_cumulative`) or a position-vector acknowledgement (`acknowledge_positions`), plain or transactional, of a replayed message at or below that watermark admitted no component: it returned `Ok`, sent no acknowledgement to the broker and released no delivery lease.
  A cumulative-only application kept every replayed lease until the permit slack ran out and no FLOW could be granted, so the child could not reach an id above the old watermark, the only way the watermark cleared.
  A seek now clears the watermark of every seeking child and advances its acknowledgement generation, the pairing an observed redelivery already applies; individual, batch and negative acknowledgements were never affected.
- **A `StreamConsumer` fails with the budget error, instead of resynchronizing forever, on a chunked message its receive budget cannot assemble.**
  A chunk chain reserves `buffered bytes + announced size` for its assembly and then one `MAX_FRAME_SIZE` permit for the next chunk.
  `StreamConsumerModel::chunk_frame_buffered` (`magnetar-proto`) reported a shortfall as `MessageTooLargeForBudget` for the assembly or as `Exhausted` for that permit, and both runtimes answered any `message_arrived` error with `request_resync`.
  The broker redelivers the unacknowledged first chunk after every reconnect, so the same chain failed against the same budget forever and the consumer only ever emitted `ResyncRequired`.
  At the default 16 MiB budget that is every chain whose first chunk plus announced size exceeds 3,080,056 bytes, which includes any message chunked at the broker's default 5 MiB `max_message_size`.
  `chunk_frame_buffered` now returns `MessageTooLargeForBudget` whenever this child's chains plus the continuation frame cannot fit even with nothing else in the ledger, and `message_arrived` (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) closes the consumer with it, so `receive` and `next_event` return `StreamConsumerError::Failed` naming the required bytes and the data budget.
  The remedy is a larger `receiver_budget`.
  A chain that fits alone but meets a budget held by siblings or retained messages still fails with `Exhausted` and resynchronizes, and decompression and batch-assembly budget failures keep their resynchronization.
- **Chunks of one message no longer resynchronize a `StreamConsumer` forever when another entry arrives between them.**
  The aggregate held one chunk chain per child and fenced the child's only permit to it, so an entry that belonged to no live chain, a complete message or the first chunk of another producer's message, failed with `FlowPurposeMismatch` or `InvalidChunkFrame`.
  Both runtimes turned that into a resynchronization of the whole aggregate, and the broker replayed the same unacknowledged interleaving after every reconnect.
  `StreamReceiveState` (`magnetar-proto`) now keeps one chain per `(child, uuid)`, up to `MAX_PENDING_CHUNK_CHAINS` (10, the ordinary consumer's `max_pending_chunked_message` default) and binds the child's permit to whichever chain, or none, the arriving entry belongs to.
  A child that holds a chain assembly is served first by the flow arbiter, so a sibling cannot take the frame its chain needs, and each chain counts against the structural budget limit of its child.
  An eleventh concurrent chain on one child is a malformed delivery and still requests resynchronization.
- **A transient failure while a `StreamConsumer` re-resolves its closed DAG watch no longer fails the consumer for good.**
  When the broker closed the retained DAG watch, the control loop of both runtimes (`magnetar-runtime-tokio` and `magnetar-runtime-moonpool`) reopened it inline and answered every error with `fail_closed`: a lookup timeout, a replacement lookup the broker rejected before its baseline (`ServiceNotReady` for instance), a replaced connection, a rejected assignment and a model rejection all fenced the aggregate, which then only reported the terminal error.
  Every other control-plane failure was already classified, and the reconnect loop retries all but the terminal set.
  The failed reopen now fails the aggregate itself only for physical connection closure, explicit route closure and peer closure, the set ADR-0120 names as terminal, and requests resynchronization otherwise, after which the reconnect loop applies its existing rules to the replacement lookup and registration.

- **A seek the broker rejects no longer leaves the consumer frozen.**
  `Connection::seek` freezes the consumer when the seek is issued (`begin_seek` clears the receiver queue and zeroes the four flow-control mirrors, and `deliver` queued nothing for the application meanwhile), and only the `CommandSuccess` arm lifted that.
  A `CommandError` — the broker's `resetCursor` failure, a fenced subscription, "Consumer not found" — recorded an error outcome and nothing else, so the consumer silently discarded every later delivery, never re-granted flow, and was invisible to the stall watchdog and to the in-place recovery, both of which refuse a consumer with a pending seek, until a later successful seek or a reconnect.
  `begin_seek` now moves the queue and the mirrors into a `SeekRollback` instead of discarding them, and `deliver` holds the dispatches that arrive while the seek is in flight in it, in arrival order, instead of dropping them.
  The `CommandError` arm restores the snapshot, adds onto it what the mirrors recorded since the freeze (a manual `flow`, an aggregate's, the refund of a PIP-33 marker), and delivers the held dispatches in order behind the restored queue through the path a live `CommandMessage` takes: nothing the broker sent is skipped, so a later cumulative acknowledgement on an Exclusive or Failover subscription never covers a message the application did not see, and the window the broker still holds is repaid by the ordinary refund rather than granted a second time (issue #427).
  The hold is bounded by the window the broker holds; the units past it are charged on both sides of the ledger at the rollback.
  A consumer the broker removed mid-seek (a `CommandCloseConsumer`, same-broker or migration, before a `resetCursor` that then fails, or the acknowledgement of an in-place recovery close) has nothing to restore and is re-attached in place, which the close arm had deferred to a seek that was never going to finish.
  The reply to an older seek no longer thaws a newer one still in flight.
  A successful seek still discards the snapshot and what was held: the old cursor sent it.

- **A cancelled `seek_*` future no longer strands the consumer.**
  The broker drops the consumer while it applies a seek, and the only code that re-subscribed it and granted flow was the awaiting seek future's continuation, so a `seek_*` dropped by a `timeout`, a `select!` or an aborted task before the reply left the consumer attached to nothing, holding no permits, and — with its permit balance at zero — outside every stall candidacy.
  The seek future now carries a drop guard that hands the seek to the connection (`Connection::abandon_consumer_seek_waiter`), in both runtimes: a seek still awaiting its reply becomes a `ConsumerSeekForgotten` request whose `Success` re-subscribes the consumer and releases its initial flow on the re-subscribe's acknowledgement and whose `Error` runs the rejected-seek recovery above, neither recording an outcome nobody would take; a future dropped after the `Success` landed but before it was polled is covered through `ConsumerState::seek_reattach_owed`.
  Unlike the awaiting continuation, the hand-off does not follow the acknowledgement with `redeliver_unacked_all`, the same shape as the existing subscribe-waiter hand-off.
  A seek an aggregate consumer staged and dropped before its first poll has no guard and needs none: the aggregate's own resynchronization covers it.
- **A partitioned-metadata request or topic-list snapshot cut by a reconnect is re-issued instead of failing** ([ADR-0060](specs/adr/0060-lookup-retry-on-session-lost.md), 2026-11-19 amendment).
  `Connection::reset` fails every pending request with `SessionLost`, and only the lookup loop re-issued it on the fresh session.
  The partitioned-metadata loop, which `producer().create()` runs before its lookup, and the topic-list snapshot behind `PatternConsumerBuilder::subscribe` had no such arm, so a call issued during a supervised reconnect failed with `Other("unexpected partitioned metadata outcome: SessionLost…")` or `Other("unexpected topic-list snapshot outcome: SessionLost…")`.
  Both engines now park on `await_reconnect_or_terminal` and re-issue, bounded by `MAX_LOOKUP_SESSION_REISSUES` and by `operation_timeout`, with the same results as a lookup: `PeerClosed` once the supervisor gives up or the bound is spent.
- **A DIRECT pool entry that loses its socket re-dials its own broker, not the `ServiceUrlProvider` URL** ([ADR-0039](specs/adr/0039-pulsar-proxy-multi-broker-connection-model.md), 2026-11-19 amendment).
  The pool copied the client's PIP-121 provider into the supervisor of every entry, so a multi-broker DIRECT entry pinned to broker B redialled the provider's service URL after a drop while the pool still filed it under B, and B's producers and consumers were replayed on the wrong broker.
  Only an entry that dials the service address — a proxy entry or a `connections_per_broker` sibling of the bootstrap — now follows the provider; an entry pinned to another broker never consults it.
- **A pool entry whose driver has exited is no longer handed out again** ([ADR-0039](specs/adr/0039-pulsar-proxy-multi-broker-connection-model.md), 2026-11-19 amendment).
  `ProxyConnectionPool::get_or_open` returned an existing entry without asking whether its driver was still running, and removed entries only at `Client::close`.
  Once a non-bootstrap broker's connection was terminal — the façade default has no supervisor, so the first drop is terminal, and a supervised entry is terminal once it exhausts `max_attempts` — every later open or subscribe routed to that broker or `connections_per_broker` slot failed with `PeerClosed` until the whole client was rebuilt, although the broker was reachable again and the bootstrap connection was healthy.
  Both engines now treat an entry whose [ADR-0059](specs/adr/0059-terminal-fast-fail-new-ops.md) `no_driver` latch is set as absent and dial a fresh one under the same key.
- **PIP-31 transaction requests no longer wait forever on a dead client or a silent coordinator** ([ADR-0129](specs/adr/0129-bound-and-fast-fail-pip-31-transaction-requests.md)).
  `new_txn` (once the coordinator was bootstrapped), `add_partition_to_txn`, `add_subscription_to_txn` and `end_txn` ran neither [ADR-0059](specs/adr/0059-terminal-fast-fail-new-ops.md)'s terminal check nor any deadline, so `Transaction::commit` and `abort` hung after the driver exited, and a commit issued during a supervised outage waited the whole outage.
  They now fail with `PeerClosed` on a terminal connection, and every one of them, the coordinator handshake included, fails within `operation_timeout` on both engines.
  An expired `end_txn` leaves its canonical request pending, so calling it again resumes it and an unknown commit outcome is never sent twice.
  `Connection` also ignores the late broker reply to a cancelled transaction request instead of parking an outcome nobody takes, the façade's Moonpool `TransactionApi` delegates to the runtime client instead of carrying its own copy, and the scalable-topic `add_subscription_to_txn` of both runtimes goes through the same bounded wait.
- **Cancelling `Client::connect*` or `Client::from_socket` no longer leaks the connection's driver** ([ADR-0052](specs/adr/0052-initial-connect-timeout-retry.md), 2026-11-20 amendment).
  The tokio client spawned the driver task, which owns the socket, and then waited for CONNECTED with the only abort on the error arm; a `DriverHandle` dropped by cancellation does not stop its task, so a connect abandoned by a `timeout`, a `select!` or a shutdown signal left a detached task and its socket behind, parked on the read against a silent broker and turning into a live unreachable connection if CONNECTED arrived late.
  The spawned driver is now held by the pool's `PendingDriverGuard` until the `Client` exists, so dropping the future aborts it.
  Moonpool already handshakes before it spawns and is unchanged.
- **Cancelling `Client::close` no longer leaves the pool's connections open** ([ADR-0039](specs/adr/0039-pulsar-proxy-multi-broker-connection-model.md), 2026-11-20 amendment).
  `close` consumes the client, and it closed the bootstrap connection but each pool connection only after the bootstrap driver's join and the joins of the entries before it, so a `close` bounded by a `timeout` or a `select!` and cancelled at one of those awaits left the remaining connections open with their supervised drivers running (on tokio already removed from the pool map) and nothing able to reach them.
  Both engines now tell the bootstrap and every pool entry to close, and moonpool also every pending dial to cancel, before the first `.await`; a cancelled `close` loses only the joins.
- **A default-budget `StreamConsumer` no longer stalls a busy segment behind an idle one (proposal: the remedy is a design choice for the maintainers to arbitrate, [ADR-0141](specs/adr/0141-default-stream-consumer-budget-grows-per-assigned-segment.md), status Proposed).**
  The default 16 MiB budget leaves room for exactly one `MAX_FRAME_SIZE` FLOW permit, and a granted permit stays charged until a frame arrives on its segment because Pulsar cannot take it back.
  `StreamConsumerModel::arbitrate_flow` hands the freed capacity to the next eligible segment after every arrival, so with one idle and one busy segment the permit moved to the idle one and the busy one received one message per message that reached its sibling, which is none, with neither an event nor an error.
  `StreamConsumerBuilder` now starts from the new `ReceiverBudget::growing_bytes(DEFAULT_RECEIVER_BUDGET_BYTES)`: the aggregate adds one `MAX_FRAME_SIZE` to the limit for each assigned segment beyond the first (16,777,216 bytes for one segment, 22,020,096 for two), never lowers it, and judges a chunk chain against the configured size, not the grown one.
  The default memory ceiling therefore scales with the segment count, and `StreamConsumerStatus::receiver_budget_limit` reports the grown limit.
  An explicit `receiver_budget` stays fixed, so one that holds fewer permits than there are assigned segments still stalls the same way; the alternatives not taken (a typed refusal, a higher floor, a larger constant, an arbiter change, a timer that reclaims an idle permit) are recorded in the ADR.

## [2.0.0] - 2026-11-19

### Changed

- **BREAKING for `schema-avro`:** `AvroSchema::writer_schema()` now returns `&apache_avro::Schema` from `apache-avro` 0.23. If your application uses that return value with a direct `apache-avro` dependency, upgrade the dependency to 0.23. See [#906](https://github.com/CleverCloud/magnetar/pull/906).

- **Dependencies:** bumped workspace manifest floors — `prost`/`prost-build`/`prost-types` 0.14.4→0.14.6, `bytes` 1.12.1→1.12.2, `crc32c` 0.6.8→0.6.9, `rustls-pki-types` 1.15.1→1.16.0, `lz4_flex` 0.14.0→0.14.2, `zstd` 0.14.3→0.14.4, `flate2` 1.1.10→1.1.11, `apache-avro` 0.22.0→0.23.0, `uuid` 1.29.0→1.29.3, `zeroize` 1.9.1→1.9.2, and `clap` 4.6.7→4.6.8 — and refreshed `Cargo.lock` and the `magnetar-proto` fuzz lockfile.
  `bindgen` 0.73.2 accepts `syn` 2 or 3 and `prettyplease` 0.2 or 0.3 independently, so a plain `cargo update` can pair `syn` 3 with `prettyplease` 0.2 and fail to compile `aws-lc-fips-sys`; the lock pairs it with `prettyplease` 0.3 and `syn` 3, and `cargo update -p prettyplease@0.2.37` restores that pairing after a refresh.

### Fixed

- **Pulsar batch members retain their own metadata.** Tokio and Moonpool use the member's key, ordering key, event time and properties when republishing to a dead-letter or retry topic. The same metadata reaches the façade accessors, `TableView` and OpenTelemetry context extraction. Keyless members stay keyless, and only a missing event time inherits from the batch envelope. See [#905](https://github.com/CleverCloud/magnetar/pull/905).

- **`e2e_scalable_topic_info_cli_round_trip` finds `magnetarctl` again under Rust 1.100.**
  Cargo 1.100 moved test executables from `target/<profile>/deps/` to `target/<profile>/build/<package>/<hash>/out/`, while `magnetarctl` stays at `target/<profile>/magnetarctl`, so the test's fixed one-level walk no longer reached it and failed on every e2e axis.
  It now takes the nearest `magnetarctl` among the ancestors of its own executable, which holds for both layouts.

### Removed

- **`testcontainers` is no longer a dev-dependency; the e2e suites start their Docker containers through the `docker` CLI** ([ADR-0127](specs/adr/0127-run-e2e-containers-through-the-docker-cli.md)).
  `testcontainers` 0.28.0, the latest release, depends unconditionally on `astral-tokio-tar`, which RustSec marks unmaintained ([RUSTSEC-2026-0440](https://rustsec.org/advisories/RUSTSEC-2026-0440)), so `cargo deny check` failed with no version to move to.
  `crates/magnetar/tests/common/container.rs` keeps the builder the suites used (`GenericImage::new(…)…start()`), runs `docker run`, `docker port`, `docker logs`, `docker exec` and `docker stop`, and force-removes the container on drop; sixty dev-only entries leave `Cargo.lock`.
  The `docker` client must be on `PATH` wherever the e2e suite runs, as it already was for the suites that call `docker restart`.

### Security

- **`libz-sys` 1.1.31 → 1.1.33** — [RUSTSEC-2026-0544](https://rustsec.org/advisories/RUSTSEC-2026-0544), a heap buffer overflow in the bundled zlib's `gz_vacate()`, reached through `flate2` (the Pulsar `ZLIB` codec).

## [1.8.0] - 2026-11-02

### Added

- **`magnetarctl --format` / `-F` / `MAGNETAR_FORMAT` selects the output format: `json` (unchanged default) or `human`.**
  `human` prints command-specific labels with unit-aware values: a two-column `LABEL  VALUE` table for `admin namespaces get-retention` and `admin topics get-retention` (durations in days/hours/minutes, sizes in `MB`, `-1` shown as `∞`) and for `admin namespaces get-persistence` and `admin topics get-persistence` (`BookKeeper` quorums, mark-delete rate cap in `ops/s` or `disabled`), aligned tables for `admin topics list` (physical partitions collapsed under their parent with the declared count), `admin clusters list`, `admin tenants list`, `admin namespaces list`, `admin subscriptions list`, `admin brokers list` (in natural host order), `admin brokers leader`, `admin bookies list` (one `BOOKIE` column in natural host order), `admin bookies racks-info` (bookies grouped under their rack), `admin clusters list-failure-domains` and `admin clusters get-failure-domain` (one row per broker, the domain named once per group), and an aggregate block followed by per-producer, per-subscription and per-consumer tables for `admin topics stats` (rates and byte sizes with two decimals, decimal SI units).
  Labels are uppercase and blue on a terminal; a pipe or a non-empty `NO_COLOR` disables color.
  Every other command still prints JSON whatever the flag says, and `json` output is byte-for-byte unchanged.

- **`check-sim-coverage` now uses two isolated hard evidence domains.** The Moonpool+differential execution continues to gate shared/proto/Moonpool/differential/façade/fakes/auth source, while a fresh Tokio unit/integration+differential execution gates only `magnetar-runtime-tokio` adapter source.
  The domains use separate subtargets, objects, profiles, profdata, and LCOV reports under one invocation-owned scratch root; neither can discharge the other, and the command succeeds only when both are clean.
  Executable `unreachable!`, `unimplemented!`, and `todo!` lines are no longer lexically excluded. Same-file missing-`DA:` detection remains unresolved and this tick adds no bespoke parser or hard claim for it.
  A pre-final uncommitted pipeline run took 321.888s and observed 27 Moonpool-domain `DA:` lines plus 32 Tokio-domain `DA:` lines, each in its runtime's `scalable.rs`; those figures are historical and explicitly non-authoritative for the current pipeline. Fresh current-HEAD timings and deficits remain pending until the implementation is committed; ADR-0121 is Accepted while the PR #399 proposal remains In-flight.

- **BREAKING: the experimental PIP-460 `StreamConsumer` is now an assignment-driven, message-delivering aggregate instead of a layout-only consumer that drops on DAG change.** `PulsarClient::scalable_stream_consumer(topic, Arc<S>)` now returns a schema-generic owned builder requiring `.subscription(...)`; it accepts a stable consumer name, one validated aggregate receive budget, and `OrderingMode::Strict` (the default) or explicit `BrokerManaged`, then registers with the controller and opens one ordinary `Exclusive` child for every assigned `segment://` source.
  Public runtime clients remain non-`Clone`; the runtimes own an internal `SegmentSubscriber`, while `StreamConsumer<S, E>` is cheap to clone over aggregate state and `StreamMessage<S>` owns `S::Owned`.
  The aggregate now supports concurrent single and atomic batch receive, source-qualified typed delivery, individual/batch/cumulative/restored-vector ack, nack, transactional ack with commit admission and poison-on-failure, vector seek within the supported layout contract, unbounded-in-time bounded-memory ownership drain, observable pending ownership, incarnation-fenced controller reconnect, direct plaintext/TLS controller routing, and async close. On GA it attaches PIP-486 bucket ranges with sticky `Key_Shared` entry-bucket dispatch, expands cumulative ACKs to tracked individual IDs, and stages unsubscribe after in-flight registration settles; local close does not wait for the unsubscribe response.
  Pulsar 5.0.0-M1 may omit its controller URL before leader election; controller registration now matches the official V5 client by reusing only the already-authenticated direct bootstrap connection, while missing segment authority, invalid published authority, and proxy-any-broker registration remain fail-closed.
  Changed equal-epoch assignments apply in one controller incarnation's receive order because `layout_epoch` versions topology rather than membership; exact duplicates are ignored and lower epochs fail closed.
  Strict mode releases descendants only after every locally provable transitive ancestor is terminal and fully resolved; cross-member ancestry is `OrderingUnprovable`.
  `BrokerManaged` explicitly delegates only that cross-member proof to M1 and does not promise a total order between independent segments.
  One manual-FLOW budget covers all children and retiring state, including queue/ledger nodes, canonical-id/source sidecars, position-map nodes, and right-sized selected batch payloads.
  Tokio and Moonpool both reserve receive work before decrypting and bounded-decompressing inbound LZ4, ZSTD, Snappy, or ZLIB payloads; zlib reads borrowed input into a bounded destination and zstd caps both destination and window, while Moonpool's remaining compression gap is producer-side only.
  Its exact minimum is `MAX_FRAME_SIZE + 5 * MAX_STREAM_POSITION_SIZE + 3 * MAX_POSITION_COMPONENTS * POSITION_COMPONENT_NODE_OVERHEAD + 2 * DELIVERY_AUTHORITY_OVERHEAD + DELIVERY_ACK_GENERATION_OVERHEAD + 64 KiB = 13,697,160 bytes`; the default and examples use 16 MiB. The generation field is charged once per live delivery lease; the canonical position map keeps its existing charge, and arbitrary additional memory inside user-defined `S::Owned` remains outside the bound.
  Schema-preparation cancellation restores the same live authority at its original dequeue sequence, transaction-outcome retries resume after completed participant actions without replaying FLOW, routeable descriptor changes upgrade an existing drain before close/reopen so old FLOW is fenced, and an assigned parent becoming sealed without replacement placement drains under its existing generation; once complete, that sealed parent remains assignment-visible across rebalance without reopening an ordinary child.
  Resynchronization now fences obsolete child loops before confirmation-bearing teardown, waits for confirmed children and in-flight child opens before controller replacement, and retries replacement registration while M1 retains the old physical member.
  **Low-level `magnetar-proto` breakage:** the new aggregate model, typed route/incarnation keys, complete atomic DAG validation, inclusive hash ranges `[start,end]` over `0..=65535`, delivery authority, transaction lifecycle, and seek generations replace the old drop-on-change scaffolding.
  Ordinary `MessageId` has no scalable `segment_id`; scalable identity is the canonical `SegmentSource` carried by `StreamMessageId` and `PositionVector`, serialized in the strict version-1 `MSTR` envelope, while `DeliveryToken` remains process-local. M1 still has no distributed assignment generation, remote ancestor-completion proof, or defined proxy-any-broker controller route; apache/pulsar#26273-#26275 remain open. On M1, close retains the physical-connection cleanup fallback.
  Historically, the single sim-coverage report and hard-gated source sets grew from six to eight packages by adding `magnetar-driver` (directory `crates/magnetar`) and `magnetar-fakes` through `magnetar-differential`'s public aggregate tests; ADR-0121 later splits Tokio into its own evidence domain.
  Moonpool execution remains `magnetar-runtime-moonpool` plus `magnetar-differential`, so façade Docker e2e targets do not run under coverage.
  A gated function-bearing file with no LCOV `SF:` record now fails even when sibling files reported; genuinely non-executable files remain advisory, and a wholly record-less gated crate still fails.
  (ADR-0120; supersedes ADR-0031/ADR-0093's surviving drop-on-change and unimplemented-data-plane scope plus ADR-0093 § D5's blanket non-advancing-assignment rejection; ADR-0093's vendored M1 wire and capability negotiation remain binding)

- **BREAKING: PIP-460 scalable topics now speak the wire surface Apache Pulsar actually ships, negotiated per connection.** The vendored proto had carried the real PIP-460 messages since rev `7735851` (2026-05-04) and `pb/pulsar.proto.rs` had been generating `SegmentInfoProto`, `ScalableTopicDag`, `CommandScalableTopicLookup` / `…Update` / `…Close` ever since — unused.
  Every consumer instead spoke `pb/scalable_topics.rs`, a hand-encoded projection written while PIP-460 was upstream `Draft`, and nothing in it matched: `BaseCommand` types 80-85 against upstream's 70-78, a `CommandScalableTopicLookupResponse` that does not exist, a separate DAG-watch handshake keyed by a `lookup_token` that does not exist, `SplitEvent` / `MergeEvent` delta frames that do not exist, four segment states against upstream's two, and a fabricated `ProtocolVersion = 22` where upstream gates the feature on `FeatureFlags.supports_scalable_topics` and still tops at `v21`.
  `magnetar-fakes` implemented the same projection, so all four ADR-0024 test layers plus the golden trace were green against bytes no Pulsar broker at any version could parse.
  The vendored proto moves to `v5.0.0-M1` (`8dae0236`), the hand-encoded module is deleted along with the `PB_HAND_MAINTAINED_FILES` carve-out that hid it from `codegen --check`, and the state machine follows the upstream shape: the lookup **is** the watch subscribe, keyed by a client-allocated `session_id`; `CommandScalableTopicUpdate` carries both the initial layout and every pushed one; layouts are whole snapshots ordered by a monotonic `epoch`, with split and merge derived from the `parent_ids` / `child_ids` edges rather than read from event frames; and segment placement is an optional join from the parallel `SegmentBrokerAddress` list.
  **Pulsar 4.x compatibility is preserved and is now explicit**: the client advertises `supports_scalable_topics` on `CommandConnect` and refuses to write any scalable-topic command to a peer that did not answer in kind, returning `ScalableTopicError::BrokerUnsupported` with an empty outbound buffer — which also covers a 5.x broker started with `scalableTopicsEnabled=false`.
  Surface changes, all behind the default-off `scalable-topics` feature: `SegmentDescriptor::broker_url` becomes `Option<String>` and the type gains `broker_url_tls`, `parent_ids`, `child_ids`, `created_at_epoch`, `sealed_at_epoch` and `legacy_topic_name`; `SegmentState` loses `Splitting` and `Merging`; `DagDelta` gains `epoch`; `SplitEvent` / `MergeEvent` lose their `*_at_entry` fields; `DagError` swaps `UnknownSegment` for `Broker` and `Empty`; `SUPPORTED_PROTOCOL_VERSION_SCALABLE_TOPICS` and the whole `pb::scalable_topics` module are removed; `Connection::{send_scalable_topic_lookup, open_dag_watch, close_dag_watch}` become `{open_scalable_topic_session, close_scalable_topic_session}`; and every `watch_session_id` field is now `session_id`.
  A default build's public API is unchanged — the Cargo feature now gates client logic only, since the generated wire types are always compiled.
  (ADR-0093, supersedes ADR-0031; vendor bump per ADR-0026 §D4)

### Changed

- **Dependencies and MSRV:** raised the workspace compiler floor from Rust 1.91 to 1.95 and updated `tokio` 1.53.3→1.54.1, `uuid` 1.28.0→1.29.0, `aws-lc-rs` 1.18.2→1.19.0, and direct workspace use of `parking_lot` 0.12.5→0.13.0. The exact-version MSRV CI job, Clippy policy, and public documentation now enforce Rust 1.95 (ADR-0124). `moonpool-sim` 0.8.0 still resolves its own transitive `parking_lot` 0.12.5 until that upstream requirement changes.

### Fixed

- **A `CommandProducer` the broker never answers no longer wedges a producer for the life of the connection (issue #887).**
  `Connection::handle_timeout` swept only `PendingRequestKind::Ack`, so a re-attach left unanswered parked the slot at `broker_ready = false, open_request_id = Some(_)` forever: every publish the router sent there failed `code=-1 "send timeout"`, and every later broker close was refused an in-place re-attach because an open was still "in flight". magnetar 1.7.2 lost its publishers on 2 of 12 partitions that way, with no recovery short of a process restart.
  A pending `ProducerOpen` now carries the connection's existing `operation_timeout` as its deadline, surfaced through `poll_timeout` and swept by `handle_timeout` for any producer that has attached at least once. The expiry shuts the drain gate, consumes one `operation_retry` attempt and either arms one more ADR-0080 retry leg or terminalizes the producer, so publishes resolve `Err` instead of hanging once the budget is gone.
  Its code is the same `-1` the send timeout uses, under the distinct message `producer open timeout`. Both engines' driver loops now drain driver-actionable retries after a timer tick, not only after an inbound frame.
  A first attachment is unaffected: the client open loop still owns and bounds it. A pending `CommandSubscribe` still carries no deadline.
  ([ADR-0125](specs/adr/0125-deadline-on-a-pending-producer-open.md), closing the producer half of [ADR-0106](specs/adr/0106-reattach-broker-closed-producer-in-place.md)'s recorded residual)

- **Every `magnetarctl admin namespaces/topics get-*` policy getter now reports the policy the cluster applies and which level supplied it, instead of a client-side constant or a bare `null`.**
  Retention, persistence, backlog quotas, message TTL, the three dispatch rates, publish rate, deduplication and its snapshot interval, compaction threshold, delayed delivery, max producers/consumers and max unacked messages: a namespace without a policy of its own gets the broker default read from the runtime configuration, and a topic without one falls back to its namespace, then to the broker.
  JSON output gains a leading `"source": "topic" | "namespace" | "broker"` key next to the policy fields, and human output a first `SOURCE` row.
  **BREAKING (CLI JSON) for the single-valued getters**: TTL, deduplication, snapshot interval, compaction threshold and the max-* counts are now wrapped in an object under their Java field name (`{"source": "broker", "messageTTLInSeconds": 0}`) where they printed a bare value or `null`; the struct-valued getters keep their fields unchanged.
  Human output renders the sentinels (`unlimited`, `disabled`) and units (durations, decimal SI sizes, `msg/s`) per policy.

- **`magnetarctl … | head` no longer panics with `failed printing to stdout: Broken pipe` once the reader closes the pipe.**
  Command output now goes through a writer that ends the process quietly with status 141 (what a shell reports for a `SIGPIPE` death) on `EPIPE`; the workspace forbids `unsafe`, so resetting the signal disposition was not an option.

- **`check-sim-coverage` no longer passes locally on lines CI fails: a never-called function's body and a module no sim test calls now count as uncovered on every machine.**
  `llvm-cov export` reads coverage mappings out of the executed test binaries, and the linker keeps only the codegen units something references, so with several units per crate the records of an unreferenced module, and of every function rustc never codegenned — the body of an `async fn` nobody polls, an uninstantiated generic — could vanish and their lines read as non-executable.
  Which units survived followed partitioning: on PR #877, at CI's `rustc 1.99.0`, the default local incremental build (205 objects in `magnetar-runtime-tokio`) passed while CI's `CARGO_INCREMENTAL=0` build (16) failed on four lines of the never-called `Client::next_topic_list_change`.
  The measurement now compiles each crate into one codegen unit via `CARGO_PROFILE_TEST_CODEGEN_UNITS=1` on both the execution and re-export commands, so any linked crate brings its whole mapping; that reproduces CI's verdict locally and makes CI's own independent of partitioning.
  Ordinary `cargo test` is unaffected.
  ([ADR-0094](specs/adr/0094-measure-sim-coverage-unoptimized.md) amendment of 2026-10-13)

- **`magnetar-driver` builds warning-free with `default-features = false`, and its default-feature docs build under `-D warnings`.**
  The `OperationDeadlineParts` type alias, the engine-test `Engine` import and the `assert_transaction_api_bound` unit-test helper served only `tokio`-gated code but were themselves ungated, so a `--no-default-features` build reported them as dead code, which `-D warnings` turns into an error.
  Each now carries the same `#[cfg(feature = "tokio")]` as its users.
  Five intra-doc links to `magnetar_admin`, `admin` and `MoonpoolEngine` resolved only when the `admin` or `moonpool` feature was on, so `cargo doc -p magnetar-driver` failed with its default features; they are now code spans that name the feature.
  CI only compiled `--all-features`, which hid both; the `clippy` and `doc` jobs now also build the façade library with no features, its unit-test target, and its default-feature docs.

- **The scalable-topic and topic-list waiters no longer lose a wakeup, so `scalable_topic_lookup`, `scalable_topic_subscribe`, `next_scalable_event` and `next_topic_list_change` stop parking forever on an event that is already buffered.**
  All four drained their buffer (`scalable_events`, `topic_list_changes`) and re-checked `is_closed()` before creating the `Notified` they park on, while the driver pushes the event and then calls `notify_waiters()`, which stores no permit.
  An event pushed between the drain and the park was buffered and never woke the caller; the scripted broker sends each of these events exactly once, so nothing woke it afterwards either, which is the likely cause of the `scalable_assignment_rebalance_parity` differential test sometimes hanging until the CI job timeout; the new regression tests show that the window exists, not that it caused that CI run.
  Each waiter now arms its `Notified` before the drain, the enroll-before-drain idiom `next_replicated_subscription_marker` already used, on both engines.
  The `scalable_client_equivalence` differential tests also bound every `connect`, lookup and subscribe await by `HANG_GUARD`, so a regression fails in 60 seconds instead of at the job timeout.

- **A parked `next_topic_list_change` or `next_replicated_subscription_marker` now returns `None` when the connection dies, as its documentation promises, instead of waiting forever.**
  Both drivers woke parked scalable-topic waiters on each I/O-failure path (read error, end of stream, undecodable frame, write error) but never pulsed `topic_list_notify` or `replicated_subscription_marker_notify`, and a parked waiter only re-checks `is_closed()` when it is woken.
  Each of those paths now calls one `wake_close_waiters` helper that pulses all three per-client notifies, on both engines.

- **The e2e suite pins `apachepulsar/pulsar:4.2.4` instead of tracking `latest`, which moved to Pulsar 5.0.0 on 2026-10-01 and no longer prints the start-up line the harness waits for ([ADR-0109](specs/adr/0109-pin-the-e2e-broker-image-tag.md)).**
  Every shard had been failing with `WaitContainer(StartupTimeout)` and the PIP-33 two-cluster compose fixture, which also ran `latest`, failed to come up; `MAGNETAR_PULSAR_IMAGE_TAG` still overrides the tag for the suites.
- **A detached partition no longer parks a bounded keyless producer pipeline.** Round-robin sends now scan the ready child producers and route to one that can drain a send; recovered children rejoin the rotation. Non-empty keys retain their partition for ordering, as do explicit single-partition and custom routes. If every child is unavailable, sends still receive their configured timeout or terminal error. `PartitionedProducer::not_ready_partitions()` reports child indices observed unavailable during its scan; its readiness path reads an atomic broker-attachment hint without a connection or slot lock. The protocol send-drain gate remains authoritative if an attachment changes concurrently. (issue #463; [ADR-0110](specs/adr/0110-route-around-unready-partitioned-producer-children.md))
- **`memory_limit` is now one budget per client, shared by every physical connection, instead of one full budget per connection.**
  `ClientBuilder::memory_limit(bytes, policy)` is documented as Java's `ClientBuilder#memoryLimit`, where one `MemoryLimitController` per `PulsarClientImpl` bounds every producer of the client.
  Magnetar kept the counter on each runtime `ConnectionShared`, and every pool entry — each `connections_per_broker` sibling, each proxy pool entry, each replacement connection — built its own, so a client with N connections admitted N times the configured bytes.
  One `magnetar_proto::MemoryLimitController` is now built by the bootstrap connection and shared with every connection the client opens, on both engines; `MemoryLimitExceeded.current` reports the client-wide aggregate.
  Under `ProducerBlock`, a release on one connection now wakes sends parked for any other.
  A connection built without a client keeps a private budget, a limit of `0` still means unlimited, and the strict `current + requested > limit` rejection is unchanged.
  (issue #867; [ADR-0111](specs/adr/0111-share-one-memory-limit-controller-per-client.md))

- **A publish now holds its memory reservation until it leaves the client, so a dropped send future no longer frees bytes the client still retains.**
  The reservation used to be released when the `SendFut` completed or was dropped, so a fire-and-forget send gave its bytes back immediately while its payload stayed in the producer's pending queue for receipt correlation and reconnect replay — the budget could be exceeded without bound.
  The reservation now travels inside the publish's `OpSend` and is released exactly once when that op leaves the client: the broker's receipt (each message of a batch on its own), the broker's send error, the send timeout, the producer's close acknowledgement, a producer-open or terminal connection failure, or the reset of a batch that cannot be replayed.
  A reconnect that replays a retained publish neither releases nor charges it again.
  This is Java's lifetime: `ProducerImpl` releases a publish's memory when the op leaves `pendingMessages`, never when the caller's future is cancelled.
  What is counted is unchanged — the payload length after the runtime's compression and encryption — and it is still not a process memory limit.
  Consequence for fire-and-forget under `ProducerBlock`: a send held back by a full budget owns its message until it reserves, so dropping its future before then cancels it — the message is never published and no error surfaces, only a `debug!`.
  A producer that drops the futures `send` returns reaches that state once its in-flight publishes fill the budget; await the future, or use `FailImmediately` and observe `MemoryLimitExceeded`.
  (issue #867; [ADR-0111](specs/adr/0111-share-one-memory-limit-controller-per-client.md))

- **A `ProducerBlock` send can no longer park forever after a partial release.**
  The parked-waker `Slab` freed its keys on every release, so a woken send whose re-check still failed re-registered under the same key and then cancelled its "previous" key — its own fresh registration — and was never woken again; the same stale cancel could evict another parked send.
  Parked sends are now keyed by ids that are never reused, so cancelling a stale id is a no-op.
  (issue #867; [ADR-0111](specs/adr/0111-share-one-memory-limit-controller-per-client.md))

- **A send still pending when the broker acknowledges its producer's close now fails instead of hanging, and releases its bytes.**
  `close()` stops batch flushing, so a message left in the batch container never reached the broker and its future never resolved.
  On the close acknowledgement the producer's remaining sends now resolve with a terminal error (`PeerClosed` on both engines), mirroring Java's `ProducerImpl#closeAndClearPendingMessages`.
  Only the acknowledgement of the close this client last issued for the producer does so, never the late acknowledgement of an older close for a reused producer id (issue #406).
  (issue #867; [ADR-0111](specs/adr/0111-share-one-memory-limit-controller-per-client.md))

- **A consumer or `Reader` over a topic of compressed batches now reads it, instead of delivering nothing and stalling for good.**
  A Java producer compresses the WHOLE packed batch body (`BatchMessageContainerImpl`), and a Java consumer decompresses it before it splits it into members (`ConsumerImpl.uncompressPayloadIfNeeded`, then `receiveIndividualMessagesFromBatch`).
  `ConsumerState::deliver` split first, so it read the codec's output as member sizes, a length guard fired, and no member was queued.
  Nothing queued meant nothing popped, so the `numMessagesInBatch` permits the broker charged for the entry were never refunded, and once the loss passed half the receiver queue no `CommandFlow` was ever sent again — with nothing logged.
  Reproduced on `apachepulsar/pulsar:4.0.4`: `pulsar-perf produce -bm 20 -z LZ4` in, zero messages out of a `receiver_queue_size(1000)` Reader, and the broker reporting `availablePermits = -1000`.
  The issue's first hypothesis, a permit debited per entry rather than per member, was ruled out: uncompressed batches always streamed.
  `deliver` now decompresses a compressed batched entry as one body before splitting it, and a member surfaced that way carries `compression = None` so neither engine decompresses it a second time; an unbatched compressed message is still decompressed after the pop, as before.
  A batched entry no layout can decode — an unknown codec, an `uncompressed_size` above the frame ceiling, a corrupt body — no longer wedges the consumer: every position the broker charged for it is debited and refunded at delivery, and the entry logs one structured `warn!`.
  That is one permit per charged position, where Java's `discardCorruptedMessage` refunds one for the whole entry.
  The entry is not acknowledged, so a durable subscription's mark-delete position stays behind it.
  The moonpool consumer gains the same reading of compressed batches through the shared state machine; its producer still refuses every codec.
  (issue #860; [ADR-0112](specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md))

- **A compressed batch magnetar produces is now readable by Java, and by magnetar — this changes its wire layout.**
  The tokio engine compressed each payload in `Producer::send`, before the state machine decided to batch it, and `ProducerState::flush_batch` then stamped a batch-level `compression` and `uncompressed_size` on a concatenation nothing compressed, with `uncompressed_size` holding the sum of the compressed member sizes.
  Java `pulsar-client consume` read 0 of 100 messages from such a topic.
  magnetar could not read it either: each member reached `receive()` as `decompress: decompressed size mismatch`, because the post-pop decompression checked it against the batch-level size.
  `flush_batch` now compresses the whole concatenation once and stamps its pre-compression length as `uncompressed_size`, the Java layout, and an unbatched payload is compressed in `queue_send` before the chunking decision, so the chunk count comes from the compressed size.
  The codecs moved into `magnetar_proto::compress` for this; `magnetar_runtime_tokio::compress` re-exports them, and `magnetar-proto` now links two C libraries, `zstd-sys` and `libz-sys`.
  The batch byte budget and the tokio memory reservation now count uncompressed bytes, as Java's do.
  magnetar still reads the old layout, and now actually decodes it, so existing backlogs — `access-logs-forwarder` produces with LZ4 and batching — drain.
  **A magnetar consumer at 1.7.2 or older wedges on the new layout** exactly as it wedges on Java's — nothing delivered, no `CommandFlow`, nothing logged — so in a mixed fleet upgrade every consumer before any producer.
  (issue #860; [ADR-0112](specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md))

- **A one-message batch now reaches the application as its payload, not as its batch framing.**
  `ProducerState::flush_batch` stamps `num_messages_in_batch = Some(1)` when it flushes a single message — a publish-delay flush of one send — but `ConsumerState::deliver` treated only `num_messages_in_batch > 1` as a batch, so a magnetar consumer handed `[u32][SingleMessageMetadata][payload]` to the application as the payload, with no error.
  `deliver` now treats any entry carrying `num_messages_in_batch` as a batch, as Java's `ConsumerImpl.messageReceived` does.
  (issue #860 review; [ADR-0112](specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md))

- **A send that does not fit the pending batch no longer overtakes it on the wire.**
  `ProducerState::queue_send` emitted such a message at once while the batch it could not join waited for its flush, so three 400-byte sends against a 1000-byte batch cap left the client as sequence 2, then 0 and 1 — reordered for every consumer, and with broker deduplication enabled the lower sequence ids arriving second would be dropped.
  It now flushes the pending batch first and starts the next batch with the new message (Java `ProducerImpl.doBatchSendAndAdd`); a message too large for any batch is sent on its own right after the flush.
  (issue #860 review; [ADR-0112](specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md))

- **An encrypting producer with batching enabled now sends every message as its own entry, so its consumers can decrypt it.**
  `flush_batch` builds the batch's metadata fresh, so a batch of encrypted members went out without their `encryption_keys` and no consumer could decrypt it.
  Until batched + encrypted is Java-compatible, a payload whose metadata already carries `encryption_keys` or names a codec is never batched and never compressed again; the engine compresses an encrypting producer's payload before it encrypts it and names the codec itself.
  Expect more, smaller entries from such a producer.
  (issue #860 review; [ADR-0112](specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md))

- **The replicator and scalable-topic e2e suites now run against the broker configuration they ask for.**
  Both exported `PULSAR_PREFIX_*` variables to a plain `bin/pulsar standalone`, which ignores them: `e2e_shadow_topic_replicator.rs` ran against a broker with authentication and authorization off, and `e2e_scalable_topic.rs` left PIP-483 auto split/merge on despite `scalableTopicAutoScaleEnabled=false`.
  The shared fixture applies the configuration with `bin/apply-config-from-env.py` before the broker starts, and the replicator suite's in-container `pulsar-admin` calls now authenticate as the admin role and must exit zero.
  ([ADR-0115](specs/adr/0115-share-one-version-agnostic-pulsar-e2e-fixture.md))

### Changed

- **Dependency floors are updated for `aws-lc-rs ^1.18.2`, `opentelemetry ^0.33.1`, `opentelemetry_sdk ^0.33.1`, `proptest ^1.12.0`, `rustls ^0.23.46`, `rustls-native-certs ^0.8.5`, `schemars ^1.2.3`, `serde_json ^1.0.154`, `tokio ^1.53.3`, `tokio-util ^0.7.20`, `uuid ^1.28.0`, and `zstd ^0.14.2`.** Cargo regenerated the root and standalone fuzz workspace lockfiles for the updated manifests.
  (ADR-0114)

- **BREAKING (`magnetar-admin`): `namespace_get_retention`, `topic_get_retention`, `namespace_get_persistence`, `namespace_get_dispatch_rate`, `namespace_get_subscription_dispatch_rate`, `namespace_get_replicator_dispatch_rate` and `namespace_get_publish_rate` now return `Option<_>`, `None` when the policy is unset at that level.**
  Retention, persistence, dispatch rate and publish rate used to fold a `204`, empty, `null` or `{}` body into the struct's `Default`, which is a client-side constant: `PersistencePolicies::default()` is `2/2/2/0.0` while a broker's effective `managedLedgerDefault*` can be `3/3/2/1.0`, and `DispatchRate::default()` is `-1` (unlimited) whatever the broker's `dispatchThrottlingRatePer*`.
  The client therefore reported values the cluster never returned.
  The subscription and replicator dispatch-rate getters used the strict decoder instead and failed with a decode error on the same empty body.
  All seven now share `json_ok_unset_policy`, which folds the four unset shapes to `None` and decodes anything else strictly, matching the `null` Java's admin client surfaces; the topic-level getters already behaved this way.

- **BREAKING: the vendored `PulsarApi.proto` moves from `v5.0.0-M1` to the GA release `v5.0.0`.**
  The revision is `apache/pulsar` `b7b03f72cd4f81d501570588fcf3433ee035629b`, taken as the "another §D4 bump" [ADR-0093](specs/adr/0093-pip-460-upstream-wire-surface.md) §D1 foresaw; `PulsarMarkers.proto` is byte-identical and `ProtocolVersion` stays `v21`.
  The change over M1 is purely additive: PIP-486 entry-bucketing fields (`MessageMetadata.entry_hash_min` / `entry_hash_max`, `KeySharedMeta.entryBucketDispatch`, `SegmentInfoProto.entry_bucket_splits`, `ScalableAssignedSegment.bucket_ranges`), `CommandScalableTopicLookup.create_if_missing`, and `BaseCommand` type 82, `CommandScalableTopicUnsubscribe`.
  **BREAKING CHANGE** (`magnetar-proto` only, re-exported as `magnetar::proto`): the generated `pb` surface follows the 5.0.0 schema, and the `magnetar` façade is unaffected. The six new fields are required in struct literals of `MessageMetadata`, `KeySharedMeta`, `SegmentInfoProto`, `ScalableAssignedSegment` and `CommandScalableTopicLookup`, `pb::base_command::Type` gains `ScalableTopicUnsubscribe` (an exhaustive `match` stops compiling), and `pb::ScalableAssignedSegment` no longer derives `Eq` or `Hash` because it now holds a message-typed field.
  The wire bytes this client sends are unchanged by the bump itself.
  (ADR-0093 amendment 2026-10-12)

- **BREAKING: the scalable-topic lookup takes a `create_if_missing` flag and states it explicitly; the read-only lookup behind `magnetarctl topic-info` never creates a topic.**
  On Pulsar 5.0.0-M1 a lookup of a missing `topic://` topic failed with "Scalable topic not found"; on 5.0.0 a lookup that leaves the new `create_if_missing` field unset (default `true`) auto-creates the topic, subject to the broker's auto-creation policy.
  `Connection::open_scalable_topic_session`, `Client::scalable_topic_lookup` on both runtimes and the `ScalableTopicsApi::scalable_topic_lookup` trait method gain a `create_if_missing: bool` parameter, passed last, and the lookup command always carries it explicitly, `true` and `false` alike; an M1 broker skips the unknown field.
  **BREAKING CHANGE** (`magnetar-proto`, re-exported as `magnetar::proto`, plus the two runtime `Client`s and the `ScalableTopicsApi` engine hook): any direct caller of those entries must pass the flag. The `PulsarClient` signatures are unchanged.
  `PulsarClient::scalable_stream_consumer` opens a consumer, so it passes `true` as the Java v5 client does on every explicit single-topic path (`DagWatchClient.java:77-79`, `Commands.java:1793-1799` at `v5.0.0`).
  `PulsarClient::lookup_scalable_topic` passes `false`: it is read-only, so `magnetarctl topic-info` reports "not found" for a missing topic on M1 and 5.0.0 alike instead of creating it on 5.0.0.
  `scalable_topic_subscribe` is unchanged; `CommandScalableTopicSubscribe` has no such field.
  At the time this wire update landed, unsubscribe was decoded but not sent and PIP-486 metadata was ignored; the current GA `StreamConsumer` implementation closes that gap with type-82 unsubscribe and sticky bucket children. The M1 protocol has neither capability and retains its prior cleanup path.
  (ADR-0093 amendment 2026-10-12)

- **The whole e2e suite runs on Pulsar 4.2.5 and 5.0.0 for every pull request, and on 4.0.14 every night.**
  `4.2.5` (what Clever Cloud runs, and the last release before 5.0) is now the default broker in place of `4.2.4`; `5.0.0`, the new upstream LTS, is a second axis of the per-PR `e2e` job; `4.0.14`, the 4.0 LTS and minimum supported broker, runs in the new `e2e-nightly.yml` (05:47 UTC and on dispatch).
  The four e2e shards are now the reusable workflow `e2e-pulsar.yml`, called once per version with `MAGNETAR_PULSAR_IMAGE_TAG` set from the matrix, so a pull request pays four more e2e cells (nine instead of five) and the version is in every cell name (`e2e (Pulsar 5.0.0) / e2e 3/4`); the required-check names change.
  `e2e_consumer_drop.rs` and `e2e_reconnect_safety.rs`, pinned to `4.0.13` without a reason, now use `Broker::Default` and so honour `MAGNETAR_PULSAR_IMAGE_TAG` again; only the PIP-460 tests (Pulsar `5.0.0` GA, which replaces the `5.0.0-M1` milestone now that the vendored protocol is the GA release) and the test that a pre-5.0 broker refuses scalable topics (`4.2.5`, a literal of its own) still pin.
  `e2e_replicated_subscriptions` runs only on the `4.2.5` axis: the PIP-33 two-cluster compose is a 4.2.5 fixture, so only that run brings it up and selects the target, and porting it to 5.0 and 4.0 is separate work.
  `check-e2e-fixture` reads the `pulsar:` axis: it fails when the axis, the tag constants, the pre-pulls, `FIXTURE_TAGS`, the compose pin or the `MAGNETAR_PULSAR_IMAGE_TAG` wiring disagree, when the default broker is not an axis value of `ci.yml`, or when no workflow other than `ci.yml` runs `MIN_SUPPORTED_TAG` (4.0.14, the minimum supported broker), and it rejects a `pulsar` axis written as a block list or in a flow mapping.
  `4.0.13` and `4.2.4` are no longer pulled by CI; `scripts/performance_campaign.py` keeps both, and `5.0.0-M1`, in `FIXTURE_TAGS` for one nightly cycle (the first nightly after this change measures against a base that still boots them), drops the unused `latest`, `4.0.4` and `4.2.3`, and reads the default image from the fixture instead of naming it.
  Landing the axes also found three suite assumptions that releases changed: shadow topics are opt-in (`enableShadowTopics=false`) from 4.0.14, 4.2.5 and 5.0.0, so `e2e_shadow_topic` and `e2e_shadow_topic_replicator` enable them, and Pulsar 5.0.0 does not acquire a namespace bundle on a direct producer attach, so `e2e_moonpool_direct_broker_authority` looks the topic up through the real broker first; no assertion changed.
  ([ADR-0116](specs/adr/0116-run-the-e2e-suite-on-a-pulsar-version-matrix.md), superseding [ADR-0109](specs/adr/0109-pin-the-e2e-broker-image-tag.md))

- **Runtime API: the per-connection memory-limit fields of `ConnectionShared` are replaced by the shared `memory_limit` controller.**
  On both engines `ConnectionShared` loses `memory_limit_bytes`, `memory_used`, `memory_limit_policy`, `memory_wakers`, `try_reserve_memory`, `release_memory`, `try_reserve_memory_or_register` and `cancel_memory_waker`, and gains `memory_limit: Arc<magnetar_proto::MemoryLimitController>` plus a `with_auth_and_memory_limit` constructor.
  `magnetar_proto` gains `MemoryLimitController`, `MemoryReservation`, `MemoryWaiterId`, `MemoryLimitExceeded`, `ProducerSlot::queue_send_reserved`, `ProducerState::queue_send_reserved` and `Connection::send_reserved`.
  `OpSend` gains a crate-private reservation, so it can no longer be constructed outside `magnetar-proto`, and a `reserved_bytes()` accessor; `ProducerState::apply_receipt`, `apply_send_error`, `drain_timed_out_sends`, `drain_pending_sends` and `snapshot_pending_sends` now return the removed `OpSend`s so the caller releases their reservations outside the per-slot lock.
  The `magnetar` façade surface is unchanged.
  (issue #867; [ADR-0111](specs/adr/0111-share-one-memory-limit-controller-per-client.md))

- **The `performance` workflow runs nightly on `main` instead of on every pull request.**
  It compares `main`'s head against the head the last successful nightly measured, skips when `main` has not moved, and still runs on manual dispatch, so a branch that needs a measurement dispatches it.
  Pull requests no longer wait on its thirteen release builds; the fixed Moonpool seeds 1–32 it replayed per PR now run nightly, while `ci.yml`'s `seed-replay` keeps the open registry seeds on every PR.
  ([ADR-0113](specs/adr/0113-run-performance-measurement-nightly.md))
- **Dependencies:** bumped workspace manifest floors — `opentelemetry` 0.32.0→0.33.0, `opentelemetry_sdk` 0.32.1→0.33.0, `tokio` 1.53.1→1.53.2, `tokio-rustls` 0.26.5→0.26.6, `rustls-openssl` 0.4.1→0.4.2, `uuid` 1.26.1→1.27.0, `zeroize` 1.9.0→1.9.1, and `thiserror` 2.0.20→2.0.21 — and refreshed `Cargo.lock`.
  The `opentelemetry` feature's `otel::extract_context` and `otel::attach_context` families return `opentelemetry` types, so an application enabling that feature must move its own `opentelemetry` dependency to 0.33 as well.
  `matchit` stays at 0.8.4 because `axum` 0.8.9 requires that exact version.
- **Fuzz workspace:** `crates/magnetar-proto/fuzz` now commits its `Cargo.lock`, moves `prost` 0.13→0.14 to match the main workspace, and raises `libfuzzer-sys`, `arbitrary` and `bytes` to explicit current floors.

- **Dependabot version updates are removed.**
  `.github/dependabot.yml` is deleted: its Cargo PRs bumped `Cargo.lock` alone, which the workspace does not take, and stayed open after the manifest floors moved.
  Dependency and action bumps land by hand, raising manifest floors and refreshing the lockfiles in the same changeset; Dependabot alerts and security updates are repository settings and unchanged.
  ([ADR-0114](specs/adr/0114-bump-dependencies-through-manifest-floors-without-dependabot.md))

- **The e2e suite boots Pulsar through one shared fixture and waits for the broker to serve `public/default` instead of for a log line.**
  The sixty-two per-file copies of the image constants, the `PULSAR_MEM` budget and the start-up chain are replaced by `crates/magnetar/tests/common/pulsar.rs`, where a suite selects a `Broker` (`Default`, `V4Lts`, `Scalable`) rather than a tag.
  Readiness is `GET /admin/v2/namespaces/public/default` answering 200 — the one signal that holds on 4.0.14, 4.2.4, 4.2.5 and 5.0.0, whose structured log never prints `Created namespace public/default` — followed by a check that `GET /admin/v2/brokers/version` reports the requested tag's `MAJOR.MINOR`.
  No tag changes: the default stays `4.2.4`, the three 4.0 LTS suites stay on `4.0.13`, the PIP-460 tests on `5.0.0-M1`; `MAGNETAR_PULSAR_IMAGE_TAG` no longer overrides `e2e_consumer_drop.rs`, whose `4.0.13` is now a pin, and `MAGNETAR_PULSAR_IMAGE_TAG=5.0.0` starts under the fixture (`e2e_pulsar` green).
  `cargo run -p xtask -- check-e2e-container-memory` becomes `check-e2e-fixture` (CI job `e2e-fixture`): a Pulsar container or an `apachepulsar/pulsar:` reference outside `crates/magnetar/tests/common/` fails, and the fixture's tag constants must equal the `docker pull` list of `ci.yml`, sit in `FIXTURE_TAGS` and match the PIP-33 compose pin.
  `e2e_batch_chunk.rs` drops its self-referential `default_image_tag_tracks_latest_pulsar_four`, and `scripts/performance_campaign.py` overlays `tests/common/` onto the nightly's base checkout.
  ([ADR-0115](specs/adr/0115-share-one-version-agnostic-pulsar-e2e-fixture.md), amending [ADR-0109](specs/adr/0109-pin-the-e2e-broker-image-tag.md))

- **BREAKING: `AvroSchema` is opt-in behind a `schema-avro` Cargo feature, so a default build no longer compiles `apache-avro`.**
  `magnetar-proto` gains `schema-avro = ["dep:apache-avro"]` and the `magnetar-driver` façade forwards it as `schema-avro = ["magnetar-proto/schema-avro"]`; both leave it off by default, and `magnetarctl` does not enable it.
  Only `AvroSchema` moves behind the feature: Bytes, String, the primitive and temporal schemas, `JsonSchema`, Protobuf, ProtobufNative, KeyValue, AutoConsume and AutoProduceBytes stay always available, and the wire behaviour of `AvroSchema` is unchanged.
  Turning the feature on adds 33 crates to a default `magnetar-proto` or `magnetar-driver` build (60 → 93 and 107 → 140 unique crate versions in `cargo tree -e normal`, measured 2026-10-13).
  **BREAKING CHANGE** (the `magnetar-driver` façade as well as `magnetar-proto`, re-exported as `magnetar::proto`): code that names `magnetar_proto::schema::AvroSchema`, or `magnetar::proto::schema::AvroSchema`, no longer compiles until the feature is enabled, with `magnetar-driver = { version = "…", features = ["schema-avro"] }` or the same feature on a direct `magnetar-proto` dependency.
  rustc reports the missing import and names the feature that gates it.
  The `JsonSchema` unit test that parses `schema_data` as Avro and the Avro e2e test link `apache-avro` themselves and run in every build, and `ci.yml` now lints `magnetar-proto` and the façade library and documents `magnetar-proto` with default features, because `--all-features` always turns the feature on.
  `magnetar-proto` builds its docs.rs documentation with the feature.
  ([ADR-0117](specs/adr/0117-make-avro-schema-support-opt-in-behind-schema-avro.md), amending [ADR-0066](specs/adr/0066-release-1-0-0-first-stable.md))

- **Dependencies:** removed the manifest entries and Cargo features nothing used, and `Cargo.lock` drops 17 packages (the `proptest` and `rstest` closures).
  Workspace entries `pin-project-lite`, `http`, `proptest` and `rstest` are gone; `tracing` leaves `magnetar-admin`, `magnetar-auth-sasl`, `magnetar-fakes` and `magnetar-messagecrypto`, `http` leaves `magnetar-admin`, `pin-project-lite` and `tokio-util` leave `magnetar-runtime-tokio`, `anstream` leaves `magnetarctl`, and `proptest`, `rstest` and `tempfile` leave the `magnetar-proto` dev-dependencies.
  `url` becomes a dev-dependency of the façade, `tracing` one of `magnetar-differential`, and `serde_json`, `thiserror` and `tracing` in `magnetar-auth-athenz` are compiled only with its `zts` feature.
  The `tokio` features are narrowed to what each crate uses: `["sync"]` for `magnetar-runtime-moonpool`, `rt-multi-thread` alone for `magnetarctl`, and no `rt-multi-thread` for the `magnetar-differential` library.
  `rustls` is no longer asked for its `logging` feature, so the `rustls` instance magnetar builds stops emitting `log` records unless another crate in the build enables the feature; nothing in this workspace consumes them, because no `log` to `tracing` bridge is active in any build.
  Floors are unchanged.

## [1.7.2] - 2026-09-21

### Fixed

- **`Consumer::resubscribe()` now closes the consumer before re-subscribing it, instead of handing the broker a second permit window it never agreed to.**
  The in-place recovery re-emitted `CommandSubscribe` for the SAME, still-live consumer id, on the premise its own documentation stated: "the broker recreates its dispatcher slot at `availablePermits = 0`".
  Apache Pulsar does not.
  `ServerCnx.handleSubscribe` looks the consumer id up in its own per-connection `consumers` map before anything else, and a `consumers.putIfAbsent` hit on an already-completed consumer logs a warning, calls `sendSuccessResponse(requestId)`, and returns — no new `Consumer`, no dispatcher or subscription touch, and nothing on that branch reads `MESSAGE_PERMITS`, `availablePermits` or `flowPermits`.
  Verified identical at v4.0.4 `ServerCnx.java:1320-1326`, v4.2.4 `:1408-1414` and master `:2037-2044`; the sibling branches are deliberately not no-ops (a still-pending creation is answered `ServiceNotReady`, an exceptionally-completed one a mapped error), and neither `SubType` nor durability is read there at all.
  So the client zeroed its permit mirrors against a broker state that never happened, the broker kept its slot and its balance, and the re-subscribe `Success` then granted a full fresh `receiver_queue_size` window on top of what the broker already held — once per recovery attempt, while the wedge the call exists to clear could not move.
  Measured on the differential harness with a faithful live-id broker model: one recovery took an 8-message receiver queue's broker-observed balance from `8` to `16`.
  Issue #414 reported `availablePermits = -177300` on one ghost consumer with an empty name, not on a measured subscription aggregate. The proven client over-grant moved a live slot's counter in the opposite direction but was not shown to cause or repair that production value.
  The recovery is now two phases on the same live socket, with no transport reconnect: a `CommandCloseConsumer` for this consumer id, and then — on that close's `Success` only — the permit-mirror zeroing, the issue #346 in-flight-ack sweep, and the `CommandSubscribe` whose own `Success` releases the initial `CommandFlow`.
  Every mutation moved to the second phase, so a broker that rejects the close leaves the consumer byte-for-byte as the caller found it: still wedged, but still holding the positive `permit_balance` that `is_stall_candidate` requires, so it stays visible to the watchdog and eligible for another attempt.
  Zeroing up front and then failing to close would have produced a consumer that is wedged AND undetectable.
  `Failover` and non-durable subscriptions are now refused outright, returning `Err` without emitting anything: the close is real, so for a `Failover` consumer it triggers an election and a priority-order reshuffle to repair one slot, and for a non-durable one it discards the cursor that lives only as long as the consumer, making the re-attach restart from the configured start position (ADR-0099).
  Both refusals sit in `resubscribe_consumer_in_place` and not in the eligibility predicate shared with issue #307's broker-initiated `CommandCloseConsumer` arm, where the broker has already closed the consumer and refusing would only leave it detached forever.
  Three consequences are worth planning for.
  A recovery now costs one extra broker round trip before the grant re-arms.
  It also costs real redelivery: the broker genuinely drops the consumer, so everything it held un-acked returns to the subscription's redelivery pool, and acks the grouping tracker emits inside the close-to-re-subscribe window are dropped and their messages redelivered — at-least-once is preserved, duplicates are not.
  And `consumer_stall_auto_recovery` no longer pays down a dispatcher-wide leak: ADR-0103's "one attempt credits the aggregate back exactly `receiver_queue_size`" was true only because of the over-commit removed here, so one attempt is now permit-neutral on the subscription's aggregate and `pulsar-admin topics unload` remains the escalation for a negative counter.
  A connection lost between the two phases is won by the reconnect path — `reset` and `fail_all_pending` drop the pending close without leaking an outcome, and `rebuild_consumers` owns the re-attach — and a racing issue #307 broker close leaves exactly one `CommandSubscribe`, not two.
  (issue #414; [ADR-0108](specs/adr/0108-close-then-resubscribe-for-in-place-consumer-recovery.md), amending ADR-0101 §3's step list and its `availablePermits = 0` premise and superseding ADR-0103's budget arithmetic)

- **A dropped `ack()` future no longer leaks a permanent `outcomes` entry — same issue #241 leak shape as the producer-close fix, now on the ack bookkeeping.**
  Both runtime engines' `RequestFut::drop` clear the parked waker and take any outcome that already landed, but neither calls `cancel_request`: `magnetar-runtime-moonpool/src/consumer.rs` and `magnetar-runtime-tokio/src/consumer.rs` both stop at `unregister_waker` + `take_outcome`.
  So a caller that dropped its `ack()` future before it resolved — a `select!` timeout, a cancelled task — left the `pending_requests` entry behind with no waker, which is exactly the state three sweeps in `crates/magnetar-proto/src/conn.rs` then hit: `fail_acks_orphaned_by_consumer_reattach` (the same-broker `CommandCloseConsumer` sweep, issue #346), the `ack_response_timeout` backstop reap in `handle_timeout`, and the `AckResponse` command arm.
  All three recorded an `OpOutcome` in the connection's `outcomes` map unconditionally, mirroring neither the `Success` arm's `unsubscribe_has_waiter` guard nor its `ProducerCloseForgotten` / `ConsumerCloseForgotten` fire-and-forget handling, both added for issue #241's continuous-eviction leak.
  Nothing ever prunes `outcomes` wholesale — entries leave only via `take_outcome` or `cancel_request` — so every dropped ack whose resolution reached one of these three sites left one permanent entry.
  The two sweep sites now record an outcome only when `self.wakers` still holds a waker for the request, mirroring `unsubscribe_has_waiter`; the `AckResponse` arm now records one only when `pending_requests.remove` actually found an entry, mirroring the `Success` arm's `None => {}` case — a late broker reply for an ack an earlier sweep already resolved no longer overwrites `outcomes` with a second, undrainable entry.
  `pending_requests.remove`, the `total_acks_failed` accounting, and the emitted `ConnectionEvent::AckResponse` stay unconditional in all three sites; only the `outcomes` write and its paired wake are guarded.
  A caller that still holds its `ack()` future sees no change: the guard only ever skips a record nothing is left to consume.
  (issue #346-adjacent, same defect class as issue #241; not issue #414 — no `resubscribe_consumer_in_place` call is involved)

- **A dead-lettered dispatch unit now returns its flow permit, so a poison-heavy `Shared` subscription no longer wedges at `availablePermits=0`.**
  The broker charges one permit per dispatch unit — `Consumer#sendMessages` debits `ackedCount - totalMessages` — and a unit the client will route to its dead-letter buffer is inside `totalMessages`, because the broker has no idea what the client intends to do with the entry.
  `ConsumerState::classify_and_queue` mirrored that debit correctly: `record_dispatch_unit()` runs unconditionally, before the queued-versus-dead-lettered branch.
  What it never did was hand the permit back.
  `consumed_since_flow` — the counter `maybe_flow` compares against `max(receiver_queue_size / 2, 1)` — was credited only by `pop_message`, the incomplete-chunk buffer, and the PIP-33 marker filter, and a dead-lettered unit is never queued, so it is never popped.
  No later path compensated either: `drain_dead_letter` is a `std::mem::take`, `Connection::ack` never touches the flow ledger, and `republish_dead_letters` is drain, send, ack.
  So each dead-lettered unit was a net `-1` permit, drifting one way by exactly the dead-letter count until a churn boundary zeroed both mirrors.
  A receiver queue's worth of poison drove `permit_balance` to zero with `consumed_since_flow` still at zero, and nothing could recover it: `maybe_flow` was unreachable with nothing left to pop, `is_stall_candidate` requires `permit_balance > 0` so the issue #414 watchdog and ADR-0103's automatic recovery never fired, and `is_flow_starved` is read only by the Failover promotion re-arm and `Connection::initial_flow` — churn and election boundaries a `Shared` subscription never reaches on its own.
  The broker showed `availablePermits=0` and `msgRateOut=0` with no error and no reconnect, and `Consumer::available_permits()` read `0`.
  The dead-letter branch now calls `record_broker_permit_consumed()` before it buffers the message, which is the rule the other three refund sites already followed and the one Java follows in both dispatch shapes: `ConsumerImpl.messageReceived` calls `increaseAvailablePermits(cnx)` immediately after it skips an over-redelivered message, and `receiveIndividualMessagesFromBatch` accumulates `skippedMessages` and calls `increaseAvailablePermits(cnx, skippedMessages)` once per entry.
  There is no new emission site: `conn.rs`'s `Message` arm already calls `maybe_flow()` after every `deliver`, so the inbound frame that crosses the half-queue threshold carries the `CommandFlow` out, batched entries whose members all dead-letter included.
  The invariant is now uniform — `granted window == permit_balance + consumed_since_flow + queue.len()` — with `Delivered` refunded at pop, `Buffered` refunded at buffering, `Dropped` moving neither side, and an ADR-0105 ack-set-cleared position moving neither side because the broker never charged it.
  Two consequences are worth planning for.
  The accidental backpressure is gone, so a poison-heavy topic keeps dispatching and `dead_letter_pending` — an unbounded `Vec` — grows until the application calls `drain_dead_letter` or `republish_dead_letters`; nothing auto-drains it.
  And permits ALONE no longer wedge the consumer: a dead-lettered unit stays unacked at the broker until `republish_dead_letters` acks it, so an application that never drains still stops at the broker's `maxUnackedMessagesPerConsumer`.
  On upgrade, a subscription that had parked at `availablePermits=0` resumes draining and its DLQ topic may receive a burst.
  (issue #437; ADR-0107, amending ADR-0082's "pop-driven `consumed_since_flow`" parenthetical and ADR-0105's "`consumed_since_flow` only moves on `pop_message`" clause)

- **A `Failover` consumer whose permit balance was drained to zero without crossing the flow threshold is re-armed on promotion.**
  `ConsumerState::is_flow_starved` is `true` when the broker has dispatched every granted permit and even popping the whole remaining queue could not push `consumed_since_flow` across the half-queue threshold — so `maybe_flow` is unreachable and both sides wait on each other forever.
  It is now read by both `initial_flow` gates: the issue #307 `CommandActiveConsumerChange { is_active: true }` promotion re-arm and `Connection::initial_flow` itself, whose additive `granted_permits == 0` gate a previously-fed consumer never satisfies again outside a churn boundary.
  A fed consumer with permits still in flight gets no grant, so the issue #427 no-double-grant contract is unchanged.
  This was shipped before the issue #437 refund above and is retro-documented here; with the refund in place the predicate is no longer reachable through well-formed wire frames and remains as defence-in-depth for a broker-side debit the client mirror missed.
  (issue #443, PR #444; recorded in ADR-0107)

- **A broker `CommandCloseProducer` on a connection that stays up no longer leaves that producer detached until the process restarts.**
  `pulsar-admin topics unload` of one partition of a partitioned topic makes the owning broker remove the producer and write the frame on a connection that keeps serving every other producer and consumer on it — no TCP drop, so no supervised reconnect and no `rebuild_producers`.
  The `Type::CloseProducer` arm only shut the send-drain gate and pushed a `ProducerClosedByBroker` event that nothing reads for an already-assembled producer, so the slot sat at `closed = false, broker_ready = false, open_request_id = None` for the life of the connection and every publish the round-robin router sent to that partition failed `code=-1 send timeout` forever.
  The producer is now re-attached in place on the same connection with a bumped `epoch`, exactly as the `CommandCloseConsumer` twin has done since issue #307, and the gate stays shut until the broker's fresh `CommandProducerSuccess` replays the staged publishes.
  A `ServiceNotReady` answer while the bundle reloads — the expected one, since the broker fences the topic before writing the close — rides the existing operation-retry leg (2 s initial backoff plus a lookup) and gives up with a terminal error after the configured budget instead of hanging.
  An `assigned_broker_service_url` on the close takes the same in-place path: no path owned that event shape on a live socket, and an Extensible-Load-Manager multi-phase unload makes it the default close shape.
  A `warn!` now records every such close with the handle, topic, request id, epoch and truncated assigned URL.
  `ProducerClosedByBroker` is surfaced only while a producer open is still in flight, where its parked waiter is the one reader that can consume it; a closed or unknown handle pushes nothing.
  (issue #451; [ADR-0106](specs/adr/0106-reattach-broker-closed-producer-in-place.md))

- **`magnetarctl` no longer rejects the `-1` sentinel when it is passed space-separated on the policy-setting commands.**
  By default clap reads a token beginning with `-` as a flag, and none of these arguments carried one of the opt-ins that relax that, so `--time-minutes -1` was read as an unknown short flag and `magnetarctl admin namespaces set-retention acme/ns --time-minutes -1 --size-mb -1` failed with `error: unexpected argument '-1' found` — even though `-1` is the documented "infinite / unlimited" value on every one of those flags.
  That error also carried clap's own `tip: to pass '-1' as a value, use '-- -1'`, which is wrong here: `--` ends option parsing rather than escaping the next token, so following the tip returned the same `unexpected argument '-1' found` with the tip itself removed.
  `--flag=-1` was the only spelling that worked, and it is not the spelling the help text or the docs suggest.
  Twenty of the affected arguments declare `default_value_t = -1`, so their own default was a value the parser refused when an operator typed it by hand.
  `allow_negative_numbers = true` is now set on all 24 of them, covering `set-retention`, `set-backlog-quota`, `set-dispatch-rate`, `set-subscription-dispatch-rate`, `set-replicator-dispatch-rate` and `set-publish-rate` under both `admin namespaces` and `admin topics`.
  The opt-in gates on the shape of the token rather than on the leading hyphen alone — unlike the broader `allow_hyphen_values` — so a malformed `--time-minutes -1abc` is still rejected and the `=` form keeps working unchanged.

## [1.7.1] - 2026-08-27

### Fixed

- **A re-dispatched batched entry no longer re-delivers, re-tracks, and re-charges the positions the broker already reported as acknowledged.**
  `pb::CommandMessage.ack_set` is the broker's per-position view of the batched entry it is dispatching — bit `i` SET ⇒ position `i` is still unacked, the same convention as the outbound `BatchAckEntry` — and the broker attaches it when `acknowledgmentAtBatchIndexLevelEnabled=true` and it is re-dispatching an entry some of whose positions have already been acked.
  `ConsumerState::deliver`'s batched branch never read it: it exploded `0..num_messages_in_batch` unconditionally and stamped an all-unacked `BatchAckEntry::fresh`, so a 1024-message entry with 1022 positions acked re-delivered all 1024.
  It now builds one `BatchAckEntry` from that bitset and uses it for all three decisions.
  Positions whose bit is CLEAR are decoded and dropped — the payload cursor must still walk them for the positions behind them to parse — and skip `classify_and_queue` entirely, which is the single site that queues the message for the application, registers it with the ack-timeout tracker, and calls `record_dispatch_unit`.
  The permit half is not an optimisation: the broker debits `MESSAGE_PERMITS_UPDATER.addAndGet(this, ackedCount - totalMessages)` as it re-dispatches (`Consumer.java:433-434`), charging only the positions it still expects to be consumed, and Java keeps those positions out of `skippedMessages` so `increaseAvailablePermits` never fires for them either (`ConsumerImpl.java:1798-1862`) — neither side moves for a skipped position, so a mirror that debited the whole entry drifted `ackedCount` further below the broker's real `availablePermits` on every redelivery, one-way and unbounded.
  A vacant `(ledger_id, entry_id)` tracker entry is now SEEDED from the delivered bitset instead of from `BatchAckEntry::fresh`, and an existing one AND-accumulates it (`ManagedCursorImpl.java:2632-2645`), so bits only ever clear and a locally acked position is never re-asserted as unacked.
  Together these kill the metastable loop behind the report: with `ack_timeout` armed, the sweep re-requested positions the broker had already accounted for, the broker honoured the request by re-dispatching the whole entry, the client re-registered them, and the request set grew by `ackedCount` every cycle — which is why raising `ack_timeout` past the run length, with nothing else changed, made the wedge disappear.
  It also unpins the mark-delete position: an entry seeded all-unacked could never reach fully-acked, so its `CommandAck` carried an `ack_set` forever, the broker held the cursor behind it, and the tracker entry leaked for the lifetime of the connection.
  A **missing or short** `ack_set` leaves every position it does not cover unacked — a truncated bitset may never acknowledge a position on the broker's behalf — and an **empty** one reduces to `BatchAckEntry::fresh` by construction, so a first dispatch and every dispatch from a broker running `acknowledgmentAtBatchIndexLevelEnabled=false` are bit-for-bit unchanged.
  `num_messages_in_batch <= 1` ignores the field entirely.
  The one visible behaviour change for an existing deployment is the intended one: where the broker sends the field, an application stops receiving duplicates of positions it already acknowledged.
  ADR-0096's conservative ack-time PIP-54 reconstruction in `Connection::ack` is untouched — it governs an ack with no broker evidence, this governs a delivery that carries it.
  (issue #436; ADR-0105, resolving ADR-0096's deferred receive-side `ack_set` gap)

## [1.7.0] - 2026-08-25

### Added

- **`MultiTopicsConsumer::republish_dead_letters(&C::Producer)`**, inherited by the `PartitionedConsumer` alias — aggregate every child consumer's buffered dead letters into one shared producer destination and return the saturating sum of successful republishes.
  Membership is snapshotted at call start without holding the collection lock across an await, and children run sequentially in deterministic vector/topic order.
  The first child error stops traversal immediately and names that topic; cancellation likewise prevents future child work, while prior successful children remain published and acknowledged without rollback.
  Each child delegates to the existing engine-generic `ConsumerApi::republish_dead_letters`, which confirms replacement publication before ACK, so the aggregate introduces no duplicate runtime logic.

## [1.6.0] - 2026-08-23

### Added

- **`ClientBuilder::consumer_stall_auto_recovery(u32)`** / `ConnectionConfig::consumer_stall_auto_recovery` — opt-in, bounded automatic recovery for the issue #414 stall watchdog.
  With it set, the same `handle_timeout` sweep that emits `ConnectionEvent::ConsumerStalled` also performs the in-place re-attach `Consumer::resubscribe()` performs — zero the permit mirrors, fail the orphaned in-flight acks, re-emit `CommandSubscribe` for the same consumer id, let the broker's `Success` release a fresh initial `CommandFlow` — instead of leaving that to the application.
  This records the original 1.6.0 sequence; the 1.7.2 entry above supersedes it with a required `CommandCloseConsumer` and its `Success` before zeroing the mirrors and subscribing again.
  **At most one attempt per stall episode**, and an episode closes at most once per `consumer_stall_timeout`, so the value caps a sequence that is already rate-limited to one re-subscribe per window: `3` at the recommended 30 s window spends three re-subscribes over ninety seconds and then stops.
  The budget resets on **real progress only** — one broker dispatch unit actually arriving — and deliberately not at the permit-mirror churn boundaries, because the recovery's own re-subscribe is one of them and resetting there would refund every attempt that paid for it, leaving no bound at all.
  An attempt the eligibility gate refuses (closed, unsubscribing, terminally failed, mid-seek, re-attach already in flight) spends no budget and mutates nothing.
  Neither does a **Failover standby**, which a pre-check skips ahead of that gate: once the broker has reported a consumer as standby (`is_active == Some(false)`, issue #348) its silence is the broker behaving correctly, and since a standby never receives the dispatch unit that resets the budget, an unguarded recovery would spend the whole budget on every healthy standby in a failover group and never get it back.
  The stall is still reported for a standby — silence semantics are unchanged — and a consumer promoted to active keeps the full budget it never spent.
  Exhausting the budget logs one `WARN` naming `pulsar-admin topics unload` and then goes quiet, because the last attempt was also the last thing that re-armed the stall window.
  **Default unset**, `0` disables explicitly, and it is **inert without `consumer_stall_timeout`** — no window, no stall episode, nothing to recover from.
  The diagnosis is never suppressed: the stall `WARN` and the `ConsumerStalled` event fire on every episode whether or not recovery acts, and each attempt logs its own `INFO` carrying `attempt` and `max_attempts`.
  Keep the number small. This historical one-window aggregate-credit premise was superseded by ADR-0108; issue #414's `-177300` was a per-consumer ghost-entry value, and the bound exists to escalate when delivery does not resume.
  This narrows ADR-0101's rejection of an automatic watchdog-driven re-subscribe to the unconditional unbounded form it was written about; that form is still rejected and is still the shipped default.
  (issue #414; ADR-0103, amending ADR-0101)

### Changed

- **Dependencies:** bumped workspace manifest floors — `rustls-openssl` 0.3.1→0.4.0, `apache-avro` 0.21.0→0.22.0, `uuid` 1.24.0→1.24.1, `rcgen` 0.14.8→0.14.9, `futures`/`futures-util` 0.3.33→0.3.34, `rustls` 0.23.42→0.23.43, `aws-lc-rs` 1.17.3→1.18.0, `base64` 0.23.0→0.23.1, `http` 1.4.2→1.5.0, `clap` 4.6.4→4.6.6, `thiserror` 2.0.18→2.0.20, `testcontainers` 0.27.3→0.28.0, and `async-trait` 0.1.91→0.1.92 — and refreshed `Cargo.lock`.
  `apache-avro` 0.22 deprecated the free `to_avro_datum`/`from_avro_datum` functions that `AvroSchema::encode`/`decode` called; `crates/magnetar-proto/src/schema/avro.rs` now drives the replacement `GenericDatumWriter`/`GenericDatumReader` builders instead, with the parsing-canonical-form `schema_data()` output and the encode/decode round-trip unchanged (`schema::avro::tests` exercises both).

### Fixed

- **A fresh `Exclusive` / `Failover` subscribe no longer grants the initial consumer permits twice when the broker announces the active consumer.**
  A real broker answers such a subscribe with `CommandSuccess` and then `CommandActiveConsumerChange { is_active: true }` in the same write, so both frames reach the client in one read.
  The issue #307 promotion re-arm therefore ran inside `handle_bytes` while the engine's own post-ack `Connection::initial_flow` was still parked on the resolving subscribe future, and its `granted_permits == 0` gate was legitimately still true at that instant because no grant had been issued yet.
  Both then granted, and the broker held `2 × receiver_queue_size` for a fresh consumer whose mirrors recorded `1 ×` — measured 32 against a configured 16.
  `Shared` subscriptions were unaffected: the broker never sends that command for them, which is why issue #426's fix left the count correct there and this one open.
  `Connection::initial_flow` now grants at most once per attach: it emits a `CommandFlow` only when a `CommandSubscribe` has gone out since the last grant (the broker's freshly created dispatcher slot starts at zero permits) or when the client holds no outstanding grant at all (the churn boundary the #307 re-arm exists for).
  Whichever of the two racing callers arrives first issues the grant; the other is a no-op instead of a second full window.
  The #307 re-arm itself is unchanged and still restores flow for a promoted consumer whose permit mirrors a reset, a terminal subscribe failure, or a same-broker `CommandCloseConsumer` zeroed; `maybe_flow` and `adjust_receiver_queue` are untouched, since replenishment and growth are incremental top-ups that do not route through `initial_flow`.
  (issue #427; ADR-0102, amending ADR-0082)

## [1.5.0] - 2026-08-22

### Added

- **`Consumer::resubscribe()`** (both engines) and `Connection::resubscribe_consumer_in_place` — caller-driven recovery for a consumer whose broker-side dispatch has gone silent.
  It re-attaches THIS consumer id in place on the live connection: zero the permit mirrors, fail every in-flight ack (their responses can never arrive against the retired consumer generation), re-emit `CommandSubscribe` for the same consumer id, and let the broker's `Success` release a fresh initial `CommandFlow`.
  No transport reconnect, no other consumer or producer disturbed, and the receiver queue is left intact so buffered messages stay receivable.
  This is issue #307's same-broker `CommandCloseConsumer` machinery, which until now had exactly one trigger — an inbound close the broker may never send — made callable.
  Ineligible states (closed, unsubscribing, terminal, mid-seek, re-attach already in flight) return `Err` without mutating anything.
  It repairs this client's own dispatcher slot; a dispatcher-wide broker corruption still needs `pulsar-admin topics unload`.
  (issue #414; ADR-0101)
- **`ClientBuilder::consumer_stall_timeout(Duration)`** / `ConnectionConfig::consumer_stall_timeout` — an opt-in per-consumer stall watchdog.
  A consumer holding client-accounted unspent permits over an empty receive queue, in a dispatch-eligible state, for the whole window without a single dispatch unit arriving surfaces one `WARN` and one `ConnectionEvent::ConsumerStalled { handle, permit_balance, stalled_for }` — exactly once per stall episode, re-armed by the next dispatch.
  The connection keepalive of ADR-0058 cannot see this: `PING` / `PONG` keeps flowing on a connection whose dispatcher wedged for ONE subscription, so its baseline never ages.
  **Default `None`** (the mechanism ships disarmed): an armed deadline perturbs the moonpool engine's simulated wake schedule even when it never fires, and Java has no per-consumer dispatch watchdog to inherit a parity default from. `Duration::from_secs(30)` is the documented recommended production value; `Duration::ZERO` disables it explicitly.
  Emitting the event is its only effect — a watchdog that re-subscribed on its own would turn a broker hiccup into a re-subscribe storm and obscure diagnosis of the unresolved stall. The event reports SILENCE, not fault: correlate it with the broker's `msgBacklog` and actual delivery before acting.
  (issue #414; ADR-0101)
- **`docs/consumer-stall-recovery.md`** — the operator-facing form of the above: the issue #414 symptom, why the connection keepalive misses it, detection via `available_permits()` / `ConsumerStalled` / admin `topic_stats`, and the `resubscribe()` → recreate → `topics unload` recovery ladder.
- **`ProducerBuilder::unique_name_suffix(bool)`** — opt in to appending an engine-generated unique suffix to the name set by `ProducerBuilder::name`.
  Default off, so a pinned name stays pinned, and a no-op with no name set.
  It is the answer to a broker-side producer registration no `CommandCloseProducer` can ever reach — one stranded by a dead client process, or behind a proxy-mediated connection that outlived it.
  The cost is why it is opt-in: a unique name breaks `Exclusive` / `WaitForExclusive` access-mode fencing, broker-side sequence-id dedup across a restart, and per-name dashboards and metrics.
  (issue #406; ADR-0100)

### Changed

- **BREAKING (semantics): `Consumer::available_permits()` now reports the client-accounted, decrementing permit balance.**
  It used to read `ConsumerState::granted_permits`, the purely-ADDITIVE grant mirror — a value dispatch never perturbs, so it read `receiver_queue_size` forever whether the broker was streaming or had gone silent.
  ADR-0082 split that field from the decrementing `permit_balance` for issue #349 but deliberately left this accessor on the additive one; issue #414 exposed the deferral because polling could not detect dispatch silence.
  The accessor now matches the arithmetic of Java's client-side `ConsumerBase#getAvailablePermits` and moves under dispatch. A balance pinned near the receiver-queue size while nothing arrives is a silence signal, requiring broker statistics and delivery evidence before attributing a wedge. It is not the broker's admin `availablePermits` measurement.
  The change reaches `Connection::consumer_available_permits`, both engines' `Consumer::available_permits`, the façade's `ConsumerApi::available_permits`, `Reader::available_permits`, `TypedConsumer::available_permits`, and `MultiTopicsConsumer::available_permits` (which sums its children).
  Callers that genuinely want the cumulative grant read `ConsumerState::granted_permits` directly; it is unchanged, as are its two internal callers (the #307 failover-reflow gate and the `adjust_receiver_queue` want-have delta).
  (issue #414; ADR-0101, amending ADR-0082)

### Fixed

- **A fresh subscribe no longer grants the initial consumer permits twice.**
  Both engines followed the sans-io `Connection::initial_flow` — which emits the `CommandFlow` and updates the client-side permit mirrors — with a raw `Connection::flow(handle, receiver_queue_size)` immediately behind it.
  That second frame was wire-only: no mirror accounted for it, so the broker held `2 × receiver_queue_size` permits for a freshly-subscribed consumer while `available_permits()` and `FlowStats` reported `1 ×`.
  The broker could therefore hand a consumer twice the messages its receiver queue was sized for, and every client-side reading of the broker's balance was wrong from the first frame — including the issue #414 stall signature, which is measured against exactly that balance.
  The raw call was defensive boilerplate from the founding commit, described in its own comment as a safety net for a sans-io version that gated the initial flow; no such gating ever existed.
  `initial_flow` is now the single owner of the initial grant, which is already how every reconnect, re-attach, post-seek resubscribe and failover re-arm path issued it.
  (issue #426)
- **A producer open abandoned on its deadline no longer poisons its producer name.**
  Cancelling an opening producer was local-only, so the broker completed the open on its own schedule and kept the `(topic, producer_name)` registration; every later open under that name then failed with `ProducerBusy` (code 16, the broker's `NamingException`) until the topic was unloaded.
  Because `ProducerBusy` is retryable for producer-open, the retry loop re-hit that zombie with a fresh producer id until the budget ran out, stranding one more registration each time.
  Cancellation now writes one best-effort fire-and-forget `CommandCloseProducer` for the abandoned producer id whenever the broker may still hold its registration.
  Pulsar processes commands in order per connection, so the close reaps the registration whether or not the open had completed.
  Broker-side creation is asynchronous, though, and a close consumed while it is still pending is acked without reaching the registration that creation goes on to make — reproduced against Pulsar 4.0.4.
  A later `ProducerBusy` under the name is therefore recovered from rather than retried into: the abandoned id is re-closed while the broker can address it, and if the name is still busy the next attempt re-attaches under that id with a strictly higher epoch, which is the successor claim Pulsar accepts.
  The abandoned ids live in a fixed 16-record ring that is cleared on reconnect.
  (issue #406; ADR-0100, amending ADR-0080)
- **Slow event consumers no longer OOM the process: the observational event queue is capped.**
  Every delivered message was cloned into `Connection::events` as an observational `ConnectionEvent::Message` / `MessageReceivedFromShadow`, and nothing in the production runtime ever consumes those events — the queue grew by one full payload clone per message for the lifetime of the connection, invisible to receiver-queue permits (issue #413: multi-GB `VecDeque` growth OOM-killing a consumer fleet every ~30 minutes).
  The two per-message events now route through `push_observational_event`, which drops them once the queue holds `EVENT_QUEUE_OBSERVATIONAL_CAP` (4096) entries and counts the drops in the read-only `dropped_observational_events`.
  Protocol-bearing events never go through this path and are never dropped; `pop_message` still yields every message — the cap touches observability, never delivery.
  (issue #413)
- **The producer side of that cap: `SendReceipt` / `SendError` events are bounded too.**
  The #413 cap only matched the consumer-side events, so a steady producer still queued one receipt event per acknowledged message for the life of the connection (~430 MB/h at ~1,860 msg/s, OOM-killing the OpenTelemetry gateway every 24-48h).
  Both variants are observational — the send outcome lands in `self.outcomes` and its waker is woken before the event is queued — so they now route through the same capped helper.
  (issue #423)

### Security

- **`h2` 0.4.15 → 0.4.17** — [RUSTSEC-2026-0258](https://rustsec.org/advisories/RUSTSEC-2026-0258).

## [1.4.1] - 2026-08-11

### Fixed

- **Non-durable consumers no longer skip lower unacknowledged messages after reconnect.** Reattachment now reuses only the caller's original start position instead of the highest locally submitted ack, which may be unconfirmed and non-contiguous.
  Established durable consumers continue to defer to the broker cursor.
  (issue #403; ADR-0099)

- **A scalable-topic watch no longer dies on the broker's own duplicate layout.** `DagWatchSession::handle_update` treated a layout `epoch` that did not strictly advance as `DagError::NonMonotonic`, and `Connection` closes the session on any update error.
  Pulsar 5.0.0-M1 answers `CommandScalableTopicLookup` with the current layout and then pushes that same layout, at that same epoch, on the watch the lookup opened — so the very first thing a real broker sends after resolving tore the session down, and the client never saw another epoch, the split among them.
  A non-advancing epoch is now ignored: `handle_update` returns `Ok(None)`, the layout is untouched, no event is emitted, and the session stays open.
  Only a session mismatch, a broker-side error, or a bodyless update ends a session.
  `DagError::NonMonotonic` is removed and `handle_update` returns `Result<Option<DagDelta>, DagError>`; both are behind the default-off `scalable-topics` feature.
  Every scripted test advanced the epoch on each frame, which is why all four layers were green — only the e2e against a real broker caught it.
  All four now cover the duplicate.
  (ADR-0095, amending ADR-0093 § D2)

- **`check-sim-coverage` no longer reports lines as uncovered that a passing test executed.** The gate inherited the workspace's `[profile.test] opt-level = 1`, and at opt-level ≥ 1 rustc enables MIR inlining: an inlined callee's coverage counter never fires, so the call site is attributed and the callee reads zero.
  `magnetar-proto`'s `ScalableConsumerSession::consumer_type()` is called twice from a plain synchronous `#[test]`, inside a run reporting 127/127 test binaries `ok`, and measured `DA:271,0` at `opt-level = 1` against `DA:271,2` — exactly the two call sites — at `0`.
  The verdict was not stable either, since inlining follows codegen-unit partitioning: one commit produced 63, 70 and 81 `SF:` records warm, cold and on CI, with three different uncovered sets, and CI blamed the five signature lines of the `async fn` `Client::scalable_topic_subscribe` while its coroutine body reported hits throughout — rustc lowers an `async fn` into an inlinable outer future constructor mapped to the signature plus a coroutine that cannot be inlined.
  It also failed **open**, crediting a line that never ran when the neighbour it was folded into did, which is the half that matters for a gate whose job is proving patch coverage.
  The measurement now runs at `opt-level = 0` via `CARGO_PROFILE_TEST_OPT_LEVEL` on both the execution and re-export commands — a `[profile.test]` override rather than a `RUSTFLAGS` entry, since `cargo-llvm-cov` owns `RUSTFLAGS` for `-C instrument-coverage`.
  Ordinary `cargo test` keeps `opt-level = 1`.
  Toolchain skew and stale object files were both tested and refuted first.
  (ADR-0094)

## [1.4.0] - 2026-08-10

### Added

- **PIP-460 consumer registration, namespace watch, and transaction-coordinator discovery** (behind the default-off `scalable-topics` feature).
  Resolving a scalable topic's layout says what segments exist; it does not say which of them are yours.
  `PulsarClient::scalable_topic_subscribe` registers with the controller leader and returns the initial `ConsumerAssignment` — a `layout_epoch` plus the `segment://` topics this consumer owns — after which every rebalance arrives as an `AssignmentDelta` naming exactly what to attach to (`gained`) and detach from (`lost`).
  ADR-0098 later amends the initial epoch guard: changed equal-epoch assignments are valid membership updates, exact duplicates are ignored, and only lower epochs fail closed.
  `ScalableConsumerType` carries `Stream` and `Checkpoint` only — a `QueueConsumer` never registers, mirroring upstream.
  `PulsarClient::watch_scalable_topics` opens a namespace-level watch over the scalable topics matching a set of AND property filters, delivering a snapshot then incremental diffs; a diff applies `removed` before `added`, per upstream's own note, since the reverse order drops a topic named in both lists.
  `PulsarClient::watch_tc_assignments` opens PIP-473's metadata-driven transaction-coordinator discovery, negotiated on its **own** `supports_tc_metadata_discovery` flag — upstream advertises it independently, so a broker may serve scalable topics without it and `supports_scalable_topics` alone must not unlock the watch.
  Every one of these is gated on the same per-connection negotiation as the rest of the surface, so none reaches a Pulsar 4.x broker.
  (ADR-0093 §D5)

### Changed

- **BREAKING: PIP-460 scalable topics now speak the wire surface Apache Pulsar actually ships, negotiated per connection.** The vendored proto had carried the real PIP-460 messages since rev `7735851` (2026-05-04) and `pb/pulsar.proto.rs` had been generating `SegmentInfoProto`, `ScalableTopicDag`, `CommandScalableTopicLookup` / `…Update` / `…Close` ever since — unused.
  Every consumer instead spoke `pb/scalable_topics.rs`, a hand-encoded projection written while PIP-460 was upstream `Draft`, and nothing in it matched: `BaseCommand` types 80-85 against upstream's 70-78, a `CommandScalableTopicLookupResponse` that does not exist, a separate DAG-watch handshake keyed by a `lookup_token` that does not exist, `SplitEvent` / `MergeEvent` delta frames that do not exist, four segment states against upstream's two, and a fabricated `ProtocolVersion = 22` where upstream gates the feature on `FeatureFlags.supports_scalable_topics` and still tops at `v21`.
  `magnetar-fakes` implemented the same projection, so all four ADR-0024 test layers plus the golden trace were green against bytes no Pulsar broker at any version could parse.
  The vendored proto moves to `v5.0.0-M1` (`8dae0236`), the hand-encoded module is deleted along with the `PB_HAND_MAINTAINED_FILES` carve-out that hid it from `codegen --check`, and the state machine follows the upstream shape: the lookup **is** the watch subscribe, keyed by a client-allocated `session_id`; `CommandScalableTopicUpdate` carries both the initial layout and every pushed one; layouts are whole snapshots ordered by a monotonic `epoch`, with split and merge derived from the `parent_ids` / `child_ids` edges rather than read from event frames; and segment placement is an optional join from the parallel `SegmentBrokerAddress` list.
  **Pulsar 4.x compatibility is preserved and is now explicit**: the client advertises `supports_scalable_topics` on `CommandConnect` and refuses to write any scalable-topic command to a peer that did not answer in kind, returning `ScalableTopicError::BrokerUnsupported` with an empty outbound buffer — which also covers a 5.x broker started with `scalableTopicsEnabled=false`.
  Surface changes, all behind the default-off `scalable-topics` feature: `SegmentDescriptor::broker_url` becomes `Option<String>` and the type gains `broker_url_tls`, `parent_ids`, `child_ids`, `created_at_epoch`, `sealed_at_epoch` and `legacy_topic_name`; `SegmentState` loses `Splitting` and `Merging`; `DagDelta` gains `epoch`; `SplitEvent` / `MergeEvent` lose their `*_at_entry` fields; `DagError` swaps `UnknownSegment` for `Broker` and `Empty`; `SUPPORTED_PROTOCOL_VERSION_SCALABLE_TOPICS` and the whole `pb::scalable_topics` module are removed; `Connection::{send_scalable_topic_lookup, open_dag_watch, close_dag_watch}` become `{open_scalable_topic_session, close_scalable_topic_session}`; and every `watch_session_id` field is now `session_id`.
  A default build's public API is unchanged — the Cargo feature now gates client logic only, since the generated wire types are always compiled.
  (ADR-0093, supersedes ADR-0031; vendor bump per ADR-0026 §D4)

### Removed

- **Five uncalled scalable-topic accessors are removed** (behind the default-off `scalable-topics` feature).
  `DagWatchSession::{session_id, epoch}`, `ScalableConsumerSession::consumer_id` and `ScalableTopicsWatch::{watch_id, is_resolved}` had no caller in either engine, the façade or the CLI — their only uses were assertions written to observe them, and publishing API whose sole consumer is a test that asserts it exists is not worth the surface on a module already marked experimental.
  `ScalableTopicsWatch`'s backing `resolved` field goes with its getter.
  `DagWatchSession::is_resolved` is kept, because `conn.rs` genuinely branches on it to tell a session's first layout from a pushed one.
  The tests assert the observable contract instead: an unresolved watch has an empty matching set, and the delta carries the epoch it moved to.
  They were also the bulk of what `check-sim-coverage` flagged on CI while reporting clean locally, since a trivial getter's coverage counter survives or vanishes with inlining decisions that differ between build environments.
  (8e2cbd9, a58a5f8)

### Fixed

- **Reconnect no longer hangs batched sends or trusts unconfirmed consumer ack state.** Every batched `SendFut` cut before its receipt now resolves with a deterministic reset error instead of being orphaned outside replay and timeout tracking, including batches already flushed to the wire.
  An individual PIP-54 ack after reset reconstructs an all-unacked bitset and clears only the requested index, so a missing tracker cannot silently acknowledge the whole producer-batched entry.
  Established durable consumers omit the local highest-ack watermark on every reattach and defer to the broker's persisted cursor; fresh and non-durable start positions are unchanged.
  (issues #395, #396, #398; ADR-0096)

- **`ClientBuilder::memory_limit` now propagates `MemoryLimitPolicy::ProducerBlock`.** The builder previously copied only the byte limit into `ConnectionConfig`, leaving the runtime policy at its `FailImmediately` default while reporting the requested policy through the façade getter.
  The public enum is now converted exhaustively into the proto configuration, so a saturated producer parks and progresses when budget is released.
  (issue #397)

- **A client waiting on a scalable-topic reply no longer parks forever when the connection dies.** `scalable_topic_lookup` and `scalable_topic_subscribe` re-check `is_closed()` only when a scalable event arrives, and a dying connection sends none — so the guard ran or did not depending on whether it won a race against EOF.
  Both drivers now wake the scalable waiters wherever they mark the connection disconnected, on either engine.
  The differential transcript covering it passed locally and timed out on CI before this, which is how the race surfaced.
  (ADR-0093)

- **A scalable-topic watch no longer dies on the broker's own duplicate layout.** `DagWatchSession::handle_update` treated a layout `epoch` that did not strictly advance as `DagError::NonMonotonic`, and `Connection` closes the session on any update error.
  Pulsar 5.0.0-M1 answers `CommandScalableTopicLookup` with the current layout and then pushes that same layout, at that same epoch, on the watch the lookup opened — so the very first thing a real broker sends after resolving tore the session down, and the client never saw another epoch, the split among them.
  A non-advancing epoch is now ignored: `handle_update` returns `Ok(None)`, the layout is untouched, no event is emitted, and the session stays open.
  Only a session mismatch, a broker-side error, or a bodyless update ends a session.
  `DagError::NonMonotonic` is removed and `handle_update` returns `Result<Option<DagDelta>, DagError>`; both are behind the default-off `scalable-topics` feature.
  Every scripted test advanced the epoch on each frame, which is why all four layers were green — only the e2e against a real broker caught it.
  All four now cover the duplicate.
  (ADR-0095, amending ADR-0093 § D2)

- **A rejected scalable-topic lookup now returns an error instead of parking the caller until the connection closes.** `scalable_topic_lookup` drained only `LookupResolved` for its own session id, so a broker that refuses the session — topic not found, authorization — ended it as `DagWatchClosed`, which the loop never matched.
  Both engines now race the two outcomes, which is the contract the sibling `scalable_topic_subscribe` always had.
  `MergeEvent::parent_segment_ids` is sorted rather than carried in the broker's wire order: nothing in the `.proto` requires `parent_ids` to be sorted, so two engines observing the same merge could build `MergeEvent`s that compare unequal.
  Both are behind the default-off `scalable-topics` feature.
  (cross-review findings on #391; be1b876)

- **`check-sim-coverage` no longer reports lines as uncovered that a passing test executed.** The gate inherited the workspace's `[profile.test] opt-level = 1`, and at opt-level ≥ 1 rustc enables MIR inlining: an inlined callee's coverage counter never fires, so the call site is attributed and the callee reads zero.
  `magnetar-proto`'s `ScalableConsumerSession::consumer_type()` is called twice from a plain synchronous `#[test]`, inside a run reporting 127/127 test binaries `ok`, and measured `DA:271,0` at `opt-level = 1` against `DA:271,2` — exactly the two call sites — at `0`.
  The verdict was not stable either, since inlining follows codegen-unit partitioning: one commit produced 63, 70 and 81 `SF:` records warm, cold and on CI, with three different uncovered sets, and CI blamed the five signature lines of the `async fn` `Client::scalable_topic_subscribe` while its coroutine body reported hits throughout — rustc lowers an `async fn` into an inlinable outer future constructor mapped to the signature plus a coroutine that cannot be inlined.
  It also failed **open**, crediting a line that never ran when the neighbour it was folded into did, which is the half that matters for a gate whose job is proving patch coverage.
  The measurement now runs at `opt-level = 0` via `CARGO_PROFILE_TEST_OPT_LEVEL` on both the execution and re-export commands — a `[profile.test]` override rather than a `RUSTFLAGS` entry, since `cargo-llvm-cov` owns `RUSTFLAGS` for `-C instrument-coverage`.
  Ordinary `cargo test` keeps `opt-level = 1`.
  Toolchain skew and stale object files were both tested and refuted first.
  (ADR-0094)

- **The PIP-33 two-cluster test fixture now actually initializes cluster metadata.** `pulsar-init`'s `command:` was a YAML folded scalar whose continuation lines sat at a deeper indent than its first content line, so their newlines survived folding and `bash -c` received a twelve-line script: `initialize-cluster-metadata` ran with no options at all and each `--flag` line ran as its own command, while a trailing `|| true` turned that into `Exited (0)` and satisfied the downstream `service_completed_successfully` conditions.
  The fixture had only ever worked because the post-up `configure_replicated_subs.sh` registers both clusters itself, so a local `docker compose up -d` alone left the replicated-subscription tests with nothing to replicate.
  Every service `command:` is now an exec-form list over a literal block scalar, which has no folding semantics; the two bookkeeper services' `A && B || true && C` precedence bug no longer swallows a failing `apply-config-from-env.py`; `pulsar-init` gains the `PULSAR_MEM` cap every other service in the fixture already carried; and both workflows assert that both clusters are registered before `configure_replicated_subs.sh` runs, with a bounded 30-attempt retry so a healthy-but-not-yet-warm broker is not read as a missing cluster.
  (issue #389; 9c231f7, cfff6cd)

## [1.3.0] - 2026-08-03

### Added

- **`magnetar_proto::broker_authority` centralizes broker authority normalization with an optional scheme-less default port:** callers now share one sans-io implementation for ASCII-case-insensitive Pulsar scheme recognition, path trimming, explicit-port precedence, bracketed IPv6 handling, and structural rejection.
  The additive `broker_endpoint_scheme` and `BrokerEndpointScheme` API lets runtime adapters preserve that same canonical scheme classification.
  `probe_authority` remains the unchanged no-fallback wrapper, while DIRECT-routing clients can supply the bootstrap protocol default.
  The API is additive; `probe_authority`, Tokio's `ParsedUrl`, and every ergonomic façade signature remain unchanged.
  (ADR-0091, amends ADR-0087)

- **`ClientBuilder::stats_interval` — the client now samples its own rolling rate windows, so `aggregate_stats()` stops summing zeros:** `ConsumerStats::msgs_per_sec` / `bytes_per_sec` and the `ProducerStats` pair are computed by `record_rate_window`, which needs two snapshots of the same slot before it can publish anything.
  Nothing in either engine ever made the second call — every caller in the tree was a test — so the fields stayed `0.0` forever unless the application ticked them itself.
  That hit the three aggregating wrappers hardest.
  `PartitionedProducer::aggregate_stats`, `MultiTopicsConsumer::aggregate_stats` (and its `PartitionedConsumer` alias) and `PatternConsumer::aggregate_stats` fold their children's rates as an f64 sum, so all three reported a structural zero; only `PartitionedProducer` even exposed its children, and only on the tokio engine, while the moonpool `Producer<P>` / `Consumer<P>` carried no `record_rate_window` method at all.
  `record_rate_window` was also the one periodic obligation in the client not expressed as a deadline — keepalive, the nack / unacked / ack-grouping trackers, chunk expiry, receiver-queue auto-adjust, batch flush, send timeout, relocated in-flight sends and `ack_response_timeout` are all armed in `Connection::poll_timeout` and swept in `Connection::handle_timeout`, magnetar's structural equivalent of Java's client-wide `HashedWheelTimer`.
  Setting `ClientBuilder::stats_interval(dur)` (new `ConnectionConfig::stats_interval: Option<Duration>`, additive field, default `None`) arms it there: every producer and consumer on the connection is re-sampled once per interval, which reaches every per-partition and per-topic child that no public API can reach.
  `Duration::ZERO` disables, spelling Java's `statsIntervalSeconds = 0`.
  No fan-out method was added to any wrapper, deliberately: Java's wrappers have none either (`PartitionedProducerImpl.getStats()` only resets and folds children), and since `fold` sums rates as bare f64 with no window metadata, a caller ticking three children of four would get an authoritative-looking total that means nothing — one clock ticking every slot is what makes the sum well-defined.
  Costs no new state, no task, no `select!` arm, and emits no frame or `ConnectionEvent`, so the golden `EventStream` traces are untouched.
  With the knob at its `None` default the moonpool wake schedule is bit-for-bit unchanged.
  A producer or consumer created mid-window is seeded at its own creation and reports `0.0` for its first full interval; Java's recorders behave identically.
  `record_rate_window` stays public for manual sampling, but the two cadences interleave — pick one.
  The default is Java's `Some(60 s)` (`ClientConfigurationData.statsIntervalSeconds`), so rates are published out of the box.
  It landed in two commits on purpose — the mechanism first with the sweep off, then the one-line default flip once a 1..32 moonpool seed sweep ran clean **with the sweep armed** — so a seed regression bisects to one line rather than to the whole mechanism.
  (docs/follow-ups.md §2; ADR-0089)

### Fixed

- **Moonpool now dials portless, scheme-less DIRECT broker targets with the plaintext bootstrap default instead of rejecting them before DNS resolution:** the Tokio runtime already converted a broker-advertised `broker.internal` target into `broker.internal:6650`, but Moonpool preserved it without a port and `Transport::connect_with_resolver` failed with `invalid host:port literal` before a configured resolver could run.
  The supervised plaintext pool now records `6650` as its scheme-less default and supplies it to the canonical authority helper before bootstrap comparison, pool insertion, or dialing.
  Explicit ports still win, explicit `pulsar://` and `pulsar+ssl://` schemes still select `6650` and `6651`, proxy forwarding keeps its no-fallback contract, and no TLS-capable Moonpool pool or façade signature was added.
  (ADR-0091, closes `docs/follow-ups.md` item 8)

- **Port-less bracketed IPv6 broker URLs now get the scheme's default port, and an empty broker-advertised authority is rejected instead of reaching the wire:** the "strip `pulsar://` / `pulsar+ssl://`, trim the path, synthesise the default port" rule existed in four hand-rolled copies — `magnetar_proto::probe_authority`, `proxy_broker_authority` / `direct_broker_authority` (`magnetar-runtime-moonpool`), and `strip_url_to_host_port` (same crate's driver).
  They agreed only because each had been written to match, which is the arrangement that produced the ADR-0085 defect in the first place.
  Two bugs followed from the duplication rather than from any one copy.
  First, default-port synthesis triggered on "the authority contains no `:`" — never true of a bracketed IPv6 literal, whose colons belong to the address — so `pulsar://[::1]` yielded the port-less `"[::1]"` and every dialer rejected it.
  It now yields `[::1]:6650` (and `pulsar+ssl://[2001:db8::1]` yields `[2001:db8::1]:6651`), so a health probe, a `ServiceUrlProvider` service URL, and a broker-advertised lookup response carrying that shape all resolve correctly.
  ADR-0085 had recorded this as an accepted limitation, deliberately inherited so the copies could not diverge; `strip_url_to_host_port` shared it independently.
  Second, `proxy_broker_authority` had no empty-authority check at all, so `""` returned `Ok("")` and `"pulsar://"` returned `Ok(":6650")` — fabricated authorities that went on to the wire in `CommandConnect.proxy_to_broker_url`.
  Both are now `Err`.
  This is the same class of defect as issue #364 and survived that fix because the reference sweep looked for scheme truncation rather than for a missing emptiness guard.
  The three duplicates now delegate to `probe_authority`; `strip_url_to_host_port` keeps its stricter contract (a scheme is mandatory, so a bare `host:port` is still `None`) by gating locally before delegating.
  `magnetar_runtime_tokio::client::parse_direct_broker_url` keeps its own `url`-crate parse — a `ParsedUrl` struct return is a different seam — and instead gained a table-driven equivalence audit pinning where it agrees with `probe_authority` and where it deliberately diverges.
  A bracketed authority with an unterminated bracket (`pulsar://[::1`) still gets no synthesised port; the unrecognised-scheme rejection, bare-`host:port` pass-through and trailing-path trimming are unchanged.
  (docs/follow-ups.md §8; ADR-0087, amends ADR-0085)

- **Latency histograms are now stamped from the injected clock, so moonpool's are reproducible per seed:** `ConsumerState::pop_message` recorded `msg.arrived_at.elapsed()` and `ProducerState::apply_receipt` recorded `op.enqueued_at.elapsed()` — host-clock reads inside the sans-io core, in violation of ADR-0011.
  Both _write_ ends were already injected (`arrived_at` from `ConsumerState::deliver`'s `now`, `enqueued_at` from `queue_send`'s), so only the read side leaked.
  The consequence under simulation was worse than noise: virtual time outruns host time in `SimProviders`, so `elapsed()` saturated to `0` on essentially every sample and the receive/send-latency percentiles were the one part of `ConsumerStats` / `ProducerStats` carrying no signal at all — three test files had grown explicit workarounds for it, including a `seed_deterministic_latency` helper in the differential suite that overwrote each histogram with a synthetic distribution before comparing.
  `ConsumerState::pop_message`, `Connection::pop_message`, and `ProducerState::apply_receipt` now take `now: Instant` and derive the sample with `saturating_duration_since` (never the `Sub` impl, which panics on underflow); the engines snapshot at the call boundary before taking the connection mutex, tokio via `Instant::now()` and moonpool via its injected `now_instant_provider`.
  `cargo run -p xtask -- check-no-internal-clock` now also rejects `.elapsed()` and no longer carries a file allowlist — `magnetar-proto/src/producer.rs` had been whole-file-skipped on a `uuid` rationale the gate never scanned for, which is why one of the two leaks was doubly invisible.
  **BREAKING CHANGE** (`magnetar-proto` only, re-exported as `magnetar::proto`): `ConsumerState::pop_message`, `Connection::pop_message`, and `ProducerState::apply_receipt` take an additional `now: Instant` parameter, passed last — any direct caller of these sans-io APIs (outside the `magnetar-runtime-tokio` / `magnetar-runtime-moonpool` engines, which are updated in this changeset) must pass the instant snapshotted at its call site.
  The ergonomic façade surface is unchanged: `Consumer::{receive, receive_batch, drain_messages}`, `Producer::send`, `ConsumerApi`, `ProducerApi`, `aggregate_stats`, `receive_latency_histogram`, and `send_latency_histogram` all keep their signatures.
  (docs/follow-ups.md §3; ADR-0086, amends ADR-0011)

- **Admin REST paths now percent-encode to RFC 3986 `pchar`, so `|` in a subscription or topic name no longer 400s:** `AdminClient::url_for` built paths with `Url::path_segments_mut().push()`, whose WHATWG encode set is laxer than RFC 3986 and leaves `[`, `]`, `^` and `|` raw.
  All four are illegal in a URI path, and Pulsar's Jetty front end rejects them at URI-parse time with `400 Illegal Path Character` — before routing, so the response carried no broker `reason` and the failure read as an unexplained empty-bodied 400.
  This hit every verb taking a subscription named `<consumer>|<app-id>` (a common convention): `magnetarctl admin subscriptions delete … 'name|app_id'` could never delete such a subscription, and `resetcursor` / `skip` / `skip_all` / `expireMessages` failed identically.
  Segments are now encoded by an explicit `pchar` encoder (`unreserved / sub-delims / ":" / "@"` pass through, everything else becomes a `%XX` triplet), matching the `%7C` that Java's `TopicsImpl#deleteSubscriptionAsync` puts on the wire via `Codec.encode`.
  The new encode set is a strict superset of the previous one, so the only paths that change on the wire are those containing those four bytes.
- **Moonpool proxy/DIRECT broker-URL parsing no longer truncates a corrupted scheme into a nonsense authority:** `Client::proxy_broker_authority` / `direct_broker_authority` (moonpool engine only) previously fell through to a naive `host_port.split('/')` on any input that didn't match `strip_prefix("pulsar://")` / `strip_prefix("pulsar+ssl://")`, silently deriving authorities like `"ptlsar:"` from a single-bit-corrupted `broker_service_url` (e.g. moonpool-sim's bit-flip chaos) instead of failing the lookup.
  Both helpers now return `Result<String, ClientError>` and reject an input containing `"://"` with an unrecognised scheme explicitly, while still accepting a genuine scheme-less bare `host:port` unchanged.
  (#362, #363, #364, #367; ADR-0055)
- **Health-probe endpoints with a corrupted URL scheme are now refused instead of dialled, and scheme-only URLs get their default port:** `TokioHealthProbe::authority` and `MoonpoolHealthProbe::authority` were byte-identical copies of one parser and shared the defect above — `strip_prefix(…).unwrap_or(endpoint)` fell through to the unstripped string on an unrecognised scheme, and the following `split('/')` truncated a bit-flipped `"ptlsar://broker:6650"` into the nonsense authority `"ptlsar:"`, which the PIP-121 auto-cluster-failover probe then handed to `tokio::net::lookup_host` / `NetworkProvider::connect`.
  The probe verdict was already correct (the doomed dial fails, and a failed dial is `verdict = false`), so the user-visible effect was one wasted DNS lookup per probe cycle rather than a routing defect — but both copies had rotted in lockstep, which no cross-engine differential test can catch.
  Both engines now delegate to the new sans-io `magnetar_proto::probe_authority`, which returns `None` for an unrecognised `"://"` scheme (reported unhealthy, zero I/O) and additionally synthesises the scheme's default port for a port-less URL, so `pulsar://broker.local` probes `broker.local:6650` instead of always reading unhealthy on a portless authority.
  A genuine scheme-less bare `host:port` is accepted unchanged.
  (ADR-0085, refining ADR-0023)
- **`send_timeout` was blind to publishes relocated by a supervised reconnect:** `Connection::reset()` moves every in-flight `OpSend` out of `ProducerState::pending` and into `Connection::in_flight_publish_snapshots` so the supervisor can transparently replay it on the new session — but `ProducerState::drain_timed_out_sends` (the `send_timeout` sweep) only ever walked `pending`, so a publish parked across a reconnect was invisible to timeout enforcement until either a successful rebuild replayed it or the supervisor exhausted its entire reconnect attempt budget.
  With a realistic `max_attempts`, a user's `send().await` could stay `Pending` for hours with `send_timeout` configured and armed.
  `Connection::poll_timeout` and `Connection::handle_timeout` now also sweep `in_flight_publish_snapshots`, using each op's ORIGINAL `enqueued_at` (not a fresh reset()-relative budget) as the deadline base, so a relocated send now surfaces the same `SendError { code: -1, message: "send timeout" }` outcome the live-queue path installs, at the correctly-measured deadline — a previously-silent hang becomes a deterministic error.
  Separately, `Connection::fail_all_pending` now also drains `in_flight_publish_snapshots` (installing `OpOutcome::Terminal`), mirroring `fail_producer_open_with_broker_error`'s existing snapshot drain, so a relocated send resolves promptly when the supervisor gives up even if the woken send future has not yet re-registered its waker.
  (#369)
- **A stalled outbound socket no longer starves the driver's read and timer paths:** the driver's write ran unconditionally at the top of every loop iteration in both engines, ahead of `select!` — safe only as long as the write always completed quickly.
  A peer that accepted the connection and then simply stopped draining its receive window parked that write forever, blocking the ENTIRE loop: the read arm, the `driver_waker` arm, and the timer arm (the sole caller of `Connection::handle_timeout`, which drives the keepalive watchdog, the `send_timeout` sweep, and the `ack_response_timeout` backstop) never ran again, so `mark_disconnected()` was never reached and `is_connected()` kept reporting `true` on a functionally dead connection.
  The write is now its own bounded, cancellation-safe `select!` arm (after read and the waker, before the timer), capped by both `DRIVER_WRITE_BUDGET_BYTES` and `Connection::operation_timeout()` (30s default; NOT `keepalive_interval`, which only detects read-side silence).
  Expiry is treated as an I/O failure routed through the same `mark_disconnected()` path every other write error already takes, so the auto-reconnect supervisor redials exactly as it does for any other write failure, instead of the connection wedging as still-connected forever.
  (#370; ADR-0083, amends ADR-0070 and ADR-0074)

- **PIP-74 `Auto` receiver-queue scaling never armed on a connection with continuous inbound traffic:** the `Auto` adjust schedule had no bootstrap trigger.
  `ConsumerState::arm_adjust_clock` had exactly one caller — the `None =>` fallback arm inside `Connection::handle_timeout` — so the first arm required a `poll_timeout()` deadline to elapse, and for a fresh `Auto` consumer whose adjust deadline is still `None` the only deadline `poll_timeout()` can return is the keepalive one.
  Every decoded inbound frame refreshes `last_activity` (ADR-0058's single refresh site), so a connection carrying message deliveries — or the `CommandAckResponse` stream produced by a consumer that awaits each individual ack — deferred the keepalive deadline indefinitely: `handle_timeout` never ran, the schedule never armed, and `Auto` never scaled, regardless of the configured `keepalive_interval`.
  The schedule was parasitic on whichever unrelated deadline fired first, and a busy connection has none.
  `Connection::initial_flow` now arms the schedule at initial-flow time, so the bootstrap no longer depends on an unrelated timer.
  The production impact is measured, not inferred: with the fix reverted, `e2e_auto_adjust_arms_under_continuous_ack_response_traffic` against a real Pulsar 4.0.4 broker leaves the auto-tuned target pinned at its floor of 20 for the whole 300-message drain, so an individually-awaited-ack receive loop — a common pattern — disabled PIP-74 auto-scaling outright.
  **BREAKING CHANGE** (`magnetar-proto` only, re-exported as `magnetar::proto`): `Connection::initial_flow` and `Connection::abandon_consumer_subscribe_waiter` each gain a `now: Instant` parameter — any direct caller of these sans-io APIs (outside the `magnetar-runtime-tokio` / `magnetar-runtime-moonpool` engines, which are updated in this changeset) must pass the current instant at the call site.
  The façade and both engines' `Consumer` surfaces are unaffected.
  (docs/follow-ups.md §4; ADR-0084, amends ADR-0071's arming premise)

- **A dial whose handshake completed too quickly hung for the full `operation_timeout` instead of returning:** `ConnectedFut` — the future behind `wait_connected`, which every bootstrap and every pool dial parks on until the broker answers CONNECT — enrolled for the driver's wakeup from a _spawned helper task_. The driver announces handshake completion with `notify_waiters()`, which stores no permit (ARCHITECTURE.md § "Enroll-before-drain wakeup discipline"), so the helper only enrolled once the runtime scheduled it and a pulse that landed first was lost outright.
  A freshly dialled connection is silent after CONNECTED, so nothing ever pulsed again and the wait burned the whole 30 s `operation_timeout`, surfacing at the caller as `Other("open_producer: timed out: producer target resolution exceeded operation_timeout")`.
  Losing the race needs CPU contention, which is why it reproduced on 4-vCPU CI runners and not on an idle dev box: it hit 5 of the 10 dependabot runs off base `5d6c39f` on 2026-07-22, each in a different, unrelated e2e test.
  `ConnectedFut` now owns an `OwnedNotified` on `event_waker` and polls it BEFORE inspecting connection state, exactly like its sibling `EventWaitFut` and the same discipline already applied to `await_reconnect_or_terminal`, the PIP-33 marker accessor, and the subscribe-readiness waiter; the event drain also narrows to `poll_event_if(Connected | Closed)` so unrelated events stay queued for their own waiter.
  Signal coverage is unchanged — `event_waker` is pulsed at every site that pulses `driver_waker`.
  The moonpool engine was structurally immune: `handshake_plain` completes the handshake inline, before the driver task is spawned.
  (#372)

### Changed

- **The moonpool engine's broker-URL rejection message now names the accepted shapes instead of asserting an unrecognised scheme.** `proxy_broker_authority` / `direct_broker_authority` previously emitted `broker-advertised URL '<url>' carries an unrecognised scheme (expected 'pulsar://' or 'pulsar+ssl://'); refusing to derive a proxy authority from it` for their single rejection case.
  Delegating the parse to `magnetar_proto::probe_authority` folds three rejection classes into one — unrecognised scheme, empty input, and a scheme with no authority behind it — and the old wording would have been actively misleading on the two new ones (`''` does not carry an unrecognised scheme).
  The message is now `broker-advertised URL '<url>' is not a usable authority (expected 'pulsar://host[:port]', 'pulsar+ssl://host[:port]', or a bare 'host:port'); refusing to derive a proxy authority from it`.
  The error type is unchanged (`ClientError::Other`), so only log-scraping on the old string is affected; the tokio engine's own `parse_direct_broker_url` message is untouched.
  (ADR-0087)

- **The moonpool sim-coverage gate now measures a real scope, enforces its verdict, and runs on every pull request.** Three changes compose, and only the third makes the gate bite.
  Its LCOV report was widened from a narrow slice to the whole closure the sim run compiles — six crates, 63 `SF:` records measured 2026-07-31 (`magnetar-proto` 28, `magnetar-runtime-tokio` 12, `magnetar-runtime-moonpool` 12, `magnetar-auth-athenz` 5, `magnetar-differential` 4, `magnetar-auth-sasl` 2) — so a `magnetar-proto` addition is now measured where before it was invisible.
  At that point execution still ran only `magnetar-runtime-moonpool` + `magnetar-differential`; ADR-0121 later gives private Tokio adapter source a separate Tokio-test evidence domain while retaining sim ownership of proto/shared source.
  `SIM_COVERAGE_ENFORCES_UNCOVERED` then flipped to `true`, so an uncovered added line inside the reported scope is printed in full with a count and **fails** the check rather than being advisory.
  The flip alone would have changed nothing — the gate diffs against `main`, so its scheduled `main` run compares `main` against itself and short-circuits with "nothing to verify" — so the same changeset gave it a per-PR home: `.github/workflows/ci.yml` runs `check-sim-coverage --enforce` on every `pull_request`.
  `--enforce` is now redundant (it only ORs into the constant) and is retained so existing invocations keep working.
  Additions the run never compiles — the `magnetar` façade above all, plus the generated `crates/magnetar-proto/src/pb/` — still print as advisory `not gated` and do not fail the check: that report is a scope limit, not a verdict, and the four-layer ADR-0024 test policy is what carries the requirement there.
  `main` carries no branch protection as of 2026-08-01, so a red job does not yet mechanically block a merge; ADR-0092 records the admin step that would.
  (#385, #388; ADR-0092, ADR-0090, ADR-0088, refining ADR-0024)

- **New `cargo run -p xtask -- check-e2e-container-memory` gate.** Every `pulsar standalone` container the e2e suite starts is supposed to carry `PULSAR_MEM = -Xms256m -Xmx1g -XX:MaxDirectMemorySize=1g` (docs/testing.md § "e2e container memory budget"), but nothing enforced it.
  The e2e helpers are copy-paste duplicated across 52 files, so a new `e2e_*.rs` cloned from a pre-cap template — or a chain that drops the `.with_env_var` call — silently reintroduced a ~2.3 GiB stock-heap container, whose failure mode is a flaky timeout in whichever unrelated test happens to be running: expensive to diagnose, cheap to misread as "just a flake".
  The gate resolves the image rather than matching text.
  (#379)

- **Dependency refresh.** `tokio` `^1.52.3` → `^1.53.1`, `tokio-util` `^0.7.18` → `^0.7.19`, `futures` / `futures-util` `^0.3.32` → `^0.3.33`, `serde` `^1.0.228` → `^1.0.229`, `serde_json` `^1.0.150` → `^1.0.151`, `schemars` `^1.2.1` → `^1.2.2`, `aws-lc-rs` `^1.17.1` → `^1.17.3`, `rustls-pki-types` `^1.15.0` → `^1.15.1`, `clap` `^4.6.2` → `^4.6.4`, `anyhow` `^1.0.103` → `^1.0.104`, and `base64` `^0.22.1` → `^0.23.0`.
  `base64` is the only semver-major move, and it reaches no public signature: it is a `[dev-dependencies]` entry in the `magnetar` façade and an optional dependency of `magnetar-auth-athenz` used only inside function bodies, so no downstream code can observe the bump.
  (#371)

## [1.2.3] - 2026-07-20

### Added

- **Configurable operation retry policy:** `ClientBuilder::operation_retry(OperationRetryConfig)` now applies operation-specific broker retries across lookup, partition metadata, producer-open, and subscribe, independently from transport supervision.
  Producer-open additionally retries both producer-quota variants and `ProducerBusy`; subscribe additionally retries `ConsumerBusy`.
  Provisional attachment retries re-run lookup and routing with a fresh handle, while established reattachment remains driver-owned.
  One provider-backed `OperationDeadline` spans every setup stage and composite child, preserving the newest retryable broker error if a later deadline fires.
  Tokio and Moonpool share the policy with injected-time parity.
  ([#343](https://github.com/CleverCloud/magnetar/issues/343), ADR-0080)
- **`ConsumerEventListener` (Failover becameActive/becameInactive parity):** `ConsumerBuilder::consumer_event_listener(...)` + `subscribe_with_event_listener()` mirror Java's `ConsumerBuilder#consumerEventListener`.
  `ConsumerEvent::{BecameActive,BecameInactive}` fires from a detached poller task, sequentially, once per broker `CommandActiveConsumerChange` — the same push-delivery poller shape ADR-0064's `MessageListener` uses, driving the new `Consumer::next_active_change()` future instead of `receive()`.
  `Consumer::is_active()` exposes the last-reported state synchronously (`None` until the first transition).
  Proto-side, `ConsumerState` gains a bounded per-slot active-change ring (`ACTIVE_CHANGES_CAP = 32`, oldest dropped) recorded under the SAME per-slot lock the #307 reflow predicate already holds — one lock acquisition, not two.
  Also closes a latent leak: `ConnectionEvent::ActiveConsumerChanged` previously accumulated unbounded in the proto event queue (neither driver drained it); it is now silently consumed like `ChecksumMismatch`.
  (#348; ADR-0081)

### Fixed

- **`Auto` receiver-queue policy never scaled up under real load:** the consumer's permit mirror (`ConsumerState::available_permits`) was purely additive — bumped on every grant but never decremented as messages actually arrived — so the `FlowStats::available_permits == 0` starvation signal `Auto::adjust` needs was reachable only via a churn-window reset, never via received dispatch units consuming the locally recorded grant.
  The field is now split: `ConsumerState::granted_permits` (renamed, semantics unchanged — the additive grant mirror the #307 failover-reflow gate and the want-have delta still use) and a new `ConsumerState::permit_balance` (the client-accounted balance: grants minus one unit per broker dispatch — plain message, batch member, chunk, or PIP-33 marker), which `flow_stats` now feeds into `FlowStats::available_permits`.
  A new churn-window guard skips the adjust tick entirely when `granted_permits == 0` (reset / terminal-failure / same-broker `CloseConsumer`), so that window is never mistaken for load starvation.
  `Auto::adjust` itself is unchanged — only the signal it was fed was wrong.
  (#349; ADR-0082)
- **Consumer final-clone resource release:** dropping the last clone of a consumer now stages a best-effort `CloseConsumer` and wakes the existing driver, allowing ownership-driven teardown to unregister the broker-side consumer when the frame reaches the broker and is accepted.
  Intermediate clone drops leave surviving consumers usable, explicit `close().await` remains the reliable acknowledgement-bearing path, and forgotten close responses never accumulate undrained outcomes.
  (#342; ADR-0077)
- **`aggregate_stats()` no longer zeroes the rate, latency-percentile, and `pending_batch_acks` fields:** `MultiTopicsConsumer::aggregate_stats` / `PartitionedConsumer::aggregate_stats` and `PartitionedProducer::aggregate_stats` previously summed only a handful of cumulative totals, silently leaving `msgs_per_sec`, `bytes_per_sec`, `receive_latency_p50_ms`/`p99_ms`, `send_latency_p50_ms`/`p99_ms`, and `pending_batch_acks` at their zeroed default regardless of the children's real values.
  New `ConsumerState::receive_latency_histogram` / `ProducerState::send_latency_histogram` accessors expose each child's raw latency distribution, and new `ConsumerStats::fold` / `ProducerStats::fold` associated functions (exhaustive per-field destructuring, so a future field addition is a compile error until this fold picks a rule for it) aggregate every child snapshot: the cumulative totals sum (saturating), the rolling rates sum as `f64`, `*_latency_max_ms` is the exact max, and `*_latency_p50_ms`/`p99_ms` are recomputed from a real `hdrhistogram::Histogram::add` merge of every child's histogram — summing or maxing percentiles directly is not statistically sound.
  Both `ConsumerApi` and `ProducerApi` gain a `{receive,send}_latency_histogram` accessor (implemented on both the tokio and moonpool engines) so the façade rewrites are thin collect-then-fold wrappers.
  (#347)
- **Ack orphaned by same-broker `CloseConsumer` + no deadline:** a same-broker bundle reassignment (`CommandCloseConsumer` with `assigned_broker_service_url = None`, the #307 root cause) tears the old consumer id down without ever answering an ack in flight against it, parking the caller's `ack().await` forever.
  The close-handler now fails every pending ack for the torn-down handle immediately (`code: -1, message: "ack orphaned by broker consumer close"`) before the in-place re-subscribe runs.
  As a generic backstop for any other cause of a dropped `CommandAckResponse`, `Connection::ack` now takes an injected `now: Instant` (ADR-0011) and a new `ConnectionConfig::ack_response_timeout` knob (default `Some(30s)`, mirroring the #304 `send_timeout` default; `None` disables it) reaps a pending ack whose response never arrives, mirroring the existing `send_timeout` sweep.
  **BREAKING CHANGE** (`magnetar-proto` only): `Connection::ack`, `Connection::close_consumer`, and `Connection::close_consumer_forget` are `pub fn` and now take an additional `now: Instant` parameter — any direct caller of these sans-io APIs (outside the `magnetar-runtime-tokio` / `magnetar-runtime-moonpool` engines, which are updated in this changeset) must pass the current instant at the call site.
  The `magnetar`/`magnetar-driver` façade and `magnetar_runtime_{tokio,moonpool}::Consumer::{ack,close}` are unaffected — their own signatures are unchanged.
  (#346)

## [1.2.2] - 2026-07-13

### Fixed

- **Chunked-consumer flow replenishment:** accepted incomplete PIP-37 chunks now repay their broker permits immediately, matching Java's per-chunk accounting and preventing queue-2,000 consumers from reaching zero permits below the logical-message refill threshold.
  (#331; ADR-0076)

## [1.2.1] - 2026-07-06

### Added

- **`ConsumerStats::pending_batch_acks`:** live count of PIP-54 per-batch ack-bitset entries (`batch_ack_tracker`).
  Magnetar-specific gauge (no Java counterpart): bounded by the un-acked window under a correctly-pruning ack path, so a monotonically growing value is the signature of the #326 leak class.
  (#326)

### Changed

- **Dependencies:** bumped workspace manifest floors — `rustls-pki-types` 1.14.1→1.15.0, `uuid` 1.23.3→1.23.4, `aws-lc-rs` 1.17.0→1.17.1, and `anyhow` 1.0.102→1.0.103 — and refreshed `Cargo.lock`; the `anyhow` bump resolves `RUSTSEC-2026-0190` flagged by `cargo-deny`.
  (#325)

### Fixed

- **Cumulative ack now prunes every `batch_ack_tracker` entry it covers:** the cumulative branch of `Connection::ack` removed only the tracker entry keyed on the acked id's exact `(ledger_id, entry_id)`, so a consumer acking exclusively via cumulative watermarks (never an individual ack) leaked one PIP-54 `BatchAckEntry` per batched broker entry for the lifetime of the connection — only a reconnect cleared the map.
  The fix prunes all entries at or below the cumulative position (`retain`, once per cumulative ack).
  Surfaced by the otelgw accesslogs converter OOMing at ~24 GiB every 4-6 h under a batched-topic, cumulative-only workload.
  (#326)
- **Driver write fairness: bounded write turns before reads:** the per-connection driver now retains staged outbound bytes and writes at most 256 KiB per loop turn before returning to the read-first `select!`, so already-persisted `CommandSendReceipt`s stay observable under large producer bursts instead of being starved behind an unbounded write drain — without splitting the single socket owner.
  Matched Tokio/Moonpool unit guards and an e2e burst that crosses the write budget keep both engines in `EventStream` parity; recorded as ADR-0074.
  (#319, #324)

## [1.2.0] - 2026-06-29

### Added

- **Consumer name on the multi-child consumer builders:** `PartitionedConsumerBuilder`, `MultiTopicsConsumerBuilder`, and `PatternConsumerBuilder` gain a `.name(impl Into<String>)` setter that propagates the consumer name verbatim to every per-partition / per-topic child via `ConsumerTemplate` (no per-partition suffix — every child subscribes with the same `consumer_name`, matching the Java client).
  Broker `topics stats` now reports a non-empty `consumerName` for each child, so a multi-instance Failover (or Shared) partitioned consumer is attributable to an instance.
  Previously only the inner per-topic `ConsumerBuilder` exposed `.name()`, leaving partitioned consumers stuck at `consumer_name: None`.
  (#300)
- **Pluggable consumer receiver-queue policy (PIP-74 auto-scaled queue):** a new `ReceiverQueuePolicy` trait in `magnetar-proto` makes the consumer receiver-queue size pluggable.
  `Fixed(usize)` is the DEFAULT and is byte-for-byte identical to the previous client; `Auto { min, max_bytes }` opts into PIP-74 `autoScaledReceiverQueueSizeEnabled` parity — growing the target by bounded doubling under starvation (`available_permits == 0`) and shrinking under a buffered-bytes guard, with hysteresis so it converges without thrashing.
  `adjust` is a pure function of `FlowStats` (no clock/RNG/I/O), so both engines stay bit-reproducible; the adjust tick rides the injected clock inside the per-slot consumer loop.
  Builder sugar: `receiver_queue_size(n)` resolves to `Fixed(n)`; `receiver_queue_policy(Arc::new(Auto::new(min, max_bytes)))` opts in (5s default tick, overridable).
  Threaded through partitioned / multi-topics / pattern consumers.
  (#301)
- **`ClientBuilder::connections_per_broker(n)` (Java `connectionsPerBroker` parity):** magnetar opened a single connection per broker, capping a logical producer fleet at one connection's send pipeline and forcing applications to hand-roll a pool of `PulsarClient`s.
  The new knob (default 1) opens up to `n` connections per broker and deterministically round-robins producers AND consumers across them via a shared cursor, fanning out both data-plane surfaces.
  Runtime-only — never reaches the sans-io proto core; lookups and redirect dials always pin index 0.
  The default of 1 is a byte-identical no-op.
  (#314)

### Changed

- **Producer `send_timeout` now defaults to 30s (Java `sendTimeoutMs = 30000` parity):** `CreateProducerRequest::send_timeout` previously defaulted to `None`, which disabled the per-send timeout sweep — a send whose `CommandSendReceipt` was lost or corrupted in flight (receipts carry no CRC32C) hung `Poll::Pending` forever.
  The canonical default is now `Some(30s)`, inherited by the v4 `ProducerBuilder`, `PartitionedProducerBuilder`, and `TypedProducerBuilder` (the V5 surface already used 30s); a timed-out send resolves with `SendError { code: -1, "send timeout" }` and wakes the parked waker.
  `ProducerBuilder::disable_send_timeout()` restores the previous unbounded behavior.
  (#304)
- **Dependencies:** raised workspace floors — `bytes` 1.11.1→1.12.0, `rustls` 0.23.40→0.23.41, `rustls-native-certs` 0.8.3→0.8.4, `zeroize` 1.8.2→1.9.0, and an explicit `opentelemetry` 0.32.0 patch pin — and refreshed `Cargo.lock`.
  (#312, #315)

### Fixed

- **Consumer wedge on same-broker bundle reassignment (broker-initiated `CloseConsumer`):** a code=6 bundle reassignment closes the consumer on the LIVE socket (no TCP drop, so the supervised reconnect / `rebuild_consumers` path never runs), which previously left a Failover/standby consumer parked at zero permits against a non-empty backlog — `receive()` frozen, `availablePermits=0`, `msgRateOut=0` — until a process restart.
  The sans-io core now: re-syncs the client permit mirror to zero on the broker-initiated close; re-subscribes the running consumer in place on the same connection (resuming from the last acked id, deferring the initial `CommandFlow` to the re-subscribe `Success`); re-arms flow when a Failover standby is promoted to active while holding zero permits; and wakes the driver after a single-message `receive()` so a queued replenishment `CommandFlow` is flushed at a buffered-inbound window boundary.
  Both engines inherit the fix from the proto seam.
  (#307, #317, #318)
- **Reconnect: bounded transient-open retry + recoverable-receive gating:** a transient producer-open / subscribe failure is now retried on bounded exponential backoff (2s initial, 8s cap) off the injected clock and, past the cap, terminalized via `fail_producer_open` / `fail_consumer_subscribe` so `send()` / `receive()` return an error instead of hanging forever (#302); and a `receive()` outstanding across a supervised drop no longer resolves `Err(Closed)` during the recoverable reconnect window — new sans-io predicates re-park it and resolve with the post-reconnect message after the rebuild replays `CommandSubscribe` (#299).
  (#299, #302, #313)
- **Driver read-arm fairness under sustained publish load:** the per-connection driver now polls the inbound read arm BEFORE the waker arm in its biased `select!`, so already-arrived `CommandSendReceipt`s are read promptly instead of sitting behind a near-always-pending send waker — collapsing `send().await` tail latency from hundreds of milliseconds back to broker-persist time.
  The outbound path is not starved (`poll_transmit` + `write_all` run at the top of every loop iteration) and the reorder is identical on both engines, so differential `EventStream` parity holds.
  (#303)

## [1.1.1] - 2026-06-17

### Added

- **`magnetar-admin` topic stats — full rate/throughput/size surface:** `TopicStats` now decodes the high-signal `PersistentTopicStats` metrics it previously dropped: `msgRateIn`, `msgRateOut`, `msgThroughputIn`, `msgThroughputOut`, `averageMsgSize`, `storageSize`, and `backlogSize` (alongside the existing `msgInCounter` / `bytesInCounter`).
  `magnetarctl admin topics stats <topic>` emits all of them in its JSON output, so `jq '.msgRateIn'` (and the out-rate, throughput, and storage/backlog sizes) now work for both non-partitioned and partitioned topics.
  Fields default to `0` when a broker release omits them.
  (#293)
- **Historical PIP-460 projection correction for `magnetarctl` message-id output:** the 1.1.1 implementation attempted to surface a projected `segmentId`, but the Pulsar 5.0.0-M1 `MessageIdData` that ADR-0093 later vendored has no such field, so ordinary `MessageId` and the current `topics terminate` / `topics get-message-id-by-index` JSON do not carry it.
  Scalable delivery identity now lives in `StreamMessageId` and `PositionVector`, each qualified by its canonical `SegmentSource`; the old renderer claim must not be read as current API documentation.
  (#293; corrected by ADR-0093 and ADR-0098)

### Changed

- **CLI (`magnetarctl`) default log level lowered to `warn`:** the default floor dropped from `magnetar=info` to `magnetar=warn`, so `magnetarctl` is quiet by default and surfaces only degraded-state warnings and errors.
  The whole `-v` ladder shifted down one rung — no capability is lost: `-v` now maps to `info` (the old default), `-vv` to `debug`, `-vvv` to `trace`, and `-vvvv`+ widen into the transport stack (reqwest/hyper/rustls/h2).
  Scripts that relied on the prior `info`-level default output must now pass `-v`.
  `docs/cli.md` and `docs/logging.md` updated to match.
  (#292)
- **Dependencies:** bumped `zeroize` 1.8.2→1.9.0.
  (#288)

## [1.1.0] - 2026-06-16

### Added

- **Admin client (`magnetar-admin`) OAuth2 + TLS:** `AdminClientBuilder` gains `oauth2(...)`, `tls_trust_cert_pem(...)`, and `tls_allow_insecure(...)`; a new `AdminAuth::OAuth2` arm refreshes the cached token on demand and attaches it as a bearer credential (erroring clearly on an empty access token).
  `magnetar-admin` now depends on `magnetar-auth-oauth2` (acyclic) and forwards each `crypto-*` feature to it so the token-exchange client binds the same rustls provider.
  (#281)
- **CLI (`magnetarctl`) pulsarctl config file + contexts:** `magnetarctl` now reads the standard pulsarctl config (`--config` > `MAGNETAR_CONFIG` > `$XDG_CONFIG_HOME` > `$HOME/.config/pulsar/config`) and ships a `context` command group (`use`/`set`/`delete`/`get`/`current`/`rename`, with `create`/`del`/`update` aliases) matching the pulsarctl output strings — a working pulsarctl setup now works with zero extra flags.
  Unknown keys and key casing round-trip untouched, so a magnetarctl-written file stays pulsarctl-readable.
  New global flags `--config`, `--context`, `--token-file`, `--tls-trust-cert-path`, `--tls-allow-insecure`, `--tls-enable-hostname-verification`, `--tls-cert-file`, `--tls-key-file`, and `-s` (short for `--admin-url`); the active context supplies the admin URL + auth + TLS, and the data-plane URL is derived from the admin-service-url (`http` → `pulsar://…:6650`, `https` → `pulsar+ssl://…:6651`) unless an explicit `--service-url` is given.
  (#281, #284; ADR-0068)
- **CLI `context rename --force` (`-f`):** opt into overwriting an existing destination context; the destination then fully becomes the source (endpoint + credentials, clearing any stale destination credential), with a warning printed.
  (#284)

### Changed

- **`magnetar-admin` (`AdminError`):** added a new `AdminError::Decode { method, url, status, content_type, snippet, source }` variant carried by the JSON decoders, and added `method: String` + `url: String` fields to the existing `AdminError::Status` variant.
  `AdminError` stays exhaustive (no `#[non_exhaustive]`), so any exhaustive `match` over it or any `Status { code, body }` destructure without `..` must be updated.
  The existing `AdminError::Json` variant is now reserved for request-body **encode** failures only (its `#[error]` text changed from `json decode: …` to `json encode: …`); response **decode** failures route through `AdminError::Decode`.
  (#282)
- **`magnetar-admin` (`AdminError`):** added an `AdminError::Auth(String)` variant for OAuth2 token-acquisition failures.
  Since `AdminError` is exhaustive, downstream exhaustive matches must add this arm.
  (#281)

### Fixed

- **Admin client (`magnetar-admin`):** non-JSON admin responses now surface the request method, URL, HTTP status, `Content-Type`, and a truncated body snippet instead of the bare `serde_json` message (`json decode: expected value at line 1 column 1`).
  Hitting the wrong endpoint, a reverse proxy, or an auth-redirect on a 2xx is now self-diagnosing.
  Non-success statuses (`AdminError::Status`) also name the method + URL.
  (#282)
- **CLI (`magnetarctl`) config/context correctness:** `context rename` refuses to overwrite an existing destination instead of silently destroying its endpoint + credentials (use `--force` to opt in); `context set` no longer persists an inherited `MAGNETAR_TOKEN` (only an explicit `--token` is written) and clears mutually-exclusive auth fields when switching auth mode so a stale higher-precedence credential cannot shadow the one just configured.
  (#281, #284)

### Security

- **CLI (`magnetarctl`) credential safety:** OAuth2 rejects a non-`https` `issuer_endpoint` up front so the `client_secret` is never POSTed over plaintext; `AuthInfo` carries a redacting `Debug` so a `{:?}` of the config never leaks the bearer token; `config save` forces `0600` on a pre-existing world-readable config before writing credentials; an empty token-file token is rejected rather than sending a malformed `Authorization: Bearer ` header to the broker; and the CLI warns when `tls_allow_insecure` is inherited from a context (silent verification downgrade).
  (#281, #284)

## [1.0.1] - 2026-06-15

### Changed

- Renamed the published crates.io packages to avoid a name collision (the `magnetar` name is held by an unrelated, abandoned crate): the façade ships as **`magnetar-driver`** and the CLI as **`magnetarctl`** (binary command `magnetarctl`).
  The façade's library/import name is unchanged — `use magnetar::*` still works; only the dependency line differs (`magnetar-driver = "1.0.1"`).
  No API, behavior, or wire-format change.
  (ADR-0067)

## [1.0.0] - 2026-06-15

First stable release.
Magnetar is a from-scratch Apache Pulsar client driver for Rust with full Apache Pulsar Java-client parity, a sans-io protocol core, and two interchangeable runtime engines.
See the [parity matrix](README.md#java-client-parity-matrix) for the per-feature status snapshot.

### Added

- Initial public release of magnetar, a from-scratch Apache Pulsar client driver for Rust.
  Targets Apache Pulsar 4.0+ LTS, advertises CONNECT `ProtocolVersion::V21` with downgrade fallback, and ships as a 12-crate workspace (façade `magnetar`, sans-io core `magnetar-proto`, `magnetar-runtime-tokio`, `magnetar-runtime-moonpool`, `magnetar-differential`, `magnetar-admin`, `magnetarctl`, `magnetar-fakes`, `magnetar-auth-oauth2`, `magnetar-auth-sasl`, `magnetar-auth-athenz`, `magnetar-messagecrypto`) plus `xtask`.
  (75f7c16)
- Sans-io protocol core (`magnetar-proto`): a `quinn-proto`-style pure state machine (`handle_bytes` / `poll_transmit` / `poll_event` / `poll_timeout`) for Connection, Producer, and Consumer, with zero I/O dependencies and injected clocks (`now: Instant`, `wall_clock` provider).
  The same state machine drives both engines.
  (123b8db, 10cb025; ADR-0004, ADR-0011)
- Dual runtime engines selected at the type level via `PulsarClient<E: Engine = TokioEngine>`: a production tokio engine and a deterministic-simulation moonpool engine over `moonpool_core::Providers`.
  The moonpool engine reaches full façade parity (driver loop + transport, Client lookup / partitioned-metadata / topic-watch, Producer send/flush/close, Consumer receive/ack/seek) plus a rustls-over-bytepipe TLS adapter.
  (405d2cd, 9555113, 1eba8e1, f59032f, e01d676, 3a119e7)
- No-channels concurrency architecture: all `mpsc`/`broadcast`/`watch`/`oneshot` and third-party channel crates are banned and replaced with `Arc<parking_lot::Mutex<…>>` + `tokio::sync::Notify` + `Waker` slabs.
  A split connection mutex enforces global→per-slot lock ordering so the `Producer::send` hot path takes only the per-slot mutex.
  (3275b41; ADR-0003, ADR-0038)
- Producer Java-client parity: `send`/`sendAsync`, batching with `batchingMaxPublishDelay` flush timer, message chunking (PIP-37, chunks-never-batched with bounded consumer reassembly cap), LZ4/ZSTD/Snappy/ZLIB compression, `initialSequenceId`, `sendTimeout`, producer access modes Shared/Exclusive/WaitForExclusive/Fencing (PIP-68), custom `MessageRouter` with Murmur3/JavaStringHash, an interceptor SPI, `TypedMessageBuilder`, and hdrhistogram p50/p99/max stats.
  Best-effort `CloseProducer` is sent on last-clone drop.
  (#243; ADR-0057, ADR-0063)
- Consumer Java-client parity: Exclusive/Shared/Failover/Key_Shared subscriptions, `receive`/`batchReceive`, the full ack family (individual/cumulative/batch/with-properties/under-txn) including batch-index ack (PIP-54/391), negative-ack with `MultiplierRedeliveryBackoff` and an ack-timeout tracker (PIP-37), `reconsumeLater` retry-letter (PIP-58), dead-letter policy (PIP-22/58/124/409), seek by id/timestamp/earliest/latest and per-partition, pause/resume, `readCompacted`, key-shared sticky/auto-split/hash policy (PIP-34/119/282/379), subscription properties, `replicateSubscriptionState`, force-unsubscribe (PIP-313), and `MessageListener` push delivery across single/typed/multi-topic/partitioned/pattern consumers.
  (fe33784; ADR-0064)
- Reader, partitioned producer/consumer, multi-topic, pattern (regex, PIP-145), and `TableView` surfaces, all generic over `E: Engine`, with `auto_update_partitions_interval` tickers for partition growth.
  (8cfd1e3, 844655b, fe5d8c0, b51680a, 31f9cbe, 2b7570c, f09f23c)
- Transactions (PIP-31) end-to-end: a `TxnClient` coordinator with begin/commit/abort, `ADD_PARTITION_TO_TXN` / `ADD_SUBSCRIPTION_TO_TXN`, publish-under-txn, ack-under-txn, and `END_TXN` cleanup; the `Transaction` surface is engine-generic.
  (71e81e9, 19a8df5, ab9041b)
- Schema layer with full Java parity: Bytes/String/JSON/Avro/Protobuf/ProtobufNative/KeyValue/AutoConsume (PIP-87 broker lookup)/AutoProduceBytes plus all primitives.
  AVRO/JSON are canonicalised via the broker canonical form (apache-avro 0.21); PROTOBUF_NATIVE and KeyValue output is byte-identical to the Java client.
  (f3eb61b, d265a06, 08f5702)
- Authentication provider parity: Token, mTLS, OAuth2 `ClientCredentialsFlow` with token caching, SASL-PLAIN (RFC 4616), SASL-Kerberos via `libgssapi` multi-round `AUTH_CHALLENGE`, and Athenz (pre-fetched role token plus opt-in ZTS round-trip).
  In-band `AUTH_CHALLENGE` credential refresh implements PIP-30/PIP-292.
  (48a65b4, 122298e; ADR-0014, ADR-0029, ADR-0030, ADR-0041)
- Pluggable rustls crypto providers selected at compile time on the façade: `crypto-aws-lc-rs` (default, post-quantum hybrid key exchange), `crypto-ring`, `crypto-openssl` (`rustls-openssl` wrapper), and `crypto-fips` (`aws-lc-fips-sys`). rustls-only — no native-tls.
  (3f392af, b6f9cbe, closes issue #9; ADR-0005, ADR-0035)
- End-to-end message encryption (PIP-4, `magnetar-messagecrypto`): AES-GCM payload encryption with RSA-OAEP key wrapping, `MessageEncryptor`/`MessageDecryptor` traits on producer and consumer, and `cryptoFailureAction` Fail/Discard/Consume wired end-to-end, including a moonpool message-crypto bridge.
  (1bfc7e3, 6039251; ADR-0044)
- Admin REST client (`magnetar-admin`, reqwest + rustls) and a kubectl-style `magnetar` CLI: namespace/topic policy endpoints (retention, backlog-quota, TTL, persistence, dispatch-rate, dedup, compaction, delayed-delivery, max-producers/consumers/unacked), schema registry, rack-aware brokers/bookies, Functions/Sources/Sinks/Packages, subscription ops, and PIP-415 `getMessageIdByIndex`.
  (d315c20, d26028b)
- Resilience: supervised reconnect with `Connection::reset` and transparent producer/consumer rebuild, keepalive watchdog, terminal fast-fail, lookup-retry on session-lost, ack-gated re-attach replay, and a handshake-failure budget.
  Memory limit with `FailImmediately` atomic CAS and a `ProducerBlock` `Waker` slab, cluster failover (PIP-121 `ServiceUrlProvider`, Controlled/Auto), and `TOPIC_MIGRATED` supervised reconnect (PIP-188).
  (#263, 5dcc6f9, 6013320; ADR-0016, ADR-0017, ADR-0018, ADR-0020, ADR-0028, ADR-0060, ADR-0061)
- Additional PIPs: broker-entry metadata (PIP-90), shadow topics (PIP-180 — admin CRUD, producer `send_with_source_message_id`, consumer `MessageReceivedFromShadow`), and replicated subscriptions (PIP-33 — `replicate_subscription_state` field plus marker filter, with a two-cluster e2e fixture).
  (bc7ea94, 01d0afd; ADR-0033, ADR-0034)
- Experimental, default-off surfaces: PIP-466 V5 client (`magnetar::v5` behind `experimental-v5-client`, wraps v4 with no wire change) and the PIP-460 scalable-topics scaffold (behind `scalable-topics`: `topic://` URLs, DAG watch, `StreamConsumer`, `magnetar topic-info`).
  No released broker ships PIP-460.
  (b3c581e, d3684ac; ADR-0031, ADR-0032)
- Observability and proxy support: OpenTelemetry context propagation behind the `opentelemetry` feature (auto-injects `traceparent`/`tracestate` into message properties at the send boundary), and Apache Pulsar Proxy support via a per-broker connection pool with lookup-driven routing.
  (#151, #17; ADR-0039, ADR-0053)
- Structured logging across the driver: every error/warn/info log carries at least one structured field (xtask-enforced), with subscriber-side rate-limiting/sampling guidance.
  (#218, #280; ADR-0054, ADR-0065)
- Cross-runtime test and coverage policy: every behavioral change ships proto-unit + tokio-integration + moonpool-integration + differential-equivalence + e2e tests, with 100% moonpool patch coverage and a strict 1:1 tokio↔moonpool test count, all xtask-gated.
  The deterministic-simulation harness adds buggify fault injection, swizzle-clog workload, bit-flip survivability, and a seed sweep.
  (0c8c26c, fec933b; ADR-0024, ADR-0036, ADR-0048, ADR-0050, ADR-0055)

### Changed

- Migrated to Rust Edition 2024 and raised the MSRV to 1.88.
  (ADR-0007, ADR-0042)
- Refactored the client façade into dedicated `builders.rs` / `client_builder.rs` modules.
  (9b83a00, a69830c)
- Repinned the moonpool dependency to the published crates.io 0.7.0 (from a floating git dependency) and adopted vectored writes.
  (#242, 6a0e24b; ADR-0043, ADR-0056)
- Bumped runtime dependencies: `libgssapi` 0.7.2→0.9.1, `http` 1.4.0→1.4.1, and `rcgen` 0.13.2→0.14.8.
  (#13, #152)

### Removed

- Removed dead scaffolding and consolidated the crypto traits into `magnetar-proto`.
  (2a07f07)
- Removed `tls_trust_certs_file_path` from `ClientBuilder`.
  (1736be8)
- Dropped the earlier multi-step (0.1.0 / 0.2.0) release-planning artifacts, superseded by this single 1.0.0 release.
  (fd6e62d)

### Fixed

- Pre-release audit correctness fixes: decompression-bomb size cap, `Instant`-overflow guard, partition-hash correctness, and multi-topic receive starvation.
  (#279, 9347c39)
- Closed transaction parity gaps so the transactions e2e suite passes.
  (19a8df5)
- Hardened consumer behavior during seek and across transient broker-close, and fixed partitioned-topic auto-detection on topic delete.
  (issue #65, 780349c, 6ec47a1)
- The ack-timeout tracker now drops nacked message ids to prevent double redelivery.
  (7ce5e25)
- Resolved moonpool deterministic-simulation seed-sweep failures and hardened swizzle seed replay.
  (#244, #262, #264)
- The reconnect supervisor now persists its backoff across reconnects and resets only after the drop-grace window is stable.
  (#16)

### Security

- Secrets are redacted from `Debug` output: passwords and private keys (CWE-532), Athenz `private_key_pem`, and `AdminAuth::Token`, each guarded by secret-scan log-capture tests.
  (3406f7d, e92994e, f5ae060, 28711ef)
- All `panic!` and `debug_assert!` calls are removed from `magnetar-proto` production paths; every path returns `Result`/`Option`.
  (a561203, cac2199)
- CRC32C verify-or-drop on frames with magic `0x0e01`: a checksum mismatch emits a `ChecksumMismatch` event and drops the frame.
- Exposed `tls_allow_insecure_connection` and `tls_hostname_verification_enable` for Java parity, and cleared cargo-audit advisories (`time` 0.3.45 CVE, `rustls-pemfile` unmaintained).
  (2a9fafb, abc7aad)

[Unreleased]: https://github.com/CleverCloud/magnetar/compare/v2.4.2...HEAD
[2.4.2]: https://github.com/CleverCloud/magnetar/releases/tag/v2.4.2
[2.4.1]: https://github.com/CleverCloud/magnetar/releases/tag/v2.4.1
[2.4.0]: https://github.com/CleverCloud/magnetar/releases/tag/v2.4.0
[2.3.0]: https://github.com/CleverCloud/magnetar/releases/tag/v2.3.0
[2.2.1]: https://github.com/CleverCloud/magnetar/releases/tag/v2.2.1
[2.2.0]: https://github.com/CleverCloud/magnetar/releases/tag/v2.2.0
[2.1.0]: https://github.com/CleverCloud/magnetar/releases/tag/v2.1.0
[2.0.0]: https://github.com/CleverCloud/magnetar/releases/tag/v2.0.0
[1.8.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.8.0
[1.7.2]: https://github.com/CleverCloud/magnetar/releases/tag/v1.7.2
[1.7.1]: https://github.com/CleverCloud/magnetar/releases/tag/v1.7.1
[1.7.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.7.0
[1.6.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.6.0
[1.5.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.5.0
[1.4.1]: https://github.com/CleverCloud/magnetar/releases/tag/v1.4.1
[1.4.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.4.0
[1.3.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.3.0
[1.2.3]: https://github.com/CleverCloud/magnetar/releases/tag/v1.2.3
[1.2.2]: https://github.com/CleverCloud/magnetar/releases/tag/v1.2.2
[1.2.1]: https://github.com/CleverCloud/magnetar/releases/tag/v1.2.1
[1.2.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.2.0
[1.1.1]: https://github.com/CleverCloud/magnetar/releases/tag/v1.1.1
[1.1.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.1.0
[1.0.1]: https://github.com/CleverCloud/magnetar/releases/tag/v1.0.1
[1.0.0]: https://github.com/CleverCloud/magnetar/releases/tag/v1.0.0

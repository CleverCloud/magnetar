# Open Follow-Ups

Consolidated tracker for known open work.
Each entry lists the gap, the reason it stays open, and (where actionable) a `/goal …` block ready to be copy-pasted verbatim into a fresh session for an agent team to pick up.

For the public-facing parity status, see the [parity matrix in the README](../README.md#java-client-parity-matrix).

This file is the **single source of truth** for what is intentionally deferred or blocked.
Anything not listed below is either already shipped (check `git log` for the implementation reference) or explicitly out of scope ([ADR-0026](../specs/adr/0026-design-decisions-d1-d4-from-fdb-pulsar-codex-review.md) §D-series, [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md), [ADR-0032](../specs/adr/0032-pip-466-v5-client-surface-scope.md)).

When a PR closes an item, the entry is **removed** (git log + the ADR / docs file carry the post-implementation reference); partially-closed items are trimmed to their remaining open residual.

**API stability stance.** The crates are published (`magnetar-driver`, `magnetar-proto`, and the rest of the workspace).
Breaking API changes are still acceptable when they improve correctness, ergonomics, or layering, but each one must carry a `BREAKING CHANGE:` footer in the commit body, a `CHANGELOG.md` entry, and an explicit statement of whether the ergonomic façade surface is affected or only the low-level `magnetar-proto` API (re-exported as `magnetar::proto`).
See [ADR-0086](../specs/adr/0086-inject-now-into-proto-latency-recording.md) for a worked example.

---

## Index

Status tags: ⚡ ready to dispatch · 🔗 blocked on external dep · ⏳ blocked on upstream PIP release · 🧠 needs design decision · 🔬 needs reproduction · 🟡 deferred (not load-bearing).

| #   | Item                                                                                                                                                                   | Status                   |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| 12  | [PIP-460 remaining GA wire and API gaps](#12-pip-460-remaining-ga-wire-and-api-gaps)                                                                                   | ⚡ ready to dispatch     |
| 16  | [The batched `deliver` loop counts dead-lettered members as delivered](#16-the-batched-deliver-loop-counts-dead-lettered-members-as-delivered)                         | 🟡 deferred              |
| 17  | [The PIP-33 marker branch returns before `maybe_flow`](#17-the-pip-33-marker-branch-returns-before-maybe_flow)                                                         | 🟡 deferred              |
| 18  | [`dead_letter_pending` is unbounded and never auto-drained](#18-dead_letter_pending-is-unbounded-and-never-auto-drained)                                               | 🧠 needs design decision |
| 19  | [Re-home on PIP-188 `TopicMigrated` without a supervised reconnect](#19-re-home-on-pip-188-topicmigrated-without-a-supervised-reconnect)                               | 🧠 needs design decision |
| 20  | [No deadline on a pending `Subscribe` request](#20-no-deadline-on-a-pending-subscribe-request)                                                                         | ⚡ ready to dispatch     |
| 21  | [Optional partitioned-router readiness skip](#21-optional-partitioned-router-readiness-skip)                                                                           | 🧠 needs design decision |
| 22  | [Memory reservations of publishes the broker will never answer](#22-memory-reservations-of-publishes-the-broker-will-never-answer)                                     | 🟡 deferred              |
| 23  | [Dropped send futures leave their outcome behind](#23-dropped-send-futures-leave-their-outcome-behind)                                                                 | ⚡ ready to dispatch     |
| 24  | [A Reader started inside a batch re-delivers the members before it](#24-a-reader-started-inside-a-batch-re-delivers-the-members-before-it)                             | ⚡ ready to dispatch     |
| 25  | [`permit_balance` cannot go negative](#25-permit_balance-cannot-go-negative)                                                                                           | 🟡 deferred              |
| 26  | [`receive_batch` inner pops do not wake the driver](#26-receive_batch-inner-pops-do-not-wake-the-driver)                                                               | ⚡ ready to dispatch     |
| 27  | [An undecodable batched entry is dropped without an ack](#27-an-undecodable-batched-entry-is-dropped-without-an-ack)                                                   | 🧠 needs design decision |
| 28  | [Batched + encrypted messages are not Java-compatible](#28-batched--encrypted-messages-are-not-java-compatible)                                                        | 🧠 needs design decision |
| 29  | [Intermittent high ACK/NACK reconnect test](#29-intermittent-high-ack-nack-reconnect-test)                                                                             | 🔬 needs reproduction    |
| 31  | [A reconnect does not reconcile what changed while a topic-list watcher was down](#31-a-reconnect-does-not-reconcile-what-changed-while-a-topic-list-watcher-was-down) | 🧠 needs design decision |
| 32  | [A parked `flush` is not woken by the send-timeout sweep](#32-a-parked-flush-is-not-woken-by-the-send-timeout-sweep)                                                   | ⚡ ready to dispatch     |
| 33  | [Grouped acks and flow credit while a consumer is detached](#33-grouped-acks-and-flow-credit-while-a-consumer-is-detached)                                             | 🧠 needs design decision |
| 34  | [A stale registration on the old broker after an open-timeout re-home](#34-a-stale-registration-on-the-old-broker-after-an-open-timeout-re-home)                       | 🔬 needs reproduction    |

---

## 12. PIP-460 remaining GA wire and API gaps

**Status.** Assignment-driven `StreamConsumer` fan-out, ordinary segment children, aggregate flow control, delivery tracking, acknowledgements, transactions, seek, resynchronization, type-82 unsubscribe, and PIP-486 consumer bucket dispatch are implemented by [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md). Scalable-topic producers, `QueueConsumer`, `CheckpointConsumer`, namespace consumers, controller-election awareness, and repartition handling remain outside this implementation; the feature stays experimental and default-off.

- **Scalable-topic producer entry bucketing is not implemented.** A 5.0.0 topic may carry `entryBucketSplits=[16384,32768,49152]` (measured 2026-10-12). `MessageMetadata.entry_hash_min` / `entry_hash_max` and `SegmentInfoProto.entry_bucket_splits` define the producer-side contract; no scalable producer currently stamps and honours it. Consumer assignment ranges are carried separately in `ScalableAssignedSegment.bucket_ranges` and consumed by `StreamConsumer`.
- **A namespace (multi-topic) consumer passes `create_if_missing = false`** to `open_scalable_topic_session` on its per-topic lookups, as the Java v5 client does (`MultiTopicQueueConsumer.java:169` at `v5.0.0`), so a reconnecting watch cannot resurrect a deleted topic. The namespace consumer surface does not exist yet.

## 16. The batched `deliver` loop counts dead-lettered members as delivered

**Gap.** `ConsumerState::deliver`'s batched branch increments its own `delivered` counter after every `classify_and_queue` call, including for a member the dead-letter branch routed to `dead_letter_pending` rather than to the queue.
The branch then returns `DeliverOutcome::Delivered { count: delivered }`, so `count` over-reports by the number of dead-lettered members.
`conn.rs`'s `Message` arm reads `count` as "the number of newly delivered tail entries" and clones `queue[queue_len - count ..]` to emit one `ConnectionEvent::Message` per entry, so an over-reported count makes it re-emit observational events for OLDER queued entries it already announced.

**Why it stays open.** It is adjacent to [ADR-0107](../specs/adr/0107-refund-the-flow-permit-of-a-dead-lettered-dispatch-unit.md) and read-verified, but it changes event emission rather than flow accounting, so it wants its own test layers and its own line in the compatibility story — an application counting `ConnectionEvent::Message` sees a behaviour change.
The permit ledger is unaffected either way: `record_dispatch_unit` and the dead-letter refund are per-member and do not read `delivered`.

## 17. The PIP-33 marker branch returns before `maybe_flow`

**Gap.** `conn.rs`'s `Message` arm filters a replicated-subscription marker, calls `consumer.record_marker_consumed()` — which credits `consumed_since_flow` — and returns from the arm before reaching the `consumer.maybe_flow()` call the ordinary delivery path makes.
A marker-only stream therefore accrues refunds it never emits: the grant waits for the next non-marker frame, or for a `pop_message` that a stream carrying no user messages never gets.

**Why it stays open.** The accounting is correct (the ledger holds the credit, nothing is lost) and the practical window is a replicated subscription with no user traffic at all, so the cost is latency to the next grant rather than a wedge.
Closing it means deciding whether the marker path should emit its own flow or whether the keepalive sweep should drain the ledger, which is a small design call and the ADR-0024 five layers.

## 18. `dead_letter_pending` is unbounded and never auto-drained

**Gap.** `ConsumerState::dead_letter_pending` is a plain `Vec<IncomingMessage>` with no cap, and every caller that empties it is user-driven (`Consumer::drain_dead_letter`, `Consumer::republish_dead_letters` and the aggregate wrappers).
Before [ADR-0107](../specs/adr/0107-refund-the-flow-permit-of-a-dead-lettered-dispatch-unit.md) the missing flow refund was an accidental bound: the subscription wedged once a receiver queue's worth of poison had accumulated, so the buffer stopped growing.
With the refund in place a poison-heavy topic keeps dispatching and the buffer grows until the application drains it.

**Why it stays open.** Needs a product decision, and the Java client offers no precedent: it has no client-side dead-letter buffer at all, it republishes to the DLQ topic and acks inside `messageReceived`.
The options are not equivalent — cap and drop (loses messages the application asked to see), cap and stop refunding (reintroduces the wedge deliberately, with a documented contract), or auto-republish when a producer is configured (changes what `dead_letter_policy` means).
There is a residual bound today regardless: a dead-lettered unit stays unacked at the broker until `republish_dead_letters` acks it, so an application that never drains eventually stops at `maxUnackedMessagesPerConsumer`.

## 19. Re-home on PIP-188 `TopicMigrated` without a supervised reconnect

**Gap.** [ADR-0157](../specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) re-homes an established producer or consumer to the owning broker when a re-attach is refused: the retry leg runs an authoritative lookup with redirect chase and moves the handle to that broker's connection.
A PIP-188 `TopicMigrated` still takes the older path: the driver ends the session and the supervisor reconnects, `rebuild_producers` / `rebuild_consumers` re-attach every handle on the redialed socket, and only a refusal there reaches the retry leg and its re-home.
Java instead re-homes the migrated handles straight to the new cluster's broker and leaves the other handles of the connection alone.

**Why it stays open.** ADR-0157 deliberately does not claim the migration path: the degraded route above has no dedicated test, a migration crosses clusters (the lookup and the allow-list then answer for another cluster), and dropping the whole connection detaches handles the migration did not concern.
Closing it means turning `TopicMigrated` into a per-handle re-home through the ADR-0157 move, with the ADR-0024 five layers.

## 20. No deadline on a pending `Subscribe` request

**Gap.** `Connection::handle_timeout` now sweeps `PendingRequestKind::Ack` and `PendingRequestKind::ProducerOpen` ([ADR-0125](../specs/adr/0125-deadline-on-a-pending-producer-open.md), issue #887), but not `PendingRequestKind::ConsumerSubscribe`.
A `CommandSubscribe` the broker never answers still leaves the consumer with its flow gate unarmed and `subscribe_waiter_request = Some(_)` forever, and it makes every LATER broker `CommandCloseConsumer` ineligible for the issue #307 in-place re-subscribe for the same reason the producer path had: an in-flight open is a refusal.

**Why it stays open.** The producer half was closed under a production reproduction (#887) that gave its deadline, its attempt accounting and its terminalization an evidence base; the consumer half has none yet.
Its shape is not a copy either: a subscribe carries `flow_on_subscribe_ack` / `flow_on_subscribe_ack_request` alongside the waiter request, and the terminal disposition goes through `fail_consumer_subscribe_with_broker_error` and the `terminal_failure` marker rather than a slot removal, so the "which request is current" predicate and the expiry's effect both need deciding on their own.
Java covers both with `operationTimeout` applied to every pending request.
ADR-0125's `pending_producer_open_deadline` / `expire_pending_producer_open` pair is the template: one predicate shared by `poll_timeout` and `handle_timeout`, and an expiry that feeds the ADR-0080 legs the `CommandError` arm already owns.
Since [ADR-0157](../specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) an established consumer re-attaches until closed, so a lost resubscribe reply is no longer cut short by the retry budget either: the consumer waits for a transport reset, which makes this gap more visible than before.
The expiry would now feed the ADR-0157 policy point, as ADR-0125's producer expiry does.

## 22. Memory reservations of publishes the broker will never answer

**Gap.** Since [ADR-0111](../specs/adr/0111-share-one-memory-limit-controller-per-client.md) a publish holds its bytes against the client-wide `memory_limit` until its op leaves the pending queue, so an op the broker will never answer holds budget for EVERY producer of the client until something fails it.
Two known cases: batched sends already flushed but unacknowledged when the broker closes the producer and it re-attaches in place ([ADR-0106](../specs/adr/0106-reattach-broker-closed-producer-in-place.md)) — their per-message ops carry empty `replay_frames`, so `ProducerState::replay_pending_outbound` never re-sends them — and the sends of a producer whose `CommandCloseProducer` the broker rejected.
The default 30 s `send_timeout` fails and releases them; with `send_timeout: None` they are held for the life of the client.

**Why it stays open.** The ops themselves predate ADR-0111 (their futures already hung or timed out); only the budget they hold is new.
Closing it means failing un-replayable batched ops on an in-place re-attach the way `Connection::reset` already does on a reconnect, and deciding what a rejected close leaves pending — each with the ADR-0024 five layers.

## 23. Dropped send futures leave their outcome behind

**Gap.** When an op resolves — receipt, send error, send timeout, terminal failure, and since ADR-0111 the acknowledgement of its producer's close — `Connection` records an `OpOutcome` under its `PendingOpKey::Send` unconditionally.
If the caller already dropped its `SendFut`, nothing ever takes that entry, so every fire-and-forget send leaves one permanent `outcomes` entry: the issue #241 leak shape, which the request paths already guard with "record only while a waker is parked".

**Why it stays open.** It predates ADR-0111 on the receipt path, and the fix crosses both engines: the `Send` arms need the same waker-presence guard, and a `SendFut` dropped between the wake and its next poll must still find its outcome, so the guard and the future's `Drop` have to agree on who removes the entry.

## 24. A Reader started inside a batch re-delivers the members before it

**Gap.** A Reader opened at a start message id that points inside a batched entry receives the whole entry, members `0..k-1` included.
Java skips those members and refunds their permits (`ConsumerImpl.java` around `:1318-1324` and `:1874-1875`).

**Why it stays open.** Recorded by [ADR-0112](../specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md) as a follow-up; it is a Reader semantics change with its own test layers.

## 25. `permit_balance` cannot go negative

**Gap.** `ConsumerState::permit_balance` is a `u32` decremented with `saturating_sub`, so the negative balance a broker reaches after a forced whole-entry dispatch reads as `0` on the client.

**Why it stays open.** The refund ledger, not the balance, drives `maybe_flow`, so this only blurs the starvation signal; widening the field is an API change on a public field.

## 26. `receive_batch` inner pops do not wake the driver

**Gap.** The tokio `Consumer::receive_batch_with_bytes_cap` pops every message after the first under the connection lock without calling `driver_waker.notify_one()`, so a `CommandFlow` one of those pops queues waits for the driver's next wake instead of leaving at once.

**Why it stays open.** Latency rather than a wedge — any later wake flushes it — and found while fixing issue #860, outside its scope.

## 27. An undecodable batched entry is dropped without an ack

**Gap.** Since [ADR-0112](../specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md) a batched entry no layout can decode is refunded and logged, but never acknowledged, so a durable subscription's mark-delete position stays behind it.
Java's `discardCorruptedMessage` acknowledges such an entry with a validation error.

**Why it stays open.** Acknowledging deletes data a fixed client could still read, so whether to follow Java is a product decision.

## 28. Batched + encrypted messages are not Java-compatible

**Gap.** Producer side: Java encrypts the whole compressed batch body once and stamps the keys on the batch metadata; `ProducerState::flush_batch` builds the batch's `MessageMetadata` fresh, so since [ADR-0112](../specs/adr/0112-compress-and-decompress-a-batch-as-one-body.md) an encrypted message is never batched at all — an encrypting producer with batching enabled sends one entry per message.
Consumer side: a Java batched + encrypted entry has to be decrypted as one body, then decompressed, then split; `ConsumerState::deliver` cannot decrypt — the decryptor lives in the engine, after the pop — so such an entry is undecodable and is dropped and refunded with one `warn!`.

**Why it stays open.** Both halves are a wire change of their own: the encryptor has to run over the batch body inside `flush_batch`, and the decryptor has to reach `deliver` (or the split has to move after the engine's decrypt step).

## 29. Intermittent high ACK/NACK reconnect test

**Gap.** `e2e_unconfirmed_high_ack_never_skips_nacked_lower_message` is temporarily ignored while its intermittent reconnect result is investigated; its assertions remain intact. The exception and reactivation criteria are defined in [ADR-0046](../specs/adr/0046-e2e-tests-as-casual-no-feature-flag-no-ignore.md).

**Why it stays open.** The proposed upstream cursor-cleanup race itself has not been reproduced at runtime, and its causal link to this intermittent result is unproven.

## 30. Exact intermittent test quarantine scenarios

**Gap.** Three exact scenarios have temporary, non-gating test-result diagnostics while their intermittent results are investigated. Names, source evidence, owner, the 2026-10-30 review date, and reactivation conditions are recorded in the [test-quarantine register](test-quarantine.md) under [ADR-0123](../specs/adr/0123-quarantine-exact-intermittent-test-scenarios.md). The separate ACK/NACK exception remains item 29.

**Why it stays open.** Test assertions remain intact, and the focused diagnostic runs provide evidence for deciding when each exact scenario can return to the blocking suite.

## 31. A reconnect does not reconcile what changed while a topic-list watcher was down

**Gap.** The reply to a re-registration carries the current topic list, and it is not forwarded: it is a whole list rather than a delta, `PatternConsumer::update` applies deltas only, and the connection keeps no per-watcher topic set to diff the list against.
A topic created or deleted while the connection was down is therefore not reported to the `PatternConsumer`; only later changes are.

**Closed.** The first half of this item, that nothing sent `CommandWatchTopicListClose` and so every `PulsarClient::topic_list_snapshot` call and every `PatternConsumer` left a watcher registered, and registered again on every reconnect since [ADR-0136](../specs/adr/0136-register-acknowledged-topic-list-watchers-again-after-a-reconnect.md), is closed by [ADR-0156](../specs/adr/0156-close-a-topic-list-watcher-with-its-last-user.md): a watcher is closed with its last user. The connection already dropped a delta for a watcher it does not track ([ADR-0132](../specs/adr/0132-address-pip-145-topic-list-deltas-to-their-watcher.md)).
What it leaves is named there: deltas already queued at the close, and the growth of the client-wide queue while a live pattern consumer's watcher is registered and nothing drains it, which a consumer built with `subscribe_with_listener` gives its caller no way to do (`subscribe_with_listener_and_consumer` does).

**Why it stays open.** Reconciling the outage needs either a per-watcher topic set to diff the re-registration's list against or a re-snapshot driven from `PatternConsumer`, with the topic set that implies.
It carries the ADR-0024 layers.

## 32. A parked `flush` is not woken by the send-timeout sweep

**Gap.** `Producer::flush` parks on `ConnectionShared::driver_waker` and re-reads the producer's unacknowledged count when the driver calls `driver_waker.notify_waiters()`, which both drivers do after each inbound packet.
The drivers' timer arm runs `Connection::handle_timeout` (which includes the `send_timeout` sweep of the live queue and of the reset snapshot bucket) and then wakes `event_waker` only.
A `flush` whose last unacknowledged send is failed by that sweep is therefore re-checked at the next inbound packet rather than at the sweep.
Since [ADR-0137](../specs/adr/0137-count-the-reset-snapshot-in-producer-flush-and-pending-count.md) the sends a reset relocated count as unacknowledged, which lengthens the window in which this can show: the connection is down, nothing inbound arrives, and the sweep may fail them first.
This is read from the two timer arms; no test exercises it.

**Why it stays open.** The fix is one `driver_waker.notify_waiters()` in each timer arm, and it needs the ADR-0024 layers: a test that holds a send unacknowledged past `send_timeout` with a `flush` parked on it, on both engines.

## 33. Grouped acks and flow credit while a consumer is detached

**Gap.** A consumer detached by an unload or a refused resubscribe keeps its grouped-ack tracker and its flow bookkeeping running.
A grouped-ack flush or a `CommandFlow` written while the consumer has no broker registration is lost: the acknowledged messages are redelivered after the re-attach, and the flow credit is wasted.
[ADR-0157](../specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) makes the detach window longer by default (an established consumer re-attaches until closed) and shorter on an ownership move (it re-homes instead of retrying the old broker).

**Why it stays open.** Holding both while detached changes the `poll_timeout` / timer contract: a tracker deadline the driver skips would make `poll_timeout` return an elapsed instant forever and spin the driver loop.
The duplicates stay within at-least-once delivery.
It needs its own design (what to hold, how the deadline is re-armed on re-attach) and the ADR-0024 five layers.

## 34. A stale registration on the old broker after an open-timeout re-home

**Gap.** When a re-attach `CommandProducer` goes unanswered, ADR-0125's deadline expires it and the [ADR-0157](../specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) leg may then re-home the producer to another broker.
The old broker may still process the expired open late and register the producer, and nothing closes that registration: the client has already moved the handle and ignores the late reply.
The registration holds the producer name on the old broker until that broker drops the connection or unloads the topic again.

**Why it stays open.** It needs the old broker to process an open it never answered in time and to keep serving the topic, which a single-broker fixture cannot produce, and it has no reproduction yet.
The fix shape is the one [ADR-0100](../specs/adr/0100-close-cancelled-producer-open-before-retry.md) gave a cancelled first open: a best-effort `CommandCloseProducer` on the old connection for the expired request's producer id.

## Notes on this file

Items move from this file to `git log` when their commit ships.
The expected churn:

1. New gap surfaces → entry added with **Gap** + **Why it stays open** + (where actionable) a `/goal …` block.
2. Agent team picks up the `/goal …` block in a fresh session.
3. PR merges → entry removed (the ADR / docs file carries the post-implementation reference); partially-closed items are trimmed to their remaining residual.

§11 closed with [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md), which exposed the owned façade constructor on both engines. §1 closed with [ADR-0093](../specs/adr/0093-pip-460-upstream-wire-surface.md), which migrated PIP-460 onto the upstream wire surface and added real-broker e2e coverage; §8 closed with [ADR-0091](../specs/adr/0091-broker-authority-default-port-unification.md), §10 with [ADR-0092](../specs/adr/0092-enforce-sim-coverage-and-gate-every-pull-request.md), §12 was partially closed by [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md), §14 closed with [ADR-0118](../specs/adr/0118-isolate-sim-coverage-current-pass-artifacts.md) and [ADR-0120](../specs/adr/0120-assignment-driven-m1-hardened-stream-consumer.md), and §15 closed with [ADR-0119](../specs/adr/0119-use-tokio-time-for-driver-write-deadlines.md). §13 closed with `e93deee`, which woke the scalable waiters on disconnect in both engines.
Numbering is stable, not contiguous: closed items are removed and their number is retired rather than reused, so a `§N` reference in a commit, ADR, or code comment keeps pointing at the same item forever.

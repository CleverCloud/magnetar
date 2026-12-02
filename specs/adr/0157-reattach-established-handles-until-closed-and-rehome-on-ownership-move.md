# ADR-0157 — Re-attach established handles until closed and re-home them on an ownership move

- **Status**: Accepted (amends [ADR-0038](0038-split-connection-mutex.md), [ADR-0069](0069-bounded-transient-open-retry-and-recoverable-receive-gating.md), [ADR-0080](0080-configurable-operation-retry-policy.md), [ADR-0106](0106-reattach-broker-closed-producer-in-place.md), [ADR-0125](0125-deadline-on-a-pending-producer-open.md) and [ADR-0130](0130-tell-a-terminal-receive-error-from-a-message-error-in-push-delivery.md))
- **Date**: 2026-12-02
- **Decider**: Florentin Dubois
- **Tags**: producer, consumer, recovery, reattach, rehome, bundle-unload, lock-ordering, error-handling, sans-io, issue-935

## Context

[Issue #935](https://github.com/CleverCloud/magnetar/issues/935): after a bundle unload, an established `PartitionedProducer` child logged nine `ServiceNotReady` rejections in about 8 s and then failed every later send with `send: producer rejected send`.
Other clients on the same cluster recovered within seconds and kept their producers.
The application had to rebuild the producer, and `PartitionedProducer` never rebuilds a child on its own.

Three causes, all read from the code at `7b301cc`:

1. **An established handle spent the same count budget as its initial create.**
   The producer `CommandError` arm bumped `transient_open_attempts` and, once `OperationRetryConfig::should_retry_after_failure(attempts)` was false, logged "producer-open transient retry budget exhausted" and called `fail_producer_open_with_broker_error`.
   The consumer arm and ADR-0125's `expire_pending_producer_open` did the same.
   The Java client has no count or time cap once the first `CommandProducerSuccess` or subscribe `Success` has arrived: it reconnects until the user closes the handle, or until the broker answers `TopicNotFound`, `TopicTerminatedError` or `ProducerFenced` (the last two for a producer only).
2. **An established handle could never follow its bundle to another broker.**
   The engine `Producer` and `Consumer` held one fixed `Arc<ConnectionShared>` for their lifetime.
   The retry leg's `lookup_then` ran a non-authoritative lookup on the handle's own connection, accepted any `Connect` without reading the broker URL, terminalized on `Redirected`, and silently returned `false` on any other outcome, which stranded the handle.
   When ownership had moved to broker B, broker A answered every re-issue with `ServiceNotReady`, whatever the budget.
   ADR-0106 and `docs/follow-ups.md` §19 recorded this as an accepted gap.
   A `CommandCloseConsumer` carrying `assigned_broker_service_url = Some(_)` on an established consumer only pushed `ConsumerClosedByBroker`, which no driver drained, so that consumer stayed detached for good.
3. **The terminal surface was opaque.**
   A terminalized producer slot made `ProducerSlot::queue_send_reserved` return `ProtocolError::InvariantViolation("producer rejected send")`, which the tokio engine surfaced as `ClientError::Protocol` and the moonpool engine as `ClientError::Other`; the façade stringified both into `PulsarError::Other("send: …")`, the reporter's text.
   The broker code and message were lost, and a terminal consumer returned the bare `ClientError::Closed`.

The "nine attempts in about 8 s" is the default schedule, not a second bug.
`delay_after_failure(n)` steps a fresh seed-0 `Backoff`, so the sleeps after failures 1 to 8 are 1.904, 3.516, 6.648, 6.960, 7.544, 7.864, 7.792 and 7.528 s, about 49.8 s in total plus one lookup and one open per leg.
The quoted log window holds only the last leg; failures 1 to 7 happened about 42 s earlier.
`attempts = 9` is exactly where `should_retry_after_failure` turns false under the default `max_retries = Some(8)`.

Alternatives considered:

- **Remove the count cap only.** Rejected: on a cross-broker move it becomes an endless, futile loop against broker A.
- **Keep the cap and add only a typed error.** Rejected: it is not Java parity, and the application still has to rebuild the handle.
- **Raise the default `max_retries`, or make it `None`.** Rejected: it only delays the outage, and `None` would also unbound the initial create and the lookups.
- **Unbounded same-broker re-attach plus a fast typed "owner moved" failure.** Rejected as the final state: the reporter's likely case, a cross-broker move, would still end terminal, and its `Redirected` handling never chases the redirect.
  Its pure "same broker" predicate and its log escalation are kept.
- **A public `ReattachConfig` / `RelocationPolicy`, a retained terminal producer slot, and a hold on acks and flow while detached.** Rejected as the base: the largest semver surface (new public fields on exhaustive request structs), and a `Fail` relocation policy or a terminal `IncompatibleSchema` is not Java behaviour.
  Its single policy point, its `try_queue_send_reserved` and its fix of the stranding `other =>` arm are kept.
- **Re-create the handle at the façade on an ownership move.** Rejected: it loses in-flight send futures, sequence-id continuity and consumer queues, and does nothing for the engine API.
- **Re-key the moved slot with a new per-connection id on B.** Rejected: `ProducerIdentity.handle` is immutable and every outcome and waker key would need rewriting; client-wide ids, as in Java's `newProducerId()`, are simpler.
- **A two-phase move (take on A, swap the binding, adopt on B) with a re-poll and a sweep.** Rejected: both drafted versions had a lost-wakeup window between the take and the swap.
- **Make `is_connected()` per handle, as in Java.** Rejected: ADR-0110 deliberately kept `is_connected()` connection-level and added `Producer::is_ready()` as the per-producer signal, and tests pin it.

## Decision

An established producer or consumer re-attaches until the user closes it or the broker refuses it for good, and it follows its topic to whichever broker an authoritative lookup names.

"Established" means the handle has attached once (`has_ever_attached`).
A first create or subscribe is unchanged: the client-owned loop of ADR-0080, bounded by `max_retries` and `operation_timeout`.

### One policy point

Every failure of an established re-attach goes through `Connection::note_established_failure`: a `CommandError` on the current re-attach, an ADR-0125 open-timeout expiry, and a retry-leg lookup or routing failure.
Under the slot lock it bumps the attempt counter, records the last broker error, shuts the drain gate, and computes `log_escalate` (the first failure, every power of two, and every change of error code).
It returns a `ReattachDecision`:

- **Terminal** when `established_reattach_is_terminal(kind, code)` holds, which is the Java set:
  - producer: `TopicNotFound`, `TopicTerminatedError`, `ProducerFenced`;
  - consumer: `TopicNotFound`;
  - a leg lookup: `TopicNotFound`.
- **Terminal** of kind `ReattachLimitExceeded` when the opt-in `established_reattach_limit` is `Some(n)` and the attempt count exceeds `n`, or, for a scalable `segment://` child, when its bounded `OperationRetryConfig::max_retries` budget is exhausted.
  The failure carries the last broker code and message.
- **Retry** otherwise, including `ServiceNotReady`, metadata and persistence errors, rate limits, quotas, `ProducerBusy`, authentication and authorization errors, `NotAllowed`, `IncompatibleSchema`, `SubscriptionNotFound`, `UnknownError` and unknown codes.
  That is Java parity: `ProducerImpl.connectionOpened` and `ConsumerImpl.connectionOpened` keep trying once the handle has attached.

The counter resets on a successful re-attach and survives a transport reset, so the backoff keeps escalating across a supervised reconnect.
It is now a backoff input, a diagnostic and the input to the opt-in limit, and nothing else.
`OperationRetryConfig::max_retries` keeps bounding first creates and subscribes, lookups, partition metadata and scalable segment children.

### The retry leg

1. It sleeps `Connection::reattach_delay`, which is `OperationRetryConfig::delay_for_reattach(attempts, seed = handle id)`: exponential from `initial_backoff` to `max_backoff` with up to 20 % negative jitter seeded per handle, constant work for any count, never above `max_backoff`.
   The first leg after a `CommandCloseProducer` or `CommandCloseConsumer` that names an assigned broker URL sleeps zero, through a one-shot `reattach_immediately` flag on the slot.
2. It resolves the owner through the client's routing: the same authoritative lookup with redirect chase that a first create runs, under one `operation_timeout`, starting on the bootstrap connection and honouring `redirect_url_allow_list`.
   `Redirected` is chased, never terminal.
3. It compares broker identities.
   `magnetar_proto::lookup::target_identity` maps the lookup target to a `BrokerIdentity` (`Bootstrap`, `Direct { host, port }` or `Proxy { broker_url }`), and every connection is stamped with its own identity when it is created.
   The rule is `lookup::same_host_port`, the exact predicate `resolve_direct_broker` uses to reuse the bootstrap connection, so "same broker" means "routing would pick this broker".
   The fan-out index of `connections_per_broker` is never part of the identity, so sibling connections never cause a move.
   An equal identity re-issues the open in place, as before.
   A different identity dials or reuses the owner's connection and re-homes the handle.
   A connection with no routing or no identity (a `from_socket` client, a hand-built `ConnectionShared`, a dropped `Client`) looks the topic up on that connection (a non-authoritative lookup, whose failure feeds the policy point like any other leg lookup) and re-issues in place; it never re-homes.
4. A lookup or routing error feeds the policy point and, unless terminal, sleeps and loops; the stranding `other =>` arm is gone.
5. The leg logs "established re-attach failed; scheduling lookup + retry" with `attempts` and `next_delay_ms`, at WARN when `log_escalate` is set and at DEBUG otherwise; a re-home logs one INFO "established producer re-homed to the owning broker" (or consumer) with `from` and `to`; a terminalization logs one WARN "established handle terminally failed" with the kind, code and attempts.

While a handle re-attaches, sends keep queueing under `max_pending_messages` and the memory limit, and each fails only on its own `send_timeout`; `receive()` keeps parking and delivers what is already queued first.
On success the ADR-0106 path replays staged and in-flight sends with their original sequence ids, and a consumer gets its permits re-granted.

A `CommandCloseConsumer` with `assigned_broker_service_url = Some(_)` on an established consumer now takes the same in-place resubscribe as `None` (failing acks orphaned by the re-attach, as for #346), and sets `reattach_immediately`.
A consumer whose first subscribe is still in flight keeps receiving `ConsumerClosedByBroker` for its waiter.
The URL itself is never dialed blindly: resolution always goes through the authoritative lookup and the allow-list.

### Scalable segment children keep the bounded policy

A handle whose topic starts with `segment://` keeps the ADR-0080 behaviour exactly: the `max_retries` budget, the in-place lookup leg, a terminal `Redirected`, and no re-homing.
Its controller re-assigns a lost segment, and an unbounded re-attach would fight that self-heal.
The policy is read from the immutable topic string, so it cannot change after the handle is created.
The only change there is that the `other =>` lookup outcome counts as a retryable failure under the bounded budget instead of stranding the handle.

### Re-homing

- **Client-wide handle ids.** A `HandleIdAllocator` in `magnetar-proto` is shared by the bootstrap and every pool connection of a client, so a producer or consumer id is unique across connections and a moved handle keeps its id on the new broker.
  A connection with no allocator keeps its per-connection counters, so direct `magnetar-proto` users see no change.
- **Take, adopt, restore.** `Connection::take_producer_for_rehome` (and its consumer twin) removes an established, open, non-terminal handle whose failed request is still current, with its request, staged and in-flight sends, send outcomes and wakers; the consumer side fails acks, seeks and last-message-id requests pending on the old connection with a retryable error.
  `adopt_producer` / `adopt_consumer` insert the transfer on the new connection and emit the open at once when it is connected (producer epoch plus one, same name, ADR-0125 deadline armed), or leave it to the next rebuild when it is reconnecting.
  An adoption is refused, and the transfer handed back, when the id is already present or the connection could never open the handle (terminally closed, closed by the user, or still on its first handshake); `restore_*` then puts it back on the old connection, which re-issues in place.
- **Engine-side `HandleBinding`.** `Producer`, `Consumer` and every per-handle future and guard hold an `Arc<HandleBinding>`, a leaf mutex over the current `Arc<ConnectionShared>` plus a generation counter, instead of a fixed `Arc<ConnectionShared>`.
  Per-handle access snapshots the binding, locks that connection, and re-checks the generation; a changed generation unlocks and retries on the new connection.
  Futures bound to one request (an ack with receipt, a seek, `get_last_message_id`, unsubscribe, a close) keep the connection they were issued on, where their outcome is delivered.
  The one wait that outlives its request is a seek's wait for the post-seek re-subscribe's acknowledgement: a rejection of that re-subscribe can re-home the consumer while the seek still waits on the old connection, where the acknowledgement can never arrive.
  `take_consumer_for_rehome` therefore hands that subscribe waiter to the flow-owned path, as an abandoned waiter is, so the new owner's `Success` grants the initial `CommandFlow` and its fresh subscription redelivers everything unacknowledged; `restore_consumer` gives the waiter back when the adoption is refused.
  The seek's wait remembers the binding generation it started at and resolves successfully, without a second flow grant, once the generation moved, instead of reading the handle's absence from the old connection as a close.
  A client-wide registry of `Weak<HandleBinding>` lets a retry leg find the binding of the handle it serves.
- **The move.** `relocate_handle` locks the old and the new connection in ascending address order, takes the handle from the old one, adopts it on the new one, and retargets the binding while both locks are held.
  It then releases both locks and wakes every waker the take returned and both drivers.
  A future that locks the old connection after the move sees the generation change and moves on; a waker registered before the take travels with the transfer and is woken after it.
  No sweep and no tombstone are needed: ids are never reused, and a late reply for an unknown handle on the old connection is already a no-op.

### Lock ordering, amending ADR-0038

- Two connection mutexes may be held together only inside `relocate_handle`, and only in ascending address order; per-slot mutexes are taken after both.
- `HandleBinding` and the binding registry are leaf locks: nothing is acquired while either is held, and no waker runs under them.
- No other function in either engine holds two connection guards.
  A source-scanning unit test in each engine, `only_relocate_handle_holds_two_connection_guards`, enforces it.
- The full order is therefore: connection mutexes (at most two, address-ordered, relocation only) → per-slot mutexes → memory-limit waiters, with the binding and the registry as leaves outside that chain.

### Typed terminal surface

- `magnetar-proto` adds `TerminalFailure { kind, code, message }`, `TerminalFailureKind` (`TopicNotFound`, `TopicTerminated`, `ProducerFenced`, `ReattachLimitExceeded`, `Rejected`) and `HandleState` (`Ready`, `Reattaching { attempts, last_error }`, `Terminated`, `Closed`), all `#[non_exhaustive]`.
- A terminalized handle stores its failure on the slot; the producer is still removed from the connection map, and the consumer keeps its slot and its legacy `terminal_failure` string.
  Drained sends still get `OpOutcome::Terminal`, and `ProducerOpenFailed` / `SubscribeFailed` are still pushed for direct proto readers.
- Both engines gain `ClientError::Terminated(TerminalFailure)`.
  Every in-flight and later send of a terminal producer, and `receive()` of a terminal consumer once its queue is drained, returns it.
  Both send paths (the fast path and the memory-reserving path) map one way: terminal failure, then no driver (`PeerClosed`), then a user-closed clone (`Closed`, no longer `Protocol(InvariantViolation)`), then `Other`.
  A connection-level failure (a driver exit or a supervisor give-up) stays `PeerClosed` on send and `Closed` on receive.
- `Producer::{is_terminal, terminal_failure, state}` and `Consumer::{terminal_failure, state}` expose it; `is_connected()` stays connection-level, and its documentation points at `is_ready()` and `state()`.
  A producer's `is_terminal()` is also `true` when its connection is gone for good with no driver, where `terminal_failure()` is `None`; the provided `ProducerApi::is_terminal` default and `PartitionedProducer::is_terminal` document both cases.
- The façade adds `PulsarError::Terminated(TerminalFailure)`, which every send and receive wrapper (the `Reader` reads included) returns for a terminal handle, provided `ProducerApi` / `ConsumerApi` methods `terminal_failure`, `is_terminal` and `state`, `PartitionedProducer::{is_terminal, terminal_failure, partition_states}` and `MultiTopicsConsumer::child_states` / `PatternConsumer::child_states`.
- `ClientBuilder::established_reattach_limit(u32)` and `Client::with_established_reattach_limit(Option<u32>)` on both engines set the opt-in limit; the default is `None`, unbounded.

### Deviations from the Java client, recorded

- The re-attach cadence is `OperationRetryConfig` (2 s initial, 8 s maximum by default), not Java's 100 ms initial and 60 s maximum.
- `ProducerBlockedQuotaExceededException` does not fail the pending sends of a re-attaching producer; they wait for their own `send_timeout`.

## Consequences

- Issue #935 is fixed: an unloaded bundle no longer terminalizes established handles after `max_retries`, and a bundle that moved to another broker is followed there instead of retried against the old owner forever.
- `max_retries` no longer bounds established handles.
  An application that relied on that bound sets `established_reattach_limit` to get it back, as a typed `ReattachLimitExceeded` failure.
- A condition Java treats as retryable but that never clears (revoked credentials, an incompatible schema, a quota held forever) now retries for as long as the handle lives.
  Sends still fail on their own `send_timeout`, `state()` reports `Reattaching { attempts, last_error }`, and the WARN at the first failure, every power of two and every code change keeps it visible.
- Wire producer and consumer ids on pool connections are no longer per-connection; they come from one client-wide sequence.
- Matchers on the error of a terminal handle change: `Terminated` replaces `Protocol`, `Other`, `PeerClosed` and `Closed` there, and a user-closed clone's send returns `Closed`.
  ADR-0130's premise that a terminal child resolves `Err(Closed)` now reads `Err(Terminated)` for a broker-terminalized child; its decision, keyed on `is_terminal()` rather than on the error value, is unchanged.
- **Semver.** `Terminated` is a new variant on the exhaustive tokio `ClientError`, moonpool `ClientError` and façade `PulsarError`, which breaks an exhaustive `match` by strictness; everything else is additive.
  Following the precedents of the 1.1.0 `AdminError`, the 1.4.0 `ControllerUnavailable` / `EndOfTopic` and the 2.1.0 "Upgrading" section, this ships as a minor release with an "Upgrading from 2.1" section in `CHANGELOG.md`.
  That is in tension with [ADR-0066](0066-release-1-0-0-first-stable.md); the maintainers may cut 3.0.0 with identical code instead.
  Marking these enums `#[non_exhaustive]` is deferred to the next major release.
- This is the first place two connection mutexes are held at once.
  The ordered acquisition, the leaf binding and the source-scanning test keep it from spreading.
- The single-broker e2e fixture cannot move a bundle between brokers, so the re-home is proven by the scripted two-broker runtime tests, the simulation and the differential layer; the e2e layer covers same-broker long unloads and real typed terminal failures.

Out of scope, recorded:

- A PIP-188 `TopicMigrated` still goes through the supervised reconnect; it now degrades into rebuild, refusal, retry leg and re-home, but this ADR does not claim that path (`docs/follow-ups.md` §19, narrowed).
- A pending `CommandSubscribe` still has no deadline (follow-up §20); an established consumer whose resubscribe reply is lost waits for a transport reset, which unbounded re-attach makes more visible.
- Grouped acks flushed while a consumer is detached are lost and redelivered, and flow credit sent then is wasted; holding both while detached changes the `poll_timeout` contract and is a follow-up.
- After an ADR-0125 expiry followed by a re-home, the old broker may still hold a registration for the producer it never answered; it is a follow-up.
- A `CommandSendError` still maps to `ClientError::Broker` on moonpool and to `SendRejected` on tokio.
- The take does not purge events already queued for the handle on the old connection (established handles have no reader for them), `adopt_consumer` takes no injected instant, and a pending `ConsumerUnsubscribe` or `ConsumerClose` is not settled by the take; none is reachable through the public API.

## References

- `crates/magnetar-proto/src/conn.rs` — `note_established_failure`, `reattach_delay`, the `CommandError` and `CloseConsumer` arms, `expire_pending_producer_open`, `take_*_for_rehome` / `adopt_*` / `restore_*`, `set_established_reattach_limit`, `set_handle_id_allocator`.
- `crates/magnetar-proto/src/operation_retry.rs` — `delay_for_reattach`, `established_reattach_is_terminal`, `is_segment_topic`.
- `crates/magnetar-proto/src/lookup.rs` — `BrokerIdentity`, `RouteTarget`, `target_identity`, `same_host_port`.
- `crates/magnetar-proto/src/{error,handle_state,handle_ids}.rs` — `TerminalFailure`, `TerminalFailureKind`, `HandleState`, `HandleIdAllocator`.
- `crates/magnetar-runtime-{tokio,moonpool}/src/{binding,driver,client,pool,producer,consumer}.rs` — `HandleBinding`, the retry leg, `relocate_handle`, routing, identity stamping, the error mapping and the accessors.
- `crates/magnetar/src/{client,client_builder,engine/mod,partitioned_producer,multi_topics,pattern_consumer,typed}.rs` — `PulsarError::Terminated`, `established_reattach_limit`, the aggregate state accessors.
- Tests, ADR-0024 layers: the `conn.rs`, `operation_retry.rs` and `lookup.rs` unit tests; `crates/magnetar-runtime-{tokio,moonpool}/tests/{established_reattach,handle_rehome}.rs` (1:1); `crates/magnetar-differential/tests/{established_reattach_unbounded,handle_rehome,handle_rehome_engine,typed_terminal_failure}_equivalence.rs`; `crates/magnetar/tests/e2e_established_reattach_beyond_budget.rs` and `e2e_typed_terminal_failure.rs`, through the shared `tests/common/open_reject_gate.rs`.
- [ADR-0038](0038-split-connection-mutex.md) — the lock order this extends.
- [ADR-0069](0069-bounded-transient-open-retry-and-recoverable-receive-gating.md), [ADR-0080](0080-configurable-operation-retry-policy.md) — the budget that no longer applies to established handles.
- [ADR-0106](0106-reattach-broker-closed-producer-in-place.md) — the in-place re-attach whose cross-broker gap this closes.
- [ADR-0125](0125-deadline-on-a-pending-producer-open.md) — the open-timeout expiry, now routed through the policy point.
- [ADR-0130](0130-tell-a-terminal-receive-error-from-a-message-error-in-push-delivery.md) — the terminal receive gate whose error value changes.
- [ADR-0110](0110-route-around-unready-partitioned-producer-children.md) — why `is_connected()` stays connection-level and `is_ready()` is the per-producer signal.
- [ADR-0066](0066-release-1-0-0-first-stable.md) — the stable-release semver policy this minor release is in tension with.

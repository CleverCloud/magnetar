# ADR-0158 — Give a pending re-attach `ConsumerSubscribe` an `operation_timeout` deadline

- **Status**: Accepted
- **Date**: 2026-12-05
- **Decider**: Florentin Dubois
- **Tags**: consumer, recovery, sans-io, timeouts, bundle-unload, pip-307, issue-936

## Context

[Issue #936](https://github.com/CleverCloud/magnetar/issues/936): an ESTABLISHED consumer whose in-place re-subscribe the broker never answers stays detached for as long as the connection lives.
`receive()` parks with no error, and no later broker close can recover it.
This is follow-ups § 20, the consumer half that [ADR-0125](0125-deadline-on-a-pending-producer-open.md) named and left open when it bounded the producer's `CommandProducer`.
[ADR-0157](0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) recorded the same residual ("a pending `CommandSubscribe` still has no deadline") and noted that its unbounded re-attach made it more visible.

The mechanism, verified at `c6335fe8`:

- `Connection::handle_timeout` swept three `PendingRequestKind`s: `Ack` (the issue #346 backstop), `ProducerOpen` (ADR-0125) and `ConsumerSeek` / `ConsumerSeekForgotten` (ADR-0153).
  A pending `ConsumerSubscribe` had no deadline in `poll_timeout` and no sweep in `handle_timeout`.
- A re-attach of an attached consumer goes through `emit_command_subscribe` with one of two acknowledgement actions.
  `SubscribeAckAction::ReleaseFlow` sets `flow_on_subscribe_ack` and `flow_on_subscribe_ack_request`, and it serves the broker-close re-subscribe, the reconnect rebuild, the retry leg's re-issue and the connection-owned post-seek re-subscribe (a forgotten seek, or a rejected or timed-out seek that found the consumer torn down).
  `SubscribeAckAction::NotifyWaiter` sets `subscribe_waiter_request` and serves the runtime seek future's own post-seek re-subscribe, which parks on that waiter.
- Under `ReleaseFlow` the initial `CommandFlow` is deferred to the broker's `Success`, because Pulsar silently drops a flow for a consumer id whose subscribe is still being processed.
  The flag is cleared only by that `Success` (or by terminalizing the consumer).
- So a `CommandSubscribe` the broker never answers parks the consumer at `granted_permits = 0` with the flag (or the waiter) set, and then:
  - nothing arrives, so a parked `receive()` has nothing to wake it;
  - `consumer_reattach_in_place_is_eligible` refuses `flow_on_subscribe_ack`, so every LATER `CommandCloseConsumer` takes the refused branch, which pushes nothing for an established consumer;
  - the ADR-0157 retry leg is armed only from a `CommandError` naming a currently-pending subscribe, and nothing arms it for a reply that never comes;
  - the only exit is a transport reset, whose `rebuild_consumers` re-sends every subscribe.
- The paths that emit such a subscribe are all established-consumer re-attaches: the `Some(url)` close of ADR-0157 / PIP-307 (the Extensible-Load-Manager shape of a plain unload), the URL-less same-broker close of issue #307, a reconnect rebuild, the retry leg's re-issue, and the re-subscribe that follows a seek.

A first subscribe is not in that list.
The routing-aware client open loop owns it: both runtimes bound it with their own provider-backed `operation_timeout` timer and tear the pending request down through `cancel_consumer_subscribe` when it fires.
That is the same split ADR-0125 drew for a first producer attachment.

### Alternatives considered

- **Measure the deadline from `last_activity` at the emit**, as ADR-0125's `ProducerOpen` does.
  This was the first design of this change and it is rejected, because it can livelock.
  `last_activity` moves only on a decoded frame or a keepalive ping, so on a connection that has been quiet it is as old as the quiet.
  The retry leg looks the owner up through the routed client on the bootstrap connection and re-issues on the owner's connection, which can have been quiet since the close that started the episode.
  The re-issued subscribe then carries a baseline older than the leg's own back-off, and when `operation_timeout` is shorter than that back-off it is already expired when it is emitted: every re-issue is swept before the broker can answer it, so each answer is a "late reply", and the consumer spends an attempt per leg for ever.
  The regression test `consumer_resubscribe_after_a_backoff_longer_than_the_operation_timeout_re_attaches` (both runtimes: `operation_timeout` 1 s, retry back-off 1.5 s, a broker that answers the re-issue after 100 ms) saw a spurious fourth `CommandSubscribe` where three are expected (`left: 4, right: 3`) on the `last_activity` baseline and passes on the first-tick stamp that replaced it.
- **Thread a `now: Instant` into the emit path.** The same objection as ADR-0125's: `subscribe`, `rebuild_consumers`, `retry_consumer_subscribe` and its `_if_current` form, and `adopt_consumer` all emit without a clock, and a signature change on the public `magnetar-proto` surface buys one timestamp.
  Stamping on the first `handle_timeout` tick (below) gets the timestamp without it.
- **Java's shape: treat a subscribe timeout as a retriable failure, close the consumer on the broker, and re-attach through the connection handler's backoff.**
  In apache/pulsar `ConsumerImpl.connectionOpened` (`pulsar-client/src/main/java/org/apache/pulsar/client/impl/ConsumerImpl.java` at commit `30218fc0f781ce1ea7bd5e84c1d6a56ba868b3c7`, lines 1154-1161) a subscribe that fails with a `PulsarClientException.TimeoutException` sends a best-effort `CommandCloseConsumer` for the consumer id on the same connection "to ensure the broker closes the consumer in case it was indeed created", and then, for an established consumer, keeps trying through the connection handler's backoff.
  The retry-until-closed half is what ADR-0157 already gives an established consumer, and the expiry of this ADR feeds it.
  The close-on-timeout half is not taken here, for two reasons.
  It adds a new outbound command on the expiry path, which wants its own ADR-0024 layers and a wire-ordering argument this change has not measured against a broker: magnetar re-subscribes at once after a close (a URL-less close re-subscribes in place immediately, and a close naming an assigned broker makes the first retry leg immediate), so a `CommandCloseConsumer` for the same consumer id would sit directly before a re-subscribe of that id on the same connection.
  And it does not change whether the consumer wedges, which is what this change closes.
  It is recorded as follow-ups § 34, and the same close is what the stale-registration residual there needs.
- **A dedicated `consumer_subscribe_timeout` knob.** `ConnectionConfig::operation_timeout` already documents itself as the budget for "producer-open or subscribe acknowledgement" and already bounds the first subscribe; a second knob would let the two disagree.
- **Arm the deadline for a never-attached consumer too.** The client open loop already bounds it with its own timer, and two timers for the same request would race.
- **Sweep opportunistically, with no `poll_timeout` arm.** The sweep would ride an unrelated tick: up to a keepalive interval late in production, and seed-divergent under the moonpool engine.

## Decision

Give a pending re-attach `CommandSubscribe` of an established consumer the connection's existing `operation_timeout` as its deadline, measured on the injected clock from the first `handle_timeout` tick after its emit, and dispose of its expiry through the ADR-0157 policy point that a broker `CommandError` already reaches.

- `PendingRequestKind::ConsumerSubscribe` carries `enqueued_at: Option<Instant>`.
  `emit_command_subscribe` leaves it `None`: the request is UNSTAMPED when emitted.
  The first `Connection::handle_timeout(now)` after the emit stamps it `Some(now)`, and its deadline is that stamp plus `operation_timeout`.
  `now` is the earliest instant the connection can name for the request, so the broker always has the whole `operation_timeout` from the moment the request left, whatever `last_activity` says.
  No new clock reaches `magnetar-proto` and no public signature changes.
- `Connection::pending_consumer_subscribe_deadline` is the single predicate behind the `poll_timeout` arm, the stamping pass and the sweep, so `poll_timeout` arms exactly what `handle_timeout` stamps and sweeps.
  It returns a `SubscribeDeadline` (`Unstamped` or `At(instant)`) only for a request that
  - belongs to a consumer that `has_ever_attached`, and
  - is the consumer's CURRENT subscribe generation (`consumer_subscribe_retry_is_current`).
    A request a retry, a seek or a rebuild superseded, and every request of a consumer that is closing, unsubscribing or terminal, arms nothing: no retry leg could honour its expiry, because the leg's own liveness check is this predicate, so one unanswered attach spends one attempt rather than one per request that ever carried its handle.
- While an eligible request is unstamped, `poll_timeout` returns an immediate wake: the connection's `last_activity`, an instant that has already passed.
  Both drivers sleep until `poll_timeout` and call `handle_timeout` when it fires, so the stamp lands on the next driver tick and needs no change in either runtime.
  It happens once per request: after the stamp the request reports `At(…)` and `poll_timeout` returns its real deadline, so the wake cannot repeat and the drivers do not spin.
  The tokio driver's `select!` is biased (read, waker, write, timer), so a reply already waiting on the socket is handled before the stamping tick.
- On expiry, `Connection::expire_pending_consumer_subscribe` removes the request, logs one `DEBUG`, and calls `note_established_failure(ReattachTarget::Consumer(handle), …, ReattachFailureSource::OpenTimeout)`.
  The `DEBUG` carries the topic, the subscription and `attempts` as the attempt this expiry is (one past `transient_subscribe_attempts`, so `1` on a first expiry, the number the retry leg reports for it).
  It is a `DEBUG` and not a `WARN` under ADR-0054's single-owner rule: the policy point already returns `ReattachDecision::Retry { log_escalate }` (the first failure, every power-of-two attempt and every change of broker code), the driver's retry leg logs its own record at `WARN` when that is set and at `DEBUG` otherwise, and the policy point logs a terminal failure at `WARN` itself.
  An unconditional `WARN` here would add one record per consumer per `operation_timeout` for as long as a silent broker never answers (the default is an unbounded retry), and a second one on every escalation.
  The producer twin (`expire_pending_producer_open`, ADR-0125) keeps its unconditional `WARN` for now; the same change is recorded with it in follow-ups § 36.
  By default the policy point arms one more `DriverRetry::Consumer` leg plus its public `SubscribeFailedTransient` twin and bumps `transient_subscribe_attempts`.
  It terminalizes only under the opt-in `established_reattach_limit`, as `ReattachLimitExceeded`, which wakes a parked `receive()` and surfaces `SubscribeFailed`, or for a scalable `segment://` child, which keeps its bounded ADR-0080 `OperationRetryConfig` and so terminalizes at that budget.
  Nothing new supervises, retries or backs off.
- The expiry carries `CONSUMER_SUBSCRIBE_TIMEOUT_CODE = -1` and `CONSUMER_SUBSCRIBE_TIMEOUT_MESSAGE = "consumer subscribe timeout"`: the same `-1` sentinel as the producer open and send timeouts, under a string that tells them apart.
- `flow_on_subscribe_ack`, `flow_on_subscribe_ack_request` and `subscribe_waiter_request` are deliberately LEFT at the expired generation, exactly as the `CommandError` arm leaves them.
  They are the retry leg's liveness token: `retry_consumer_subscribe_if_current` re-emits only when the failed request id still owns them, so clearing them would arm a leg that then refuses to fire and leave the consumer with neither a pending subscribe nor a retry.
  Eligibility for an in-place re-subscribe returns when the retry's own `Success` clears the flag.
- A reply that arrives for the expired request finds no pending request and is ignored by both the `Success` and the `Error` arm.
  It can neither release a second initial flow nor fail the retry that replaced it.
  This holds in the window between the expiry and `retry_consumer_subscribe_if_current`, where the retry leg waits out its back-off, as well as after the re-issue.
- The `CloseConsumer` arm logs what it did.
  An established consumer closed with `Some(url)` that is re-subscribed in place logs one `WARN` (handle, topic, subscription, request id, and the URL bounded by `log_fields::truncate_broker_str` outside the macro), at the level the producer twin logs an in-place re-attach (#451).
  The URL-less same-broker close keeps its `DEBUG`.
  A refused in-place re-subscribe logs a `DEBUG`, which is the trace an operator needs for a close that would otherwise leave nothing behind.
- Comments in the `CloseProducer` / `CloseConsumer` arms and in the broker-close differential test that attributed `Some(url)` to "PIP-188 topic migration" are corrected: a close carrying an assigned broker is PIP-307's graceful unload, and PIP-188's migration is the separate `CommandTopicMigrated`.

### Uncovered

One re-attach is not bounded by this deadline.
`reattach_after_unowned_seek`, the connection-owned post-seek re-subscribe, re-subscribes through `SubscribeAckAction::ReleaseFlow`, and for a consumer with `receiver_queue_size == 0` it then withdraws the flow release, because `CommandFlow` for zero permits is a protocol error.
It runs in two situations: a forgotten seek (the seek's awaiting future was dropped, and the seek's `Success`, or the hand-off after a `Success` the continuation never took, re-attaches the consumer), and a rejected or timed-out seek, awaited or forgotten, that found the consumer torn down (`SeekRejection::ConsumerLost`, reached from the `CommandError` arm and from `expire_pending_seek` after a mid-seek `CommandCloseConsumer`, which the broker sends before it resets the cursor, has dropped `seek_rollback`).
That withdrawal clears `flow_on_subscribe_ack` and its request id, which are the token by which the subscribe generation is current, so this one re-subscribe, for a zero-queue consumer only, arms no deadline.
A broker that never answers it leaves that consumer unattached until the next broker close of that consumer (which the cleared flag no longer refuses) or the next reconnect rebuild.
It needs a zero-queue consumer, a seek that was forgotten or that failed with its consumer torn down, and a broker that then stays silent, so it is not worth a second liveness token in this change.
Closing it means giving the generation a token independent of the flow flag; it is recorded in follow-ups § 35.
Every other re-attach listed in the Context is bounded.

## Consequences

- The production symptom is bounded.
  A `CommandSubscribe` nobody answers costs `operation_timeout` plus one ADR-0157 backoff per attempt instead of a consumer that is silent until the transport drops, and a later close is eligible again once the retry is answered.
- **The public surface does not change.**
  The fields, constants and functions added are private to `magnetar-proto`; the only public items touched are documentation (`ConnectionConfig::operation_timeout`, `ReattachFailureSource::OpenTimeout`).
  This is a patch-level fix.
- The baseline is the first tick after the emit, so the deadline is late by at most one driver wake and never early.
  That removes the stale-`last_activity` error the first design had for every emitter, a re-homed consumer's first subscribe on an idle destination connection included, so no `adopt_consumer` change is needed.
  The cost is one extra immediate wake per eligible request.
- One armed deadline is added per pending re-attach subscribe on a connected session; it exists only inside the re-attach window, and `operation_timeout` has no disabled form, so the arm is unconditional.
  The moonpool wake schedule changes accordingly, which is why the seed sweep is part of this changeset's evidence.
- Follow-ups § 34 (a stale registration on the old broker after an open-timeout re-home) now applies to a consumer as well: an expired subscribe that a re-home then moves may still be processed late by the old broker.
  This changeset does not close it; the follow-up is widened to say so, and carries the Java close-on-timeout shape above.
- **The producer twin keeps the first design's baseline.** `ProducerOpen` still measures ADR-0125's deadline from `last_activity` at the emit, so when `operation_timeout` is shorter than the leg's back-off, a re-attach `CommandProducer` that a retry leg re-issues on a connection quiet for the whole back-off can be expired in the first tick after it is sent.
  Changing it means the same stamping pass for `ProducerOpen` and every ADR-0125 test that pins its baseline; this change leaves it alone and records the exact scenario in follow-ups § 36.
- `poll_timeout` and `handle_timeout` each gain one more walk over `pending_requests`, and `handle_timeout` a stamping pass, beside the producer-open and seek walks.
  The extra pass is accepted: the walk is over the requests in flight, a handful per connection.
  Folding the walks into one loop that classifies each request once is recorded with the producer twin in follow-ups § 36 and is not done here.
- Two residuals around the retry leg are recorded, not fixed (follow-ups § 37):
  - an expiry, or a `CommandError`, that arrives while a seek is in flight arms a retry leg, because `retry_consumer_subscribe_inner` checks `closed` and not `pending_seek`;
  - the sweep runs in the same tick after `mark_disconnected`, so a leg armed there can spend an attempt on a session that is already dead.
- Terminalizing a consumer on a subscribe timeout sends no `CommandCloseConsumer` for the expired request, which Java does; this is follow-ups § 34's fix shape.
- `expire_pending_consumer_subscribe` restates the shape of `expire_pending_producer_open` instead of sharing one helper with it.
  The two differ in their slot type and in the typed terminal path, and factoring the common middle out is a refactor this changeset did not take.
  The two must stay in step if the ADR-0157 policy point changes.
- A request that a retry superseded is not swept and stays in `pending_requests` until its own reply or the next `reset()`, as before; only the current generation is bounded.
- A broker that answers every re-subscribe promptly sees no diagnostic, no extra attempt and the same recovery, which is what the e2e layer asserts.
  What it can observe is the extra immediate wake of the stamping tick and the `WARN` on a close that names an assigned broker.

## Verification

Each layer carries the same scenarios under the same names where ADR-0024 requires it.

- **Stamping and the no-livelock rule.** `magnetar-proto`: `unstamped_consumer_subscribe_asks_for_one_immediate_tick_and_is_stamped_once` and `reissued_consumer_subscribe_is_not_expired_before_the_broker_can_answer_it`.
  Both runtimes: `consumer_resubscribe_after_a_backoff_longer_than_the_operation_timeout_re_attaches` in `handle_rehome.rs`, on a two-broker routed world whose owner swallows the first in-place re-subscribe and answers the re-issue after 100 ms, under a 1 s `operation_timeout` and a 1.5 s back-off.
  Seen red on the `last_activity` baseline (`left: 4, right: 3` on both runtimes) and green on this one (three subscribes, two flows).
  The differential layer carries the same rule: its close, post-seek and rebuild scenarios tick `handle_timeout` once after the leg's re-issue, more than `operation_timeout` past the last decoded frame, and assert that the re-issue is still pending with no second leg (`reissue_survived_first_tick`).
  With the stamping pass stamping the stale `last_activity` instead of `now`, four of the seven differential tests fail, the post-seek and rebuild ones on "the re-issue is not expired by the first tick after it"; the back-off scenario, which only feeds late replies, does not tick and stays green.
- **A late reply between the expiry and the retry.** `late_replies_during_the_backoff_of_an_expired_consumer_subscribe_are_ignored` and `late_error_during_the_backoff_of_an_expired_consumer_subscribe_arms_no_second_leg` in `magnetar-proto`, `late_success_during_the_backoff_of_an_expired_resubscribe_is_ignored` and `late_error_during_the_backoff_of_an_expired_resubscribe_is_ignored` in both runtimes' `established_reattach.rs`, and `late_replies_during_the_leg_backoff_event_streams_agree` in the differential crate.
  Each asserts no second leg, no flow, no outcome or waker left behind.
  The `Success` half was seen red on all four layers by mutating `expire_pending_consumer_subscribe` so that it leaves the request pending (its `pending_requests.remove` deleted), which lets the late reply release a second flow; the `Error` half is witnessed at proto level only, because at runtime a superfluous second leg is dropped by `retry_request_topic`'s own currency check before it reaches a lookup, so the runtime `Error` tests are behavioural guards.
- **Silent old owner, then a re-home.** `consumer_resubscribe_unanswered_after_an_assigned_url_close_rehomes_and_receives` in both runtimes' `handle_rehome.rs`: the old owner swallows the in-place re-subscribe, the expiry arms the leg, the lookup names another broker, the consumer is re-homed and receives.
  They were seen red with the sweep disabled (the expiry loop of `handle_timeout` skipped): the receive times out on both runtimes because nothing ever arms the leg.
- **Seek and rebuild re-subscribes.** `unanswered_post_seek_resubscribe_expires_into_a_bounded_retry` and `unanswered_rebuilt_consumer_subscribe_after_a_reset_expires_into_a_bounded_retry` in `magnetar-proto`, and `unanswered_post_seek_resubscribe_deadline_event_streams_agree` and `unanswered_rebuilt_subscribe_deadline_event_streams_agree` in the differential crate.
  They are proto and differential tests only: no runtime-level twin of the seek or the rebuild expiry exists, and the runtimes' unanswered in-place re-subscribe tests (`established_reattach.rs`) drive the same predicate, stamping pass and sweep through a different trigger.
  Seen red with the same disabled sweep: both proto tests fail on "the unanswered … subscribe expired" and both differential tests on "the expiry armed a leg".
- **A provisional consumer** that receives a `Some(url)` close surfaces the event identically on both engines (`broker_close_resubscribe_equivalence.rs`).
- **No false positive on a real broker.** `crates/magnetar/tests/e2e_consumer_subscribe_deadline.rs` runs a real `topics unload` under a 10-second `operation_timeout` and asserts two things the deadline owns: the consumer's `HandleState` never carries the `"consumer subscribe timeout"` diagnostic (which only an expired deadline records, so a premature expiry fails it), and the consumer recovers (every post-unload message is received, the handle is `Ready`, the connection is intact).
  It guards the deadline's inertness and says so: it passes with the fix reverted, because a real broker never leaves a re-subscribe unanswered, and it is seen red when the deadline is made over-eager (`Duration::ZERO` in `pending_consumer_subscribe_deadline`): the watcher that samples the state returns as soon as it sees the diagnostic and the `select!` arm it wins panics, so the red path holds by construction, whatever else is still pending, because the deadline expired re-subscribes the broker had answered.
  The deadline's own firing needs a broker that receives a `CommandSubscribe` and answers neither `CommandSuccess` nor `CommandError`, which no `pulsar-admin` surface produces, so the other layers own it.

## References

- `crates/magnetar-proto/src/conn.rs` — `PendingRequestKind::ConsumerSubscribe`, `SubscribeDeadline`, `pending_consumer_subscribe_deadline`, the `poll_timeout` arm, the `handle_timeout` stamping pass and sweep, `expire_pending_consumer_subscribe`, the `CloseConsumer` arm's logging, and the proto unit tests.
- `crates/magnetar-runtime-tokio/tests/established_reattach.rs`, `crates/magnetar-runtime-moonpool/tests/established_reattach.rs` — the unanswered re-subscribe, the terminal limit, the pinned first-subscribe timeout, the late reply and the late reply during the back-off, 1:1 (ADR-0024).
- `crates/magnetar-runtime-tokio/tests/handle_rehome.rs`, `crates/magnetar-runtime-moonpool/tests/handle_rehome.rs` — a `Some(url)` close whose in-place re-subscribe the owner rejects, swallows or answers slowly, so the consumer is re-homed or re-attached.
- `crates/magnetar-differential/tests/consumer_subscribe_deadline_equivalence.rs`, `crates/magnetar-differential/tests/broker_close_resubscribe_equivalence.rs` — tokio ↔ moonpool parity for the armed deadline, the swept request, the attempt accounting, both dispositions and the late replies.
- `crates/magnetar/tests/e2e_consumer_subscribe_deadline.rs` — a real `topics unload` under a short `operation_timeout`: the deadline must not pre-empt a re-subscribe the broker answers.
- [ADR-0125](0125-deadline-on-a-pending-producer-open.md) — the producer half, whose predicate-and-sweep shape this copies and whose baseline it deliberately does not.
- [ADR-0157](0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md) — the policy point the expiry feeds and the re-home it can lead to.
- [ADR-0080](0080-configurable-operation-retry-policy.md) — the bounded budget a scalable segment child keeps.
- [ADR-0153](0153-bound-a-pending-seek-by-operation-timeout.md) — the neighbouring deadline for a pending seek.
- [ADR-0011](0011-clock-injection-sans-io.md) — why the baseline is a handed-in instant rather than a clock read.
- [ADR-0024](0024-cross-runtime-test-and-coverage-policy.md) — the layered test policy this change ships against.
- `docs/follow-ups.md` § 20 (closed by this ADR), § 34 (widened to consumers, with Java's close-on-timeout), § 35 (the zero-queue connection-owned post-seek re-subscribe), § 36 (the producer twin's baseline) and § 37 (the two retry-leg residuals).

// SPDX-License-Identifier: Apache-2.0

//! The per-connection I/O driver task.
//!
//! One driver per connection. Owns the I/O resources (TCP / TLS stream), the per-connection
//! read buffer, and the loop that:
//!
//! 1. drains outbound bytes from the sans-io state machine into a write buffer,
//! 2. flushes the write buffer to the socket,
//! 3. reads inbound bytes from the socket into the state machine,
//! 4. ticks timers when the state machine's deadline elapses,
//! 5. parks itself on `shared.driver_waker.notified()` between events.
//!
//! The driver does **not** dispatch wakers — that is the sans-io layer's job. As the state
//! machine processes an inbound frame, it inserts a [`magnetar_proto::OpOutcome`] into a slab and
//! wakes the [`core::task::Waker`] that user futures previously registered via
//! [`magnetar_proto::Connection::register_waker`]. See [GUIDELINES.md] §"No-channels rule".
//!
//! # Supervisor (auto-reconnect)
//!
//! When [`magnetar_proto::ConnectionConfig::supervisor`] is `Some`, the spawn helper wraps the
//! per-socket driver loop in a backoff-driven reconnect cycle. The cycle:
//!
//! 1. runs [`driver_loop_inner`] until the socket errors or the peer closes;
//! 2. checks whether the user requested a graceful close (state machine `is_closed`) — if so, exits
//!    cleanly;
//! 3. otherwise reads [`magnetar_proto::SupervisorConfig`] off the state machine, builds a
//!    [`magnetar_proto::Backoff`], and sleeps for the next backoff interval;
//! 4. reconnects via [`crate::transport::Transport::connect_with_resolver`] (routing through the
//!    optional `dns_resolver` carried on [`ReconnectContext`]), calls
//!    [`magnetar_proto::Connection::reset`] (which fails request-bound ops with
//!    [`magnetar_proto::OpOutcome::SessionLost`] and snapshots in-flight publishes for transparent
//!    replay), restarts the handshake, and resumes step 1.
//!
//! Stage 3 (producer / consumer state replay) wires in here too: after the new socket completes
//! its handshake, the inner loop calls [`magnetar_proto::Connection::rebuild_producers`] and
//! [`magnetar_proto::Connection::rebuild_consumers`], which re-emit every still-open producer's
//! `CommandProducer` (with a bumped `epoch`) and every still-open consumer's `CommandSubscribe`
//! plus `CommandFlow` (durable consumers defer to the broker cursor). The producer rebuild
//! also re-issues every snapshotted in-flight publish onto the new session — user-facing send
//! futures stay pending until the replayed `CommandSendReceipt` arrives, never observing the
//! reset. This delivers at-least-once publish parity with the Java client (mirrors
//! `ProducerImpl#resendMessages`).
//!
//! Stage 3 is the RECONNECT path only. A broker `CommandCloseConsumer` or
//! `CommandCloseProducer` that arrives on a connection which stays up never reaches
//! it: the sans-io layer re-attaches that single handle in place on the same socket
//! (issue #307 for consumers, issue #451 / ADR-0106 for producers) and this driver
//! only flushes the frames that re-attach encoded during `handle_bytes`.
//!
//! [GUIDELINES.md]: https://github.com/CleverCloud/magnetar/blob/main/GUIDELINES.md

use std::collections::VecDeque;
#[cfg(test)]
use std::io::IoSlice;
use std::sync::Arc;
use std::time::Instant;

use bytes::BytesMut;
use magnetar_proto::{
    ConnectionEvent, ConsumerHandle, DriverRetry, OpOutcome, ProducerHandle, RequestId,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::JoinHandle;

use crate::ConnectionShared;
use crate::dns::DnsResolver;
use crate::error::ClientError;
use crate::transport::Transport;
use crate::url_parse::ParsedUrl;

#[derive(Debug, Clone, Copy)]
enum RetryRequest {
    Producer(ProducerHandle, RequestId),
    Consumer(ConsumerHandle, RequestId),
}

impl RetryRequest {
    /// The established handle this leg re-attaches (issue #935).
    fn target(self) -> magnetar_proto::ReattachTarget {
        match self {
            Self::Producer(handle, _) => magnetar_proto::ReattachTarget::Producer(handle),
            Self::Consumer(handle, _) => magnetar_proto::ReattachTarget::Consumer(handle),
        }
    }

    /// The failed wire generation this leg is bound to.
    fn failed_request_id(self) -> RequestId {
        match self {
            Self::Producer(_, request_id) | Self::Consumer(_, request_id) => request_id,
        }
    }
}

/// Push one scalable-topic event into the per-client buffer and wake
/// `next_scalable_event`.
///
/// Every scalable arm in [`handle_pending_events`] ends this way; keeping the
/// lock and the wake in one place is what stops an arm from pushing without
/// notifying, which would strand a caller until the next unrelated event.
#[cfg(feature = "scalable-topics")]
fn emit_scalable(shared: &ConnectionShared, event: crate::ScalableEvent) {
    if let Some(unclaimed) = shared.scalable_routes.publish(event) {
        if let crate::ScalableEvent::ConsumerRejected {
            consumer_id,
            incarnation,
            ..
        } = &unclaimed
        {
            shared
                .inner
                .lock()
                .remove_scalable_consumer_registration(*consumer_id, *incarnation);
            shared.driver_waker.notify_one();
        }
        shared.scalable_events.lock().push_back(unclaimed);
        shared.scalable_notify.notify_waiters();
    }
}

#[cfg(all(test, feature = "scalable-topics"))]
pub(crate) fn drain_scalable_events_for_test(shared: &Arc<ConnectionShared>) {
    handle_pending_events(shared).expect("drain driver events");
}

#[cfg(feature = "scalable-topics")]
fn notify_scalable_waiters(shared: &ConnectionShared) {
    shared.scalable_notify.notify_waiters();
    shared.scalable_routes.notify_waiters();
}

/// Wake every accessor that parks on a per-client buffer's `Notify` and promises
/// `None` or an error once the connection closes (`next_scalable_event`,
/// `scalable_topic_lookup`, `scalable_topic_subscribe`, `next_topic_list_change`,
/// `next_replicated_subscription_marker`).
///
/// Such a waiter only re-checks `is_closed()` when it is woken, and a dead
/// connection pushes no further event, so every path that marks the connection
/// disconnected must call this or the waiter parks forever. Keeping the pulses
/// in one place is what stops a new waiter's `Notify` from being left out of
/// one of those paths.
fn wake_close_waiters(shared: &ConnectionShared) {
    #[cfg(feature = "scalable-topics")]
    notify_scalable_waiters(shared);
    shared.topic_list_notify.notify_waiters();
    shared
        .replicated_subscription_marker_notify
        .notify_waiters();
}

/// [`handle_pending_events`] for the two arms of [`driver_loop_inner`] that drain the
/// driver-actionable events (inbound bytes and the timer tick).
///
/// An `Err` from the drain ends the loop: `TopicMigrated` (PIP-188), an `AuthChallenge` with no
/// provider, or a failed credential refresh. Unlike every other error exit of the loop, a bare `?`
/// there leaves the state machine untouched, and the terminal wrapper's `fail_all_pending` does
/// not change the handshake state either, so the dead connection would keep reporting
/// `Connected`: `is_connected()` stays true, the ADR-0059 fast-fail (`is_closed()`) never arms and
/// parked per-client-buffer waiters are never woken. Run the same `mark_disconnected()` +
/// [`wake_close_waiters`] pair the other error exits run before the error propagates.
fn drain_driver_events_or_disconnect(shared: &Arc<ConnectionShared>) -> Result<(), ClientError> {
    handle_pending_events(shared).inspect_err(|_| {
        shared.inner.lock().mark_disconnected();
        wake_close_waiters(shared);
    })
}

/// Drain the connection's semantic event queue of events the *driver* must
/// react to, leaving every other event (e.g. `ProducerReady`,
/// `SubscribeAcked`, `Connected`) in the queue for user-facing futures to
/// observe.
///
/// We use [`magnetar_proto::Connection::poll_event_if`] with an explicit
/// allow-list rather than draining the whole queue: an unconditional
/// `poll_event` loop would silently consume the `ProducerReady` /
/// `SubscribeAcked` events that `EventWaitFut::poll` is parked on and
/// stall every open-producer / subscribe round-trip (regressed in the
/// M8 differential `broker_smoke` test on 2026-05-22; see ADR-0021).
fn handle_pending_events(shared: &Arc<ConnectionShared>) -> Result<(), ClientError> {
    loop {
        // Popped in its own statement so the connection guard is released before
        // `schedule_retry_leg` locks again to size the leg (parking_lot is not re-entrant).
        let Some(retry) = shared.inner.lock().poll_driver_retry() else {
            break;
        };
        match retry {
            DriverRetry::Producer {
                handle,
                failed_request_id,
                code,
                message,
                attempts,
                log_escalate,
            } => schedule_retry_leg(
                shared,
                RetryRequest::Producer(handle, failed_request_id),
                (code, &message),
                attempts,
                log_escalate,
            ),
            DriverRetry::Consumer {
                handle,
                failed_request_id,
                code,
                message,
                attempts,
                log_escalate,
            } => schedule_retry_leg(
                shared,
                RetryRequest::Consumer(handle, failed_request_id),
                (code, &message),
                attempts,
                log_escalate,
            ),
            _ => {}
        }
    }
    loop {
        let event = shared.inner.lock().poll_event_if(|ev| {
            #[cfg(feature = "scalable-topics")]
            if matches!(
                ev,
                ConnectionEvent::ScalableTopicLookupResolved { .. }
                    | ConnectionEvent::SegmentDagUpdated { .. }
                    | ConnectionEvent::DagChangedDuringConsume { .. }
                    | ConnectionEvent::DagWatchClosed { .. }
                    | ConnectionEvent::ScalableConsumerAssigned { .. }
                    | ConnectionEvent::ScalableAssignmentChanged { .. }
                    | ConnectionEvent::ScalableConsumerRejected { .. }
                    | ConnectionEvent::ScalableTopicsChanged { .. }
                    | ConnectionEvent::ScalableTopicsWatchClosed { .. }
                    | ConnectionEvent::TcAssignmentsChanged { .. }
                    | ConnectionEvent::TcAssignmentsWatchClosed { .. }
            ) {
                return true;
            }
            matches!(
                ev,
                ConnectionEvent::AuthChallenge { .. }
                    | ConnectionEvent::TopicListChanged { .. }
                    | ConnectionEvent::TopicMigrated { .. }
                    | ConnectionEvent::RedirectUrlRejected { .. }
                    | ConnectionEvent::ReplicatedSubscriptionMarkerObserved { .. }
                    | ConnectionEvent::ChecksumMismatch { .. }
                    | ConnectionEvent::ActiveConsumerChanged { .. }
                    | ConnectionEvent::ConsumerStalled { .. }
                    | ConnectionEvent::LookupResponse {
                        result: magnetar_proto::LookupOutcome::Redirected { .. },
                        ..
                    }
            )
        });
        let Some(event) = event else {
            return Ok(());
        };
        match event {
            ConnectionEvent::AuthChallenge { method, challenge } => {
                let Some(provider) = shared.auth_provider.clone() else {
                    // `method` is the broker-requested auth method —
                    // hostile-peer-controlled, so it is truncated before
                    // landing in the field (ADR-0054).
                    tracing::warn!(
                        auth_method = method
                            .as_deref()
                            .map_or("none", crate::log_fields::truncate_broker_str),
                        "broker requested in-band auth refresh but no AuthProvider configured; \
                         the connection will be reset"
                    );
                    return Err(ClientError::Other(
                        "broker requested AUTH_CHALLENGE but client has no auth provider"
                            .to_owned(),
                    ));
                };
                let bytes = challenge.unwrap_or_default();
                // ADR-0054 no-secrets rule: the challenge bytes and the
                // refreshed credential are NEVER logged, at any level.
                tracing::debug!(
                    auth_method = %provider.method(),
                    "auth challenge received; refreshing credentials"
                );
                let refreshed = match provider.respond_to_challenge(&bytes) {
                    Ok(refreshed) => refreshed,
                    Err(err) => {
                        // ADR-0054 auth-path rule: a third-party
                        // `AuthProvider`'s `Display`/`Debug` impl is an
                        // uncontrolled secret channel — log the method plus
                        // a stable error class only, never the provider
                        // error chain. The full error still reaches the
                        // caller via the returned `ClientError`.
                        tracing::warn!(
                            auth_method = %provider.method(),
                            error_class = "auth_refresh_failed",
                            "in-band auth refresh failed; the connection will be reset"
                        );
                        return Err(ClientError::Other(format!("auth refresh failed: {err}")));
                    }
                };
                let method = provider.method().to_owned();
                shared
                    .inner
                    .lock()
                    .submit_auth_response(refreshed, Some(method));
                shared.driver_waker.notify_one();
            }
            ConnectionEvent::TopicListChanged {
                watcher_id,
                added,
                removed,
            } => {
                // PIP-145 topic-list watcher delta. Push into the per-client buffer, still
                // addressed to its watcher, + wake any `Client::next_topic_list_change` future.
                shared
                    .topic_list_changes
                    .lock()
                    .push_back(crate::TopicListChange {
                        watcher_id,
                        added,
                        removed,
                    });
                shared.topic_list_notify.notify_waiters();
            }
            ConnectionEvent::ReplicatedSubscriptionMarkerObserved { handle, marker } => {
                // PIP-33 (ADR-0034): drain off the proto-level event queue into the
                // per-client buffer so it can't accumulate on idle subscribers.
                shared
                    .replicated_subscription_markers
                    .lock()
                    .push_back(crate::ObservedReplicatedSubscriptionMarker { handle, marker });
                shared
                    .replicated_subscription_marker_notify
                    .notify_waiters();
            }
            ConnectionEvent::RedirectUrlRejected {
                source,
                broker_service_url,
                broker_service_url_tls,
            } => {
                // Defence-in-depth: the configured `redirect_url_allow_list`
                // refused this broker-advertised URL, so the proto state
                // machine swallowed the redirect / migration command. We
                // surface a `warn!` for the operator audit trail and
                // **do not** propagate an error — the supervised reconnect
                // arm stays asleep, the original `AuthProvider::initial()`
                // credentials are NOT handed to the unverified host, and
                // the existing connection keeps serving (the broker that
                // sent the redirect may close the channel separately;
                // that's a normal transport drop, not a credential leak).
                tracing::warn!(
                    source,
                    rejected_url = broker_service_url
                        .as_deref()
                        .map(crate::log_fields::truncate_broker_str),
                    rejected_url_tls = broker_service_url_tls
                        .as_deref()
                        .map(crate::log_fields::truncate_broker_str),
                    "broker-advertised redirect URL rejected by redirect_url_allow_list; \
                     ignoring the hint (auth provider NOT replayed against the unverified host)",
                );
            }
            ConnectionEvent::TopicMigrated {
                producer,
                consumer,
                broker_service_url,
                broker_service_url_tls,
            } => {
                // PIP-188: broker asked the client to move the producer / consumer to a
                // different broker. The new URL is a hint: the correct way to honour it
                // is to tear the connection down so the supervised reconnect path re-runs
                // lookup (and yields the new owner). On reconnect,
                // `Connection::rebuild_producers` + `rebuild_consumers` re-emit every
                // still-open handle's `CommandProducer` / `CommandSubscribe` so user
                // futures stay live across the migration.
                //
                // We surface the hint via tracing so operators can see why the reconnect
                // fired, then return an error from the driver — the supervised loop
                // catches it, calls `Connection::reset`, sleeps the backoff, and reopens.
                tracing::info!(
                    ?producer,
                    ?consumer,
                    new_url = broker_service_url
                        .as_deref()
                        .map(crate::log_fields::truncate_broker_str),
                    new_url_tls = broker_service_url_tls
                        .as_deref()
                        .map(crate::log_fields::truncate_broker_str),
                    "broker requested PIP-188 topic migration; supervised reconnect will fire"
                );
                return Err(ClientError::Other(
                    "PIP-188: broker requested topic migration; resetting connection".to_owned(),
                ));
            }
            // PIP-460 (ADR-0093): drain scalable-topic events off the proto
            // queue into the per-client buffer + wake `next_scalable_event`.
            // PIP-460 (ADR-0093). Every scalable event lands in the per-client
            // buffer the same way, so the arms only translate the payload and
            // `emit_scalable` owns the lock + wake. Eleven inline copies of the
            // triple is where a missed `notify_waiters` hides.
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::ScalableConsumerAssigned {
                consumer_id,
                incarnation,
                assignment,
            } => emit_scalable(
                shared,
                crate::ScalableEvent::ConsumerAssigned {
                    consumer_id,
                    incarnation,
                    assignment,
                },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::ScalableAssignmentChanged {
                consumer_id,
                incarnation,
                assignment,
                delta,
            } => emit_scalable(
                shared,
                crate::ScalableEvent::AssignmentChanged {
                    consumer_id,
                    incarnation,
                    assignment,
                    delta,
                },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::ScalableConsumerRejected {
                consumer_id,
                incarnation,
                reason,
            } => emit_scalable(
                shared,
                crate::ScalableEvent::ConsumerRejected {
                    consumer_id,
                    incarnation,
                    reason,
                },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::ScalableTopicsChanged { watch_id, change } => emit_scalable(
                shared,
                crate::ScalableEvent::TopicsChanged { watch_id, change },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::ScalableTopicsWatchClosed { watch_id, reason } => emit_scalable(
                shared,
                crate::ScalableEvent::TopicsWatchClosed { watch_id, reason },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::TcAssignmentsChanged {
                watch_id,
                parallelism,
                assignments,
            } => emit_scalable(
                shared,
                crate::ScalableEvent::TcAssignmentsChanged {
                    watch_id,
                    parallelism,
                    assignments,
                },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::TcAssignmentsWatchClosed { watch_id, reason } => emit_scalable(
                shared,
                crate::ScalableEvent::TcAssignmentsWatchClosed { watch_id, reason },
            ),
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::ScalableTopicLookupResolved {
                session_id,
                resolved_topic_name,
                controller_broker_url,
                controller_broker_url_tls,
                snapshot,
            } => {
                let segments = snapshot.segments();
                let epoch = snapshot.epoch();
                emit_scalable(
                    shared,
                    crate::ScalableEvent::LookupResolved {
                        session_id,
                        resolved_topic_name,
                        controller_broker_url,
                        controller_broker_url_tls,
                        snapshot,
                        segments,
                        epoch,
                    },
                );
            }
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::SegmentDagUpdated {
                session_id,
                delta,
                snapshot,
            } => {
                emit_scalable(
                    shared,
                    crate::ScalableEvent::DagUpdated {
                        session_id,
                        delta,
                        snapshot,
                    },
                );
            }
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::DagChangedDuringConsume { session_id, reason } => {
                emit_scalable(
                    shared,
                    crate::ScalableEvent::DagChangedDuringConsume { session_id, reason },
                );
            }
            #[cfg(feature = "scalable-topics")]
            ConnectionEvent::DagWatchClosed { session_id, reason } => {
                emit_scalable(
                    shared,
                    crate::ScalableEvent::DagWatchClosed { session_id, reason },
                );
            }
            // Diagnostic events consumed SILENTLY — single-owner rule
            // (ADR-0054, decision Q1): `magnetar-proto` owns the
            // point-of-detection logs for CRC32C checksum mismatches and
            // lookup-redirect hops, where it holds the richest context
            // (computed/expected checksum, hop count, chased URL). The
            // engine drains the events here only so they cannot accumulate
            // unbounded in the proto event queue under a corrupting or
            // redirect-happy peer; logging them again here would
            // double-report. The `LookupResponse` arm only ever sees
            // `LookupOutcome::Redirected` — the `poll_event_if` predicate
            // above admits no other lookup result.
            //
            // `ActiveConsumerChanged` (issue #348) is drained the same way:
            // the real per-slot active-state surface (`Consumer::is_active` /
            // `next_active_change`) is fed directly by the proto layer's
            // `record_active_change` under the per-slot lock (conn.rs's
            // `ActiveConsumerChange` arm), NOT by this event queue — draining
            // it here only stops it from piling up unbounded in the proto
            // queue, which nothing else polls.
            //
            // `ConsumerStalled` (issue #414) is drained the same way: the proto
            // layer's `handle_timeout` watchdog holds the full context (permit
            // balance, silence duration) and emits the `warn!` at the point of
            // detection, so a second log here would double-report. Draining
            // stops it accumulating in the proto queue, which nothing else
            // polls; the event stays observable to a caller driving the state
            // machine directly, and the recovery surface a user reaches for is
            // `Consumer::available_permits` + `Consumer::resubscribe`.
            //
            // ADR-0103's bounded automatic recovery does NOT live here either:
            // `ClientBuilder::consumer_stall_auto_recovery` drives it inside the
            // same proto `handle_timeout` sweep that raised the event, so both
            // engines inherit identical behaviour with no per-engine attempt
            // bookkeeping to drift. This arm stays a pure drain.
            ConnectionEvent::ChecksumMismatch { .. } => {}
            ConnectionEvent::ActiveConsumerChanged { .. } => {}
            ConnectionEvent::ConsumerStalled { .. } => {}
            ConnectionEvent::LookupResponse { .. } => {}
            _ => {}
        }
    }
}

fn retry_request_topic(conn: &magnetar_proto::Connection, request: RetryRequest) -> Option<String> {
    if !conn.is_connected() {
        return None;
    }
    match request {
        RetryRequest::Producer(handle, failed_request_id)
            if conn.producer_open_retry_is_current(handle, failed_request_id) =>
        {
            conn.producer_topic(handle).map(str::to_owned)
        }
        RetryRequest::Consumer(handle, failed_request_id)
            if conn.consumer_subscribe_retry_is_current(handle, failed_request_id) =>
        {
            conn.consumer_topic(handle).map(str::to_owned)
        }
        RetryRequest::Producer(_, _) | RetryRequest::Consumer(_, _) => None,
    }
}

pub(crate) fn notify_retry_generation_replaced(shared: &Arc<ConnectionShared>) {
    shared.operation_cancel_notify.notify_waiters();
    shared.driver_waker.notify_one();
}

#[cfg(feature = "scalable-topics")]
pub(crate) fn notify_scalable_connection_replaced(shared: &Arc<ConnectionShared>) {
    shared.scalable_routes.notify_waiters();
}

async fn wait_retry_delay(
    shared: &Arc<ConnectionShared>,
    request: RetryRequest,
    delay: std::time::Duration,
) -> bool {
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        let cancelled = shared.operation_cancel_notify.notified();
        tokio::pin!(cancelled);
        cancelled.as_mut().enable();
        if retry_request_topic(&shared.inner.lock(), request).is_none() {
            return false;
        }
        tokio::select! {
            biased;
            () = cancelled.as_mut() => {}
            () = sleep.as_mut() => {
                return retry_request_topic(&shared.inner.lock(), request).is_some();
            }
        }
    }
}

/// Log one established re-attach failure and arm its retry leg (issue #935, ADR-0157).
///
/// The first failure, every power-of-two attempt and every change of broker code log at
/// WARN; the rest at DEBUG, so an unbounded re-attach cannot flood the log. The leg's first
/// delay is read here once, because reading it consumes the one-shot immediate-reconnect
/// flag a broker close with an assigned URL sets.
fn schedule_retry_leg(
    shared: &Arc<ConnectionShared>,
    request: RetryRequest,
    (code, message): (i32, &str),
    attempts: u32,
    log_escalate: bool,
) {
    let delay = shared.inner.lock().reattach_delay(request.target());
    log_reattach_failure(request, (code, message), attempts, log_escalate, delay);
    spawn_retry_leg(shared, request, delay);
}

/// The one log record of an established re-attach failure, whether the broker rejected the
/// open or the retry leg's own lookup failed (issue #935, ADR-0157): WARN when the proto
/// policy point escalated it, DEBUG otherwise.
fn log_reattach_failure(
    request: RetryRequest,
    (code, message): (i32, &str),
    attempts: u32,
    log_escalate: bool,
    delay: std::time::Duration,
) {
    // Bounded outside the macro: a `tracing` field expression only runs when a subscriber
    // enables the level, and the coverage gate runs with none.
    let next_delay_ms = delay.as_millis() as u64;
    let message = crate::log_fields::truncate_broker_str(message);
    if log_escalate {
        tracing::warn!(
            ?request,
            code,
            message,
            attempts,
            next_delay_ms,
            "established re-attach failed; scheduling lookup + retry"
        );
    } else {
        tracing::debug!(
            ?request,
            code,
            message,
            attempts,
            next_delay_ms,
            "established re-attach failed; scheduling lookup + retry"
        );
    }
}

fn spawn_retry_leg(
    shared: &Arc<ConnectionShared>,
    request: RetryRequest,
    delay: std::time::Duration,
) {
    let shared = shared.clone();
    tokio::spawn(async move {
        run_retry_leg(&shared, request, delay).await;
    });
}

/// What a non-segment leg does after its owner-resolution step.
enum LegStep {
    /// Re-issue the open in place on this connection.
    Reissue,
    /// The lookup failed transiently: sleep this long and resolve again.
    Retry(std::time::Duration),
    /// The request stopped being current, or the handle was terminalized.
    Abort,
}

/// One driver-owned re-attach leg: sleep, resolve, re-issue (issue #935, ADR-0157).
///
/// A scalable segment child keeps the bounded ADR-0080 lookup ([`lookup_then`]). Every other
/// established handle resolves through [`resolve_established_leg`], whose failures feed the
/// proto policy point and loop on its backoff instead of ending the leg — no leg-local
/// counter is left to exhaust.
async fn run_retry_leg(
    shared: &Arc<ConnectionShared>,
    request: RetryRequest,
    mut delay: std::time::Duration,
) {
    loop {
        if !wait_retry_delay(shared, request, delay).await {
            return;
        }
        let Some(topic) = retry_request_topic(&shared.inner.lock(), request) else {
            return;
        };
        if magnetar_proto::is_segment_topic(&topic) {
            if !lookup_then(shared, &topic, request).await {
                return;
            }
        } else {
            // A client connection resolves the owner the way an open does and may re-home the
            // handle; a connection without routing (`from_socket`, hand-built, or a dropped
            // client) looks the topic up on itself and re-issues in place.
            let step = match shared.routing.get().and_then(std::sync::Weak::upgrade) {
                Some(routing) => resolve_owner_then(shared, &routing, &topic, request).await,
                None => resolve_established_leg(shared, &topic, request).await,
            };
            match step {
                LegStep::Reissue => {}
                LegStep::Retry(next) => {
                    delay = next;
                    continue;
                }
                LegStep::Abort => return,
            }
        }
        reissue_in_place(shared, request);
        return;
    }
}

/// Re-issue the failed open on this connection if its generation is still current.
fn reissue_in_place(shared: &Arc<ConnectionShared>, request: RetryRequest) {
    let request_id = {
        let mut conn = shared.inner.lock();
        match request {
            RetryRequest::Producer(handle, failed_request_id) => {
                conn.retry_producer_open_if_current(handle, failed_request_id)
            }
            RetryRequest::Consumer(handle, failed_request_id) => {
                conn.retry_consumer_subscribe_if_current(handle, failed_request_id)
            }
        }
    };
    if request_id.is_some() {
        shared.driver_waker.notify_one();
    }
}

/// Owner-resolution step of an established (non-segment) leg.
///
/// Any `Connect` or `Redirected` answer re-issues in place on this connection; a rejection
/// there feeds the policy point like any other re-attach failure. Every failure of the
/// lookup itself — a broker error, or an unexpected outcome (the pre-#935 `other =>`
/// strand) — goes through [`note_leg_lookup_failure`]: only `TopicNotFound` is terminal.
async fn resolve_established_leg(
    shared: &Arc<ConnectionShared>,
    topic: &str,
    request: RetryRequest,
) -> LegStep {
    let Some(outcome) = retry_lookup_once(shared, topic, request).await else {
        return LegStep::Abort;
    };
    let (code, message) = match outcome {
        OpOutcome::LookupResponse {
            outcome:
                magnetar_proto::LookupOutcome::Connect { .. }
                | magnetar_proto::LookupOutcome::Redirected { .. },
            ..
        } => {
            tracing::debug!(%topic, "retry-path lookup resolved");
            return LegStep::Reissue;
        }
        OpOutcome::LookupResponse {
            outcome: magnetar_proto::LookupOutcome::Failed { code, message },
            ..
        }
        | OpOutcome::Error { code, message, .. } => (code, message),
        other => {
            tracing::debug!(?other, %topic, "retry-path lookup landed unexpected outcome");
            (-1, "retry-path lookup landed unexpected outcome".to_owned())
        }
    };
    note_leg_lookup_failure(shared, request, code, &message)
}

/// Owner-resolution step of an established (non-segment) leg on a client connection (issue
/// #935, ADR-0157).
///
/// Runs the client's authoritative lookup with its redirect chase — a `Redirected` answer is
/// followed, never terminal — while staying cancellable through this connection's
/// cancellation pulse like any leg. An owner that is the broker this connection reaches
/// re-issues in place; any other owner re-homes the handle there ([`relocate_handle`]). A
/// failed lookup feeds the policy point, where only `TopicNotFound` is terminal.
async fn resolve_owner_then(
    shared: &Arc<ConnectionShared>,
    routing: &crate::client::Routing,
    topic: &str,
    request: RetryRequest,
) -> LegStep {
    let owner = routing.resolve_owner(shared, topic);
    tokio::pin!(owner);
    let resolved = loop {
        let cancelled = shared.operation_cancel_notify.notified();
        tokio::pin!(cancelled);
        cancelled.as_mut().enable();
        if retry_request_topic(&shared.inner.lock(), request).is_none() {
            return LegStep::Abort;
        }
        tokio::select! {
            biased;
            () = cancelled.as_mut() => {}
            resolved = owner.as_mut() => break resolved,
        }
    };
    match resolved {
        Ok(None) => {
            tracing::debug!(%topic, "retry-path owner lookup resolved to this broker");
            LegStep::Reissue
        }
        Ok(Some(owner)) => relocate_handle(shared, &owner, request, routing, topic),
        Err(error) => {
            let (code, message) = match error {
                ClientError::Broker { code, message } => (code, message),
                other => (-1, format!("retry-path owner lookup failed: {other}")),
            };
            note_leg_lookup_failure(shared, request, code, &message)
        }
    }
}

/// A handle in transit between two connections.
enum Transfer {
    Producer(magnetar_proto::ProducerTransfer),
    Consumer(magnetar_proto::ConsumerTransfer),
}

/// Move an established handle from `from` to `to`, the connection of its topic's new owner
/// (issue #935, ADR-0157).
///
/// 0. A destination that is `from` itself re-issues in place. Owner resolution compares broker
///    identities, and routing can still land on `from`; locking its mutex twice would deadlock this
///    task and every handle on the connection, so nothing is moved.
/// 1. The handle's binding comes from the client's registry. A handle not registered yet (its open
///    has not returned) re-issues in place, like a pre-#935 leg.
/// 2. Both connection mutexes are taken in ascending address order. This is the only place in the
///    engine that holds two of them (ADR-0038, amended by ADR-0157), which the test
///    `only_relocate_handle_holds_two_connection_guards` checks against the source; per-slot locks
///    come only below both, and nothing else is held.
/// 3. `from` releases the handle only while this leg's request is still its current open: a close,
///    a terminal failure or a newer generation wins and ends the leg.
/// 4. `to` adopts it, emitting the re-attach at once when handshaked. A refusal puts it back on
///    `from` and re-issues there, so nothing is lost.
/// 5. The binding is retargeted inside the same critical section, so a per-handle operation either
///    ran on `from` before the move or runs on `to` after it.
/// 6. With both mutexes released, the wakers the handle carried are woken and every waiter parked
///    on `from` is pulsed, so each re-polls against `to`.
fn relocate_handle(
    from: &Arc<ConnectionShared>,
    to: &Arc<ConnectionShared>,
    request: RetryRequest,
    routing: &crate::client::Routing,
    topic: &str,
) -> LegStep {
    if Arc::ptr_eq(from, to) {
        return LegStep::Reissue;
    }
    let (kind, id) = match request {
        RetryRequest::Producer(handle, _) => (crate::binding::HandleKind::Producer, handle.0),
        RetryRequest::Consumer(handle, _) => (crate::binding::HandleKind::Consumer, handle.0),
    };
    let Some(binding) = routing.binding(kind, id) else {
        return LegStep::Reissue;
    };
    let now = Instant::now();
    let moved = {
        let mut order = [from, to];
        order.sort_by_key(|shared| Arc::as_ptr(shared));
        let mut guards = [order[0].inner.lock(), order[1].inner.lock()];
        // Put `from`'s guard first whatever the lock order was.
        guards.swap(0, usize::from(!Arc::ptr_eq(order[0], from)));
        let [mut old, mut new] = guards;
        let taken = match request {
            RetryRequest::Producer(handle, failed_request_id) => old
                .take_producer_for_rehome(handle, failed_request_id)
                .map(Transfer::Producer),
            RetryRequest::Consumer(handle, failed_request_id) => old
                .take_consumer_for_rehome(handle, failed_request_id)
                .map(Transfer::Consumer),
        };
        let Some(transfer) = taken else {
            return LegStep::Abort;
        };
        let adopted = match transfer {
            Transfer::Producer(transfer) => new
                .adopt_producer(transfer, now)
                .map(|(_, wakers)| wakers)
                .map_err(Transfer::Producer),
            Transfer::Consumer(transfer) => new
                .adopt_consumer(transfer)
                .map(|(_, wakers)| wakers)
                .map_err(Transfer::Consumer),
        };
        match adopted {
            Ok(wakers) => {
                binding.retarget(to.clone());
                Some(wakers)
            }
            Err(Transfer::Producer(transfer)) => {
                old.restore_producer(transfer);
                None
            }
            Err(Transfer::Consumer(transfer)) => {
                old.restore_consumer(transfer);
                None
            }
        }
    };
    let from_identity = format!("{:?}", from.broker_identity.get());
    let to_identity = format!("{:?}", to.broker_identity.get());
    let from_identity = crate::log_fields::truncate_broker_str(&from_identity);
    let to_identity = crate::log_fields::truncate_broker_str(&to_identity);
    let Some(wakers) = moved else {
        tracing::warn!(
            ?request,
            topic,
            from = from_identity,
            to = to_identity,
            "new owner refused the established handle; re-attaching in place"
        );
        return LegStep::Reissue;
    };
    for waker in wakers {
        waker.wake();
    }
    from.driver_waker.notify_waiters();
    from.driver_waker.notify_one();
    from.event_waker.notify_waiters();
    from.operation_cancel_notify.notify_waiters();
    to.driver_waker.notify_one();
    match request {
        RetryRequest::Producer(handle, _) => tracing::info!(
            ?handle,
            topic,
            from = from_identity,
            to = to_identity,
            "established producer re-homed to the owning broker"
        ),
        RetryRequest::Consumer(handle, _) => tracing::info!(
            ?handle,
            topic,
            from = from_identity,
            to = to_identity,
            "established consumer re-homed to the owning broker"
        ),
    }
    LegStep::Abort
}

/// Feed a failed leg lookup to the proto policy point under one lock acquisition.
fn note_leg_lookup_failure(
    shared: &Arc<ConnectionShared>,
    request: RetryRequest,
    code: i32,
    message: &str,
) -> LegStep {
    let mut conn = shared.inner.lock();
    let decision = retry_request_topic(&conn, request).map(|_| {
        conn.note_established_failure(
            request.target(),
            request.failed_request_id(),
            code,
            message,
            magnetar_proto::ReattachFailureSource::Lookup,
        )
    });
    if let Some(magnetar_proto::ReattachDecision::Retry {
        attempts,
        log_escalate,
    }) = decision
    {
        let delay = conn.reattach_delay(request.target());
        drop(conn);
        log_reattach_failure(request, (code, message), attempts, log_escalate, delay);
        LegStep::Retry(delay)
    } else {
        drop(conn);
        shared.driver_waker.notify_one();
        LegStep::Abort
    }
}

/// Issue one retry-path `CommandLookupTopic` on this connection and await its outcome.
/// `None` once the leg's request stopped being current (cancelled, superseded, or the
/// connection is not handshaken).
async fn retry_lookup_once(
    shared: &Arc<ConnectionShared>,
    topic: &str,
    request: RetryRequest,
) -> Option<OpOutcome> {
    use crate::client::RequestFut;

    let request_id = {
        let mut conn = shared.inner.lock();
        retry_request_topic(&conn, request)?;
        conn.lookup(topic, false)
    };
    shared.driver_waker.notify_one();
    let outcome_fut = RequestFut::cancellable(shared.clone(), request_id);
    tokio::pin!(outcome_fut);
    let outcome = loop {
        let cancelled = shared.operation_cancel_notify.notified();
        tokio::pin!(cancelled);
        cancelled.as_mut().enable();
        retry_request_topic(&shared.inner.lock(), request)?;
        tokio::select! {
            biased;
            () = cancelled.as_mut() => {}
            outcome = outcome_fut.as_mut() => break outcome,
        }
    };
    retry_request_topic(&shared.inner.lock(), request)?;
    Some(outcome)
}

/// Issue a `CommandLookupTopic` and await the broker's `CommandLookupTopicResponse` /
/// `CommandError`. Returns `true` only after a usable `Connect` outcome.
/// Retryable lookup failures — and an unexpected outcome — are re-issued under the
/// configured operation policy; a terminal failure terminalizes the opening handle with the
/// exact broker code/message and returns `false`.
///
/// Since issue #935 this bounded path serves scalable segment children only (ADR-0157).
async fn lookup_then(shared: &Arc<ConnectionShared>, topic: &str, request: RetryRequest) -> bool {
    let retry_config = shared.inner.lock().operation_retry_config().clone();
    let mut failures = 0_u32;
    loop {
        let Some(outcome) = retry_lookup_once(shared, topic, request).await else {
            return false;
        };
        let (code, message) = match outcome {
            OpOutcome::LookupResponse {
                outcome: magnetar_proto::LookupOutcome::Connect { .. },
                ..
            } => {
                tracing::debug!(%topic, "retry-path lookup resolved");
                return true;
            }
            OpOutcome::LookupResponse {
                outcome: magnetar_proto::LookupOutcome::Failed { code, message },
                ..
            }
            | OpOutcome::Error { code, message, .. } => (code, message),
            OpOutcome::LookupResponse {
                outcome: magnetar_proto::LookupOutcome::Redirected { .. },
                ..
            } => {
                terminalize_retry_request(
                    shared,
                    request,
                    magnetar_proto::pb::ServerError::MetadataError as i32,
                    "retry-path lookup redirected to another broker",
                );
                return false;
            }
            // Pre-#935 this arm returned `false` and stranded the handle with no pending
            // request, no leg and no deadline. It is a retryable failure now.
            other => {
                tracing::debug!(?other, %topic, "retry-path lookup landed unexpected outcome");
                (
                    magnetar_proto::pb::ServerError::MetadataError as i32,
                    "retry-path lookup landed unexpected outcome".to_owned(),
                )
            }
        };
        failures = failures.saturating_add(1);
        if magnetar_proto::is_retryable_broker_error(magnetar_proto::OperationKind::Lookup, code)
            && retry_config.should_retry_after_failure(failures)
        {
            let delay = retry_config.delay_after_failure(failures);
            tracing::debug!(
                %topic,
                code,
                failures,
                ?delay,
                "retry-path lookup rejected transiently; re-issuing"
            );
            if !wait_retry_delay(shared, request, delay).await {
                return false;
            }
            continue;
        }
        terminalize_retry_request(shared, request, code, &message);
        return false;
    }
}

fn terminalize_retry_request(
    shared: &Arc<ConnectionShared>,
    request: RetryRequest,
    code: i32,
    message: &str,
) {
    let terminalized = {
        let mut conn = shared.inner.lock();
        if retry_request_topic(&conn, request).is_none() {
            false
        } else {
            match request {
                RetryRequest::Producer(handle, _) => {
                    conn.fail_producer_open_with_broker_error(handle, code, message);
                }
                RetryRequest::Consumer(handle, _) => {
                    conn.fail_consumer_subscribe_with_broker_error(handle, code, message);
                }
            }
            true
        }
    };
    if terminalized {
        shared.driver_waker.notify_one();
    }
}

/// Capacity of each per-connection read block. Reads append into the block's spare capacity
/// and every read is split off it (see the inbound arm of the driver loop), so one block serves
/// many reads. Once the current block is used up the next read reserves more room: the same
/// allocation is reclaimed in place if no slice of it is still alive, otherwise a new block of
/// this size is allocated.
const READ_BUFFER_CAPACITY: usize = 64 * 1024;

/// Maximum bytes a driver loop iteration writes before giving the inbound
/// receipt path a chance to run.
const DRIVER_WRITE_BUDGET_BYTES: usize = 256 * 1024;

/// Handle to the driver task. Dropping this does not stop the driver — the driver keeps running
/// as long as the [`ConnectionShared`] arc is alive. Call [`DriverHandle::join`] to wait for it.
#[derive(Debug)]
pub struct DriverHandle {
    join: JoinHandle<Result<(), ClientError>>,
}

impl DriverHandle {
    /// Wait for the driver to terminate. Returns whatever error caused it to exit, or `Ok(())`
    /// if it exited cleanly (e.g. because of a local close + flush).
    ///
    /// # Errors
    ///
    /// Propagates the driver's terminal error, or wraps a [`tokio::task::JoinError`] in
    /// [`ClientError::Other`] if the driver panicked.
    pub async fn join(self) -> Result<(), ClientError> {
        match self.join.await {
            Ok(res) => res,
            Err(e) => Err(ClientError::Other(format!("driver task panicked: {e}"))),
        }
    }

    /// Abort the driver task.
    pub fn abort(&self) {
        self.join.abort();
    }
}

/// Reconnect context passed to the supervised driver. Lets the supervisor re-open the TCP
/// (and optionally TLS) connection to the broker after a transient drop.
///
/// When `service_url_provider` is set, every reconnect attempt re-resolves the broker URL
/// via [`magnetar_proto::ServiceUrlProvider::get_service_url`] instead of reusing the cached
/// `url`. This is the runtime hook that makes PIP-121 cluster failover policies
/// (`AutoClusterFailover`, `ControlledClusterFailover`) able to swap broker URLs between
/// reconnect attempts without re-building the client. See the PIP-121 row in `README.md`.
#[derive(Clone)]
pub(crate) struct ReconnectContext {
    /// Parsed Pulsar URL — `pulsar://` or `pulsar+ssl://` + host + port.
    /// Cached at start; refreshed via `service_url_provider` on every reconnect.
    pub(crate) url: ParsedUrl,
    /// `rustls::ClientConfig` for `pulsar+ssl://`. `None` for plaintext.
    pub(crate) tls_config: Option<Arc<rustls::ClientConfig>>,
    /// Optional PIP-121 provider polled on every reconnect attempt. When `None`, the cached
    /// `url` is reused (matches the pre-PIP-121 behaviour).
    pub(crate) service_url_provider: Option<Arc<dyn magnetar_proto::ServiceUrlProvider>>,
    /// Optional pluggable DNS resolver invoked on every reconnect attempt before dialling
    /// the broker. When `None`, the runtime falls back to tokio's built-in
    /// [`tokio::net::lookup_host`] via [`Transport::connect`]. Mirrors Java's
    /// `ClientBuilder#dnsResolver`.
    pub(crate) dns_resolver: Option<Arc<dyn DnsResolver>>,
}

impl std::fmt::Debug for ReconnectContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReconnectContext")
            .field("url", &self.url)
            .field("tls_enabled", &self.tls_config.is_some())
            .field(
                "has_service_url_provider",
                &self.service_url_provider.is_some(),
            )
            .field("has_dns_resolver", &self.dns_resolver.is_some())
            .finish()
    }
}

/// Compute the terminal-exit reason string fed to
/// [`magnetar_proto::Connection::fail_all_pending`] when a driver task exits
/// for good (plain-driver drop, or a supervisor that exhausted its budget).
///
/// A broker `CommandError` arriving mid-handshake populates
/// [`magnetar_proto::Connection::handshake_failure_reason`] in the proto layer,
/// but that reason survives the socket drop only as a stored field — the
/// driver's inner-loop `Err` is the generic `PeerClosed` (the read just
/// returned 0). Surfacing that generic string would discard the broker's
/// explanation, so when a handshake-failure reason is captured we PREFER it.
/// This is what lets `ConnectedFut`'s `ConnectionEvent::Closed` arm surface the
/// broker's "broker rejected handshake (server_error=…): …" text instead of the
/// opaque "peer closed the connection" — the capture-vs-terminal-drop race that
/// left the reason stranded. The reason is already length-bounded at the proto
/// capture site (ADR-0062); no further truncation here.
fn terminal_reason(conn: &magnetar_proto::Connection, outcome: &Result<(), ClientError>) -> String {
    if let Some(reason) = conn.handshake_failure_reason() {
        return reason.to_owned();
    }
    match outcome {
        Ok(()) => "connection closed".to_owned(),
        Err(err) => err.to_string(),
    }
}

/// Spawn the driver loop on the current tokio runtime — generic-socket flavour for
/// tests / `Client::from_socket`. The auto-reconnect supervisor is **not** active on this
/// spawn path: a generic socket has no notion of "reconnect", so the driver exits on the
/// first I/O failure regardless of [`magnetar_proto::ConnectionConfig::supervisor`].
pub(crate) fn spawn<S>(shared: Arc<ConnectionShared>, socket: S) -> DriverHandle
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // The generic-socket path always issues an explicit `flush()` after every
    // `write_all` — we don't know whether the caller's socket is a TLS stream,
    // a buffered transport, or a test double, so the conservative choice keeps
    // the wire deterministic regardless.
    let join = tokio::spawn(async move {
        let mut socket = socket;
        let outcome = driver_loop_inner(&shared, &mut socket, true).await;
        // Plain (non-supervised) driver: TERMINAL exit, no reconnect. Fail
        // every pending op so parked subscribe / send / receive futures resolve
        // with a terminal error instead of hanging on a connection that is gone
        // (the no-progress stall). `driver_loop_inner` already ran
        // `mark_disconnected()` on its Err paths / `close()` snapped the state
        // on graceful close, so `is_connected()` is already false. Mirror of
        // the moonpool engine's plain spawn. ADR-0055.
        {
            let mut conn = shared.inner.lock();
            let reason = terminal_reason(&conn, &outcome);
            conn.fail_all_pending(&reason);
        }
        // ADR-0059: the plain driver is gone for good — latch
        // the no-driver signal so a NEW op issued after this point fast-fails
        // synchronously with `PeerClosed` at the entry-point guards instead of
        // registering a doomed pending op no driver is left to resolve. Set it
        // AFTER `fail_all_pending` so the slot `closed` flags + terminal
        // outcomes are already in place when a fresh op observes the latch.
        shared.mark_no_driver();
        #[cfg(feature = "scalable-topics")]
        shared.scalable_routes.close_all();
        // The graceful `Ok(())` exits of `driver_loop_inner` (a local `close()` plus the
        // flush) pulse nothing, and a waiter parked on a per-client buffer's `Notify`
        // (`next_topic_list_change`, `next_replicated_subscription_marker`,
        // `next_scalable_event`, ...) only re-checks `is_closed()` when it is woken.
        // `close()` already snapped the state and the connection is terminal now, so wake
        // them. Idempotent after an Err exit that already pulsed: `notify_waiters` stores
        // no permit.
        wake_close_waiters(&shared);
        // Wake event-stream waiters (ProducerReadyFut / SubscribeAckedFut) that
        // park on the dedicated event waker rather than the proto waker slab.
        shared.event_waker.notify_waiters();
        shared.driver_waker.notify_waiters();
        outcome
    });
    DriverHandle { join }
}

/// Spawn the driver loop with the auto-reconnect supervisor wired in.
///
/// When [`magnetar_proto::ConnectionConfig::supervisor`] is `Some`, the driver re-handshakes
/// against the broker after a transient drop using `reconnect_ctx`. When the supervisor config
/// is `None`, behaviour matches [`spawn`] — driver exits on the first I/O failure.
pub(crate) fn spawn_supervised(
    shared: Arc<ConnectionShared>,
    socket: Transport,
    reconnect_ctx: ReconnectContext,
) -> DriverHandle {
    let driver_shared = shared.clone();
    let join = tokio::spawn(async move {
        let outcome = supervised_driver_loop(shared, socket, reconnect_ctx).await;
        // `supervised_driver_loop` only returns on a GENUINELY-terminal exit
        // (user-requested close, or the supervisor exhausted its reconnect
        // attempt budget) — the per-attempt drop is handled inside the loop
        // via `reset()` + replay. Fail every still-pending op so parked
        // subscribe / send / receive / ack futures resolve with a terminal
        // error instead of hanging forever (the no-progress stall). ADR-0055
        // §1: `fail_all_pending` fires on a supervisor that has exhausted its
        // attempts, never on the per-attempt reconnect.
        {
            let mut conn = driver_shared.inner.lock();
            let reason = terminal_reason(&conn, &outcome);
            conn.fail_all_pending(&reason);
        }
        // ADR-0059: `supervised_driver_loop` only returns on
        // a GENUINELY-terminal exit (user close, or the supervisor exhausted
        // its attempt budget) — never on a per-attempt reconnect — so latching
        // the no-driver signal here is safe: a transient `Failed` window mid
        // reconnect never reaches this point. New ops issued after this fast
        // fail at the entry-point guards. Set AFTER `fail_all_pending`.
        driver_shared.mark_no_driver();
        #[cfg(feature = "scalable-topics")]
        driver_shared.scalable_routes.close_all();
        // Same terminal wake as the plain `spawn` above: the graceful exit pulses nothing
        // a parked per-client-buffer waiter sleeps on.
        wake_close_waiters(&driver_shared);
        // Wake event-stream waiters (ProducerReadyFut / SubscribeAckedFut) that
        // park on the dedicated event waker rather than the proto waker slab.
        driver_shared.event_waker.notify_waiters();
        driver_shared.driver_waker.notify_waiters();
        outcome
    });
    DriverHandle { join }
}

/// The supervised driver loop — runs [`driver_loop_inner`] on the current socket, then
/// (if the supervisor is configured and the user has not closed the connection) sleeps for
/// a backoff interval, reconnects, calls [`magnetar_proto::Connection::reset`], restarts the
/// handshake, and resumes.
async fn supervised_driver_loop(
    shared: Arc<ConnectionShared>,
    mut socket: Transport,
    reconnect_ctx: ReconnectContext,
) -> Result<(), ClientError> {
    // Seed the backoff RNG from the address pointer so independent clients to the same broker
    // spread their reconnect timing without depending on any I/O. `0` would land us on the
    // splitmix default; using the (stable, unique) Arc pointer mixes in per-Client entropy.
    let seed: u64 = Arc::as_ptr(&shared) as usize as u64;

    // Backoff schedule lives outside the reconnect loop and PERSISTS across cycles for this
    // client. `reset()` snaps `next_delay` back to `initial` only when the previous socket
    // survived past `cfg.drop_grace` — i.e. when the previous reconnect was stable. This
    // stops the "broker accepts handshake then drops in <drop_grace, backoff snaps to
    // initial" storm that ADR-0028's anti-thrash detector escalates against as the second
    // line of defence. Lazy-init from the in-loop cfg snapshot so dynamic config edits to
    // `initial_backoff` / `max_backoff` / `mandatory_stop` (future work) still take effect
    // before the supervisor has had to redial once.
    let mut backoff: Option<magnetar_proto::Backoff> = None;

    // Give-up budget counter (ADR-0061). Hoisted
    // OUTSIDE the outer loop so it spans the FULL dial+handshake cycle: a
    // post-dial handshake failure (the `driver_loop_inner` return path after
    // `begin_handshake`) counts against the SAME `max_attempts` budget as a
    // TCP-dial failure, instead of letting the outer loop reset it to 0. Behind
    // a docker-proxy / LB that accepts TCP while the backend is down, the dial
    // always succeeds but the handshake never completes, so the pre-ADR-0061
    // per-cycle counter never reached the budget and the driver retried forever
    // — the exact storm class the anti-thrash supervision was built for. Reset
    // to 0 ONLY when `should_reset_backoff` is true (a socket that survived
    // `drop_grace`), so give-up-reset and backoff-reset share ONE stability
    // definition.
    let mut give_up_attempts: u32 = 0;

    // First pass uses the current socket. The inner-loop result is what we propagate to the
    // caller if we exit without a supervisor reconnect. `socket_alive_since` lets us decide,
    // once `driver_loop_inner` returns, whether the previous socket lived long enough to
    // count as a stable reconnect (-> `backoff.reset()`) or died inside `drop_grace`
    // (-> keep growing). `flush_after_write` short-circuits the post-`write_all` `flush()`
    // syscall on plaintext TCP (the kernel buffer already pushes bytes onto the wire);
    // TLS keeps the flush because `tokio_rustls` buffers plaintext until `flush()` actually
    // emits an encrypted record.
    //
    // `driver_loop_inner` takes the socket BY VALUE (the moonpool twin does too), so the
    // transport is closed at the instant the inner loop returns. An error exit the client
    // decided on its own (`TopicMigrated`, an unanswerable `AuthChallenge`, a decode error, a
    // write or handshake deadline) leaves the peer alive: a socket lent as `&mut` and kept in a
    // local here would stay open, unread, through the anti-thrash cooldown, the backoff sleep
    // and the dial below, and the broker would keep the connection, its producers and its
    // consumers registered (and dispatching) to a client that no longer reads until
    // `socket = new_socket` finally dropped the old one.
    let mut socket_alive_since = Instant::now();
    let mut flush_after_write = transport_needs_flush(&socket);
    let mut last_inner_result = driver_loop_inner(&shared, socket, flush_after_write).await;

    loop {
        // The previous socket's lifetime ends HERE, when `driver_loop_inner` returned. Read it
        // before the anti-thrash cooldown below sleeps: that sleep (30 s by default, against a
        // 500 ms `drop_grace`) is time the dead socket was not alive, and a lifetime measured
        // after it would make a socket that died milliseconds after its re-attach read as
        // stable, resetting the backoff schedule and the ADR-0061 give-up budget on every
        // cooldown of an attach-then-drop storm.
        let socket_lifetime = socket_alive_since.elapsed();

        // User-requested close beats reconnect — the state machine is in `Closing` /
        // `Closed`, so we propagate the inner result (Ok or Err) as-is. `Failed`
        // (transport drop, `mark_disconnected`) deliberately does NOT count: the
        // supervisor's whole purpose is to reconnect after that, so `is_user_closed()`
        // (which excludes `Failed`) is the right gate here.
        if shared.inner.lock().is_user_closed() {
            return last_inner_result;
        }

        // Snapshot the supervisor config + max-attempts on every iteration so dynamic updates
        // to it (future work) take effect before the next reconnect.
        let supervisor_cfg = shared.inner.lock().supervisor_config().cloned();
        let Some(cfg) = supervisor_cfg else {
            return last_inner_result;
        };

        // ADR-0028: the inner loop just exited because the socket closed (or
        // errored). If the transport closed inside the supervisor's
        // `drop_grace` of the most-recent successful re-attach, feed the drop
        // into the anti-thrash detector. This is the engine-side attribution
        // step — the per-pair `drop_within` knob on the threshold is the
        // strict policy gate that actually decides whether the paired entry
        // counts towards tripping cooldown.
        if cfg.anti_thrash_threshold.is_some() {
            let now = std::time::Instant::now();
            let should_record = {
                let conn = shared.inner.lock();
                conn.anti_thrash_state()
                    .last_reattach_at()
                    .is_some_and(|t| now.saturating_duration_since(t) <= cfg.drop_grace)
            };
            if should_record {
                shared.inner.lock().record_reattach_outcome(
                    now,
                    // Diagnostic handle — the detector cares only about the
                    // timestamp, so use any producer-handle marker. The real
                    // pairing happens inside `AntiThrashState::record`.
                    magnetar_proto::ReAttachHandle::Producer(magnetar_proto::ProducerHandle(0)),
                    magnetar_proto::ReAttachOutcomeKind::TcpDropAfterReAttach,
                );
            }
        }

        // ADR-0028: if the anti-thrash detector has armed a cooldown, sleep
        // until it expires before the next redial. This stacks above the
        // per-handle backoff (the inner backoff loop below still runs after).
        let cooldown_until = {
            let conn = shared.inner.lock();
            match conn.anti_thrash_tick(std::time::Instant::now()) {
                magnetar_proto::AntiThrashDisposition::Cooldown { until } => Some(until),
                magnetar_proto::AntiThrashDisposition::Normal => None,
            }
        };
        if let Some(until) = cooldown_until {
            let now = std::time::Instant::now();
            if until > now {
                let dur = until.saturating_duration_since(now);
                tracing::warn!(
                    cooldown_ms = u64::try_from(dur.as_millis()).unwrap_or(u64::MAX),
                    "supervisor: anti-thrash cooldown engaged; sleeping before next redial"
                );
                tokio::time::sleep(dur).await;
            }
            // Clear the cooldown so the next disconnect can re-arm it.
            shared.inner.lock().anti_thrash_state_mut().clear_cooldown();
        }

        // Backoff persistence policy (ADR-0028 alignment): lazy-init on the first redial,
        // then reuse across cycles. `reset()` is gated on the previous socket surviving past
        // `cfg.drop_grace` — sockets that died inside that window count as thrashes, so the
        // schedule keeps growing and successive ProducerReady-then-drop cycles slow down
        // geometrically up to `max_backoff`.
        //
        // ADR-0061: the give-up budget counter (`give_up_attempts`, hoisted
        // above) shares this SAME stability gate — a socket that survived
        // `drop_grace` resets BOTH the backoff schedule and the give-up budget,
        // so the two share one definition of "the last reconnect counted as
        // stable". A socket that died inside `drop_grace` (or never handshaked
        // at all, behind a TCP-accepting proxy) resets neither.
        let backoff = backoff.get_or_insert_with(|| cfg.build_backoff(seed));
        if !shared
            .pending_rebuild
            .load(std::sync::atomic::Ordering::SeqCst)
            && cfg.should_reset_backoff(socket_lifetime)
        {
            backoff.reset();
            give_up_attempts = 0;
        }

        // Reconnect loop — keep trying until we land a fresh socket + handshake OR exhaust
        // `max_attempts`. The give-up counter spans the full dial+handshake
        // cycle (ADR-0061): each pass through this loop is one dial attempt; a
        // pass that dials successfully but whose post-handshake
        // `driver_loop_inner` later returns (handshake / session failure)
        // re-enters the outer loop without resetting the counter, so the next
        // dial increments from where this one left off.
        let new_socket = loop {
            let delay = backoff.next();
            tokio::time::sleep(delay).await;

            give_up_attempts = give_up_attempts.saturating_add(1);
            if cfg.should_give_up(give_up_attempts) {
                tracing::warn!(
                    attempt = give_up_attempts,
                    max_attempts = cfg.max_attempts.unwrap_or(0),
                    "supervisor: gave up; reconnect attempt budget exhausted"
                );
                return last_inner_result;
            }
            let attempt = give_up_attempts;

            // Did the user request close while we were sleeping? Same `is_user_closed`
            // gate as the outer loop — `Failed` from `mark_disconnected` must NOT abort
            // the reconnect.
            if shared.inner.lock().is_user_closed() {
                return last_inner_result;
            }

            // PIP-121 cluster failover — re-resolve the broker URL via the provider on every
            // attempt before dialling. The provider is sync + cheap by contract (see
            // `magnetar_proto::ServiceUrlProvider` doc); a provider that wants to do I/O must
            // park the work on a separate task and stamp its result into shared state. If no
            // provider is configured, fall back to the cached URL captured at start time.
            let target_url: std::borrow::Cow<'_, ParsedUrl> =
                match reconnect_ctx.service_url_provider.as_ref() {
                    Some(provider) => {
                        let raw = provider.get_service_url();
                        match ParsedUrl::parse(&raw) {
                            Ok(parsed) => std::borrow::Cow::Owned(parsed),
                            Err(err) => {
                                tracing::warn!(
                                    attempt,
                                    error = %err,
                                    "supervisor: service-url provider returned an unparseable \
                                     URL; falling back to the cached URL"
                                );
                                std::borrow::Cow::Borrowed(&reconnect_ctx.url)
                            }
                        }
                    }
                    None => std::borrow::Cow::Borrowed(&reconnect_ctx.url),
                };

            let resolver = reconnect_ctx.dns_resolver.as_deref();
            // Each reconnect dial inherits the `connect_timeout` chokepoint so a
            // hung re-dial is abandoned instead of stalling the supervisor loop
            // (ADR-0052). Snapshot per-iteration so a future dynamic config
            // update takes effect on the next attempt.
            let connect_timeout = shared.inner.lock().connect_timeout();
            match Transport::connect_with_resolver(
                &target_url,
                reconnect_ctx.tls_config.clone(),
                resolver,
                connect_timeout,
            )
            .await
            {
                Ok(t) => {
                    let (host, port) = target_url.socket_addr();
                    // ADR-0061: this is a TCP-connect, NOT a confirmed reconnect
                    // — behind a TCP-accepting proxy the dial succeeds while the
                    // backend (and hence the Pulsar handshake) is down. The
                    // TRUE reconnect-success info log fires AFTER the handshake
                    // completes (the `ProducerReady` / `SubscribeAcked` path);
                    // mislabelling a TCP accept as a reconnect would tell
                    // operators the broker is back when it is not.
                    tracing::info!(
                        attempt,
                        host = %host,
                        port,
                        "supervisor: TCP connected; handshaking"
                    );
                    break t;
                }
                Err(err) => {
                    let (host, port) = target_url.socket_addr();
                    tracing::warn!(
                        attempt,
                        host = %host,
                        port,
                        error = %err,
                        "supervisor: reconnect attempt failed; will retry"
                    );
                    // Loop and back off again.
                }
            }
        };

        // Got a new transport. Reset the state machine + kick off CONNECT. Stage 3: arm the
        // rebuild flag so the inner loop replays every still-open producer / consumer once the
        // new socket's handshake completes.
        {
            let mut conn = shared.inner.lock();
            // A user `close()` can land while the dial above is in flight: the
            // `is_user_closed()` gates before the dial cannot see it, and `reset()`
            // would snap `Closing` back to `Uninitialized` and drop the queued `Closed`
            // event, so the supervisor would rebuild every producer and consumer on the
            // fresh socket and `Client::close()` (which joins this task) would never
            // return. The check and the `reset()` share one lock acquisition, so a
            // `close()` either precedes both (and is honoured here) or follows `reset()`
            // and is handled by the inner loop like any in-session close. Dropping
            // `new_socket` on return closes the freshly dialled connection.
            if conn.is_user_closed() {
                return last_inner_result;
            }
            conn.reset();
            if let Err(err) = conn.begin_handshake() {
                // Should never happen — reset() snaps state back to Uninitialized — but if it
                // does, surface it.
                tracing::error!(error = %err, "supervisor: begin_handshake after reset failed");
                return Err(err.into());
            }
        }
        shared
            .pending_rebuild
            .store(true, std::sync::atomic::Ordering::SeqCst);
        #[cfg(feature = "scalable-topics")]
        notify_scalable_connection_replaced(&shared);
        notify_retry_generation_replaced(&shared);

        socket = new_socket;
        socket_alive_since = Instant::now();
        flush_after_write = transport_needs_flush(&socket);
        last_inner_result = driver_loop_inner(&shared, socket, flush_after_write).await;
    }
}

/// Whether the inner driver loop should issue an explicit `flush()` after
/// every `write_all`. Plaintext TCP doesn't need it — the kernel-buffered
/// `write_all` already pushes bytes to the socket and there's no user-space
/// buffer to drain. TLS does need it — `tokio_rustls::TlsStream::flush()` is
/// what actually emits the encrypted record onto the wire.
fn transport_needs_flush(transport: &Transport) -> bool {
    match transport {
        Transport::Plain(_) => false,
        Transport::Tls(_) => true,
    }
}

/// Write every byte of every segment to `stream`, advancing through
/// the segment list as the kernel reports progress (ADR-0040 wave 2).
///
/// Equivalent to `AsyncWriteExt::write_all` for a contiguous buffer,
/// but lets the kernel concatenate disjoint segments via `writev(2)` —
/// skipping the user-space memcpy that the legacy contiguous-coalesce
/// path performs at
/// `magnetar_proto::frame::encode_payload`'s `dst.extend_from_slice(payload)`.
///
/// Implementation notes:
///
/// - **Partial writes**. `AsyncWriteExt::write_vectored` returns the number of bytes the kernel
///   accepted from the *front* of the slice list; not necessarily all of them. We advance
///   per-segment offsets and re-issue `write_vectored` until every byte has been accepted.
/// - **WriteZero**. A successful `write_vectored` returning `0` when the IoSlice array is non-empty
///   is treated the same as `AsyncWriteExt::write_all` does — an `io::ErrorKind::WriteZero` so the
///   driver doesn't spin.
/// - **Vectored support detection**. We do not check `AsyncWrite::is_write_vectored`; the default
///   `poll_write_vectored` impl falls back to a single-buffer `poll_write` with the first non-empty
///   slice, which still makes progress (just without the syscall reduction). The fall-back loop is
///   correct on every `AsyncWrite + Unpin`.
#[cfg(test)]
async fn write_all_vectored<S>(stream: &mut S, segs: &[bytes::Bytes]) -> std::io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let mut offsets: Vec<usize> = vec![0; segs.len()];
    loop {
        let slices: Vec<IoSlice<'_>> = segs
            .iter()
            .zip(offsets.iter())
            .filter_map(|(seg, &off)| {
                let rest = &seg[off..];
                if rest.is_empty() {
                    None
                } else {
                    Some(IoSlice::new(rest))
                }
            })
            .collect();
        if slices.is_empty() {
            return Ok(());
        }
        let n = stream.write_vectored(&slices).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write_vectored returned 0 with non-empty IoSlice array",
            ));
        }
        let mut remaining = n;
        for (seg, off) in segs.iter().zip(offsets.iter_mut()) {
            let avail = seg.len().saturating_sub(*off);
            if avail == 0 {
                continue;
            }
            if remaining >= avail {
                *off = seg.len();
                remaining -= avail;
            } else {
                *off += remaining;
                remaining = 0;
                break;
            }
        }
        debug_assert_eq!(remaining, 0, "kernel reported more bytes than queued");
    }
}

struct PendingDriverWrite {
    segments: VecDeque<bytes::Bytes>,
    front_offset: usize,
}

impl PendingDriverWrite {
    fn new() -> Self {
        Self {
            segments: VecDeque::new(),
            front_offset: 0,
        }
    }

    #[cfg(test)]
    fn from_transmit(transmit: magnetar_proto::TransmitOwned) -> Self {
        let mut pending = Self::new();
        pending.push_transmit(transmit);
        pending
    }

    fn push_transmit(&mut self, transmit: magnetar_proto::TransmitOwned) {
        debug_assert!(
            self.is_empty(),
            "new transmit must only be pulled after the pending write queue drains"
        );
        match transmit {
            magnetar_proto::TransmitOwned::Contiguous(buf) => {
                if !buf.is_empty() {
                    self.segments.push_back(buf);
                }
            }
            magnetar_proto::TransmitOwned::Vectored(segs) => {
                self.segments
                    .extend(segs.into_iter().filter(|s| !s.is_empty()));
            }
        }
        self.front_offset = 0;
    }

    fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// Total unwritten bytes still queued — `warn!(pending_bytes = ...)`
    /// diagnostic field for a write-deadline expiry (ADR-0054, ADR-0083).
    fn remaining_len(&self) -> usize {
        self.segments
            .iter()
            .enumerate()
            .map(|(i, seg)| {
                if i == 0 {
                    seg.len().saturating_sub(self.front_offset)
                } else {
                    seg.len()
                }
            })
            .sum()
    }

    /// Cancellation-safety invariant (ADR-0083): once the write becomes a
    /// `select!` arm it can be dropped mid-poll on any iteration of this
    /// loop. Each inner step therefore issues exactly ONE single-poll
    /// [`AsyncWriteExt::write`] call and commits `self.front_offset`
    /// synchronously in the SAME poll that reported `Ready(n)`, before the
    /// next `.await` point is even reached. `write`'s contract makes this
    /// sound: `Poll::Pending` means nothing was consumed (nothing to
    /// commit), and `Poll::Ready(Ok(n))` means the kernel accepted exactly
    /// `n` bytes *right now*, in this synchronous stretch of code. Dropping
    /// the enclosing future between iterations therefore neither re-sends
    /// bytes the kernel already accepted (front_offset already moved past
    /// them) nor silently drops bytes that were never actually written
    /// (nothing is detached from `self.segments` ahead of the write the way
    /// the old `write_all`-per-slice loop could leave in flight). This
    /// replaced an earlier `stream.write_all(...).await?` call that only
    /// advanced `front_offset` after the ENTIRE slice landed — safe only
    /// because the write ran unconditionally ahead of the `select!` and was
    /// never itself cancelled; ADR-0083 changes that precondition.
    async fn write_budgeted<S>(&mut self, stream: &mut S, budget: usize) -> std::io::Result<usize>
    where
        S: AsyncWrite + Unpin,
    {
        let mut written = 0usize;
        let mut remaining = budget;
        while remaining > 0 {
            let Some(front) = self.segments.front() else {
                break;
            };
            let available = front.len().saturating_sub(self.front_offset);
            if available == 0 {
                let _ = self.segments.pop_front();
                self.front_offset = 0;
                continue;
            }
            let n_to_try = available.min(remaining);
            let n = stream
                .write(&front[self.front_offset..self.front_offset + n_to_try])
                .await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "driver write: write() returned 0 with a non-empty buffer",
                ));
            }
            // Commit BEFORE the next `.await` (the top of the next loop
            // iteration, or the caller regaining control at `Ok(written)`
            // below) — see the cancellation-safety note above.
            self.front_offset += n;
            written += n;
            remaining -= n;
            if self.front_offset == front.len() {
                let _ = self.segments.pop_front();
                self.front_offset = 0;
            }
        }
        Ok(written)
    }
}

/// The per-socket driver loop.
///
/// Implementation notes:
///
/// - **Lock discipline**: every interaction with `magnetar_proto::Connection` happens inside a
///   `parking_lot::Mutex::lock()` critical section. Critical sections are short — they never
///   `.await`.
/// - **Socket ownership**: `socket: S` is taken BY VALUE, as the moonpool engine's
///   `driver_loop_inner` takes its `Transport<P>`, so the transport is dropped (the connection
///   closed) the moment the loop returns, on every exit, not when the caller next replaces it. A
///   caller that wants to keep the socket passes `&mut socket` — `&mut S` is itself `AsyncRead +
///   AsyncWrite + Unpin` when `S` is — as the unit tests do.
/// - **Read/write split (ADR-0083)**: `socket` is split ONCE, right at loop entry, via
///   `tokio::io::split` — `S` is a single opaque `AsyncRead + AsyncWrite` value, so this needs no
///   restructuring the way the moonpool engine's `Transport` enum does (see
///   `crate::transport::Transport::into_split` there for why TLS needs a shared adapter on that
///   side and not this one — `tokio_rustls::TlsStream` is already a single opaque `AsyncRead +
///   AsyncWrite` value here, with no user-visible internal buffer this driver needs to share across
///   two borrows). `read_half` / `write_half` are held as separate local bindings across the whole
///   loop below, giving the write its own `select!` arm without a second `&mut socket` borrow.
/// - **Write path**: we drain outbound bytes from the state machine into an owned queue, then write
///   a bounded, cancel-safe, `operation_timeout`-bounded slice on its own `select!` arm (ADR-0083;
///   see [`write_one_budget`]). The unwritten tail stays in the driver and is flushed by later
///   iterations.
/// - **Read path**: we read directly into a `BytesMut` then hand its slice to the state machine.
///   The state machine handles framing — partial frames stay in its internal `inbound` buffer.
/// - **Timeout**: `Connection::poll_timeout` returns the next deadline if any. We `tokio::select!`
///   against `tokio::time::sleep_until(deadline)`. If no deadline is set, that arm is disabled.
pub(crate) async fn driver_loop_inner<S>(
    shared: &Arc<ConnectionShared>,
    socket: S,
    flush_after_write: bool,
) -> Result<(), ClientError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (mut read_half, mut write_half) = tokio::io::split(socket);
    let mut read_buf = BytesMut::with_capacity(READ_BUFFER_CAPACITY);
    let mut pending_write = PendingDriverWrite::new();
    let mut close_after_write = false;
    // A TCP redial may accept CONNECT without ever completing the protocol
    // handshake. Anchor one budget across reads, auth challenges and wakeups.
    let handshake_started_at = tokio::time::Instant::now().into_std();
    let mut handshake_deadline = {
        let conn = shared.inner.lock();
        (shared
            .pending_rebuild
            .load(std::sync::atomic::Ordering::SeqCst)
            && !conn.is_connected())
        .then(|| {
            magnetar_proto::time::deadline_with_clamp(
                handshake_started_at,
                conn.operation_timeout(),
            )
        })
    };
    // ADR-0083: the write's `operation_timeout` deadline, anchored to a
    // fixed `tokio::time::Instant` set the moment a logical write FIRST has
    // work and cleared once it fully drains — NOT recomputed fresh every
    // loop iteration. `select!`'s write arm is a per-iteration expression
    // (`write_one_budget(...)`), so a naive `tokio::time::timeout(operation_timeout,
    // ...)` inside it would silently re-arm a brand-new full budget every
    // time ANY other arm (read, waker, or an unrelated timer tick such as
    // the keepalive interval) wins a round and the outer `loop` restarts —
    // an in-flight stalled write would never actually accumulate 30s of
    // runtime-clock time toward its own deadline. Anchoring the deadline
    // instant here, outside the `select!`, closes that hole: the remaining
    // budget only ever shrinks across iterations, regardless of which arm
    // wins any given round. (Mirrors the moonpool engine's identical
    // `write_deadline` variable — see its driver loop for the fuller
    // rationale, discovered empirically while proving this fix out under
    // deterministic simulation.)
    let mut write_deadline: Option<tokio::time::Instant> = None;
    // Set while a TLS flush may be outstanding; see `write_one_budget`. Lives
    // outside the loop for the same reason `write_deadline` does — a
    // cancelled flush must survive into the next iteration to re-arm the arm.
    let mut flush_pending = false;

    loop {
        // Drain outbound bytes + check if the state machine wants us to terminate, and snapshot
        // `operation_timeout` (ADR-0083's write-deadline source — see `write_one_budget` below).
        // `poll_transmit` already calls `Connection::drain_producer_outbound`
        // internally to merge per-slot staged frames (queued by
        // `Producer::send` without taking the global lock — ADR-0038 Phase 3)
        // into the connection-wide outbound buffer before returning the byte
        // slice for the driver to flush.
        let (write_data, deadline, should_close, operation_timeout) = if pending_write.is_empty() {
            let mut conn = shared.inner.lock();
            // ADR-0040 wave 2: take the owned `TransmitOwned` so we can
            // drop the lock before awaiting on the socket. The contiguous
            // arm carries the same `Bytes` the legacy `poll_transmit`
            // returned (O(1) ownership transfer via `BytesMut::split()`);
            // the vectored arm carries the producer batch's
            // `[head, payload]` segment list — dispatched below via
            // `write_vectored` to skip the user-space coalesce memcpy.
            let out = conn.poll_transmit_owned();
            let dl = conn.poll_timeout();
            let closing = matches!(
                conn.state(),
                magnetar_proto::HandshakeState::Closing
                    | magnetar_proto::HandshakeState::Closed
                    | magnetar_proto::HandshakeState::Failed
            );
            if conn.is_connected() || closing {
                handshake_deadline = None;
            }
            (out, dl, closing, conn.operation_timeout())
        } else {
            let conn = shared.inner.lock();
            let dl = conn.poll_timeout();
            let closing = matches!(
                conn.state(),
                magnetar_proto::HandshakeState::Closing
                    | magnetar_proto::HandshakeState::Closed
                    | magnetar_proto::HandshakeState::Failed
            );
            if conn.is_connected() || closing {
                handshake_deadline = None;
            }
            (
                magnetar_proto::TransmitOwned::Contiguous(bytes::Bytes::new()),
                dl,
                closing,
                conn.operation_timeout(),
            )
        };
        // Check before select: ready reads or wakeups must not starve expiry.
        if handshake_deadline
            .is_some_and(|deadline| tokio::time::Instant::now().into_std() >= deadline)
        {
            shared.inner.lock().mark_disconnected();
            wake_close_waiters(shared);
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "connection handshake deadline exceeded",
            )
            .into());
        }
        let deadline = match (deadline, handshake_deadline) {
            (Some(protocol), Some(handshake)) => Some(protocol.min(handshake)),
            (protocol, handshake) => protocol.or(handshake),
        };
        close_after_write |= should_close;
        if pending_write.is_empty() {
            pending_write.push_transmit(write_data);
        }

        // Close-with-nothing-pending: the write `select!` arm below only fires when there is work
        // (`write_has_work`), so a close requested with an already-empty queue must be handled here
        // at the top rather than waiting for an arm that would never become ready.
        if pending_write.is_empty() && close_after_write {
            // Connection is winding down; give the peer a chance to see the EOF and exit.
            let _ = write_half.shutdown().await;
            return Ok(());
        }

        // `flush_pending` mirrors moonpool's `write_half.has_pending_ciphertext()`
        // term: a flush cancelled by another arm winning the round leaves
        // encrypted-but-unflushed records in the rustls session buffer with
        // `pending_write` already empty, and only this keeps the arm armed.
        let write_has_work = !pending_write.is_empty() || flush_pending;
        // Arm the deadline on the transition into "has work"; leave it
        // untouched while work continues across iterations; clear it once
        // drained so the NEXT logical write gets a fresh full budget.
        write_deadline = if write_has_work {
            Some(write_deadline.unwrap_or_else(|| tokio::time::Instant::now() + operation_timeout))
        } else {
            None
        };

        // Park until something interesting happens.
        let sleep = match deadline {
            Some(t) => {
                let now = Instant::now();
                let dur = t.saturating_duration_since(now);
                Some(tokio::time::sleep(dur))
            }
            None => None,
        };

        tokio::select! {
            // ADR-0083 (amends ADR-0070). Issue #303's read-fairness fix
            // reordered the read arm ahead of the `driver_waker` arm but
            // relied on the write happening UNCONDITIONALLY at the top of
            // every iteration to keep the outbound path live — issue #370
            // showed that premise is exactly what lets a stalled write
            // (a peer that stops draining) starve read, waker AND timer
            // alike, since the write never reached the `select!` at all. The
            // fix: the write is now its own arm, THIRD in order (after read
            // and the waker, before the timer) and gated by `write_has_work`
            // so it is not even polled when there's nothing to send. Two
            // bounds keep it from re-introducing starvation in the other
            // direction: `DRIVER_WRITE_BUDGET_BYTES` caps how much one arm
            // win writes before yielding back to read, and
            // `operation_timeout` caps how long a single win may block on a
            // peer that never drains — `write_one_budget` maps that timeout
            // to an I/O error routed through the same `mark_disconnected()`
            // path every other write failure already takes, so the
            // supervisor redials instead of the connection wedging as
            // still-connected forever.
            //
            // `biased;` is retained — required for the moonpool engine's
            // bit-for-bit reproducibility (a non-biased `select!` would pick
            // arms via an uncontrolled thread-local RNG, ADR-0024
            // determinism constraint) — and the read arm STAYS FIRST:
            // `Producer::send` pulses `driver_waker.notify_one()` on every
            // call, so under sustained publish load a waker permit is
            // almost always pending on loop entry; polling read before the
            // waker arm is still what keeps already-arrived
            // `CommandSendReceipt` bytes from being deferred behind that
            // permit (issue #303). The read arm is cancel-safe: bytes land
            // in the persistent `read_buf` and are only consumed via
            // `split()` AFTER this arm wins, so losing a race here drops
            // nothing.
            biased;

            // Inbound bytes (polled first for receipt fairness — see above).
            r = read_half.read_buf(&mut read_buf) => {
                let n = match r {
                    Ok(n) => n,
                    Err(err) => {
                        shared.inner.lock().mark_disconnected();
                        // Wake anything parked on a per-client buffer: those only re-check
                        // `is_closed()` when an event arrives, so a dead connection would park
                        // them forever.
                        wake_close_waiters(shared);
                        return Err(err.into());
                    }
                };
                if n == 0 {
                    // Peer closed cleanly. Mark the state machine as disconnected so user
                    // futures see is_connected() flip and the disconnect timestamp records.
                    // State-consistency postcondition (asserted on the *same* guard — no
                    // re-lock, so no race with concurrent user futures; ADR-0038): once
                    // `mark_disconnected()` runs the connection must report
                    // `!is_connected()` (state snaps to `Failed`, or stays `Closing` / `Closed`
                    // after a user close, ADR-0134). A regression that left it `Connected`
                    // would leak a dead socket into user-facing `is_connected()`.
                    {
                        let mut conn = shared.inner.lock();
                        conn.mark_disconnected();
                        // Wake anything parked on a per-client buffer: those only re-check
                        // `is_closed()` when an event arrives, so a dead connection would park
                        // them forever.
                        wake_close_waiters(shared);
                        debug_assert!(
                            !conn.is_connected(),
                            "mark_disconnected() must clear is_connected() (ADR-0038)"
                        );
                    }
                    return Err(ClientError::PeerClosed);
                }
                // ADR-0040 wave 3 (read-path ownership pass-through):
                // hand the freshly-read `BytesMut` chunk to the state
                // machine via `handle_bytes_owned`. When the proto's
                // internal `inbound` buffer is empty (the common case
                // after a full-frame decode), the chunk is *swapped*
                // into place with zero memcpy. Mid-frame fall-back
                // re-uses the legacy `extend_from_slice` path.
                //
                // `split()` does NOT leave `read_buf` with a fresh allocation: it is an O(1)
                // split of the SAME block, `chunk` taking the `n` bytes just read and
                // `read_buf` keeping the block's unused tail as its spare capacity, so the
                // next read lands in that tail. Once the tail is used up, the next
                // `read_buf()` reserves more room, which may allocate a new block (sized from
                // the original `READ_BUFFER_CAPACITY` hint): `BytesMut::reserve` reclaims the
                // same allocation in place when every earlier slice of the block is already
                // gone, and allocates only while some slice still holds it. A block is freed
                // only once every slice cut from it is gone. Decoded frames, and so a delivered message's payload
                // `Bytes`, are zero-copy slices of `chunk` (or, on the mid-frame fall-back,
                // of the proto's reallocated `inbound`), so a message that is kept alive
                // keeps its whole block alive (issue #942). ADR-0159 stopped the connection
                // itself from keeping such clones in its event queue; a message the
                // application holds still pins its block.
                let chunk = read_buf.split();
                // Read-buffer postcondition: `read_buf` is drained via `split()` on every
                // inbound-arm iteration and never appended to elsewhere, so it is empty when
                // `read_buf()` runs — the freshly split chunk therefore carries exactly the
                // `n` bytes just read. A mismatch would mean stale bytes leaked across loop
                // iterations into the byte stream fed to `handle_bytes_owned`.
                debug_assert_eq!(
                    chunk.len(),
                    n,
                    "read chunk length must equal the byte count just read"
                );
                let now = Instant::now();
                // ADR-0038: the `shared.inner` guard returned by `lock()` is a
                // *temporary* in the `if let` scrutinee, which lives until the
                // end of the consequent block. Re-locking `shared.inner` inside
                // the error branch would re-enter the non-reentrant
                // `parking_lot::Mutex` and self-deadlock the driver task. Bind
                // the result to a `let` first: the guard drops at the `;`,
                // before the branch body takes the lock again. (Latent twin of
                // the moonpool-engine deadlock surfaced by sim_chaos
                // swizzle-clog seeds 0x56201ccaba82dbc1 / 0xdc638c565234d23f.)
                let handle_result = shared.inner.lock().handle_bytes_owned(now, chunk);
                if let Err(err) = handle_result {
                    shared.inner.lock().mark_disconnected();
                    // Wake anything parked on a per-client buffer: those only re-check
                    // `is_closed()` when an event arrives, so a dead connection would park
                    // them forever.
                    wake_close_waiters(shared);
                    return Err(err.into());
                }
                // Supervisor Stage 3: once the new session's handshake completes, replay every
                // still-open producer + consumer so user-facing handles survive the reconnect
                // transparently. The compare-exchange ensures the rebuild fires exactly once
                // per reconnect even if `handle_bytes` is called multiple times in quick
                // succession.
                if shared
                    .pending_rebuild
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let connected = shared.inner.lock().is_connected();
                    if connected
                        && shared
                            .pending_rebuild
                            .compare_exchange(
                                true,
                                false,
                                std::sync::atomic::Ordering::SeqCst,
                                std::sync::atomic::Ordering::SeqCst,
                            )
                            .is_ok()
                    {
                        // ADR-0061: the handshake on the new socket has now
                        // completed (`is_connected()` is true and the
                        // once-per-reconnect compare-exchange won) — this, NOT
                        // the earlier TCP-connect log, is the TRUE
                        // reconnect-success signal operators rely on. It fires
                        // even when there are no handles to replay
                        // (`producers = 0, consumers = 0`), so a TCP accept
                        // behind a down backend (handshake never completes) never
                        // reaches here and is never mislabelled as a reconnect.
                        let (n_p, n_c) = {
                            let mut conn = shared.inner.lock();
                            let producers = conn.rebuild_producers();
                            let consumers = conn.rebuild_consumers();
                            (producers.len(), consumers.len())
                        };
                        notify_retry_generation_replaced(shared);
                        tracing::info!(
                            producers = n_p,
                            consumers = n_c,
                            "supervisor: reconnected to broker; handshake complete, replayed \
                             producer + consumer state"
                        );
                        // Wake the next loop iteration so `poll_transmit` flushes the
                        // re-emitted `CommandProducer` / `CommandSubscribe` / `CommandFlow`
                        // frames onto the new socket.
                        shared.driver_waker.notify_one();
                    }
                }
                // After handling bytes, drain only the driver-actionable subset of
                // semantic events (AuthChallenge / TopicListChanged / TopicMigrated).
                // Per-future Wakers registered via [`Connection::register_waker`] are
                // already woken inline by the sans-io layer; event-stream-watching
                // futures (`EventWaitFut` for ProducerReady / SubscribeAcked) get
                // pulsed via the dedicated event waker below so they re-poll and
                // observe the freshly-pushed event without competing with the
                // driver for outbound-work permits.
                drain_driver_events_or_disconnect(shared)?;
                shared.event_waker.notify_waiters();
                shared.driver_waker.notify_waiters();
            }

            // Driver wake-up from user-facing futures (e.g. a freshly-enqueued
            // send). Polled AFTER the inbound arm (see the read-fairness note at
            // the top of this `select!`): when both are ready the socket is
            // drained first so receipts are not deferred; the enqueued frames
            // are picked up by the write arm below (or, if this iteration's
            // `write_has_work` snapshot predates the send, the very next
            // iteration's).
            () = shared.driver_waker.notified() => {
                // Loop: the next iteration's `poll_transmit_owned` will drain
                // whatever the future enqueued.
            }

            // Bounded, cancellation-safe write (ADR-0083) — third in order,
            // gated by `write_has_work` so it is skipped entirely when there
            // is nothing to send. See the `biased;` comment above for why
            // this is safe against both read-starvation (issue #303) and
            // write-starvation (issue #370).
            write_result = write_one_budget(
                &mut pending_write,
                &mut write_half,
                flush_after_write,
                &mut flush_pending,
                // `write_deadline` is `Some` whenever `write_has_work` is —
                // see where it's armed above.
                write_deadline
                    .unwrap_or_else(|| tokio::time::Instant::now() + operation_timeout),
            ), if write_has_work => {
                match write_result {
                    Ok(()) => {
                        if pending_write.is_empty() && close_after_write {
                            let _ = write_half.shutdown().await;
                            return Ok(());
                        }
                    }
                    Err(err) => {
                        shared.inner.lock().mark_disconnected();
                        // Wake anything parked on a per-client buffer: those only re-check
                        // `is_closed()` when an event arrives, so a dead connection would park
                        // them forever.
                        wake_close_waiters(shared);
                        return Err(err.into());
                    }
                }
            }

            // Timer fired.
            () = async {
                match sleep {
                    Some(s) => s.await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                shared.inner.lock().handle_timeout(Instant::now());
                // Issues #887 and #936: the proto sweep raises driver-actionable work from a
                // timer tick — a `DriverRetry::Producer` for a `CommandProducer`, or a
                // `DriverRetry::Consumer` for a re-attach `CommandSubscribe`, that reached its
                // `operation_timeout` — so the tick drains the same subset the inbound arm
                // does. Until ADR-0125 every retry was raised by a decoded `CommandError`,
                // which always arrived through that arm; leaving the drain out here parks the
                // expiry's retry leg until the next inbound frame, a whole keepalive interval
                // away on the silent broker that caused it.
                drain_driver_events_or_disconnect(shared)?;
                shared.event_waker.notify_waiters();
            }
        }
    }
}

/// Run ONE bounded batch of [`PendingDriverWrite::write_budgeted`] (capped at
/// [`DRIVER_WRITE_BUDGET_BYTES`]) plus an optional trailing flush, itself
/// bounded by `deadline` — a FIXED `tokio::time::Instant` computed once by
/// the caller when a logical write first has work (ADR-0083), not a fresh
/// `operation_timeout` duration re-armed on every call: the caller
/// (`driver_loop_inner`) reconstructs this future's expression fresh on
/// every `select!` round, so timing out off a relative duration here would
/// silently reset to a full budget any time an unrelated arm (read, waker,
/// or another timer tick) won a round while the write was mid-stall.
/// `Connection::operation_timeout()` — NOT `keepalive_interval` — is the
/// deadline source: `keepalive_interval` only detects read-side silence (a
/// peer that keeps ACKing pings while refusing to drain our writes would
/// never trip it).
///
/// `flush_pending` is the tokio analogue of moonpool's
/// [`TransportWriteHalf::has_pending_ciphertext`]: the caller folds it into
/// `write_has_work` so a CANCELLED flush re-arms this arm. It is required
/// because `tokio_rustls` returns `Poll::Ready(Ok(n))` when its
/// `would_block` flag is set (`tokio-rustls/src/common/mod.rs`, the
/// `(n, true) => Poll::Ready(Ok(n))` arm) — bytes are accepted into the
/// rustls session buffer while the socket write blocks, so `write_budgeted`
/// can drain `pending_write` to empty with encrypted records still unflushed.
/// Without the flag, `write_has_work` would be `false`, the arm would be
/// gated off, and nothing would re-poll the flush (nor would the stall be
/// charged against `write_deadline`, which is cleared on the same branch).
/// The flag is set BEFORE `write_budgeted`, not just before the flush:
/// cancelling mid-`write_budgeted` can already have handed bytes to rustls
/// and advanced `front_offset` past them. The cost of being conservative is
/// one extra no-op flush per round on a TLS connection.
async fn write_one_budget<S>(
    pending_write: &mut PendingDriverWrite,
    write_half: &mut tokio::io::WriteHalf<S>,
    flush_after_write: bool,
    flush_pending: &mut bool,
    deadline: tokio::time::Instant,
) -> std::io::Result<()>
where
    S: AsyncWrite,
{
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let outcome = tokio::time::timeout_at(deadline, async {
        // Set before the first `.await`, so every cancellation point below
        // leaves the flag set for the caller to re-arm on.
        if flush_after_write {
            *flush_pending = true;
        }
        let bytes = pending_write
            .write_budgeted(write_half, DRIVER_WRITE_BUDGET_BYTES)
            .await?;
        tracing::trace!(bytes, "writing outbound bytes");
        if flush_after_write {
            write_half.flush().await?;
            *flush_pending = false;
        }
        Ok::<(), std::io::Error>(())
    })
    .await;
    match outcome {
        Ok(inner) => inner,
        Err(_elapsed) => {
            let pending_bytes = pending_write.remaining_len();
            tracing::warn!(
                deadline_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX),
                pending_bytes,
                "driver write deadline exceeded"
            );
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "driver write deadline exceeded",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    //! ADR-0040 wave 2 — `driver::write_all_vectored` over a real
    //! `tokio::net::TcpStream`. 1:1 mirror of
    //! `magnetar-runtime-moonpool/src/transport.rs`'s `write_all_vectored`
    //! Plain-arm tests (ADR-0024 layer (b) + the strict runtime-test-parity
    //! count). The tokio engine writes byte-identical output to the moonpool
    //! engine; real TCP coalesces, so these assert the *reassembled stream*
    //! rather than per-segment delivery boundaries (which only the sim
    //! `SimTcpStream` preserves).

    use std::future::Future as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Poll, Wake, Waker};
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use magnetar_proto::types::CompressionKind;
    use magnetar_proto::{
        ConnectionConfig, CreateProducerRequest, OpOutcome, OperationRetryConfig, PendingOpKey,
        SubscribeRequest, decode_one, encode_command, pb,
    };
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    use super::{
        DRIVER_WRITE_BUDGET_BYTES, PendingDriverWrite, RetryRequest, lookup_then,
        notify_retry_generation_replaced, spawn_retry_leg, terminalize_retry_request,
        write_all_vectored, write_one_budget,
    };
    use crate::ConnectionShared;
    use crate::producer::Producer;

    /// A retry leg whose request stopped being current by the time it re-issues (issue #935,
    /// ADR-0157) emits no `CommandProducer` / `CommandSubscribe` and leaves no driver wake-up
    /// behind. 1:1 with the moonpool engine's twin.
    #[test]
    fn stale_reissue_in_place_emits_nothing_and_leaves_the_driver_idle() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        super::reissue_in_place(
            &shared,
            RetryRequest::Producer(
                magnetar_proto::ProducerHandle(7),
                magnetar_proto::RequestId(9),
            ),
        );
        super::reissue_in_place(
            &shared,
            RetryRequest::Consumer(
                magnetar_proto::ConsumerHandle(7),
                magnetar_proto::RequestId(9),
            ),
        );
        assert!(shared.inner.lock().poll_transmit().is_empty());
        let mut wake = std::pin::pin!(shared.driver_waker.notified());
        let mut cx = std::task::Context::from_waker(Waker::noop());
        assert!(
            wake.as_mut().poll(&mut cx).is_pending(),
            "a stale re-issue must not wake the driver"
        );
    }

    #[test]
    fn permanent_reattachment_errors_wake_established_operation_waiters() {
        struct CountingWake(AtomicUsize);
        impl Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let shared = ConnectionShared::new(ConnectionConfig::default());
        let mut conn = shared.inner.lock();
        conn.begin_handshake().expect("handshake");
        let connected = pb::BaseCommand {
            r#type: pb::base_command::Type::Connected as i32,
            connected: Some(pb::CommandConnected {
                server_version: "magnetar-test".to_owned(),
                protocol_version: Some(21),
                max_message_size: Some(5 * 1024 * 1024),
                feature_flags: Some(pb::FeatureFlags::default()),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &connected).expect("encode CommandConnected");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("complete handshake");
        while conn.poll_event().is_some() {}

        let producer_request_id = conn.peek_next_request_id_for_test();
        let producer = conn.create_producer(CreateProducerRequest {
            topic: "persistent://public/default/permanent-reattach-producer".to_owned(),
            ..Default::default()
        });
        let producer_success = pb::BaseCommand {
            r#type: pb::base_command::Type::ProducerSuccess as i32,
            producer_success: Some(pb::CommandProducerSuccess {
                request_id: producer_request_id,
                producer_name: "producer".to_owned(),
                last_sequence_id: Some(-1),
                producer_ready: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &producer_success).expect("encode ProducerSuccess");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("establish producer");
        while conn.poll_event().is_some() {}

        let consumer_request_id = conn.peek_next_request_id_for_test();
        let consumer = conn.subscribe(SubscribeRequest {
            topic: "persistent://public/default/permanent-reattach-consumer".to_owned(),
            subscription: "permanent-reattach".to_owned(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            ..Default::default()
        });
        let subscribe_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: consumer_request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &subscribe_success).expect("encode CommandSuccess");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("establish consumer");
        while conn.poll_event().is_some() {}

        let snapshot_sequence_id = conn
            .send(
                producer,
                magnetar_proto::producer::OutgoingMessage {
                    payload: Bytes::from_static(b"before-reset"),
                    metadata: pb::MessageMetadata::default(),
                    uncompressed_size: 12,
                    num_messages: 1,
                    txn_id: None,
                    source_message_id: None,
                },
                0,
                Instant::now(),
            )
            .expect("queue send before reset");
        let reset_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
        let reset_waker: Waker = Arc::clone(&reset_counter).into();
        conn.register_waker(
            PendingOpKey::Send(producer, snapshot_sequence_id),
            reset_waker,
        );
        conn.reset();
        assert_eq!(reset_counter.0.load(Ordering::SeqCst), 1);
        let snapshot_terminal_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
        let snapshot_terminal_waker: Waker = Arc::clone(&snapshot_terminal_counter).into();
        conn.register_waker(
            PendingOpKey::Send(producer, snapshot_sequence_id),
            snapshot_terminal_waker,
        );
        conn.begin_handshake().expect("re-handshake");
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &connected).expect("encode CommandConnected");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("complete reconnect handshake");
        while conn.poll_event().is_some() {}
        let producer_retry = conn.rebuild_producers()[0];
        let consumer_retry = conn.rebuild_consumers()[0];

        let sequence_id = conn
            .send(
                producer,
                magnetar_proto::producer::OutgoingMessage {
                    payload: Bytes::from_static(b"pending"),
                    metadata: pb::MessageMetadata::default(),
                    uncompressed_size: 7,
                    num_messages: 1,
                    txn_id: None,
                    source_message_id: None,
                },
                0,
                Instant::now(),
            )
            .expect("queue send during producer reattachment");
        let send_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
        let send_waker: Waker = Arc::clone(&send_counter).into();
        conn.register_waker(PendingOpKey::Send(producer, sequence_id), send_waker);
        let receive_counter = Arc::new(CountingWake(AtomicUsize::new(0)));
        let receive_waker: Waker = Arc::clone(&receive_counter).into();
        conn.register_consumer_receive_waker(consumer, receive_waker)
            .expect("register receive waker during consumer reattachment");

        for request_id in [producer_retry, consumer_retry] {
            let error = pb::BaseCommand {
                r#type: pb::base_command::Type::Error as i32,
                error: Some(pb::CommandError {
                    request_id: request_id.0,
                    error: pb::ServerError::TopicNotFound as i32,
                    message: "topic was deleted".to_owned(),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &error).expect("encode CommandError");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("handle terminal reattachment error");
        }

        assert_eq!(send_counter.0.load(Ordering::SeqCst), 1);
        assert!(matches!(
            conn.take_outcome(PendingOpKey::Send(producer, sequence_id)),
            Some(OpOutcome::Terminal { .. })
        ));
        assert_eq!(snapshot_terminal_counter.0.load(Ordering::SeqCst), 1);
        assert!(matches!(
            conn.take_outcome(PendingOpKey::Send(producer, snapshot_sequence_id)),
            Some(OpOutcome::Terminal { .. })
        ));
        assert_eq!(receive_counter.0.load(Ordering::SeqCst), 1);
        assert!(conn.consumer(consumer).is_some());
        assert!(conn.consumer_handle_is_terminal(consumer));
    }

    /// Issue #370 / ADR-0083 / follow-up 15 regression test. A logical write's
    /// deadline must survive cancellation of its `select!` future. The double
    /// reports every write poll and then remains pending forever. After the
    /// first poll, the test advances to one second before the original
    /// deadline and wakes the higher-priority driver-waker arm, forcing the
    /// write future to be dropped and reconstructed. It then observes the
    /// second write poll and advances past the original deadline, then awaits
    /// the driver under an absolute guard strictly before a fresh timeout
    /// started at reconstruction. The driver must report `TimedOut` and
    /// disconnect before that guard.
    #[tokio::test(start_paused = true)]
    async fn stalled_write_is_bounded_by_operation_timeout() {
        struct WritePollState {
            count: AtomicUsize,
            notified: tokio::sync::Notify,
        }

        struct PendingForeverStream {
            write_polls: Arc<WritePollState>,
        }

        impl AsyncRead for PendingForeverStream {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                // No inbound traffic can win ahead of the write arm.
                Poll::Pending
            }
        }

        impl AsyncWrite for PendingForeverStream {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                let write_polls = &self.get_mut().write_polls;
                write_polls.count.fetch_add(1, Ordering::SeqCst);
                write_polls.notified.notify_one();
                // Deliberately never registers `_cx.waker()` — models a
                // send-buffer-full peer whose readiness is driven only by
                // the peer eventually draining, which never happens here.
                Poll::Pending
            }

            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let operation_timeout = Duration::from_secs(30);
        let config = ConnectionConfig {
            operation_timeout,
            ..Default::default()
        };
        let shared = ConnectionShared::new(config);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            while conn.poll_event().is_some() {}

            let producer_request_id = conn.peek_next_request_id_for_test();
            let producer = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/stalled-write-370".to_owned(),
                ..Default::default()
            });
            let producer_success = pb::BaseCommand {
                r#type: pb::base_command::Type::ProducerSuccess as i32,
                producer_success: Some(pb::CommandProducerSuccess {
                    request_id: producer_request_id,
                    producer_name: "producer".to_owned(),
                    last_sequence_id: Some(-1),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &producer_success).expect("encode ProducerSuccess");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish producer");
            while conn.poll_event().is_some() {}

            // Enqueue a transmit so the first select iteration polls the
            // doomed write.
            conn.send(
                producer,
                magnetar_proto::producer::OutgoingMessage {
                    payload: Bytes::from_static(b"stalled"),
                    metadata: pb::MessageMetadata::default(),
                    uncompressed_size: 7,
                    num_messages: 1,
                    txn_id: None,
                    source_message_id: None,
                },
                0,
                Instant::now(),
            )
            .expect("queue send");
        }

        assert!(shared.inner.lock().is_connected(), "must start connected");

        let write_polls = Arc::new(WritePollState {
            count: AtomicUsize::new(0),
            notified: tokio::sync::Notify::new(),
        });
        let original_deadline = tokio::time::Instant::now() + operation_timeout;
        let loop_shared = shared.clone();
        let socket_write_polls = write_polls.clone();
        let handle: JoinHandle<Result<(), super::ClientError>> = tokio::spawn(async move {
            let mut socket = PendingForeverStream {
                write_polls: socket_write_polls,
            };
            super::driver_loop_inner(&loop_shared, &mut socket, false).await
        });

        // The 90-second timeout remains only a harness margin around the
        // deterministic virtual-time choreography below.
        let outcome = tokio::time::timeout(Duration::from_secs(90), async {
            while write_polls.count.load(Ordering::SeqCst) < 1 {
                write_polls.notified.notified().await;
            }

            tokio::time::advance(
                operation_timeout
                    .checked_sub(Duration::from_secs(1))
                    .expect("operation timeout must exceed one second"),
            )
            .await;
            assert!(tokio::time::Instant::now() < original_deadline);

            // The driver-waker arm precedes the write arm in the biased
            // select, so this drops the first pending write future.
            shared.driver_waker.notify_one();
            while write_polls.count.load(Ordering::SeqCst) < 2 {
                write_polls.notified.notified().await;
            }
            let reconstructed_at = tokio::time::Instant::now();
            let fresh_deadline = reconstructed_at + operation_timeout;
            let guard_deadline = fresh_deadline
                .checked_sub(Duration::from_secs(1))
                .expect("fresh deadline must exceed the guard margin");
            assert!(guard_deadline < fresh_deadline);

            tokio::time::advance(Duration::from_secs(2)).await;
            let now = tokio::time::Instant::now();
            assert!(now > original_deadline);
            assert!(
                now < guard_deadline,
                "the absolute guard must remain ahead of now and strictly before the fresh \
                 reconstructed deadline"
            );
            tokio::time::timeout_at(guard_deadline, handle)
                .await
                .expect(
                    "the stalled write must expire at its original absolute deadline, not a fresh \
                 timeout armed when the select arm was reconstructed",
                )
        })
        .await;

        let join_result = outcome.expect(
            "issue #370 / ADR-0083: driver_loop_inner must resolve within one \
             operation_timeout window of a permanently-parked write instead of \
             hanging past the harness's 90s safety margin",
        );
        let loop_result = join_result.expect("driver task must not panic");
        match loop_result {
            Err(super::ClientError::Io(err)) => assert_eq!(
                err.kind(),
                std::io::ErrorKind::TimedOut,
                "the logical write deadline must surface as TimedOut"
            ),
            other => panic!("a stalled logical write must return Io(TimedOut), got {other:?}"),
        }
        assert!(
            !shared.inner.lock().is_connected(),
            "the write-deadline error must route through the same \
             mark_disconnected() branch every other write error takes, so \
             is_connected() flips false instead of leaking a dead connection \
             as still-connected"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_established_handle_cancels_blackholed_retry_lookup() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, slot, request_id) = {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            let request_id = magnetar_proto::RequestId(conn.peek_next_request_id_for_test());
            let handle = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/blackholed-retry-drop".to_owned(),
                ..Default::default()
            });
            let slot = conn.producer(handle).expect("producer slot").clone();
            (handle, slot, request_id)
        };
        let producer =
            Producer::assemble(shared.clone(), handle, slot, CompressionKind::None, None);
        let mut lookup = Box::pin(lookup_then(
            &shared,
            "persistent://public/default/blackholed-retry-drop",
            RetryRequest::Producer(handle, request_id),
        ));
        std::future::poll_fn(|cx| {
            assert!(lookup.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        drop(producer);

        let completed = tokio::time::timeout(Duration::from_millis(100), lookup)
            .await
            .expect("dropping the handle must wake the blackholed lookup");
        assert!(!completed, "a closed handle must cancel its retry lookup");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_established_handle_cancels_initial_retry_backoff() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, slot, failed_request_id) = {
            let mut conn = shared.inner.lock();
            conn.set_operation_retry_config(OperationRetryConfig {
                initial_backoff: Duration::from_secs(30),
                max_backoff: Duration::from_secs(30),
                max_retries: Some(1),
            });
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            let producer_request_id = conn.peek_next_request_id_for_test();
            let handle = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/retry-backoff-drop".to_owned(),
                ..Default::default()
            });
            let slot = conn.producer(handle).expect("producer slot").clone();
            let producer_success = pb::BaseCommand {
                r#type: pb::base_command::Type::ProducerSuccess as i32,
                producer_success: Some(pb::CommandProducerSuccess {
                    request_id: producer_request_id,
                    producer_name: "producer".to_owned(),
                    last_sequence_id: Some(-1),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &producer_success).expect("encode ProducerSuccess");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish producer");
            while conn.poll_event().is_some() {}
            conn.reset();
            conn.begin_handshake().expect("restart handshake");
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete reconnect handshake");
            while conn.poll_event().is_some() {}
            let failed_request_id = conn.rebuild_producers()[0];
            let transient_error = pb::BaseCommand {
                r#type: pb::base_command::Type::Error as i32,
                error: Some(pb::CommandError {
                    request_id: failed_request_id.0,
                    error: pb::ServerError::ProducerBusy as i32,
                    message: "retry later".to_owned(),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &transient_error).expect("encode transient error");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("schedule established retry");
            (handle, slot, failed_request_id)
        };
        let producer =
            Producer::assemble(shared.clone(), handle, slot, CompressionKind::None, None);
        let weak = Arc::downgrade(&shared);
        let delay = shared
            .inner
            .lock()
            .reattach_delay(RetryRequest::Producer(handle, failed_request_id).target());
        spawn_retry_leg(
            &shared,
            RetryRequest::Producer(handle, failed_request_id),
            delay,
        );

        drop(producer);
        drop(shared);

        tokio::time::timeout(Duration::from_millis(100), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the handle must cancel the initial retry backoff");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn retry_lookup_does_not_emit_before_reconnect_handshake_completes() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            let request_id = magnetar_proto::RequestId(conn.peek_next_request_id_for_test());
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/retry-before-reconnect-handshake".to_owned(),
                subscription: "retry-before-reconnect-handshake".to_owned(),
                ..Default::default()
            });
            conn.reset();
            conn.begin_handshake().expect("restart handshake");
            (handle, request_id)
        };

        let completed = tokio::time::timeout(
            Duration::from_millis(100),
            lookup_then(
                &shared,
                "persistent://public/default/retry-before-reconnect-handshake",
                RetryRequest::Consumer(handle, request_id),
            ),
        )
        .await
        .expect("a pre-handshake retry lookup must cancel instead of parking");
        assert!(!completed);

        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            assert_ne!(
                frame.command.r#type,
                pb::base_command::Type::Lookup as i32,
                "no data-plane lookup may precede CommandConnected"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn superseding_consumer_generation_cancels_blackholed_retry_lookup() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            let request_id = magnetar_proto::RequestId(conn.peek_next_request_id_for_test());
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/superseded-blackholed-retry".to_owned(),
                subscription: "superseded-blackholed-retry".to_owned(),
                ..Default::default()
            });
            (handle, request_id)
        };
        let lookup_request_id =
            magnetar_proto::RequestId(shared.inner.lock().peek_next_request_id_for_test());
        let mut lookup = Box::pin(lookup_then(
            &shared,
            "persistent://public/default/superseded-blackholed-retry",
            RetryRequest::Consumer(handle, request_id),
        ));
        std::future::poll_fn(|cx| {
            assert!(lookup.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(
            shared
                .inner
                .lock()
                .has_pending_request_for_test(lookup_request_id)
        );

        shared
            .inner
            .lock()
            .resubscribe_consumer_after_seek(handle)
            .expect("replacement subscribe generation");
        notify_retry_generation_replaced(&shared);

        let completed = tokio::time::timeout(Duration::from_millis(100), lookup)
            .await
            .expect("generation replacement must wake the blackholed lookup");
        assert!(!completed);
        assert!(
            !shared
                .inner
                .lock()
                .has_pending_request_for_test(lookup_request_id),
            "cancelled retry lookup must unregister its pending request"
        );
    }

    #[test]
    fn superseded_consumer_retry_lookup_cannot_terminalize_current_generation() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, superseded_request_id, current_request_id) = {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");

            let initial_request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/superseded-retry-lookup".to_owned(),
                subscription: "superseded-retry-lookup".to_owned(),
                ..Default::default()
            });
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id: initial_request_id,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode initial success");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish consumer");

            let superseded_request_id = conn
                .resubscribe_consumer_after_seek(handle)
                .expect("superseded subscribe generation");
            let current_request_id = conn
                .resubscribe_consumer_after_seek(handle)
                .expect("current subscribe generation");
            (handle, superseded_request_id, current_request_id)
        };

        terminalize_retry_request(
            &shared,
            RetryRequest::Consumer(handle, superseded_request_id),
            pb::ServerError::AuthorizationError as i32,
            "stale retry lookup denied",
        );

        let mut conn = shared.inner.lock();
        assert!(
            !conn.consumer_handle_is_terminal(handle),
            "a terminal lookup from the superseded retry must not kill the current generation"
        );
        assert!(
            conn.retry_consumer_subscribe_if_current(handle, current_request_id)
                .is_some(),
            "the current generation must remain retryable"
        );
    }

    #[test]
    fn superseded_producer_retry_lookup_cannot_terminalize_current_generation() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, superseded_request_id, current_request_id) = {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/superseded-producer-retry".to_owned(),
                ..Default::default()
            });
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::ProducerSuccess as i32,
                producer_success: Some(pb::CommandProducerSuccess {
                    request_id,
                    producer_name: "producer".to_owned(),
                    last_sequence_id: Some(-1),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode ProducerSuccess");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish producer");
            let superseded_request_id = conn
                .rebuild_producers()
                .into_iter()
                .next()
                .expect("superseded producer generation");
            let current_request_id = conn
                .rebuild_producers()
                .into_iter()
                .next()
                .expect("current producer generation");
            (handle, superseded_request_id, current_request_id)
        };

        terminalize_retry_request(
            &shared,
            RetryRequest::Producer(handle, superseded_request_id),
            pb::ServerError::AuthorizationError as i32,
            "stale producer retry lookup denied",
        );

        let mut conn = shared.inner.lock();
        assert!(
            !conn.producer_is_closed(handle),
            "a terminal lookup from the superseded retry must not kill the current producer generation"
        );
        assert!(
            conn.retry_producer_open_if_current(handle, current_request_id)
                .is_some(),
            "the current producer generation must remain retryable"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn superseding_producer_generation_cancels_blackholed_retry_lookup() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("begin handshake");
            let connected = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &connected).expect("encode CommandConnected");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete handshake");
            let request_id = magnetar_proto::RequestId(conn.peek_next_request_id_for_test());
            let handle = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/superseded-producer-blackhole".to_owned(),
                ..Default::default()
            });
            (handle, request_id)
        };
        let lookup_request_id =
            magnetar_proto::RequestId(shared.inner.lock().peek_next_request_id_for_test());
        let mut lookup = Box::pin(lookup_then(
            &shared,
            "persistent://public/default/superseded-producer-blackhole",
            RetryRequest::Producer(handle, request_id),
        ));
        std::future::poll_fn(|cx| {
            assert!(lookup.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        shared.inner.lock().rebuild_producers();
        notify_retry_generation_replaced(&shared);

        let completed = tokio::time::timeout(Duration::from_millis(100), lookup)
            .await
            .expect("producer generation replacement must wake the blackholed lookup");
        assert!(!completed);
        assert!(
            !shared
                .inner
                .lock()
                .has_pending_request_for_test(lookup_request_id),
            "cancelled producer retry lookup must unregister its pending request"
        );
    }

    /// A small multi-segment vectored write reassembles, in order, to the
    /// concatenation of its segments on the peer.
    #[tokio::test(flavor = "current_thread")]
    async fn write_all_vectored_delivers_segments_in_order() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");

        let mut client = TcpStream::connect(addr).await.expect("connect");
        let (mut server, _peer) = listener.accept().await.expect("accept");

        let segs = vec![
            Bytes::from_static(b"AAAA"),
            Bytes::from_static(b"BBBBBB"),
            Bytes::from_static(b"CC"),
        ];
        let mut expected: Vec<u8> = Vec::new();
        for s in &segs {
            expected.extend_from_slice(s);
        }

        write_all_vectored(&mut client, &segs)
            .await
            .expect("vectored write");
        drop(client); // clean EOF so the read loop terminates

        let mut received = Vec::new();
        server
            .read_to_end(&mut received)
            .await
            .expect("read_to_end");
        assert_eq!(
            received, expected,
            "reassembled stream must equal the segment concatenation, in order",
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn driver_write_budget_leaves_tail_for_next_tick() {
        let mut pending =
            PendingDriverWrite::from_transmit(magnetar_proto::TransmitOwned::Contiguous(
                Bytes::from_static(b"abcdefghijklmnopqrstuvwxyz"),
            ));
        let (mut client, mut server) = tokio::io::duplex(64);

        let written = pending
            .write_budgeted(&mut client, 8)
            .await
            .expect("budgeted write");
        assert_eq!(written, 8);
        assert!(
            !pending.is_empty(),
            "the driver must keep unwritten bytes so it can read before continuing writes"
        );

        let mut observed = vec![0; 8];
        server
            .read_exact(&mut observed)
            .await
            .expect("read first budget");
        assert_eq!(&observed, b"abcdefgh");

        let rest = pending
            .write_budgeted(&mut client, DRIVER_WRITE_BUDGET_BYTES)
            .await
            .expect("drain tail");
        assert_eq!(rest, 18);
        assert!(pending.is_empty());
    }

    /// ADR-0083 cancellation-safety invariant. `write_budgeted` must be
    /// droppable mid-poll (as it will be routinely once it is a `select!`
    /// arm racing read/timer/waker) without duplicating or losing bytes on
    /// the wire. This double accepts a bounded number of bytes per
    /// `poll_write` call and then returns `Poll::Pending` forever, forcing
    /// `write_budgeted`'s returned future to itself return `Pending` after
    /// partial progress — exactly the shape a real cancelled `select!` arm
    /// would see. We poll it once by hand (no runtime `.await`), observe the
    /// partial acceptance, DROP the future (the cancellation), then issue a
    /// fresh `write_budgeted` call to finish the write and assert the
    /// concatenation the peer double actually received is byte-identical to
    /// the source with no gap and no repeat.
    #[test]
    fn write_budgeted_is_cancel_safe_across_a_dropped_await() {
        use std::pin::Pin;
        use std::sync::atomic::AtomicUsize;
        use std::task::Context;

        /// Accepts up to `cap_per_call` bytes on the FIRST successful poll,
        /// records them, then returns `Pending` forever (never registers a
        /// waker — nothing needs to wake this double again in this test).
        struct AcceptOnceThenPending {
            cap_per_call: usize,
            accepted: Arc<parking_lot::Mutex<Vec<u8>>>,
            calls: AtomicUsize,
        }

        impl AsyncWrite for AcceptOnceThenPending {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                let this = self.get_mut();
                if this.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    let n = buf.len().min(this.cap_per_call);
                    this.accepted.lock().extend_from_slice(&buf[..n]);
                    Poll::Ready(Ok(n))
                } else {
                    Poll::Pending
                }
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        /// Accepts everything, every call — used below to resume and finish
        /// the write after the cancelling drop.
        struct AcceptAll {
            accepted: Arc<parking_lot::Mutex<Vec<u8>>>,
        }
        impl AsyncWrite for AcceptAll {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                self.accepted.lock().extend_from_slice(buf);
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let source = b"the-quick-brown-fox-jumps-over-the-lazy-dog".to_vec();
        let mut pending = PendingDriverWrite::from_transmit(
            magnetar_proto::TransmitOwned::Contiguous(Bytes::from(source.clone())),
        );

        let accepted = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut stalling_double = AcceptOnceThenPending {
            cap_per_call: 5,
            accepted: accepted.clone(),
            calls: AtomicUsize::new(0),
        };

        // Poll the future by hand: first inner iteration accepts 5 bytes
        // synchronously and commits `front_offset`; the loop's next
        // iteration issues a second `write()` call, which this double
        // answers with `Pending`, so the WHOLE `write_budgeted` future
        // returns `Pending` here.
        {
            let mut fut =
                std::pin::pin!(pending.write_budgeted(&mut stalling_double, source.len()));
            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "the double must force the write_budgeted future to suspend \
                 mid-loop so dropping it below models a real select! cancel"
            );
            // `fut` (and the borrow of `stalling_double`/`pending` it holds)
            // is dropped here at the end of the block — the cancellation.
        }

        assert_eq!(
            pending.front_offset, 5,
            "front_offset must equal exactly the bytes the kernel double \
             already accepted before the cancelling drop — not 0 (would \
             re-send them) and not more (would skip un-sent bytes)"
        );
        assert_eq!(
            &accepted.lock()[..],
            &source[..5],
            "the double must have received exactly the first 5 source bytes, \
             once"
        );

        // Resume: a fresh write_budgeted call (as the next select! iteration
        // would issue) finishes the write against a double that accepts
        // everything from here.
        let mut resume_double = AcceptAll {
            accepted: accepted.clone(),
        };
        {
            let mut fut = std::pin::pin!(
                pending.write_budgeted(&mut resume_double, DRIVER_WRITE_BUDGET_BYTES)
            );
            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(Ok(n)) => assert_eq!(n, source.len() - 5),
                other => panic!("resumed write_budgeted must complete synchronously: {other:?}"),
            }
        }

        assert!(pending.is_empty());
        assert_eq!(
            &accepted.lock()[..],
            &source[..],
            "the peer's total received bytes must equal the source exactly \
             once — no duplication from re-sending the pre-cancellation \
             bytes, no gap from skipping them"
        );
    }

    /// A flush cancelled by another `select!` arm must leave `flush_pending`
    /// set, because that flag is the ONLY thing keeping the write arm armed
    /// once `pending_write` has drained.
    ///
    /// `tokio_rustls` answers `poll_write` with `Poll::Ready(Ok(n))` even when
    /// its `would_block` flag is set, so bytes land in the rustls session
    /// buffer while the socket write blocks — `write_budgeted` reports them
    /// all written and `pending_write` goes empty with encrypted records still
    /// unflushed. Before ADR-0083 the flush ran to completion at the top of
    /// the loop and could not be cancelled; now it sits in a cancellable arm,
    /// so without the flag `write_has_work` would be `false`, the arm would be
    /// gated off, nothing would re-poll the flush, and the stall would not be
    /// charged against `write_deadline` either. The moonpool engine covers the
    /// same hole with `TransportWriteHalf::has_pending_ciphertext()`.
    #[tokio::test]
    async fn cancelled_flush_leaves_the_write_arm_rearm_flag_set() {
        use std::pin::Pin;
        use std::task::Context;

        /// Accepts every write synchronously, then stalls in `poll_flush`
        /// forever — models rustls holding encrypted-but-unflushed records.
        /// Never registers a waker; nothing needs to wake it here.
        struct FlushStallsForever;

        impl tokio::io::AsyncRead for FlushStallsForever {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }

        impl AsyncWrite for FlushStallsForever {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let mut pending = PendingDriverWrite::from_transmit(
            magnetar_proto::TransmitOwned::Contiguous(Bytes::from_static(b"ciphertext-payload")),
        );
        let (_read_half, mut write_half) = tokio::io::split(FlushStallsForever);
        let mut flush_pending = false;
        // Far enough out that the deadline cannot be what makes the future
        // suspend — the stalled flush must be.
        let deadline = tokio::time::Instant::now() + Duration::from_mins(5);

        {
            let mut fut = std::pin::pin!(write_one_budget(
                &mut pending,
                &mut write_half,
                true, // flush_after_write — the TLS case
                &mut flush_pending,
                deadline,
            ));
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "the double must suspend the future inside the flush so the \
                 drop below models a real select! cancellation"
            );
            // Dropped here — another arm won the round.
        }

        assert!(
            pending.is_empty(),
            "the double accepted every byte, so the queue is drained — this \
             is exactly the state where `!pending_write.is_empty()` alone \
             would gate the write arm off"
        );
        assert!(
            flush_pending,
            "a cancelled flush must leave the re-arm flag set; otherwise \
             `write_has_work` is false, the write arm never fires again, and \
             the rustls residue strands until the next send or keepalive"
        );
    }

    /// Segments whose combined length far exceeds the socket send buffer
    /// force at least one short `write_vectored`. The offset-tracking loop
    /// must re-issue the writev for the unflushed tail until every byte
    /// lands; the peer's reassembled stream must be byte-identical to the
    /// concatenation. The reader drains concurrently so the writer's
    /// backpressure clears.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_all_vectored_handles_partial_accept() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");

        let mut client = TcpStream::connect(addr).await.expect("connect");
        let (mut server, _peer) = listener.accept().await.expect("accept");

        // 4 MiB per segment, 3 segments = 12 MiB — comfortably larger than
        // any default loopback socket buffer, guaranteeing partial accepts.
        let seg_len = 4 * 1024 * 1024;
        let segs = vec![
            Bytes::from(vec![1u8; seg_len]),
            Bytes::from(vec![2u8; seg_len]),
            Bytes::from(vec![3u8; seg_len]),
        ];
        let mut expected: Vec<u8> = Vec::with_capacity(seg_len * 3);
        for s in &segs {
            expected.extend_from_slice(s);
        }
        let total = expected.len();

        let writer = tokio::spawn(async move {
            write_all_vectored(&mut client, &segs)
                .await
                .expect("vectored write (partial-accept)");
            // Drop closes the socket → reader sees EOF after the last byte.
            drop(client);
        });

        let mut received: Vec<u8> = Vec::with_capacity(total);
        server
            .read_to_end(&mut received)
            .await
            .expect("read_to_end");
        writer.await.expect("writer task joined");

        assert_eq!(
            received.len(),
            total,
            "partial-accept loop must flush every byte",
        );
        assert_eq!(
            received, expected,
            "reassembled stream must equal the segment concatenation",
        );
    }

    /// A connection whose handshake completed, numbering handles from `ids`.
    fn rehome_connection(
        ids: &Arc<magnetar_proto::HandleIdAllocator>,
        identity: magnetar_proto::lookup::BrokerIdentity,
    ) -> Arc<ConnectionShared> {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let _ = shared.broker_identity.set(identity);
        let mut conn = shared.inner.lock();
        conn.set_handle_id_allocator(ids.clone());
        conn.begin_handshake().expect("handshake");
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-test".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            },
        );
        drop(conn);
        shared
    }

    fn rehome_feed(conn: &mut magnetar_proto::Connection, command: &pb::BaseCommand) {
        let mut frame = BytesMut::new();
        encode_command(&mut frame, command).expect("encode");
        conn.handle_bytes(Instant::now(), &frame).expect("handle");
        while conn.poll_event().is_some() {}
        let _ = conn.poll_transmit();
    }

    fn rehome_error(request_id: u64) -> pb::BaseCommand {
        pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id,
                error: pb::ServerError::ServiceNotReady as i32,
                message: "not served by this instance".to_owned(),
            }),
            ..Default::default()
        }
    }

    /// An established producer whose broker closed it and rejected the in-place re-attach:
    /// the state a retry leg relocates. Returns the handle and the failed request id.
    fn rejected_reattach_producer(
        shared: &Arc<ConnectionShared>,
    ) -> (magnetar_proto::ProducerHandle, magnetar_proto::RequestId) {
        let mut conn = shared.inner.lock();
        let open = conn.peek_next_request_id_for_test();
        let handle = conn.create_producer(CreateProducerRequest {
            topic: "persistent://public/default/rehome-producer".to_owned(),
            ..Default::default()
        });
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::ProducerSuccess as i32,
                producer_success: Some(pb::CommandProducerSuccess {
                    request_id: open,
                    producer_name: "rehome".to_owned(),
                    last_sequence_id: Some(-1),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let reattach = conn.peek_next_request_id_for_test();
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::CloseProducer as i32,
                close_producer: Some(pb::CommandCloseProducer {
                    producer_id: handle.0,
                    request_id: 0,
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        rehome_feed(&mut conn, &rehome_error(reattach));
        (handle, magnetar_proto::RequestId(reattach))
    }

    /// Consumer twin of [`rejected_reattach_producer`].
    fn rejected_resubscribe_consumer(
        shared: &Arc<ConnectionShared>,
    ) -> (magnetar_proto::ConsumerHandle, magnetar_proto::RequestId) {
        let mut conn = shared.inner.lock();
        let subscribe = conn.peek_next_request_id_for_test();
        let handle = conn.subscribe(SubscribeRequest {
            topic: "persistent://public/default/rehome-consumer".to_owned(),
            subscription: "rehome".to_owned(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            ..Default::default()
        });
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id: subscribe,
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let resubscribe = conn.peek_next_request_id_for_test();
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::CloseConsumer as i32,
                close_consumer: Some(pb::CommandCloseConsumer {
                    consumer_id: handle.0,
                    request_id: 0,
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        rehome_feed(&mut conn, &rehome_error(resubscribe));
        (handle, magnetar_proto::RequestId(resubscribe))
    }

    /// Issue #935 (ADR-0157): a leg whose owner lookup names another broker moves the
    /// handle there — slot, send outcome and waker included — retargets its binding, and
    /// re-attaches it on the new connection with the same id.
    #[test]
    fn retry_leg_rehomes_when_identity_differs() {
        use magnetar_proto::lookup::BrokerIdentity;

        let ids = Arc::new(magnetar_proto::HandleIdAllocator::new());
        let a = rehome_connection(&ids, BrokerIdentity::Bootstrap);
        let b = rehome_connection(
            &ids,
            BrokerIdentity::Direct {
                host: "broker-b".to_owned(),
                port: 6650,
            },
        );
        assert_ne!(a.broker_identity.get(), b.broker_identity.get());
        let routing = crate::client::Routing::for_test(a.clone());
        let (producer, producer_failed) = rejected_reattach_producer(&a);
        let (consumer, consumer_failed) = rejected_resubscribe_consumer(&a);
        let producer_slot = a.inner.lock().producer(producer).cloned().expect("slot");
        let consumer_slot = a.inner.lock().consumer(consumer).cloned().expect("slot");
        let user_producer = Producer::assemble(
            a.clone(),
            producer,
            producer_slot,
            CompressionKind::None,
            None,
        );
        let user_consumer = crate::Consumer::assemble(a.clone(), consumer, consumer_slot, None);
        routing.register_binding(
            crate::binding::HandleKind::Producer,
            producer.0,
            &user_producer.binding,
        );
        routing.register_binding(
            crate::binding::HandleKind::Consumer,
            consumer.0,
            &user_consumer.binding,
        );
        // A send queued while detached (its waker rides the queued op, which moves with the
        // slot) and a receive parked on the old connection (its waker is handed back by the
        // adoption and woken once both mutexes are released).
        let mut send = std::pin::pin!(user_producer.send_bytes(Bytes::from_static(b"moved")));
        let mut receive = std::pin::pin!(user_consumer.receive());
        let woken = Arc::new(Counter(AtomicUsize::new(0)));
        let waker: Waker = Arc::clone(&woken).into();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(send.as_mut().poll(&mut cx).is_pending());
        assert!(receive.as_mut().poll(&mut cx).is_pending());

        for (request, topic) in [
            (
                RetryRequest::Producer(producer, producer_failed),
                "persistent://public/default/rehome-producer",
            ),
            (
                RetryRequest::Consumer(consumer, consumer_failed),
                "persistent://public/default/rehome-consumer",
            ),
        ] {
            assert!(matches!(
                super::relocate_handle(&a, &b, request, &routing, topic),
                super::LegStep::Abort
            ));
        }

        assert_eq!(
            woken.0.load(Ordering::SeqCst),
            1,
            "the parked receive was woken"
        );
        assert!(a.inner.lock().producer(producer).is_none());
        assert!(a.inner.lock().consumer(consumer).is_none());
        assert!(b.inner.lock().producer(producer).is_some());
        assert!(b.inner.lock().consumer(consumer).is_some());
        assert_eq!(user_producer.binding.generation(), 1);
        assert_eq!(user_consumer.binding.generation(), 1);
        assert!(Arc::ptr_eq(&user_producer.binding.current(), &b));
        assert!(Arc::ptr_eq(&user_consumer.binding.current(), &b));
        let mut wire = b.inner.lock().poll_transmit();
        let mut kinds = Vec::new();
        while let Ok(frame) = decode_one(&mut wire) {
            if let Some(open) = frame.command.producer {
                assert_eq!(open.producer_id, producer.0, "same client-wide id on B");
                assert_eq!(open.epoch, Some(2), "epoch + 1 over the rejected re-attach");
            }
            if let Some(subscribe) = frame.command.subscribe {
                assert_eq!(subscribe.consumer_id, consumer.0);
            }
            kinds.push(frame.command.r#type);
        }
        assert!(kinds.contains(&(pb::base_command::Type::Producer as i32)));
        assert!(kinds.contains(&(pb::base_command::Type::Subscribe as i32)));
        // Both now poll against B, where they wait for the re-attach.
        assert!(send.as_mut().poll(&mut cx).is_pending());
        assert!(receive.as_mut().poll(&mut cx).is_pending());
    }

    /// Issue #935 (ADR-0157): a destination that refuses the handle gets nothing; the handle
    /// is restored on its old connection with its open generation, where the in-place
    /// re-issue still applies. A leg that lost currency, or a handle whose binding is not
    /// registered, never moves anything.
    #[test]
    fn relocate_restores_on_adopt_refusal() {
        use magnetar_proto::lookup::BrokerIdentity;

        let ids = Arc::new(magnetar_proto::HandleIdAllocator::new());
        let a = rehome_connection(&ids, BrokerIdentity::Bootstrap);
        // Never handshaked: no rebuild would ever open an adopted handle there.
        let b = ConnectionShared::new(ConnectionConfig::default());
        let routing = crate::client::Routing::for_test(a.clone());
        let (producer, producer_failed) = rejected_reattach_producer(&a);
        let (consumer, consumer_failed) = rejected_resubscribe_consumer(&a);
        let producer_slot = a.inner.lock().producer(producer).cloned().expect("slot");
        let consumer_slot = a.inner.lock().consumer(consumer).cloned().expect("slot");
        let user_producer = Producer::assemble(
            a.clone(),
            producer,
            producer_slot,
            CompressionKind::None,
            None,
        );
        let user_consumer = crate::Consumer::assemble(a.clone(), consumer, consumer_slot, None);
        let producer_request = RetryRequest::Producer(producer, producer_failed);
        let consumer_request = RetryRequest::Consumer(consumer, consumer_failed);

        // Not registered yet (its open has not returned): re-issue in place.
        assert!(matches!(
            super::relocate_handle(&a, &b, producer_request, &routing, "topic"),
            super::LegStep::Reissue
        ));
        routing.register_binding(
            crate::binding::HandleKind::Producer,
            producer.0,
            &user_producer.binding,
        );
        routing.register_binding(
            crate::binding::HandleKind::Consumer,
            consumer.0,
            &user_consumer.binding,
        );
        // A superseded leg takes nothing.
        assert!(matches!(
            super::relocate_handle(
                &a,
                &b,
                RetryRequest::Producer(producer, magnetar_proto::RequestId(u64::MAX)),
                &routing,
                "topic",
            ),
            super::LegStep::Abort
        ));
        // Refused under a subscriber that enables every event and discards the output, so the
        // refusal warning's fields are evaluated as in a deployment that records them.
        let log_every_event = tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
            .with_writer(std::io::sink)
            .finish();
        tracing::subscriber::with_default(log_every_event, || {
            for request in [producer_request, consumer_request] {
                assert!(matches!(
                    super::relocate_handle(&a, &b, request, &routing, "topic"),
                    super::LegStep::Reissue
                ));
            }
        });

        assert!(b.inner.lock().producer(producer).is_none());
        assert!(b.inner.lock().consumer(consumer).is_none());
        assert_eq!(user_producer.binding.generation(), 0);
        assert_eq!(user_consumer.binding.generation(), 0);
        let mut conn = a.inner.lock();
        assert!(
            conn.retry_producer_open_if_current(producer, producer_failed)
                .is_some(),
            "restored with its open generation"
        );
        assert!(
            conn.retry_consumer_subscribe_if_current(consumer, consumer_failed)
                .is_some()
        );
    }

    /// Issue #935 (ADR-0157): a per-handle operation whose snapshot raced a move locks the
    /// old connection, sees the generation change and runs on the new one.
    #[test]
    fn with_locked_retries_after_generation_change() {
        let a = ConnectionShared::new(ConnectionConfig::default());
        let b = ConnectionShared::new(ConnectionConfig::default());
        let binding = crate::binding::HandleBinding::new(a.clone());
        let mover = binding.clone();
        let destination = b.clone();
        binding
            .after_snapshot
            .arm(move || mover.retarget(destination));
        let ran_on = binding.with_locked(|shared, _| shared.clone());
        assert!(Arc::ptr_eq(&ran_on, &b));
        assert_eq!(binding.generation(), 1);
        let (shared, generation) = binding.snapshot();
        assert!(Arc::ptr_eq(&shared, &b));
        assert!(!binding.moved_since(generation));
        assert!(format!("{binding:?}").contains("SnapshotHook"));
    }

    /// Issue #935 (ADR-0157): an owner whose identity differs from the stamp on the handle's
    /// connection can still route back to that very connection. The move then has nothing to
    /// do and must not lock the one mutex twice: the leg re-issues in place, and the handle,
    /// its binding and its open generation stay where they were.
    #[test]
    fn relocate_onto_its_own_connection_reissues_in_place() {
        use magnetar_proto::lookup::BrokerIdentity;

        let ids = Arc::new(magnetar_proto::HandleIdAllocator::new());
        let a = rehome_connection(&ids, BrokerIdentity::Bootstrap);
        let routing = crate::client::Routing::for_test(a.clone());
        let (producer, producer_failed) = rejected_reattach_producer(&a);
        let producer_slot = a.inner.lock().producer(producer).cloned().expect("slot");
        let user_producer = Producer::assemble(
            a.clone(),
            producer,
            producer_slot,
            CompressionKind::None,
            None,
        );
        routing.register_binding(
            crate::binding::HandleKind::Producer,
            producer.0,
            &user_producer.binding,
        );
        let request = RetryRequest::Producer(producer, producer_failed);

        assert!(matches!(
            super::relocate_handle(&a, &a.clone(), request, &routing, "topic"),
            super::LegStep::Reissue
        ));

        assert_eq!(user_producer.binding.generation(), 0);
        assert!(Arc::ptr_eq(&user_producer.binding.current(), &a));
        assert!(
            a.inner
                .lock()
                .retry_producer_open_if_current(producer, producer_failed)
                .is_some(),
            "still on its connection with its open generation"
        );
    }

    /// Issue #935 (ADR-0157): a re-home that lands between a flush's read of the binding and
    /// the `Notified` it parks on must not strand the flush on the connection the producer
    /// left. The move pulses only that old connection, before the `Notified` exists, and both
    /// drivers take their own wake-ups; the flush has to notice the generation change and
    /// park on the new owner, whose receipts are the ones that wake it.
    #[test]
    fn flush_follows_a_rehome_that_lands_before_it_parks() {
        use magnetar_proto::lookup::BrokerIdentity;

        let ids = Arc::new(magnetar_proto::HandleIdAllocator::new());
        let a = rehome_connection(&ids, BrokerIdentity::Bootstrap);
        let b = rehome_connection(
            &ids,
            BrokerIdentity::Direct {
                host: "broker-b".to_owned(),
                port: 6650,
            },
        );
        let routing = crate::client::Routing::for_test(a.clone());
        let (producer, producer_failed) = rejected_reattach_producer(&a);
        let producer_slot = a.inner.lock().producer(producer).cloned().expect("slot");
        let user_producer = Producer::assemble(
            a.clone(),
            producer,
            producer_slot,
            CompressionKind::None,
            None,
        );
        routing.register_binding(
            crate::binding::HandleKind::Producer,
            producer.0,
            &user_producer.binding,
        );
        let woken = Arc::new(Counter(AtomicUsize::new(0)));
        let waker: Waker = Arc::clone(&woken).into();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut send = std::pin::pin!(user_producer.send_bytes(Bytes::from_static(b"flushed")));
        assert!(send.as_mut().poll(&mut cx).is_pending());
        assert_eq!(user_producer.pending_count(), 1);

        // The flush snapshots the binding once to stage its batch, then once per wait round:
        // the move lands right after the first wait-round snapshot.
        let rearm = user_producer.binding.clone();
        let (from, to) = (a.clone(), b.clone());
        user_producer.binding.after_snapshot.arm(move || {
            rearm.after_snapshot.arm(move || {
                assert!(matches!(
                    super::relocate_handle(
                        &from,
                        &to,
                        RetryRequest::Producer(producer, producer_failed),
                        &routing,
                        "persistent://public/default/rehome-producer",
                    ),
                    super::LegStep::Abort
                ));
                // Each driver takes the wake-up the move left it.
                let mut idle = std::task::Context::from_waker(Waker::noop());
                for shared in [&from, &to] {
                    let taken = std::pin::pin!(shared.driver_waker.notified()).poll(&mut idle);
                    assert!(taken.is_ready(), "the move woke this driver");
                }
            });
        });
        let mut flush = std::pin::pin!(user_producer.flush());
        assert!(flush.as_mut().poll(&mut cx).is_pending());
        assert_eq!(user_producer.binding.generation(), 1);
        assert!(Arc::ptr_eq(&user_producer.binding.current(), &b));

        // Only the new owner's driver pulses on its receipts.
        b.driver_waker.notify_waiters();
        assert_eq!(
            woken.0.load(Ordering::SeqCst),
            1,
            "the flush is parked on the new owner"
        );

        // The new owner accepts the re-attach and acknowledges the replayed send.
        let mut wire = b.inner.lock().poll_transmit();
        let mut reattach = None;
        while let Ok(frame) = decode_one(&mut wire) {
            if let Some(open) = frame.command.producer {
                reattach = Some(open.request_id);
            }
        }
        let reattach = reattach.expect("re-attach issued on the new owner");
        let mut conn = b.inner.lock();
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::ProducerSuccess as i32,
                producer_success: Some(pb::CommandProducerSuccess {
                    request_id: reattach,
                    producer_name: "rehome".to_owned(),
                    last_sequence_id: Some(-1),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        rehome_feed(
            &mut conn,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::SendReceipt as i32,
                send_receipt: Some(pb::CommandSendReceipt {
                    producer_id: producer.0,
                    sequence_id: 0,
                    message_id: Some(pb::MessageIdData {
                        ledger_id: 1,
                        entry_id: 0,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        drop(conn);
        b.driver_waker.notify_waiters();
        assert!(matches!(flush.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(send.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    }

    /// Issue #935 (ADR-0157, amending ADR-0038): `relocate_handle` is the only production
    /// function of this engine that binds guards of two connection mutexes. A source scan of
    /// every `let` statement that keeps an `inner.lock()` guard, per function, ahead of each
    /// file's test module, plus every `with_locked` / `with_locked_then_wake` call in a function
    /// that also keeps such a guard; a new dual-lock site fails here until it is reviewed
    /// against the ordered-acquisition rule.
    #[test]
    fn only_relocate_handle_holds_two_connection_guards() {
        let mut pending = vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
        let mut holders = Vec::new();
        while let Some(path) = pending.pop() {
            if path.is_dir() {
                for entry in std::fs::read_dir(&path).expect("read source dir") {
                    pending.push(entry.expect("source dir entry").path());
                }
                continue;
            }
            if path.extension().is_none_or(|extension| extension != "rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).expect("read source file");
            let stem = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .expect("utf-8 file name")
                .to_owned();
            holders.extend(
                dual_guard_functions(&text)
                    .into_iter()
                    .map(|function| format!("{stem}::{function}")),
            );
        }
        holders.sort();
        assert_eq!(holders, vec!["driver::relocate_handle".to_owned()]);

        // The scan itself: a guard held across a binding-routed lock, a guard taken inside a
        // binding closure and nested binding closures are dual holds; a guard released by
        // `drop` or by its scope first, sequential binding locks and a chained temporary guard
        // are not.
        let synthetic = r"
            fn guard_then_binding() {
                let conn = shared.inner.lock();
                producer.binding.with_locked(|_, _| ());
            }
            fn guard_then_wake() {
                let mut conn = shared.inner.lock();
                binding.with_locked_then_wake(|_| ());
            }
            fn two_guards() {
                let mut guards = [order[0].inner.lock(), order[1].inner.lock()];
            }
            fn guard_inside_binding_closure() {
                binding.with_locked(|_, conn| {
                    let other = shared.inner.lock();
                });
            }
            fn nested_bindings() {
                a.with_locked(|_, _| {
                    b.with_locked_then_wake(|_| ());
                });
            }
            fn guard_dropped_first() {
                let conn = shared.inner.lock();
                drop(conn);
                binding.with_locked(|_, _| ());
            }
            fn guard_scoped_first() {
                let id = {
                    let mut conn = shared.inner.lock();
                    conn.next_id()
                };
                binding.with_locked(|_, _| ());
            }
            fn guard_live_after_a_branch_drop() {
                let conn = shared.inner.lock();
                if done {
                    drop(conn);
                    return;
                }
                binding.with_locked(|_, _| ());
            }
            fn guard_dropped_in_the_branch() {
                let conn = shared.inner.lock();
                if let Some(message) = conn.pop() {
                    drop(conn);
                    binding.with_locked_then_wake(|_| ());
                    continue;
                }
                conn.park();
            }
            fn sequential_bindings() {
                a.with_locked(|_, conn| {
                    conn.flow();
                });
                b.with_locked_then_wake(|_| ());
            }
            fn temporary_guard() {
                let id = shared.inner.lock().next_id();
                binding.with_locked(|_, _| ());
            }
        ";
        assert_eq!(
            dual_guard_functions(synthetic),
            [
                "guard_then_binding",
                "guard_then_wake",
                "two_guards",
                "guard_inside_binding_closure",
                "nested_bindings",
                "guard_live_after_a_branch_drop",
            ]
        );
    }

    /// Production functions of `text` that may hold two connection mutexes at once: two live
    /// `let`-bound `<receiver>.inner.lock()` guards of distinct receivers, or a
    /// `HandleBinding::with_locked` / `with_locked_then_wake` call (which locks whichever
    /// connection the handle rides, possibly another one) while a guard or another binding
    /// closure is live. A guard lives until the brace scope it was bound in closes or a
    /// `drop(<guard>)` at that same depth; a `drop` inside a nested branch releases it for the
    /// rest of that branch only (conservative). A binding lock lives for its call, or for its
    /// closure body when the closure opens a brace on the call line.
    fn dual_guard_functions(text: &str) -> Vec<String> {
        /// A connection mutex the scanned function holds.
        struct Held {
            /// The `let` binding of a guard; empty for a binding closure.
            name: String,
            /// The mutex receiver, `<binding>` for a binding closure.
            receiver: String,
            /// The brace depth the lock was taken at.
            depth: usize,
            /// The depth of the nested branch that dropped the guard, while inside it.
            released_in: Option<usize>,
        }
        const GUARD: &str = ".inner.lock()";
        const BINDING_LOCKS: [&str; 2] = [".with_locked(", ".with_locked_then_wake("];
        let lines: Vec<&str> = text.lines().collect();
        let mut found = Vec::new();
        let mut current: Option<(String, Vec<Held>, bool)> = None;
        let mut depth = 0usize;
        for (index, line) in lines.iter().enumerate() {
            let trimmed = line.trim();
            if trimmed == "#[cfg(test)]"
                && lines
                    .get(index + 1)
                    .is_some_and(|next| next.starts_with("mod "))
            {
                break;
            }
            if let Some(name) = function_name(trimmed) {
                if let Some((done, _, true)) = current.take() {
                    found.push(done);
                }
                current = Some((name, Vec::new(), false));
            }
            let code = trimmed.split("//").next().unwrap_or(trimmed);
            let (mut lowest, mut end) = (depth, depth);
            for c in code.chars() {
                match c {
                    '{' => end += 1,
                    '}' => {
                        end = end.saturating_sub(1);
                        lowest = lowest.min(end);
                    }
                    _ => {}
                }
            }
            if let Some((_, held, dual)) = current.as_mut() {
                let dropped = |lock: &Held| {
                    !lock.name.is_empty() && code.contains(&format!("drop({})", lock.name))
                };
                held.retain(|lock| lock.depth != depth || !dropped(lock));
                for lock in held.iter_mut() {
                    if lock.released_in.is_none() && dropped(lock) {
                        lock.released_in = Some(depth);
                    }
                }
                let binding_lock = BINDING_LOCKS.iter().any(|call| code.contains(call));
                *dual |= binding_lock && held.iter().any(|lock| lock.released_in.is_none());
                if let Some(bound) = code.strip_prefix("let ") {
                    let name: String = bound
                        .trim_start_matches("mut ")
                        .chars()
                        .take_while(|c| c.is_alphanumeric() || *c == '_')
                        .collect();
                    for (at, _) in code.match_indices(GUARD) {
                        // A guard chained into a call or a method is a temporary, not a held
                        // guard.
                        if !matches!(
                            code[at + GUARD.len()..].chars().next(),
                            Some(';' | ',' | ']')
                        ) {
                            continue;
                        }
                        let start = code[..at]
                            .char_indices()
                            .rev()
                            .find(|(_, c)| !(c.is_alphanumeric() || "_.[]".contains(*c)))
                            .map_or(0, |(position, c)| position + c.len_utf8());
                        held.push(Held {
                            name: name.clone(),
                            receiver: code[start..at].trim_start_matches('[').to_owned(),
                            depth,
                            released_in: None,
                        });
                    }
                }
                let receivers: std::collections::BTreeSet<&str> = held
                    .iter()
                    .filter(|lock| lock.released_in.is_none())
                    .map(|lock| lock.receiver.as_str())
                    .collect();
                *dual |= receivers.len() > 1;
                held.retain(|lock| lock.depth <= lowest);
                for lock in held.iter_mut() {
                    if lock.released_in.is_some_and(|branch| branch > lowest) {
                        lock.released_in = None;
                    }
                }
                if binding_lock && end > depth {
                    held.push(Held {
                        name: String::new(),
                        receiver: "<binding>".to_owned(),
                        depth: end,
                        released_in: None,
                    });
                }
            }
            depth = end;
        }
        if let Some((done, _, true)) = current {
            found.push(done);
        }
        found
    }

    /// The name of the function a trimmed line declares, if any.
    fn function_name(trimmed: &str) -> Option<String> {
        let mut rest = trimmed;
        for qualifier in [
            "pub(crate) ",
            "pub(super) ",
            "pub ",
            "const ",
            "async ",
            "unsafe ",
        ] {
            rest = rest.strip_prefix(qualifier).unwrap_or(rest);
        }
        let name: String = rest
            .strip_prefix("fn ")?
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        Some(name)
    }

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

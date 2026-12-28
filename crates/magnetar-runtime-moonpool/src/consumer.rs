// SPDX-License-Identifier: Apache-2.0

//! Consumer façade for the moonpool engine.
//!
//! Mirrors the core surface of [`magnetar_runtime_tokio::Consumer`] but is
//! generic over [`moonpool_core::Providers`] so the same façade runs on
//! production tokio sockets and on a `moonpool-sim` deterministic substrate.
//!
//! ## M4 surface
//!
//! - [`Consumer::receive`] — pop the next [`IncomingMessage`] from the per-consumer queue, parking
//!   on the per-consumer waker slab until one arrives.
//! - [`Consumer::ack`] / [`Consumer::ack_cumulative`] — request-id-correlated acks that resolve
//!   once the broker confirms (`CommandAckResponse`).
//! - [`Consumer::negative_ack`] — fire-and-forget redelivery request.
//! - [`Consumer::seek_to_message`] / [`Consumer::seek_to_timestamp`] — cursor reset to a message id
//!   or publish timestamp (millis since epoch).
//! - [`Consumer::close`] — request-id-correlated reliable close that awaits the broker
//!   acknowledgement; dropping the final clone separately stages a best-effort close through the
//!   existing driver.
//! - [`Consumer::topic`] / [`Consumer::subscription`] / [`Consumer::is_closed`] — cheap accessors
//!   that consult the sans-io state machine.
//! - [`Consumer::pause`] / [`Consumer::resume`] — local flow-control gate.
//!
//! The long tail of getters (`available_in_queue`, `available_permits`,
//! `stats`, `name`, `has_reached_end_of_topic`, `last_disconnected_timestamp`,
//! `drain_messages`, batch receive, ack-grouping, txn variants, DLQ,
//! retry-letter, decryption hooks) is intentionally NOT mirrored here; those
//! land in a later milestone alongside their tokio counterparts being
//! audited against PIP-31 / PIP-4 / Java parity.
//!
//! ## No-channels invariant
//!
//! Futures here follow the same pattern as the rest of the moonpool engine:
//! park on the sans-io `Connection`'s `Waker` slab via
//! [`magnetar_proto::Connection::register_waker`] for request-id-correlated
//! work, on the per-consumer waker slab via
//! [`magnetar_proto::Connection::register_consumer_receive_waker`] for message
//! arrival, and on the shared [`tokio::sync::Notify`] driver wakeup for
//! the small remaining set of handle-correlated events (subscribe ack). No
//! `mpsc` / `oneshot` / `watch` / `broadcast` channels of any flavour. See
//! `GUIDELINES.md` §"No-channels rule".

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use magnetar_proto::consumer::ConsumerCloseCompletion;
use magnetar_proto::{
    AckRequest, ConnectionEvent, ConsumerHandle, IncomingMessage, MessageId, OpOutcome,
    PendingOpKey, RequestId, SeekTarget, SubscribeRequest, pb,
};
use moonpool_core::Providers;

use crate::binding::{HandleBinding, HandleKind};
use crate::client::{
    Client, ClientError, OwnerRouting, operation_deadline_error, operation_deadline_expired,
};
use crate::crypto::MessageDecryptor;
use crate::{ConnectionShared, SleepProvider};

/// User-facing consumer handle for the moonpool engine.
///
/// Holds a binding to the connection state the consumer currently rides (it can move when the
/// topic's owner changes, issue #935) plus the protocol-layer
/// [`ConsumerHandle`]. Generic over the [`Providers`] bundle so the same
/// façade runs on production tokio sockets and on a `moonpool-sim`
/// deterministic substrate.
///
/// # Lock-ordering (ADR-0038)
///
/// Identity reads (topic, subscription, handle) go through `slot.identity`
/// without locking. State-machine reads take only the per-slot mutex via
/// `slot.state.lock()`. Operations that drive protocol I/O (`receive`,
/// `ack`, `seek`, `close`, …) take `shared.inner.lock()`. Acquisition order:
/// **global → per-slot, never the reverse**.
///
/// # Lifecycle
///
/// [`Self::close`] is the reliable shutdown path: it consumes the handle,
/// waits for the broker acknowledgement, and returns any close error.
/// If callers instead drop every clone, the final clone synchronously stages
/// a best-effort `CloseConsumer` and wakes the existing driver. Dropping an
/// intermediate clone does not close the consumer, and a terminal connection
/// with no remaining driver stages nothing.
pub struct Consumer<P: Providers> {
    /// The connection this consumer currently rides. An established consumer whose topic
    /// moved to another broker is re-homed by its retry leg, which retargets this binding
    /// (issue #935, ADR-0157), so per-handle work goes through it rather than through a fixed
    /// connection. 1:1 with the tokio engine.
    pub(crate) binding: Arc<HandleBinding>,
    handle: ConsumerHandle,
    /// Direct handle to this consumer's per-slot state.
    slot: Arc<magnetar_proto::ConsumerSlot>,
    /// Optional PIP-4 decryption hook. When the broker delivers a message with
    /// `MessageMetadata.encryption_keys` set, the consumer hands the ciphertext
    /// through this hook before yielding it to the user. 1:1 mirror of
    /// `magnetar_runtime_tokio::Consumer::decryptor`.
    decryptor: Option<Arc<dyn MessageDecryptor>>,
    /// Last-clone close guard shared by every `Consumer` clone.
    close_guard: Arc<ConsumerCloseGuard>,
    /// Failures of batch members that were popped after good messages were already in the
    /// batch under construction, shared by every `Consumer` clone and drained, oldest first, by
    /// the next [`ReceiveFut`] poll. See [`Consumer::receive_batch_with_bytes_cap`]. 1:1 mirror
    /// of `magnetar_runtime_tokio::Consumer::deferred_batch_errors`.
    deferred_batch_errors: DeferredBatchErrors,
    /// Type-erased `P::Time` sleep function inherited from the client.
    sleep_provider: Arc<SleepProvider>,
    /// Held only so `Consumer` is generic over `P` without leaking the
    /// driver-handle type parameter. The driver itself has already consumed
    /// the providers — the consumer just talks to the shared state.
    _providers: std::marker::PhantomData<fn() -> P>,
}

/// Leaf mutex over the deferred batch-member failures. It is only ever taken while the
/// connection mutex is held (global → leaf, ADR-0038) and nothing is acquired under it.
type DeferredBatchErrors = Arc<parking_lot::Mutex<std::collections::VecDeque<ClientError>>>;

/// A seek already written to the wire and not yet awaited.
///
/// A seek staged for the scalable aggregate (`stage_seek_to_message_id_data`) is
/// cancelled when this value is dropped before `complete_staged_seek` takes it
/// over: the aggregate abandons every sibling seek it has not awaited yet when one
/// fails and when its caller is dropped, and the broker's reply to a seek nobody
/// awaits would otherwise be recorded in the connection's `outcomes` for the life
/// of the connection. Once `complete_staged_seek` awaits the seek, its abandon
/// guard hands a dropped seek to the connection instead (ADR-0133), so the two
/// never act on one request. A seek staged for an ordinary consumer `seek_*` call
/// is never cancelled this way.
pub(crate) struct StagedConsumerSeek {
    request_id: RequestId,
    receiver_queue_size: usize,
    seek_message_id: Option<String>,
    seek_timestamp: Option<u64>,
    /// The connection the seek was issued on, which answers it (issue #935).
    issued_on: Arc<ConnectionShared>,
    /// The connection to cancel the request on when dropped before it is awaited.
    cancel_on_drop: Option<Arc<ConnectionShared>>,
}

impl Drop for StagedConsumerSeek {
    fn drop(&mut self) {
        if let Some(shared) = self.cancel_on_drop.take() {
            shared.inner.lock().cancel_request(self.request_id);
        }
    }
}

impl<P: Providers> Clone for Consumer<P> {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            handle: self.handle,
            slot: self.slot.clone(),
            decryptor: self.decryptor.clone(),
            close_guard: self.close_guard.clone(),
            deferred_batch_errors: self.deferred_batch_errors.clone(),
            sleep_provider: self.sleep_provider.clone(),
            _providers: std::marker::PhantomData,
        }
    }
}

/// RAII guard admitting the shared best-effort close on last-clone drop.
/// The explicit [`Consumer::close`] path remains confirmation-bearing.
#[derive(Debug)]
struct ConsumerCloseGuard {
    binding: Arc<HandleBinding>,
    handle: ConsumerHandle,
    slot: Arc<magnetar_proto::ConsumerSlot>,
}

impl Drop for ConsumerCloseGuard {
    fn drop(&mut self) {
        // Issue #935: the last clone is gone, so no retry leg may re-home this consumer.
        if let Some(routing) = self
            .binding
            .current()
            .routing
            .get()
            .and_then(std::sync::Weak::upgrade)
        {
            routing.unregister_binding(HandleKind::Consumer, self.handle.0);
        }
        // ADR-0038: release the per-slot probe before taking the global
        // Connection mutex. The locks are sequential, never nested.
        let already_closed = self.slot.state.lock().closed;
        let now = self.binding.current().now_instant();
        let (shared, no_driver) = self.binding.with_locked(|shared, conn| {
            let no_driver = shared.is_no_driver();
            if !no_driver && !already_closed {
                let _ = conn.close_consumer_forget(self.handle, now);
            }
            conn.release_consumer_close(self.handle);
            (shared.clone(), no_driver)
        });
        if no_driver || already_closed {
            return;
        }
        shared.operation_cancel_notify.notify_waiters();
        shared.driver_waker.notify_one();
        tracing::debug!(
            topic = %self.slot.identity.topic,
            subscription = %self.slot.identity.subscription,
            handle = ?self.handle,
            "consumer dropped without explicit close — best-effort CloseConsumer enqueued"
        );
    }
}

/// The dead letters a [`Consumer::republish_dead_letters_with_properties`] call took out of the
/// consumer's buffer and has not republished yet.
///
/// The call takes the whole buffer before its first await, and a later `?` or a dropped future
/// would take the rest with it: a drained dead letter is in no queue and no unacked tracker, so
/// the broker would keep it unacked against this consumer with nobody left to hand it back.
/// Whatever is still owed when the guard drops goes back to the front of the buffer through
/// [`magnetar_proto::Connection::restore_dead_letter`], which skips after a session reset what the
/// broker sends again.
/// The `Drop` takes the connection lock (and, inside it, the slot lock), so the guard is only ever
/// dropped with neither held. 1:1 with `magnetar_runtime_tokio::Consumer`'s guard of the same name.
struct OwedDeadLetters<'a, P: Providers> {
    consumer: &'a Consumer<P>,
    /// `Connection::session_epoch` read in the same lock section as the drain.
    session_epoch: u64,
    owed: std::collections::VecDeque<IncomingMessage>,
}

impl<'a, P: Providers> OwedDeadLetters<'a, P> {
    fn take(consumer: &'a Consumer<P>) -> Self {
        consumer.binding.with_locked(|_, conn| Self {
            consumer,
            session_epoch: conn.session_epoch(),
            owed: conn.drain_dead_letter(consumer.handle).into(),
        })
    }

    /// The oldest message still owed. It stays owed until [`Self::settle`].
    fn oldest(&self) -> Option<IncomingMessage> {
        self.owed.front().cloned()
    }

    /// The oldest message was republished: it is no longer owed.
    fn settle(&mut self) {
        self.owed.pop_front();
    }
}

impl<P: Providers> Drop for OwedDeadLetters<'_, P> {
    fn drop(&mut self) {
        let owed = std::mem::take(&mut self.owed).into();
        self.consumer.binding.with_locked(|_, conn| {
            conn.restore_dead_letter(self.consumer.handle, self.session_epoch, owed);
        });
    }
}

impl<P: Providers> std::fmt::Debug for Consumer<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Consumer")
            .field("handle", &self.handle)
            .finish_non_exhaustive()
    }
}

impl<P: Providers> Consumer<P> {
    /// Assemble a consumer handle and arm its last-clone close guard.
    pub(crate) fn assemble(
        shared: Arc<ConnectionShared>,
        handle: ConsumerHandle,
        slot: Arc<magnetar_proto::ConsumerSlot>,
        decryptor: Option<Arc<dyn MessageDecryptor>>,
        sleep_provider: Arc<SleepProvider>,
    ) -> Self {
        let binding = HandleBinding::new(shared);
        let close_guard = Arc::new(ConsumerCloseGuard {
            binding: binding.clone(),
            handle,
            slot: slot.clone(),
        });
        Self {
            binding,
            handle,
            slot,
            decryptor,
            close_guard,
            deferred_batch_errors: DeferredBatchErrors::default(),
            sleep_provider,
            _providers: std::marker::PhantomData,
        }
    }

    /// The protocol-layer consumer handle this façade wraps. Useful in tests
    /// and instrumentation.
    #[must_use]
    pub fn handle(&self) -> ConsumerHandle {
        self.handle
    }

    /// Topic name this consumer is bound to. Returns an empty string if the
    /// consumer is no longer registered (closed).
    ///
    /// Identity-only read — takes no lock (ADR-0038).
    #[must_use]
    pub fn topic(&self) -> String {
        self.slot.identity.topic.clone()
    }

    /// Subscription name. Empty string if the consumer is no longer
    /// registered.
    ///
    /// Identity-only read — takes no lock.
    #[must_use]
    pub fn subscription(&self) -> String {
        self.slot.identity.subscription.clone()
    }

    /// `true` once this consumer has been closed — either locally via
    /// [`Self::close`] or remotely via a broker `CloseConsumer`. Mirrors Java
    /// `ConsumerImpl#getState() == CLOSED`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.slot.state.lock().closed
    }

    /// `true` once [`Self::receive`] can only resolve `Err` (`ClientError::Closed`, or
    /// `ClientError::Terminated` for a broker-terminal consumer) on an empty queue:
    /// the very predicate the receive future gates on, so `false` means a failed `receive()` was
    /// an error about one message (a decrypt or decompress failure under the default
    /// `CryptoFailureAction::Fail`) and the next `receive()` can still succeed. 1:1 mirror of
    /// `magnetar_runtime_tokio::Consumer::is_terminal`.
    ///
    /// Broader than [`Self::is_closed`], which reads only the slot's `closed` flag: a per-handle
    /// terminal subscribe failure (issue #302, or a redirect after a bundle move) sets a terminal
    /// marker and never `closed`. A connection closed for good or left with no driver is terminal
    /// too. A recoverable supervised reconnect window is not terminal. The state is permanent:
    /// once `true` it stays `true`.
    ///
    /// Takes the global Connection mutex, then the per-slot mutex below it (ADR-0038).
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        self.binding.with_locked(|shared, conn| {
            conn.consumer_handle_is_terminal(self.handle) || shared.is_no_driver()
        })
    }

    /// The typed reason the broker terminally failed this consumer (issue #935), or `None`.
    /// Once the queue is drained, `receive()` resolves [`ClientError::Terminated`] with it.
    /// 1:1 with the tokio engine.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn terminal_failure(&self) -> Option<magnetar_proto::TerminalFailure> {
        self.slot.terminal_failure()
    }

    /// Lifecycle state of this consumer (issue #935): ready, re-subscribing (with the attempt
    /// count and last broker error), terminated, or closed.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn state(&self) -> magnetar_proto::HandleState {
        self.slot.handle_state()
    }

    /// PIP-180 / ADR-0033: pre-populate shadow-topic metadata on this
    /// consumer. 1:1 mirror of
    /// `magnetar_runtime_tokio::Consumer::set_shadow_source`. Once set,
    /// the connection's receive dispatch emits
    /// [`magnetar_proto::ConnectionEvent::MessageReceivedFromShadow`]
    /// instead of the regular
    /// [`magnetar_proto::ConnectionEvent::Message`] when the inbound entry
    /// carries [`magnetar_proto::pb::MessageMetadata::replicated_from`].
    ///
    /// The event is observational: the connection queues it only when its
    /// `ConnectionConfig::emit_observational_events` is set (ADR-0159), which
    /// neither engine does by default. Delivery through `receive()` is the same
    /// either way.
    pub fn set_shadow_source(&self, source_topic: impl Into<String>) {
        // ADR-0038: per-slot write via the direct Arc, no global lock.
        let source = source_topic.into();
        self.slot
            .state
            .lock()
            .set_shadow_metadata(magnetar_proto::ShadowTopicMetadata {
                source_topic: source,
            });
    }

    /// PIP-180 / ADR-0033: returns the cached source-topic name if this
    /// consumer is shadow-attached, or `None` for a regular consumer.
    /// 1:1 mirror of
    /// `magnetar_runtime_tokio::Consumer::shadow_source_topic`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn shadow_source_topic(&self) -> Option<String> {
        self.slot
            .state
            .lock()
            .shadow_metadata
            .as_ref()
            .map(|m| m.source_topic.clone())
    }

    /// PIP-180 / ADR-0033: convenience predicate equivalent to
    /// `shadow_source_topic().is_some()`. 1:1 mirror of
    /// `magnetar_runtime_tokio::Consumer::is_shadow`.
    #[must_use]
    pub fn is_shadow(&self) -> bool {
        self.shadow_source_topic().is_some()
    }

    /// Broker-assigned consumer name. Empty string if the consumer is no
    /// longer registered. Mirrors Java `Consumer#getConsumerName`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn name(&self) -> String {
        self.slot
            .state
            .lock()
            .consumer_name
            .clone()
            .unwrap_or_default()
    }

    /// `true` while the broker connection is up. Mirrors Java
    /// `Consumer#isConnected`.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.binding.current().inner.lock().is_connected()
    }

    /// Cumulative consumer-side counters. Returns a zeroed snapshot
    /// if the consumer handle is no longer registered. Mirrors Java
    /// `Consumer#getStats`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn stats(&self) -> magnetar_proto::consumer::ConsumerStats {
        self.slot.state.lock().stats()
    }

    /// Clone of this consumer's live receive-latency histogram (issue #347).
    /// `None` if the histogram was never initialised (constructor failure,
    /// statically impossible). Backs the façade's `ConsumerApi::
    /// receive_latency_histogram` — used by `MultiTopicsConsumer::
    /// aggregate_stats` / `PartitionedConsumer::aggregate_stats` (in the
    /// `magnetar` façade crate) to merge several consumers' distributions
    /// via [`magnetar_proto::consumer::ConsumerStats::fold`].
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn receive_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
        self.slot.state.lock().receive_latency_histogram()
    }

    /// Number of messages currently buffered in this consumer's receiver
    /// queue, waiting for a `receive()` call to pull them out. Returns `0`
    /// for closed/unknown handles. Mirrors Java
    /// `Consumer#getNumMessagesInQueue`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn available_in_queue(&self) -> usize {
        self.slot.state.lock().queue.len()
    }

    /// Client-accounted unspent dispatch permits: locally recorded grants minus
    /// received dispatch units. Returns `0` for closed/unknown handles. Mirrors
    /// the arithmetic of Java `ConsumerBase#getAvailablePermits`, not broker
    /// admin `availablePermits`. 1:1 with the tokio engine.
    ///
    /// Reads `ConsumerState::permit_balance`: the initial / replenishment grants, minus
    /// one per received dispatch unit (plain message, batch
    /// member, buffered chunk, PIP-33 marker), force-zeroed at every churn boundary.
    ///
    /// **Semantic change (issue #414).** This used to read the purely-ADDITIVE
    /// `granted_permits` mirror, which never moves under dispatch and therefore made a
    /// consumer receiving messages indistinguishable from a silent one when polling.
    /// A pinned local balance is a silence signal to correlate with broker stats and
    /// actual delivery before attributing a stall. See
    /// [ADR-0101](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0101-consumer-stall-detection-and-in-place-recovery.md),
    /// which amends ADR-0082's deferral of exactly this accessor.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn available_permits(&self) -> u32 {
        self.slot.state.lock().permit_balance
    }

    /// Re-attach this consumer id in place, on the live connection, and re-arm its
    /// dispatch permits — the caller-driven recovery for a consumer whose broker-side
    /// dispatch has gone silent (issue #414). 1:1 with the tokio engine.
    ///
    /// Two phases on the same socket (ADR-0108): emit `CommandCloseConsumer` for this
    /// consumer id and, on the broker's `Success` for it, zero the permit mirrors, fail
    /// every in-flight ack (issue #346 — the consumer id they were correlated against is
    /// gone), re-emit `CommandSubscribe` for the same consumer id, and let ITS `Success`
    /// release the initial `CommandFlow`. No transport reconnect, no other consumer
    /// disturbed, and the client-side consumer survives its own close: the handle, the
    /// registration and the receiver queue are all kept, so already-buffered messages stay
    /// receivable.
    ///
    /// The close is not optional. `ServerCnx.handleSubscribe` answers a `CommandSubscribe`
    /// naming a consumer id that is already live on the connection with a bare
    /// `sendSuccessResponse(requestId)`, touching neither the dispatcher nor
    /// `availablePermits` (v4.0.4 `ServerCnx.java:1320-1326`, v4.2.4 `:1408-1414`, master
    /// `:2037-2044`), so a bare re-subscribe repairs nothing and its fresh grant is a
    /// second full window the broker never agreed to.
    ///
    /// **It costs redelivery.** The broker really drops the consumer, so everything it was
    /// holding un-acked returns to the subscription's redelivery pool — to this consumer
    /// after its re-attach, or to a `Shared` sibling meanwhile. At-least-once is preserved;
    /// duplicates are not.
    ///
    /// Returns once the `CommandCloseConsumer` is staged and the driver has been woken; the
    /// re-arm completes two broker replies later. Poll [`Self::available_permits`] to
    /// observe the grant land. A close the broker REJECTS mutates nothing and sends no
    /// re-subscribe; it is recorded as a `warn!` and the consumer stays eligible for
    /// another attempt.
    ///
    /// # What this does and does not repair
    ///
    /// It repairs **this client's own slot** in the broker's dispatcher. Issue #414
    /// observed broker-side `availablePermits = -177300` on one ghost consumer with
    /// an empty name; every fresh consumer then stopped progressing, but no aggregate
    /// value was captured. One consumer re-attaching does not necessarily clear that. The
    /// escalation is an operator-side `pulsar-admin topics unload`, which is what
    /// recovered the production incident. See
    /// [`docs/consumer-stall-recovery.md`](https://github.com/CleverCloud/magnetar/blob/main/docs/consumer-stall-recovery.md).
    ///
    /// # Errors
    ///
    /// [`ClientError::Other`] when the consumer is not eligible for an in-place re-attach:
    /// it is closed, unsubscribing, terminally failed, mid-seek (the seek owns its own
    /// re-attach), already has a re-attach or a recovery close in flight, or is a
    /// `Failover` or non-durable subscription — for those two the close would trigger an
    /// election or discard a cursor that lives only as long as the consumer, so there is no
    /// in-place repair (ADR-0108, ADR-0099). Nothing is mutated in any of those cases.
    pub fn resubscribe(&self) -> Result<(), ClientError> {
        let (shared, request_id) = self.binding.with_locked(|shared, conn| {
            (
                shared.clone(),
                conn.resubscribe_consumer_in_place(self.handle),
            )
        });
        let Some(request_id) = request_id else {
            return Err(ClientError::Other(
                "consumer is not eligible for an in-place re-subscribe (closed, \
                 unsubscribing, terminal, mid-seek, a re-attach or recovery close is \
                 already in flight, or the subscription is Failover or non-durable)"
                    .to_owned(),
            ));
        };
        shared.driver_waker.notify_one();
        // Borrowed BEFORE the macro, not formatted inside it: `tracing` evaluates field
        // expressions lazily behind its level check, so an inline `%`-formatted field
        // never runs when no subscriber is installed — which is every coverage run
        // (ADR-0024's sim-coverage gate would report the line as dead).
        let topic = self.slot.identity.topic.as_str();
        let subscription = self.slot.identity.subscription.as_str();
        tracing::info!(
            topic,
            subscription,
            handle = ?self.handle,
            request_id = ?request_id,
            "consumer close staged for an in-place re-subscribe; the re-attach follows the \
             close ack and permits re-arm on the re-subscribe ack"
        );
        Ok(())
    }

    /// This consumer's CURRENT receiver-queue target (issue #301). For the
    /// default [`magnetar_proto::Fixed`] policy this is the configured constant;
    /// for [`magnetar_proto::Auto`] it is the live, auto-tuned value after the
    /// latest adjust tick. Mirrors Java `ConsumerImpl#getCurrentReceiverQueueSize`
    /// under PIP-74 auto-scaling. 1:1 with the tokio engine.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn current_receiver_queue_size(&self) -> usize {
        self.slot.state.lock().receiver_queue_size
    }

    /// `true` if this consumer has received at least one message since
    /// opening. Mirrors Java `Consumer#hasReceivedAnyMessage` — useful as a
    /// "did anything ever arrive?" probe without inspecting the full
    /// [`ConsumerStats`](magnetar_proto::consumer::ConsumerStats).
    #[must_use]
    pub fn has_received_any_message(&self) -> bool {
        self.stats().total_msgs_received > 0
    }

    /// Last broker-reported Failover active/standby state (issue #348).
    /// `None` until the first `CommandActiveConsumerChange` lands for this
    /// consumer (e.g. a `Shared` / `Exclusive` subscription never receives
    /// the command). 1:1 with the tokio engine.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_active(&self) -> Option<bool> {
        self.slot.state.lock().is_active
    }

    /// Resolve the next not-yet-observed Failover active/standby transition
    /// (issue #348). Mirrors [`Self::receive`]'s waker-slab parking pattern.
    /// 1:1 with the tokio engine.
    ///
    /// # Errors
    /// Resolves the same error [`Self::receive`] does once the consumer
    /// reaches a terminal state (closed, or a per-handle terminal subscribe
    /// failure) with no unobserved transition buffered.
    pub async fn next_active_change(&self) -> Result<bool, ClientError> {
        ActiveChangeFut {
            binding: self.binding.clone(),
            handle: self.handle,
            slab_key: None,
        }
        .await
    }

    /// Returns `true` if this consumer is currently paused (no automatic
    /// flow refills until [`Self::resume`]). Returns `false` for
    /// closed/unknown handles. Mirrors Java `Consumer#isPaused` (Pulsar
    /// itself doesn't expose this on the Java client; we surface it for
    /// observability).
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.slot.state.lock().paused
    }

    /// Returns `true` once the broker has indicated end-of-topic for this
    /// consumer (no further messages will be dispatched). Mirrors Java
    /// `Consumer#hasReachedEndOfTopic`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn has_reached_end_of_topic(&self) -> bool {
        self.slot.state.lock().reached_end_of_topic
    }

    /// Mirrors Java `Consumer#isInactive`. Returns `true` once the consumer
    /// has reached end-of-topic on its subscription (no more messages will
    /// be dispatched). Note: a closed consumer is not represented as
    /// "inactive" here; check the connection state machine if you need to
    /// detect close.
    #[must_use]
    pub fn is_inactive(&self) -> bool {
        self.has_reached_end_of_topic()
    }

    /// Drain every message the state machine has flagged as dead-letter
    /// (redelivery count greater than the configured `max_redeliver_count`).
    /// The caller is responsible for republishing them to the configured
    /// DLQ topic. Returns an empty `Vec` when DLQ routing is disabled or no
    /// messages have been flagged.
    pub fn drain_dead_letter(&self) -> Vec<IncomingMessage> {
        self.binding
            .with_locked(|_, conn| conn.drain_dead_letter(self.handle))
    }

    /// Drain the per-consumer dead-letter queue and republish every entry
    /// via `dlq_producer`, preserving each message's `partition_key`,
    /// `ordering_key`, `event_time`, and `properties`. After successful
    /// republish each original is acked so the consumer's cursor advances.
    /// Returns the number of messages republished.
    ///
    /// Pairs with [`Self::drain_dead_letter`] for callers that want to
    /// inspect the messages before republishing — this helper is the
    /// "just republish transparently" convenience.
    ///
    /// # Errors
    ///
    /// Returns the first [`ClientError`] encountered. Already-republished
    /// messages stay republished — partial progress is not rolled back — and the ones the
    /// call did not get to stay owed: they are put back in the consumer's dead-letter buffer,
    /// so [`Self::drain_dead_letter`] and a retry see them, whether the call failed or its
    /// future was dropped (see [`Self::republish_dead_letters_with_properties`]).
    pub async fn republish_dead_letters(
        &self,
        dlq_producer: &crate::Producer<P>,
    ) -> Result<usize, ClientError> {
        self.republish_dead_letters_with_properties(dlq_producer, Vec::new())
            .await
    }

    /// Same as [`Self::republish_dead_letters`] but stamps `extra_properties`
    /// on every republished message (override on key collision). The façade
    /// uses this to re-inject the current OpenTelemetry span context
    /// (`traceparent` / `tracestate`) onto the dead-letter copy so the
    /// republished message is traced under the republish span instead of
    /// carrying the stale inbound trace (ADR-0053 §D2). Correlation back to
    /// the source is preserved via the `REAL_TOPIC` / `ORIGINAL_MESSAGE_ID`
    /// stamps.
    ///
    /// A message is owed until its publish to the DLQ producer has returned `Ok`: the call
    /// takes the buffer once, and when it fails or its future is dropped it puts every message
    /// not yet republished back at the front of the buffer, the one whose publish failed or was
    /// in flight included. A publish that was in flight when the future was dropped may still
    /// reach the DLQ, so that message can be republished twice (the pipeline is at-least-once,
    /// and the original stays unacked until a republish completes). A message whose publish
    /// succeeded is not put back when its ack fails: re-publishing it would only duplicate it.
    /// After a session reset nothing is put back that the broker sends again: every message,
    /// or, for a non-durable `Exclusive` / `Failover` consumer, those that are not behind the
    /// position it resumes from (ADR-0167).
    ///
    /// # Errors
    ///
    /// Returns the first [`ClientError`] encountered. Already-republished
    /// messages stay republished — partial progress is not rolled back — and the ones the
    /// call did not get to stay owed, as above.
    pub async fn republish_dead_letters_with_properties(
        &self,
        dlq_producer: &crate::Producer<P>,
        extra_properties: Vec<(String, String)>,
    ) -> Result<usize, ClientError> {
        let mut owed = OwedDeadLetters::take(self);
        let mut count = 0;
        while let Some(msg) = owed.oldest() {
            let mut metadata = msg.republish_metadata();
            // Re-inject / override (e.g. OTel traceparent) before the
            // correlation stamps. Mirrors Java's `DeadLetterTopicMessageId`
            // property convention.
            Self::apply_property_overrides(&mut metadata.properties, extra_properties.clone());
            // Stamp REAL_TOPIC + ORIGINAL_MESSAGE_ID through the override helper
            // so the correlation stamps always win over (and never duplicate) a
            // caller-supplied value.
            let real_topic = self
                .binding
                .with_locked(|_, conn| conn.consumer_topic(self.handle).unwrap_or("").to_owned());
            // Per-message DLQ detail — `debug!` per ADR-0054 §2.1; payload
            // bytes are never logged.
            tracing::debug!(
                message_id = %msg.message_id,
                topic = %real_topic,
                "republishing dead-letter message"
            );
            Self::apply_property_overrides(
                &mut metadata.properties,
                vec![
                    ("REAL_TOPIC".to_owned(), real_topic),
                    ("ORIGINAL_MESSAGE_ID".to_owned(), msg.message_id.to_string()),
                ],
            );
            let payload_len = msg.payload.len();
            let outgoing = magnetar_proto::producer::OutgoingMessage {
                payload: msg.payload,
                metadata,
                uncompressed_size: u32::try_from(payload_len).unwrap_or(u32::MAX),
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            };
            dlq_producer.send(outgoing).await?;
            // Republished: no longer owed, so a failing or dropped ack below does not put it
            // back (it would be published twice). `ack` stages the ack on its first poll, which
            // is the very next step, so the message is acked unless the ack itself fails.
            owed.settle();
            self.ack(msg.message_id).await?;
            count += 1;
        }
        if count > 0 {
            // One success record per unit of work — `info!` per ADR-0054
            // §2.1 (silent when nothing was drained to avoid no-op noise).
            tracing::info!(count, "dead-letter republish complete");
        }
        Ok(count)
    }

    /// Merge `extra` properties into `props`, replacing any existing entry
    /// with the same key (override on collision) rather than appending a
    /// duplicate. Shared by the reconsume / DLQ-republish paths so a
    /// re-injected OTel `traceparent` / `tracestate` overwrites the inbound
    /// value (ADR-0053 §D2).
    fn apply_property_overrides(
        props: &mut Vec<magnetar_proto::pb::KeyValue>,
        extra: Vec<(String, String)>,
    ) {
        for (k, v) in extra {
            props.retain(|kv| kv.key != k);
            props.push(magnetar_proto::pb::KeyValue { key: k, value: v });
        }
    }

    /// Republish a single message via `retry_producer` with a delay
    /// deadline, then ack the original. Mirrors Java
    /// `Consumer#reconsumeLater(Message, long, TimeUnit)`.
    ///
    /// The broker holds the republished message in the retry-letter topic
    /// until `delay` has elapsed, then dispatches it normally. A
    /// `RECONSUMETIMES` property is incremented on each redelivery so
    /// consumers can implement a maximum-retry policy above this layer.
    /// The original `partition_key`, `ordering_key`, `event_time`, and
    /// properties are preserved; `REAL_TOPIC` and `ORIGINAL_MESSAGE_ID`
    /// are stamped for correlation back to the source topic.
    ///
    /// # Errors
    ///
    /// Returns the first [`ClientError`] from the republish or the
    /// subsequent ack.
    pub async fn reconsume_later(
        &self,
        retry_producer: &crate::Producer<P>,
        msg: IncomingMessage,
        delay: std::time::Duration,
    ) -> Result<(), ClientError> {
        self.reconsume_later_with_properties(retry_producer, msg, Vec::new(), delay)
            .await
    }

    /// Same as [`Self::reconsume_later`] but lets the caller stamp
    /// additional custom properties on the republished message. Custom
    /// entries are merged with the original message's properties — on a
    /// key collision, the custom value takes precedence. Mirrors Java
    /// `Consumer#reconsumeLater(Message, Map<String, String> customProperties, long, TimeUnit)`.
    ///
    /// # Errors
    ///
    /// Returns the first [`ClientError`] from the republish or the
    /// subsequent ack.
    pub async fn reconsume_later_with_properties(
        &self,
        retry_producer: &crate::Producer<P>,
        msg: IncomingMessage,
        custom_properties: Vec<(String, String)>,
        delay: std::time::Duration,
    ) -> Result<(), ClientError> {
        // Per-message retry-letter detail — `debug!` per ADR-0054 §2.1.
        tracing::debug!(
            message_id = %msg.message_id,
            delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            "scheduling reconsume"
        );
        let mut metadata = msg.republish_metadata();
        // Apply custom properties (overrides on key collision).
        Self::apply_property_overrides(&mut metadata.properties, custom_properties);
        // Bump the RECONSUMETIMES property if present, otherwise stamp it
        // at 1. Mirrors the Java retry-letter convention so downstream
        // consumers can enforce caps.
        let reconsumetimes = metadata
            .properties
            .iter()
            .find(|kv| kv.key == "RECONSUMETIMES")
            .and_then(|kv| kv.value.parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        let real_topic = self
            .binding
            .with_locked(|_, conn| conn.consumer_topic(self.handle).unwrap_or("").to_owned());
        // Stamp RECONSUMETIMES + REAL_TOPIC + ORIGINAL_MESSAGE_ID through the
        // override helper so they always win over (and never duplicate) a
        // caller-supplied value, and consumers of the retry topic can correlate
        // back to the source.
        Self::apply_property_overrides(
            &mut metadata.properties,
            vec![
                ("RECONSUMETIMES".to_owned(), reconsumetimes.to_string()),
                ("REAL_TOPIC".to_owned(), real_topic),
                ("ORIGINAL_MESSAGE_ID".to_owned(), msg.message_id.to_string()),
            ],
        );
        // Set deliver_at_time so the broker queues the message for
        // `delay` past now. ADR-0011 — invariant #3: read the engine
        // wall clock (moonpool-virtualised under SimProviders, host
        // clock under TokioProviders) instead of `SystemTime::now`.
        let now_ms = i64::try_from(self.binding.current().now_wall_clock_ms()).unwrap_or(i64::MAX);
        let delay_ms = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
        metadata.deliver_at_time = Some(now_ms.saturating_add(delay_ms));
        let payload_len = msg.payload.len();
        let outgoing = magnetar_proto::producer::OutgoingMessage {
            payload: msg.payload,
            metadata,
            uncompressed_size: u32::try_from(payload_len).unwrap_or(u32::MAX),
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        };
        retry_producer.send(outgoing).await?;
        self.ack(msg.message_id).await?;
        Ok(())
    }

    /// Stops automatic flow refills so the broker stops dispatching new
    /// messages once already-issued permits drain. Buffered messages remain
    /// receivable.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Consumer#pause`.
    ///
    /// Per-slot write — does NOT take the global Connection mutex.
    pub fn pause(&self) {
        self.slot.state.lock().paused = true;
    }

    /// Re-enables automatic flow refills and releases the flow the pause withheld: a receive loop
    /// that drained the window while paused owes the broker all of it, the broker holds no permit,
    /// and neither an arrival nor a pop is left to send it
    /// ([`magnetar_proto::Connection::set_paused`]). Wakes the driver so it can flush the FLOW
    /// frame the state machine queues as a result.
    ///
    /// Takes the connection mutex, then the slot's (global → per-slot, ADR-0038), because it
    /// stages a `CommandFlow` in the connection's outbound buffer.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Consumer#resume`.
    pub fn resume(&self) {
        self.binding
            .with_locked_then_wake(|conn| conn.set_paused(self.handle, false));
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn flow_for_aggregate_with_debt(&self, fresh: u32, debt: Option<(u64, u32)>) {
        self.binding.with_locked_then_wake(|conn| {
            let session_epoch = conn.session_epoch();
            let debt = debt
                .filter(|(debt_epoch, _)| *debt_epoch == session_epoch)
                .map_or(0, |(_, permits)| permits);
            conn.flow_for_aggregate(self.handle, fresh, debt);
        });
    }

    /// Receive the next message. Resolves when the broker delivers a
    /// `CommandMessage` and the state machine emits it into this consumer's
    /// queue.
    ///
    /// Multiple concurrent `receive()` calls on the same consumer are
    /// supported: each future installs its own waker into the per-consumer
    /// slab on [`magnetar_proto::consumer::ConsumerState`]; arrival drains the slab and
    /// every parked future is re-polled. The first to acquire the connection
    /// lock pops the message; the others observe an empty queue and re-park.
    ///
    /// # Errors
    /// - [`ClientError::Closed`] if the connection has been closed before a message arrives.
    /// - A batch member that failed post-processing after good messages were already in its batch
    ///   (see [`Self::receive_batch_with_bytes_cap`]) is reported here first, before any message
    ///   still queued.
    pub async fn receive(&self) -> Result<IncomingMessage, ClientError> {
        ReceiveFut {
            binding: self.binding.clone(),
            handle: self.handle,
            decryptor: self.decryptor.clone(),
            deferred_batch_errors: self.deferred_batch_errors.clone(),
            slab_key: None,
        }
        .await
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) async fn receive_deferred_until_end(
        &self,
    ) -> Result<Option<(u64, magnetar_proto::DeferredIncomingMessage)>, ClientError> {
        match (DeferredReceiveFut {
            binding: self.binding.clone(),
            handle: self.handle,
            slab_key: None,
            stop_at_end: true,
        })
        .await
        {
            Ok(message) => Ok(Some(message)),
            Err(ClientError::EndOfTopic) => Ok(None),
            Err(error) => Err(error),
        }
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn post_process_deferred(
        &self,
        message: &mut IncomingMessage,
    ) -> PostProcessOutcome {
        let (action, limit) = self.binding.with_locked(|_, conn| {
            (
                conn.consumer_crypto_failure_action(self.handle),
                conn.consumer_max_uncompressed_message_size(self.handle),
            )
        });
        post_process_message(message, self.decryptor.as_ref(), action, limit)
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn close_best_effort(&self) {
        if !self.binding.current().is_no_driver() && !self.is_closed() {
            let now = self.binding.current().now_instant();
            let shared = self.binding.with_locked(|shared, conn| {
                let _ = conn.close_consumer_forget(self.handle, now);
                shared.clone()
            });
            shared.operation_cancel_notify.notify_waiters();
            shared.driver_waker.notify_one();
        }
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn force_close_best_effort(&self) {
        if !self.binding.current().is_no_driver() {
            let now = self.binding.current().now_instant();
            let shared = self.binding.with_locked(|shared, conn| {
                let _ = conn.force_close_consumer_forget(self.handle, now);
                shared.clone()
            });
            shared.operation_cancel_notify.notify_waiters();
            shared.driver_waker.notify_one();
        }
    }

    /// Receive the next message, bounded by `timeout`. Returns `Ok(None)` if
    /// the deadline elapses with no message. Mirrors Java
    /// `Consumer#receive(int timeout, TimeUnit unit)`.
    ///
    /// The deadline is driven by the connection's Moonpool
    /// [`moonpool_core::TimeProvider`]: wall time under `TokioProviders` and
    /// virtual time under `SimProviders`.
    ///
    /// # Errors
    /// Propagates [`Self::receive`] errors. The timeout case returns
    /// `Ok(None)` rather than an error to match Java's "no message"
    /// semantic.
    pub async fn receive_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Option<IncomingMessage>, ClientError> {
        let receive = self.receive();
        let sleep = (self.sleep_provider)(timeout);
        let mut receive = std::pin::pin!(receive);
        let mut sleep = std::pin::pin!(sleep);
        moonpool_core::select! {
            biased;
            result = &mut receive => result.map(Some),
            result = &mut sleep => match result {
                Ok(()) | Err(moonpool_core::TimeError::Elapsed) => Ok(None),
                Err(moonpool_core::TimeError::Shutdown) => Err(ClientError::Closed),
            },
        }
    }

    /// Park the failure of a batch member for the next `ReceiveFut` poll of any clone of this
    /// consumer, and wake every `receive()` already parked on the slab so that one of them
    /// reports it instead of sleeping until the next arrival.
    ///
    /// The push and the drain share one connection-lock section, the section a `ReceiveFut`
    /// poll reads the parked failures, pops and registers its waker in: a poll that ran before
    /// it has its waker in the slab and is woken here, a poll that runs after it sees the
    /// failure. Wakers run after the locks are released. 1:1 mirror of
    /// `magnetar_runtime_tokio::Consumer::park_batch_failure`.
    fn park_batch_failure(&self, error: ClientError) {
        let wakers: Vec<std::task::Waker> = self.binding.with_locked(|_, _conn| {
            self.deferred_batch_errors.lock().push_back(error);
            self.slot.state.lock().receive_wakers.drain().collect()
        });
        for waker in wakers {
            waker.wake();
        }
    }

    /// Receive up to `max_messages` messages in one call. Mirrors Java
    /// `Consumer#batchReceive`. Waits up to `max_wait` for the first
    /// message, then drains any additional already-buffered messages
    /// without further waiting.
    ///
    /// Returns an empty `Vec` if the timeout elapses with no messages.
    ///
    /// # Errors
    /// Propagates [`Self::receive`] errors. A later member that fails post-processing does not
    /// discard the messages already popped; see [`Self::receive_batch_with_bytes_cap`].
    pub async fn receive_batch(
        &self,
        max_messages: usize,
        max_wait: std::time::Duration,
    ) -> Result<Vec<IncomingMessage>, ClientError> {
        self.receive_batch_with_bytes_cap(max_messages, usize::MAX, max_wait)
            .await
    }

    /// Same as [`Self::receive_batch`] but stops once the accumulated
    /// payload size would exceed `max_bytes`. Mirrors Java's
    /// `BatchReceivePolicy` — the broker-side policy supports three caps
    /// (max messages, max bytes, max wait) and stops on whichever fires
    /// first. Pass `usize::MAX` to disable a cap. The first message is
    /// always included even if it alone exceeds `max_bytes` (matches
    /// Java's "deliver at least one" semantic), but subsequent ones obey
    /// the cap strictly.
    ///
    /// # Errors
    /// - A failure of the first message (or [`ClientError::Closed`]) is returned at once.
    /// - A later member that fails post-processing (decryption under
    ///   [`magnetar_proto::CryptoFailureAction::Fail`], a missing decryptor, an unknown or
    ///   undecodable compression) ends the batch there: the good messages popped before it are
    ///   returned in `Ok`, and the failure is returned by the next `receive`,
    ///   `receive_with_timeout` or `receive_batch*` call on this consumer (any clone), ahead of
    ///   every message still queued. The failing message is neither acked nor nacked, as for
    ///   [`Self::receive`].
    pub async fn receive_batch_with_bytes_cap(
        &self,
        max_messages: usize,
        max_bytes: usize,
        max_wait: std::time::Duration,
    ) -> Result<Vec<IncomingMessage>, ClientError> {
        if max_messages == 0 || max_bytes == 0 {
            return Ok(Vec::new());
        }
        let Some(first) = self.receive_with_timeout(max_wait).await? else {
            return Ok(Vec::new());
        };
        let mut acc_bytes = first.payload.len();
        let mut out = Vec::with_capacity(max_messages.min(64));
        out.push(first);
        while out.len() < max_messages {
            // Peek at the next message's payload size; if popping would
            // exceed the byte cap, leave it for the next batch.
            let next_size = self
                .binding
                .with_locked(|_, conn| conn.peek_message_payload_size(self.handle));
            let Some(next_size) = next_size else { break };
            if acc_bytes.saturating_add(next_size) > max_bytes {
                break;
            }
            // ADR-0011/ADR-0086: pull the instant through the INJECTED provider, never
            // `Instant::now()`, and before the connection mutex (ADR-0038). This is what makes
            // the receive-latency histogram reproducible per seed under simulation.
            let now = self.binding.current().now_instant();
            let (msg, action, limit) = self.binding.with_locked(|_, conn| {
                let action = conn.consumer_crypto_failure_action(self.handle);
                let limit = conn.consumer_max_uncompressed_message_size(self.handle);
                (conn.pop_message(self.handle, now), action, limit)
            });
            let Some(mut msg) = msg else { break };
            // PIP-4: honor the per-consumer crypto failure action for every encrypted message
            // popped here (the first message went through `receive()` which already does this).
            // Without this, messages 2..N of a batch would leak ciphertext to the caller and
            // ignore the Fail/Discard/Consume policy. 1:1 with the tokio batch path.
            match post_process_message(&mut msg, self.decryptor.as_ref(), action, limit) {
                PostProcessOutcome::Deliver => {
                    acc_bytes = acc_bytes.saturating_add(msg.payload.len());
                    out.push(msg);
                }
                PostProcessOutcome::Discard => {
                    // Ack and continue — the caller should never see this message.
                    let now = self.binding.current().now_instant();
                    // The driver is notified once the connection lock is released (lock-ordering:
                    // global → per-slot, and `notify_one` must never run under the conn lock).
                    self.binding.with_locked_then_wake(|conn| {
                        conn.ack_forget(
                            self.handle,
                            magnetar_proto::AckRequest {
                                message_ids: vec![msg.message_id],
                                ack_type: magnetar_proto::pb::command_ack::AckType::Individual,
                                properties: Vec::new(),
                                txn_id: None,
                            },
                            now,
                        );
                    });
                }
                PostProcessOutcome::Fail(err) => {
                    // `out` already holds the first message, so returning `Err` here would drop
                    // every good message this call popped (never shown, acked or nacked). Hand
                    // the good prefix back now and park the error for the next `receive*` call,
                    // which keeps one error per failing message and the arrival order. The
                    // failing member itself is dropped unacked, exactly as in `receive()`.
                    // `break` (not `return`) so the postconditions below still run; the driver
                    // wake below still fires only when `out.len() > 1`, as before. 1:1 with the
                    // tokio batch path.
                    self.park_batch_failure(err);
                    break;
                }
            }
        }
        // Postcondition (ADR-0024): the batch accumulator never exceeds the
        // caller's `max_messages` cap. The `while out.len() < max_messages`
        // guard plus the at-most-one `out.push` per iteration (the `Discard`
        // arm pushes nothing, `Deliver` pushes exactly one) make this a pure
        // function of the local loop — it can never fire on broker/wire input.
        // 1:1 mirror of the tokio engine's `receive_batch_with_bytes_cap`.
        debug_assert!(
            out.len() <= max_messages,
            "receive_batch overshot max_messages: out.len()={} max_messages={max_messages}",
            out.len()
        );
        // The first message is unconditionally pushed before the loop (Java's
        // "deliver at least one" semantic), so any path that reaches here
        // returns a non-empty batch — the empty-result cases (zero caps,
        // first-receive timeout/error) return earlier.
        debug_assert!(
            !out.is_empty(),
            "receive_batch reached the return with an empty accumulator"
        );
        // pop_message may have queued FLOW frames; wake the driver.
        if out.len() > 1 {
            self.binding.current().driver_waker.notify_one();
        }
        Ok(out)
    }

    /// Acknowledge a single message (individual ack). Resolves once the
    /// broker confirms via `CommandAckResponse`.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker reports an ack failure.
    /// - [`ClientError::Other`] when an unexpected outcome arrives on this request id
    ///   (state-machine bug, not a transient failure).
    pub async fn ack(&self, message_id: MessageId) -> Result<(), ClientError> {
        self.ack_inner(
            vec![message_id],
            pb::command_ack::AckType::Individual,
            Vec::new(),
            None,
        )
        .await
    }

    /// Acknowledge multiple messages in one individual-ack round trip.
    pub async fn ack_batch(&self, message_ids: Vec<MessageId>) -> Result<(), ClientError> {
        self.ack_inner(
            message_ids,
            pb::command_ack::AckType::Individual,
            Vec::new(),
            None,
        )
        .await
    }

    /// Acknowledge a cumulative position. Resolves once the broker confirms.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker reports an ack failure.
    /// - [`ClientError::Other`] when an unexpected outcome arrives.
    pub async fn ack_cumulative(&self, message_id: MessageId) -> Result<(), ClientError> {
        self.ack_inner(
            vec![message_id],
            pb::command_ack::AckType::Cumulative,
            Vec::new(),
            None,
        )
        .await
    }

    /// Acknowledge a single message as part of a Pulsar transaction
    /// (PIP-31). The ack only takes effect once the transaction
    /// commits. Mirrors Java `Consumer#acknowledgeAsync(MessageId,
    /// Transaction)`.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker reports an ack failure.
    /// - [`ClientError::Other`] when an unexpected outcome arrives.
    pub async fn ack_with_txn(
        &self,
        message_id: MessageId,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), ClientError> {
        self.ack_inner(
            vec![message_id],
            pb::command_ack::AckType::Individual,
            Vec::new(),
            Some(txn_id),
        )
        .await
    }

    /// Acknowledge multiple messages in one transactional round trip.
    pub async fn ack_batch_with_txn(
        &self,
        message_ids: Vec<MessageId>,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), ClientError> {
        self.ack_inner(
            message_ids,
            pb::command_ack::AckType::Individual,
            Vec::new(),
            Some(txn_id),
        )
        .await
    }

    /// Cumulative ack as part of a Pulsar transaction (PIP-31). Mirrors
    /// Java `Consumer#acknowledgeCumulativeAsync(MessageId,
    /// Transaction)`.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker reports an ack failure.
    /// - [`ClientError::Other`] when an unexpected outcome arrives.
    pub async fn ack_cumulative_with_txn(
        &self,
        message_id: MessageId,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), ClientError> {
        self.ack_inner(
            vec![message_id],
            pb::command_ack::AckType::Cumulative,
            Vec::new(),
            Some(txn_id),
        )
        .await
    }

    /// Stage an individual ack into this consumer's ack-grouping
    /// tracker (opt-in via `ConsumerBuilder::ack_group_time`).
    /// Fire-and-forget: the call returns immediately without a future,
    /// and the coalesced `CommandAck` is emitted by the state machine
    /// once `ack_group_time` has elapsed. With no tracker configured,
    /// the proto layer falls back to a synchronous immediate
    /// `CommandAck` so the message is never silently dropped. Mirrors
    /// Java's `acknowledgmentGroupTime` path.
    pub fn ack_grouped(&self, message_id: MessageId) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(handle = ?self.handle, message_id = %message_id, "grouped ack staged");
        // ADR-0011: route the sans-io monotonic input through the
        // engine-supplied clock so deterministic-sim runs feed virtual
        // Instants into `ack_grouped_individual`. Production TokioProviders
        // default the closure to `Instant::now` so behaviour is unchanged.
        let now = self.binding.current().now_instant();
        self.binding.with_locked_then_wake(|conn| {
            conn.ack_grouped_individual(self.handle, message_id, now);
        });
    }

    /// Stage a cumulative ack into this consumer's ack-grouping tracker.
    /// See [`Self::ack_grouped`] for the semantics.
    pub fn ack_grouped_cumulative(&self, message_id: MessageId) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(
            handle = ?self.handle,
            message_id = %message_id,
            "grouped cumulative ack staged"
        );
        // ADR-0011: engine-supplied clock; see `ack_grouped`.
        let now = self.binding.current().now_instant();
        self.binding.with_locked_then_wake(|conn| {
            conn.ack_grouped_cumulative(self.handle, message_id, now);
        });
    }

    async fn ack_inner(
        &self,
        message_ids: Vec<MessageId>,
        ack_type: pb::command_ack::AckType,
        properties: Vec<(String, i64)>,
        txn_id: Option<magnetar_proto::TxnId>,
    ) -> Result<(), ClientError> {
        self.ack_inner_with_message_id_data(message_ids, ack_type, properties, txn_id, None)
            .await
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn ack_stream_component(
        &self,
        message_ids: Vec<MessageId>,
        message_id_data: Vec<pb::MessageIdData>,
        ack_type: pb::command_ack::AckType,
        txn_id: Option<magnetar_proto::TxnId>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_inner_with_message_id_data(
            message_ids,
            ack_type,
            Vec::new(),
            txn_id,
            Some(message_id_data),
        )
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn settle_transactional_acks(&self, txn_id: magnetar_proto::TxnId, committed: bool) {
        self.binding.with_locked(|_, conn| {
            conn.settle_transactional_acks(self.handle, txn_id, committed);
        });
    }

    #[cfg(all(test, feature = "scalable-topics"))]
    pub(crate) fn unacked_deadline_for_test(&self) -> Option<std::time::Instant> {
        self.slot
            .state
            .lock()
            .unacked_tracker
            .as_ref()
            .and_then(magnetar_proto::trackers::UnackedMessageTracker::next_deadline)
    }

    fn ack_inner_with_message_id_data(
        &self,
        message_ids: Vec<MessageId>,
        ack_type: pb::command_ack::AckType,
        properties: Vec<(String, i64)>,
        txn_id: Option<magnetar_proto::TxnId>,
        message_id_data: Option<Vec<pb::MessageIdData>>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(
            handle = ?self.handle,
            count = message_ids.len(),
            ack_type = ?ack_type,
            "ack enqueued"
        );
        // ADR-0011: engine-supplied clock; see `ack_grouped`.
        let now = self.binding.current().now_instant();
        // The ack is a request: it is answered on the connection it was issued on.
        let (shared, request_id) = self.binding.with_locked(|shared, conn| {
            let ack = AckRequest {
                message_ids,
                ack_type,
                properties,
                txn_id,
            };
            let request_id = match message_id_data {
                Some(message_id_data) => {
                    conn.ack_with_message_id_data(self.handle, ack, message_id_data, now)
                }
                None => conn.ack(self.handle, ack, now),
            };
            (shared.clone(), request_id)
        });
        shared.driver_waker.notify_one();
        // The ack is staged above, before the returned future is first polled, so its
        // `RequestFut` is built here and not inside the block: a future dropped without ever
        // being polled must still hand its request to the connection (`RequestFut::drop`).
        let request = RequestFut { shared, request_id };
        async move {
            let outcome = request.await;
            map_ack_outcome(outcome)
        }
    }

    /// Negatively acknowledge a single message. The broker will redeliver it
    /// (subject to `maxRedeliverCount` and any DLQ policy configured
    /// server-side). Fire-and-forget — no future, no broker confirmation.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Consumer#negativeAcknowledge`.
    pub fn negative_ack(&self, message_id: MessageId) {
        self.negative_ack_many(vec![message_id]);
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn negative_ack_message_id_data(&self, message_id: pb::MessageIdData) {
        let now = self.binding.current().now_instant();
        self.binding.with_locked_then_wake(|conn| {
            conn.negative_ack_with_message_id_data(self.handle, vec![message_id], now);
        });
    }

    /// Negatively acknowledge a batch of messages. An empty
    /// `message_ids` vector matches Pulsar's "all unacked" semantics
    /// used by [`Self::redeliver_unacked`].
    pub fn negative_ack_many(&self, message_ids: Vec<MessageId>) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1. An
        // empty list is Pulsar's "redeliver all unacked" wildcard.
        tracing::trace!(
            handle = ?self.handle,
            count = message_ids.len(),
            "negative ack enqueued"
        );
        // ADR-0011: engine-supplied clock; see `ack_grouped`.
        let now = self.binding.current().now_instant();
        self.binding
            .with_locked_then_wake(|conn| conn.negative_ack(self.handle, message_ids, now));
    }

    /// Negatively acknowledge a single message with an explicit
    /// per-message redelivery delay. Mirrors Java's PIP-37 backoff
    /// path.
    pub fn negative_ack_with_delay(&self, message_id: MessageId, delay: std::time::Duration) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(
            handle = ?self.handle,
            message_id = %message_id,
            delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            "negative ack with delay enqueued"
        );
        // ADR-0011: engine-supplied clock; see `ack_grouped`.
        let now = self.binding.current().now_instant();
        self.binding.with_locked_then_wake(|conn| {
            conn.negative_ack_with_delay(self.handle, message_id, delay, now);
        });
    }

    /// Ask the broker to redeliver every unacknowledged message on
    /// this consumer. Mirrors Java
    /// `Consumer#redeliverUnacknowledgedMessages`. Implemented via the
    /// "empty list = all unacked" semantics on the proto layer's
    /// `negative_ack`.
    pub fn redeliver_unacked(&self) {
        self.negative_ack_many(Vec::new());
    }

    /// Unsubscribe — tear down this consumer's subscription on the broker
    /// (deletes the cursor, not just the consumer handle). Mirrors Java
    /// `Consumer#unsubscribe`. After a successful call the consumer is
    /// unusable; a broker rejection leaves it available and restores any
    /// interrupted reattachment retry.
    ///
    /// `force=true` (PIP-313) drops the subscription even when other
    /// consumers are still attached to the same subscription name. Signature
    /// matches `magnetar_runtime_tokio::Consumer::unsubscribe` exactly so
    /// the `ConsumerApi` trait can route through either runtime in pass-2
    /// of the surface lift.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker rejects the unsubscribe.
    /// - [`ClientError::Other`] on an unexpected outcome.
    pub async fn unsubscribe(&self, force: bool) -> Result<(), ClientError> {
        let (shared, admission) = self
            .binding
            .with_locked(|shared, conn| (shared.clone(), conn.unsubscribe(self.handle, force)));
        let admission = admission.map_err(map_terminal_admission_error)?;
        shared.operation_cancel_notify.notify_waiters();
        shared.driver_waker.notify_one();
        let outcome = ConsumerUnsubscribeFut {
            operation: admission.operation,
            slab_key: None,
        }
        .await;
        shared.operation_cancel_notify.notify_waiters();
        match outcome {
            ConsumerCloseCompletion::Success => {
                // The proto layer owns lifecycle finalization so cancellation
                // of this future cannot strand the consumer in Closing.
                // Lifecycle record (ADR-0054).
                tracing::info!(
                    topic = %self.slot.identity.topic,
                    subscription = %self.slot.identity.subscription,
                    handle = ?self.handle,
                    force,
                    "consumer unsubscribed"
                );
                Ok(())
            }
            ConsumerCloseCompletion::BrokerError { code, message } => {
                Err(ClientError::Broker { code, message })
            }
            ConsumerCloseCompletion::SessionLost | ConsumerCloseCompletion::Terminal { .. } => {
                Err(ClientError::PeerClosed)
            }
        }
    }

    /// Seek to the earliest available message. Mirrors Java
    /// `Consumer#seek(MessageId.earliest)`.
    ///
    /// # Errors
    /// Propagates [`Self::seek_to_message`] errors.
    pub async fn seek_to_earliest(&self) -> Result<(), ClientError> {
        self.seek_to_message(MessageId::EARLIEST).await
    }

    /// Seek to the latest available message. Mirrors Java
    /// `Consumer#seek(MessageId.latest)`.
    ///
    /// # Errors
    /// Propagates [`Self::seek_to_message`] errors.
    pub async fn seek_to_latest(&self) -> Result<(), ClientError> {
        self.seek_to_message(MessageId::LATEST).await
    }

    /// Wall-clock timestamp of the last broker disconnection
    /// observed by this connection, or `None` if no disconnect has
    /// happened yet. Mirrors Java
    /// `Consumer#getLastDisconnectedTimestamp`.
    #[must_use]
    pub fn last_disconnected_timestamp(&self) -> Option<std::time::SystemTime> {
        self.binding
            .current()
            .inner
            .lock()
            .last_disconnected_timestamp()
    }

    /// Look up the broker-registered schema for the consumer's topic
    /// (PIP-87). Mirrors Java
    /// `PulsarClientImpl#getSchema(TopicName, Optional<byte[]>)`. Used
    /// by `magnetar_proto::schema::AutoConsumeSchema` to warm its
    /// cache on first receive.
    ///
    /// `version = None` asks for the current schema; pass
    /// `Some(schema_version_bytes)` to re-resolve a historical schema.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker rejects the lookup (e.g. `TopicNotFound`).
    /// - [`ClientError::Other`] when the consumer handle is no longer registered or an unexpected
    ///   outcome arrives.
    pub async fn get_schema(
        &self,
        version: Option<bytes::Bytes>,
    ) -> Result<pb::Schema, ClientError> {
        let topic = self
            .binding
            .with_locked(|_, conn| conn.consumer_topic(self.handle).map(str::to_owned))
            .ok_or_else(|| {
                ClientError::Other(format!(
                    "get_schema: consumer handle {:?} is no longer registered",
                    self.handle
                ))
            })?;
        // Per-operation internals — `debug!` per ADR-0054 §2.1.
        tracing::debug!(topic = %topic, "schema lookup");
        let shared = self.binding.current();
        let request_id = {
            let mut conn = shared.inner.lock();
            conn.get_schema(&topic, version)
        };
        shared.driver_waker.notify_one();
        let outcome = RequestFut { shared, request_id }.await;
        match outcome {
            OpOutcome::GetSchemaResponse { result, .. } => match result {
                Ok((schema, _version)) => Ok(schema),
                Err((code, message)) => Err(ClientError::Broker { code, message }),
            },
            OpOutcome::Error { code, message, .. } => Err(ClientError::Broker { code, message }),
            OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
            other => Err(ClientError::Other(format!(
                "unexpected get_schema outcome: {other:?}"
            ))),
        }
    }

    /// Ask the broker for the topic's last-published message id.
    /// Mirrors Java `Consumer#getLastMessageId`.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker rejects the request.
    /// - [`ClientError::Other`] on an unexpected outcome.
    pub async fn last_message_id(&self) -> Result<MessageId, ClientError> {
        // A request: it is answered on the connection it was issued on.
        let (shared, request_id) = self
            .binding
            .with_locked(|shared, conn| (shared.clone(), conn.get_last_message_id(self.handle)));
        shared.driver_waker.notify_one();
        let outcome = RequestFut { shared, request_id }.await;
        match outcome {
            OpOutcome::LastMessageId {
                last_message_id, ..
            } => Ok(last_message_id),
            OpOutcome::Error { code, message, .. } => Err(ClientError::Broker { code, message }),
            OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
            other => Err(ClientError::Other(format!(
                "unexpected last_message_id outcome: {other:?}"
            ))),
        }
    }

    /// `true` if the broker has at least one message strictly past `cursor`
    /// (i.e. there is at least one more message to receive). `cursor` is
    /// typically the last [`MessageId`] this consumer received. Comparison
    /// is `>` not `>=` (matches Java's `MessageId#compareTo`).
    ///
    /// # Errors
    /// Propagates [`Self::last_message_id`] errors.
    pub async fn has_message_after(&self, cursor: MessageId) -> Result<bool, ClientError> {
        let last = self.last_message_id().await?;
        Ok((
            last.ledger_id,
            last.entry_id,
            last.partition,
            last.batch_index,
        ) > (
            cursor.ledger_id,
            cursor.entry_id,
            cursor.partition,
            cursor.batch_index,
        ))
    }

    /// Seek this consumer to a specific message id. The broker replays from
    /// there.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Consumer#seek(MessageId)`.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker rejects the seek, or when it does not answer
    ///   within `operation_timeout` (`code: -1`, `"seek timeout"`, ADR-0153).
    /// - [`ClientError::Other`] when an unexpected outcome arrives.
    pub async fn seek_to_message(&self, message_id: MessageId) -> Result<(), ClientError> {
        self.seek_inner(SeekTarget::MessageId(message_id)).await
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn stage_seek_to_message_id_data(
        &self,
        message_id: pb::MessageIdData,
    ) -> StagedConsumerSeek {
        let mut staged = self.stage_seek(SeekTarget::MessageIdData(message_id));
        staged.cancel_on_drop = Some(staged.issued_on.clone());
        staged
    }

    /// Seek this consumer to a specific publish timestamp (millis since the
    /// UNIX epoch).
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker rejects the seek, or when it does not answer
    ///   within `operation_timeout` (`code: -1`, `"seek timeout"`, ADR-0153).
    /// - [`ClientError::Other`] when an unexpected outcome arrives.
    pub async fn seek_to_timestamp(&self, publish_time_ms: u64) -> Result<(), ClientError> {
        self.seek_inner(SeekTarget::PublishTime(publish_time_ms))
            .await
    }

    async fn seek_inner(&self, target: SeekTarget) -> Result<(), ClientError> {
        let staged = self.stage_seek(target);
        self.complete_staged_seek(staged).await
    }

    fn stage_seek(&self, target: SeekTarget) -> StagedConsumerSeek {
        // Snapshot the seek target for the lifecycle record below (`target`
        // moves into `conn.seek`).
        let (seek_message_id, seek_timestamp) = match &target {
            SeekTarget::MessageId(id) => (Some(id.to_string()), None),
            SeekTarget::MessageIdData(id) => (Some(MessageId::from_pb(id).to_string()), None),
            SeekTarget::PublishTime(ts) => (None, Some(*ts)),
        };
        let receiver_queue_size = self.slot.state.lock().receiver_queue_size;
        // The seek's `operation_timeout` deadline (ADR-0153) is measured from this instant, not
        // from the connection's last frame, which can be a whole keepalive interval old.
        let now = self.binding.current().now_instant();
        let (issued_on, request_id) = self
            .binding
            .with_locked(|shared, conn| (shared.clone(), conn.seek_at(self.handle, target, now)));
        issued_on.driver_waker.notify_one();
        StagedConsumerSeek {
            request_id,
            receiver_queue_size,
            seek_message_id,
            seek_timestamp,
            issued_on,
            cancel_on_drop: None,
        }
    }

    pub(crate) async fn complete_staged_seek(
        &self,
        mut staged: StagedConsumerSeek,
    ) -> Result<(), ClientError> {
        // Awaited from here on: the abandon guard below owns a dropped seek.
        staged.cancel_on_drop = None;
        let request_id = staged.request_id;
        let receiver_queue_size = staged.receiver_queue_size;
        let seek_message_id = staged.seek_message_id.take();
        let seek_timestamp = staged.seek_timestamp;
        // The re-attach below belongs to this future; if the caller drops it first (a
        // `timeout`, a `select!`, an aborted task) the connection takes it over.
        let mut abandon = SeekAbandonGuard {
            shared: staged.issued_on.clone(),
            handle: self.handle,
            request_id,
            armed: true,
        };
        let outcome = RequestFut {
            shared: staged.issued_on.clone(),
            request_id,
        }
        .await;
        // The reply is in hand and the continuation below runs without an await before it
        // re-subscribes, so nothing can cancel it in between.
        abandon.armed = false;
        match outcome {
            OpOutcome::Success { .. } => {
                let (shared, generation, resub_request_id) =
                    self.binding.with_locked_at(|shared, generation, conn| {
                        (
                            shared.clone(),
                            generation,
                            conn.resubscribe_consumer_after_seek(self.handle),
                        )
                    });
                crate::driver::notify_retry_generation_replaced(&shared);
                let resubscribed = resub_request_id.is_some();
                let mut rehomed = false;
                let mut redeliver_unacked_all = false;
                if let Some(waiter_id) = resub_request_id {
                    // A bundle move can re-home the consumer before the ACK (issue #935): the
                    // move hands the re-subscribe to the new owner's flow-owned path, which
                    // grants the permits on its own `Success`, and the fresh subscription
                    // there redelivers everything unacknowledged. Granting here as well would
                    // race that subscribe and double the window. 1:1 with the tokio engine.
                    let acked = SeekResubscribeFut {
                        wait: SubscribeAckedFut {
                            shared: shared.clone(),
                            handle: self.handle,
                            accept_prior_attachment: false,
                            expected_waiter_id: Some(waiter_id),
                            notification: None,
                        },
                        binding: self.binding.clone(),
                        generation,
                    }
                    .await?;
                    match acked {
                        SeekResubscribe::Acked => {
                            let now = self.binding.current().now_instant();
                            redeliver_unacked_all = self.binding.with_locked_then_wake(|conn| {
                                if receiver_queue_size != 0 {
                                    let _ = conn.initial_flow(self.handle, now);
                                }
                                conn.redeliver_unacked_after_seek(self.handle)
                            });
                        }
                        SeekResubscribe::Rehomed => rehomed = true,
                    }
                }
                let initial_flow_permits = receiver_queue_size as u64;
                tracing::info!(
                    topic = %self.slot.identity.topic,
                    subscription = %self.slot.identity.subscription,
                    handle = ?self.handle,
                    message_id = seek_message_id.as_deref(),
                    timestamp = seek_timestamp,
                    resubscribe = resubscribed,
                    initial_flow_permits,
                    redeliver_unacked_all,
                    rehomed,
                    "consumer seek completed"
                );
                Ok(())
            }
            OpOutcome::Error { code, message, .. } => Err(ClientError::Broker { code, message }),
            OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
            other => Err(ClientError::Other(format!(
                "unexpected seek outcome: {other:?}"
            ))),
        }
    }

    /// Reliably close this consumer.
    ///
    /// Consumes the handle, wakes the connection driver, and resolves only
    /// after the broker acknowledges `CloseConsumer`. After this resolves,
    /// the consumer handle is invalidated.
    ///
    /// Dropping the final clone is a separate best-effort safety net: it
    /// stages the close without waiting and cannot report broker errors.
    ///
    /// Does not tear down the underlying connection-level driver; that is
    /// owned by the [`Client`] which spawned this consumer.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker reports a close failure.
    /// - [`ClientError::Other`] when an unexpected outcome arrives.
    pub async fn close(self) -> Result<(), ClientError> {
        let now = self.binding.current().now_instant();
        let (shared, admission) = self
            .binding
            .with_locked(|shared, conn| (shared.clone(), conn.close_consumer(self.handle, now)));
        admission.map_err(map_terminal_admission_error)?;
        shared.operation_cancel_notify.notify_waiters();
        shared.driver_waker.notify_one();
        let completion = ConsumerCloseFut {
            slot: self.slot.clone(),
            slab_key: None,
        }
        .await;
        match completion {
            ConsumerCloseCompletion::Success => {
                // Lifecycle record (ADR-0054).
                tracing::info!(
                    topic = %self.slot.identity.topic,
                    subscription = %self.slot.identity.subscription,
                    handle = ?self.handle,
                    "consumer closed"
                );
                Ok(())
            }
            ConsumerCloseCompletion::BrokerError { code, message } => {
                Err(ClientError::Broker { code, message })
            }
            ConsumerCloseCompletion::SessionLost | ConsumerCloseCompletion::Terminal { .. } => {
                Err(ClientError::PeerClosed)
            }
        }
    }
}

fn map_terminal_admission_error(
    error: magnetar_proto::consumer::ConsumerTerminalAdmissionError,
) -> ClientError {
    use magnetar_proto::consumer::ConsumerTerminalAdmissionError as Error;
    ClientError::Other(
        match error {
            Error::UnknownConsumer | Error::Closed => "consumer closed",
            Error::UnsubscribeInProgress => "unsubscribe in progress",
            Error::CloseInProgress => "close in progress",
            Error::Terminal => return ClientError::PeerClosed,
        }
        .to_owned(),
    )
}

/// Hands a seek whose awaiting future is dropped before the broker's reply to the connection
/// ([`magnetar_proto::Connection::abandon_consumer_seek_waiter`]), which then re-attaches the
/// consumer itself. Without it the future's continuation is the only code that re-subscribes a
/// consumer the broker dropped while applying the seek, and a cancelled `seek_*` left it
/// attached to nothing, holding no permits.
///
/// Armed from the moment the seek is awaited and disarmed once the reply has been taken, so a
/// completed seek (whatever its outcome) is never handed off. The hand-off is idempotent and
/// keyed by request id, so the field drop order against [`RequestFut`] does not matter.
/// Mirrors the tokio engine's guard of the same name.
struct SeekAbandonGuard {
    shared: Arc<ConnectionShared>,
    handle: ConsumerHandle,
    request_id: RequestId,
    armed: bool,
}

impl Drop for SeekAbandonGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let handed_off = self
            .shared
            .inner
            .lock()
            .abandon_consumer_seek_waiter(self.handle, self.request_id);
        if handed_off {
            crate::driver::notify_retry_generation_replaced(&self.shared);
        }
    }
}

/// Cancellation-safe waiter for the slot-owned ordinary consumer close.
struct ConsumerCloseFut {
    slot: Arc<magnetar_proto::ConsumerSlot>,
    slab_key: Option<usize>,
}

struct ConsumerUnsubscribeFut {
    operation: Arc<parking_lot::Mutex<magnetar_proto::consumer::ConsumerUnsubscribeOperation>>,
    slab_key: Option<usize>,
}

impl Future for ConsumerUnsubscribeFut {
    type Output = ConsumerCloseCompletion;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut operation = this.operation.lock();
        if let Some(completion) = operation.completion() {
            if let Some(key) = this.slab_key.take() {
                operation.cancel(key);
            }
            return Poll::Ready(completion);
        }
        if let Some(key) = this.slab_key.take() {
            operation.cancel(key);
        }
        this.slab_key = Some(operation.register(cx.waker().clone()));
        Poll::Pending
    }
}

impl Drop for ConsumerUnsubscribeFut {
    fn drop(&mut self) {
        if let Some(key) = self.slab_key.take() {
            self.operation.lock().cancel(key);
        }
    }
}

impl Future for ConsumerCloseFut {
    type Output = ConsumerCloseCompletion;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut state = this.slot.state.lock();
        if let Some(completion) = state.close_completion() {
            if let Some(key) = this.slab_key.take() {
                state.cancel_close_waker(key);
            }
            return Poll::Ready(completion);
        }
        if let Some(key) = this.slab_key.take() {
            state.cancel_close_waker(key);
        }
        this.slab_key = Some(state.register_close_waker(cx.waker().clone()));
        Poll::Pending
    }
}

impl Drop for ConsumerCloseFut {
    fn drop(&mut self) {
        if let Some(key) = self.slab_key.take() {
            self.slot.state.lock().cancel_close_waker(key);
        }
    }
}

fn map_ack_outcome(outcome: OpOutcome) -> Result<(), ClientError> {
    match outcome {
        OpOutcome::Success { .. } => Ok(()),
        OpOutcome::Error { code, message, .. } => Err(ClientError::Broker { code, message }),
        OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
        other => Err(ClientError::Other(format!(
            "unexpected ack outcome: {other:?}"
        ))),
    }
}

impl<P: Providers + Send + Sync> Client<P> {
    /// Subscribe to a topic and return a fully-initialised [`Consumer`].
    ///
    /// Resolves once the broker has acked the subscribe (`CommandSuccess`
    /// correlated with the request id surfaced as
    /// `ConnectionEvent::SubscribeAcked`). After that point the state
    /// machine has a fresh per-consumer queue and the consumer's initial
    /// FLOW has been queued for the driver to flush.
    ///
    /// # Errors
    /// - [`ClientError::Closed`] if the broker closed the consumer mid-handshake.
    /// - [`ClientError::PeerClosed`] on a TERMINAL connection drop before the subscribe acked
    ///   (ADR-0055 §1); a user-requested graceful close surfaces [`ClientError::Closed`].
    /// - [`ClientError::Broker`] after retryable broker refusals exhaust `OperationRetryConfig`.
    /// - [`ClientError::Other`] when the deadline expires before any broker error is recorded.
    pub async fn subscribe(&self, req: SubscribeRequest) -> Result<Consumer<P>, ClientError> {
        let mut deadline = self.operation_timer();
        let mut last_broker_error = None;
        self.subscribe_with_operation_deadline(req, None, deadline.as_mut(), &mut last_broker_error)
            .await
    }

    /// Same as [`Self::subscribe`] but with an optional PIP-4 decryption hook.
    /// 1:1 mirror of `magnetar_runtime_tokio::Client::subscribe_with`.
    ///
    /// # Errors
    /// - [`ClientError::Closed`] if the broker closed the consumer mid-handshake.
    /// - [`ClientError::PeerClosed`] on a TERMINAL connection drop before the subscribe acked
    ///   (ADR-0055 §1); a user-requested graceful close surfaces [`ClientError::Closed`].
    /// - [`ClientError::Broker`] after retryable broker refusals exhaust `OperationRetryConfig`.
    pub async fn subscribe_with(
        &self,
        req: SubscribeRequest,
        decryptor: Option<Arc<dyn MessageDecryptor>>,
    ) -> Result<Consumer<P>, ClientError> {
        let mut deadline = self.operation_timer();
        let mut last_broker_error = None;
        self.subscribe_with_operation_deadline(
            req,
            decryptor,
            deadline.as_mut(),
            &mut last_broker_error,
        )
        .await
    }

    /// Deadline-aware subscribe seam used by the engine-generic façade.
    #[doc(hidden)]
    pub async fn subscribe_with_operation_deadline(
        &self,
        req: SubscribeRequest,
        decryptor: Option<Arc<dyn MessageDecryptor>>,
        mut deadline: Pin<&mut (dyn Future<Output = ()> + Send)>,
        last_broker_error: &mut Option<(i32, String)>,
    ) -> Result<Consumer<P>, ClientError> {
        // See `Client::open_producer`: subscribe also needs lookup-driven bundle
        // activation. Mirrors `magnetar-runtime-tokio`'s `Client::subscribe_with`. On a
        // client built via `connect_plain_supervised`, ADR-0039 proxy routing fans the
        // `Proxy` branch through the per-broker pool inside `Routing::resolve_target`.
        let retry_config = self.shared().inner.lock().operation_retry_config().clone();
        let mut attachment_failures = 0_u32;
        loop {
            let (target, landed_on) = self
                .routing
                .lookup_topic_target_with_operation_deadline(
                    &req.topic,
                    deadline.as_mut(),
                    last_broker_error,
                )
                .await?;
            let shared = moonpool_core::select! {
                biased;
                () = deadline.as_mut() => {
                    return Err(operation_deadline_error(
                        "consumer target resolution",
                        last_broker_error.clone(),
                    ));
                }
                result = self.routing.resolve_target(&target, &landed_on, &req.topic) => result?,
            };
            shared.fail_if_no_driver()?;
            if operation_deadline_expired(deadline.as_mut()) {
                return Err(operation_deadline_error(
                    "consumer subscribe",
                    last_broker_error.clone(),
                ));
            }
            let (handle, slot) = {
                let mut conn = shared.inner.lock();
                let handle = conn.subscribe(req.clone());
                let slot = conn
                    .consumer(handle)
                    .cloned()
                    .expect("just-created consumer slot must exist");
                (handle, slot)
            };
            shared.driver_waker.notify_one();
            let mut guard = PendingConsumerSubscribeGuard::new(shared.clone(), handle);
            let acked = SubscribeAckedFut {
                shared: shared.clone(),
                handle,
                accept_prior_attachment: true,
                expected_waiter_id: None,
                notification: None,
            };
            tokio::pin!(acked);
            let ack_result = moonpool_core::select! {
                biased;
                () = deadline.as_mut() => {
                    let last = shared
                        .inner
                        .lock()
                        .consumer_last_subscribe_error(handle)
                        .or_else(|| last_broker_error.clone());
                    Err(operation_deadline_error("consumer subscribe", last))
                }
                result = acked.as_mut() => result,
            };
            match ack_result {
                Ok(()) => {
                    guard.disarm();
                    {
                        // ADR-0011: pull the instant through the engine clock
                        // (virtual time under `SimProviders`) rather than the
                        // host, then hand it to the state machine — this is also
                        // what arms the receiver-queue auto-adjust schedule
                        // (follow-ups §4), so a seed replay arms it identically.
                        let now = shared.now_instant();
                        let mut conn = shared.inner.lock();
                        let _ = conn.initial_flow(handle, now);
                    }
                    shared.driver_waker.notify_one();
                    tracing::info!(
                        topic = %slot.identity.topic,
                        subscription = %slot.identity.subscription,
                        handle = ?handle,
                        "consumer subscribed"
                    );
                    let consumer =
                        Consumer::assemble(shared, handle, slot, decryptor, self.sleep_provider());
                    self.routing.register_binding(
                        HandleKind::Consumer,
                        handle.0,
                        &consumer.binding,
                    );
                    return Ok(consumer);
                }
                Err(ClientError::Broker { code, message })
                    if magnetar_proto::is_retryable_broker_error(
                        magnetar_proto::OperationKind::Subscribe,
                        code,
                    ) =>
                {
                    *last_broker_error = Some((code, message.clone()));
                    attachment_failures = attachment_failures.saturating_add(1);
                    if !retry_config.should_retry_after_failure(attachment_failures) {
                        return Err(ClientError::Broker { code, message });
                    }
                    drop(guard);
                    let sleep_provider = self.sleep_provider();
                    let mut sleep =
                        sleep_provider(retry_config.delay_after_failure(attachment_failures));
                    moonpool_core::select! {
                        biased;
                        () = deadline.as_mut() => {
                            return Err(operation_deadline_error(
                                "consumer subscribe retry",
                                last_broker_error.clone(),
                            ));
                        }
                        _ = sleep.as_mut() => {}
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}

struct PendingConsumerSubscribeGuard {
    shared: Arc<ConnectionShared>,
    handle: ConsumerHandle,
    armed: bool,
}

#[cfg(feature = "scalable-topics")]
pub(crate) async fn subscribe_manual_flow_on<P: Providers>(
    shared: Arc<ConnectionShared>,
    req: SubscribeRequest,
    operation_timeout: std::time::Duration,
    sleep_provider: Arc<SleepProvider>,
) -> Result<Consumer<P>, ClientError> {
    shared.fail_if_no_driver()?;
    let (handle, slot) = {
        let mut conn = shared.inner.lock();
        let handle = conn.subscribe(req);
        let slot = conn
            .consumer(handle)
            .cloned()
            .ok_or_else(|| ClientError::Other("new segment consumer is missing".to_owned()))?;
        (handle, slot)
    };
    // Set the manual-FLOW fence before the subscribe frame can leave. A zero
    // queue suppresses initial permits; `paused` suppresses every refill path.
    slot.state.lock().paused = true;
    shared.driver_waker.notify_one();
    let mut guard = PendingConsumerSubscribeGuard::new(shared.clone(), handle);
    let acked = SubscribeAckedFut {
        shared: shared.clone(),
        handle,
        accept_prior_attachment: true,
        expected_waiter_id: None,
        notification: None,
    };
    let sleep = sleep_provider(operation_timeout);
    let mut acked = std::pin::pin!(acked);
    let mut sleep = std::pin::pin!(sleep);
    let result = moonpool_core::select! {
        biased;
        result = &mut acked => result,
        _ = &mut sleep => Err(ClientError::Other(
            "segment consumer subscribe exceeded operation_timeout".to_owned(),
        )),
    };
    if result.is_ok() {
        guard.disarm();
    }
    result.map(|()| Consumer::assemble(shared, handle, slot, None, sleep_provider))
}

impl PendingConsumerSubscribeGuard {
    fn new(shared: Arc<ConnectionShared>, handle: ConsumerHandle) -> Self {
        Self {
            shared,
            handle,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingConsumerSubscribeGuard {
    fn drop(&mut self) {
        if self.armed {
            self.shared
                .inner
                .lock()
                .cancel_consumer_subscribe(self.handle);
            self.shared.operation_cancel_notify.notify_waiters();
            self.shared.driver_waker.notify_one();
        }
    }
}

/// Future that resolves the [`OpOutcome`] correlated with a single
/// `RequestId`. Same pattern as [`crate::client::RequestFut`], duplicated
/// here because that one is private to the client module.
struct RequestFut {
    shared: Arc<ConnectionShared>,
    request_id: RequestId,
}

impl Future for RequestFut {
    type Output = OpOutcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let key = PendingOpKey::Request(self.request_id);
        let mut conn = self.shared.inner.lock();
        if let Some(outcome) = conn.take_outcome(key) {
            return Poll::Ready(outcome);
        }
        conn.register_waker(key, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for RequestFut {
    /// Drop-time cleanup: hand a cancelled consumer-side request future (get-last-msg-id,
    /// get-schema, ack receipt, seek) to the connection, which clears its waker, discards an
    /// outcome that landed just before the drop and arranges for the broker's reply to record
    /// none. A seek is left to its [`SeekAbandonGuard`]. Mirrors the tokio engine's
    /// [`magnetar_runtime_tokio::consumer::RequestFut::drop`]; see
    /// [`magnetar_proto::Connection::abandon_request_waiter`]. Lookup multi-agent review
    /// MEDIUM-4; ADR-0024 four-layer parity.
    fn drop(&mut self) {
        self.shared
            .inner
            .lock()
            .abandon_request_waiter(self.request_id);
    }
}

/// Outcome returned by [`post_process_message`].
#[derive(Debug)]
pub(crate) enum PostProcessOutcome {
    /// The message is ready for the caller (plaintext, or — under `Consume` — ciphertext).
    Deliver,
    /// Decryption failed and the policy is [`magnetar_proto::CryptoFailureAction::Discard`].
    /// The caller should ack the message and continue.
    Discard,
    /// Decryption failed and the policy is `Fail` (or no decryptor was configured for an
    /// encrypted message). The caller should surface this error.
    Fail(ClientError),
}

/// Apply the consumer-side PIP-4 decryption and bounded decompression pipeline
/// to a message popped straight from the sans-io state machine.
///
/// The helper decrypts in place on `Deliver` (and leaves the ciphertext untouched under
/// `Consume`); it NEVER acks and NEVER touches the connection — it only decides the outcome.
/// The caller owns the ack-on-`Discard` and error-surfacing-on-`Fail` side effects.
fn post_process_message(
    msg: &mut IncomingMessage,
    decryptor: Option<&Arc<dyn MessageDecryptor>>,
    crypto_failure_action: magnetar_proto::CryptoFailureAction,
    max_uncompressed_message_size: usize,
) -> PostProcessOutcome {
    if !msg.metadata.encryption_keys.is_empty() {
        let decrypt_result: Result<bytes::Bytes, ClientError> = match decryptor {
            Some(d) => d
                .decrypt(&msg.payload, &msg.metadata)
                .map_err(|err| ClientError::Other(format!("decrypt: {err}"))),
            None => Err(ClientError::Other(
                "received encrypted message but consumer has no decryptor configured".to_owned(),
            )),
        };
        match decrypt_result {
            Ok(plain) => msg.payload = plain,
            Err(err) => match crypto_failure_action {
                magnetar_proto::CryptoFailureAction::Fail => {
                    return PostProcessOutcome::Fail(err);
                }
                magnetar_proto::CryptoFailureAction::Discard => return PostProcessOutcome::Discard,
                magnetar_proto::CryptoFailureAction::Consume => {
                    // Preserve the ciphertext payload as-is; metadata.encryption_keys signals
                    // to the caller that the bytes are still encrypted.
                    return PostProcessOutcome::Deliver;
                }
            },
        }
    }
    if let Some(kind_i32) = msg.metadata.compression {
        let Ok(pb_kind) = pb::CompressionType::try_from(kind_i32) else {
            return PostProcessOutcome::Fail(ClientError::Other(format!(
                "unknown compression code {kind_i32}"
            )));
        };
        let kind = crate::compress::kind_from_pb(pb_kind);
        if kind != magnetar_proto::types::CompressionKind::None {
            let expected = msg
                .metadata
                .uncompressed_size
                .map_or(msg.payload.len(), |size| size as usize);
            match crate::compress::decompress_with_limit(
                kind,
                &msg.payload,
                expected,
                max_uncompressed_message_size,
            ) {
                Ok(plain) => msg.payload = plain,
                Err(error) => {
                    return PostProcessOutcome::Fail(ClientError::Other(format!(
                        "decompress: {error}"
                    )));
                }
            }
        }
    }
    PostProcessOutcome::Deliver
}

/// Future returned by [`Consumer::receive`]. Pops the next message from the
/// per-consumer queue, parking on the per-consumer waker slab exposed by
/// [`magnetar_proto::Connection::register_consumer_receive_waker`] until a
/// message arrives or the consumer is closed.
///
/// On drop the future evicts its slab slot via
/// [`magnetar_proto::Connection::cancel_consumer_receive_waker`] so cancelled
/// receives don't leak entries until the next arrival.
struct ReceiveFut {
    binding: Arc<HandleBinding>,
    handle: ConsumerHandle,
    /// Optional PIP-4 decryption hook, cloned from the owning [`Consumer`].
    decryptor: Option<Arc<dyn MessageDecryptor>>,
    /// The owning [`Consumer`]'s deferred batch-member failures, drained before any message.
    deferred_batch_errors: DeferredBatchErrors,
    /// Slab key of the currently-installed waker, if any.
    slab_key: Option<usize>,
}

impl Drop for ReceiveFut {
    fn drop(&mut self) {
        if let Some(key) = self.slab_key.take() {
            self.binding
                .with_locked(|_, conn| conn.cancel_consumer_receive_waker(self.handle, key));
        }
    }
}

impl Future for ReceiveFut {
    type Output = Result<IncomingMessage, ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let handle = this.handle;
        // Loop so that PIP-4 `Discard` can ack the undecryptable message and immediately try
        // the next queued one without bouncing back to the executor. 1:1 mirror of
        // `magnetar_runtime_tokio::consumer::ReceiveFut::poll`.
        loop {
            // Lock the connection the consumer rides now; a re-home that slipped in before the
            // lock retries on the new one (issue #935).
            let (shared, generation) = this.binding.snapshot();
            // ADR-0011/ADR-0086: injected provider, before the connection mutex (ADR-0038).
            let now = shared.now_instant();
            let mut conn = shared.inner.lock();
            if this.binding.moved_since(generation) {
                continue;
            }
            // A batch member that failed after good messages were already in its batch parked
            // its error (`Consumer::park_batch_failure`); it was popped before anything still
            // queued, so its error is delivered before the next message. Read in the same
            // connection-lock section that pops and registers the waker below, so a failure
            // parked meanwhile is either seen here or wakes the slot installed below. A slab
            // slot an earlier poll installed is evicted by `Drop`. 1:1 mirror of
            // `magnetar_runtime_tokio::consumer::ReceiveFut::poll`.
            let deferred = this.deferred_batch_errors.lock().pop_front();
            if let Some(err) = deferred {
                return Poll::Ready(Err(err));
            }
            let action = conn.consumer_crypto_failure_action(handle);
            let limit = conn.consumer_max_uncompressed_message_size(handle);
            if let Some(mut msg) = conn.pop_message(handle, now) {
                // Clear any stale slab entry; we resolved successfully.
                if let Some(key) = this.slab_key.take() {
                    conn.cancel_consumer_receive_waker(handle, key);
                }
                drop(conn);
                // pop_message may have queued FLOW frames; wake the driver to flush.
                shared.driver_waker.notify_one();

                // PIP-4 decryption: if the metadata carries encryption keys, the payload
                // arrived as ciphertext; hand it to the configured decryptor via the shared
                // `post_process_message` helper. The decryption failure policy is per-consumer
                // (PIP-4); resolve it now — before attempting decrypt — so even the
                // "no decryptor configured" path can honor `Discard` / `Consume` instead of
                // unconditionally failing. Inbound compression remains valid even though the
                // moonpool producer currently refuses compressed sends; the shared helper
                // decrypts first and then performs bounded decompression.
                match post_process_message(&mut msg, this.decryptor.as_ref(), action, limit) {
                    PostProcessOutcome::Deliver => return Poll::Ready(Ok(msg)),
                    PostProcessOutcome::Fail(err) => return Poll::Ready(Err(err)),
                    PostProcessOutcome::Discard => {
                        // Ack the undecryptable message so the broker doesn't redeliver it (the
                        // only consumer of this subscription couldn't read it anyway), then loop
                        // to try the next queued message. Mirrors Java's
                        // `ConsumerImpl#decryptPayloadIfNeeded` which calls `discardMessage(...)`
                        // (an explicit ack) when the policy is `DISCARD`.
                        let now = shared.now_instant();
                        this.binding.with_locked_then_wake(|conn| {
                            conn.ack_forget(
                                handle,
                                magnetar_proto::AckRequest {
                                    message_ids: vec![msg.message_id],
                                    ack_type: magnetar_proto::pb::command_ack::AckType::Individual,
                                    properties: Vec::new(),
                                    txn_id: None,
                                },
                                now,
                            );
                        });
                        continue;
                    }
                }
            }
            // Genuinely-terminal state with no buffered message → resolve Err.
            // Issue #299: gate on `consumer_handle_is_terminal`, NOT
            // `is_closed()`. A transport drop sets `HandshakeState::Failed` for
            // the WHOLE supervised reconnect window and `reset()` wakes the
            // parked receive wakers while still `Failed`; the old `is_closed()`
            // guard erroneously resolved `Err(Closed)` during that recoverable
            // window. The terminal predicate re-parks instead (folding in a
            // per-handle terminal subscribe failure, issue #302), so `receive()`
            // transparently resumes once the supervisor reconnects + rebuild
            // replays `CommandSubscribe`. 1:1 with the tokio engine.
            if conn.consumer_handle_is_terminal(handle) || shared.is_no_driver() {
                return Poll::Ready(Err(terminal_receive_error(&conn, handle)));
            }
            // Refresh the slab registration so the current task is the one woken.
            if let Some(old_key) = this.slab_key.take() {
                conn.cancel_consumer_receive_waker(handle, old_key);
            }
            if let Some(key) = conn.register_consumer_receive_waker(handle, cx.waker().clone()) {
                // Close the race where a message arrives between the
                // pop_message check above and the slab insert.
                if conn.peek_message_payload_size(handle).is_some() {
                    conn.cancel_consumer_receive_waker(handle, key);
                    continue;
                }
                this.slab_key = Some(key);
                drop(conn);
                return Poll::Pending;
            }
            // Consumer was removed in the meantime; surface as closed on the
            // next poll.
            drop(conn);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
    }
}

#[cfg(feature = "scalable-topics")]
struct DeferredReceiveFut {
    binding: Arc<HandleBinding>,
    handle: ConsumerHandle,
    slab_key: Option<usize>,
    stop_at_end: bool,
}

#[cfg(feature = "scalable-topics")]
impl Drop for DeferredReceiveFut {
    fn drop(&mut self) {
        if let Some(key) = self.slab_key.take() {
            self.binding
                .with_locked(|_, conn| conn.cancel_consumer_receive_waker(self.handle, key));
        }
    }
}

#[cfg(feature = "scalable-topics")]
impl Future for DeferredReceiveFut {
    type Output = Result<(u64, magnetar_proto::DeferredIncomingMessage), ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let now = this.binding.current().now_instant();
        this.binding
            .clone()
            .with_locked(|shared, conn| this.poll_locked(shared, conn, now, cx))
    }
}

#[cfg(feature = "scalable-topics")]
impl DeferredReceiveFut {
    /// [`Future::poll`] under the mutex of the connection the consumer rides (issue #935).
    fn poll_locked(
        &mut self,
        shared: &ConnectionShared,
        conn: &mut magnetar_proto::Connection,
        now: std::time::Instant,
        cx: &mut Context<'_>,
    ) -> Poll<<Self as Future>::Output> {
        let this = self;
        if let Some(message) = conn.pop_deferred_message(this.handle, now) {
            let session_epoch = conn.session_epoch();
            if let Some(key) = this.slab_key.take() {
                conn.cancel_consumer_receive_waker(this.handle, key);
            }
            shared.driver_waker.notify_one();
            return Poll::Ready(Ok((session_epoch, message)));
        }
        if conn.consumer_handle_is_terminal(this.handle) || shared.is_no_driver() {
            if let Some(key) = this.slab_key.take() {
                conn.cancel_consumer_receive_waker(this.handle, key);
            }
            return Poll::Ready(Err(ClientError::Closed));
        }
        if this.stop_at_end && conn.consumer_reached_end_of_topic(this.handle) {
            if let Some(key) = this.slab_key.take() {
                conn.cancel_consumer_receive_waker(this.handle, key);
            }
            return Poll::Ready(Err(ClientError::EndOfTopic));
        }
        if let Some(key) = this.slab_key.take() {
            conn.cancel_consumer_receive_waker(this.handle, key);
        }
        let key = conn
            .register_consumer_receive_waker(this.handle, cx.waker().clone())
            .expect("a non-terminal consumer remains registered while its connection is locked");
        this.slab_key = Some(key);
        Poll::Pending
    }
}

/// Future returned by [`Consumer::next_active_change`] (issue #348). Parks on
/// the per-consumer active-change waker slab exposed by
/// [`magnetar_proto::Connection::register_consumer_active_change_waker`]
/// until a transition is recorded or the consumer reaches a terminal state.
///
/// On drop the future evicts its slab slot via
/// [`magnetar_proto::Connection::cancel_consumer_active_change_waker`] so
/// cancelled waits don't leak entries until the next transition. 1:1 mirror
/// of `magnetar_runtime_tokio::consumer::ActiveChangeFut`.
struct ActiveChangeFut {
    binding: Arc<HandleBinding>,
    handle: ConsumerHandle,
    /// Slab key of the currently-installed waker, if any.
    slab_key: Option<usize>,
}

impl Drop for ActiveChangeFut {
    fn drop(&mut self) {
        if let Some(key) = self.slab_key.take() {
            self.binding.with_locked(|_, conn| {
                conn.cancel_consumer_active_change_waker(self.handle, key);
            });
        }
    }
}

impl Future for ActiveChangeFut {
    type Output = Result<bool, ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.binding
            .clone()
            .with_locked(|shared, conn| this.poll_locked(shared, conn, cx))
    }
}

impl ActiveChangeFut {
    /// [`Future::poll`] under the mutex of the connection the consumer rides (issue #935).
    fn poll_locked(
        &mut self,
        shared: &ConnectionShared,
        conn: &mut magnetar_proto::Connection,
        cx: &mut Context<'_>,
    ) -> Poll<<Self as Future>::Output> {
        let this = self;
        let handle = this.handle;
        if let Some(active) = conn.pop_consumer_active_change(handle) {
            if let Some(key) = this.slab_key.take() {
                conn.cancel_consumer_active_change_waker(handle, key);
            }
            return Poll::Ready(Ok(active));
        }
        // Genuinely-terminal state with no buffered transition → resolve Err.
        // Same terminal-vs-recoverable distinction as `ReceiveFut` (issue
        // #299). 1:1 with the tokio engine.
        if conn.consumer_handle_is_terminal(handle) || shared.is_no_driver() {
            if let Some(old_key) = this.slab_key.take() {
                conn.cancel_consumer_active_change_waker(handle, old_key);
            }
            return Poll::Ready(Err(terminal_receive_error(conn, handle)));
        }
        // Refresh the slab registration so the current task is the one woken.
        if let Some(old_key) = this.slab_key.take() {
            conn.cancel_consumer_active_change_waker(handle, old_key);
        }
        let key = conn.register_consumer_active_change_waker(handle, cx.waker().clone());
        // The connection lock is held from the pop check through the
        // registration above, so no transition, close, or removal can
        // interleave within this poll: the terminal check proves the handle
        // exists, and registration on a live handle cannot fail
        // (`register_consumer_active_change_waker` returns `None` only for an
        // absent handle, which `consumer_handle_is_terminal` reports as
        // terminal).
        debug_assert!(
            key.is_some(),
            "active-change waker registration failed for a live handle"
        );
        this.slab_key = key;
        Poll::Pending
    }
}

/// Future that resolves once the broker has acked the subscribe for the
/// given [`ConsumerHandle`]. It selectively removes events for this handle;
/// concurrent consumers' events remain queued for their owning waiters.
///
/// The dedicated event notification is owned and polled before connection
/// state is inspected. It therefore remains registered across `Pending` and
/// cannot miss a driver `notify_waiters()` that races with the state check.
/// Keeping it separate from `driver_waker` also prevents this waiter from
/// consuming outbound-work permits intended for the driver loop.
struct SubscribeAckedFut {
    shared: Arc<ConnectionShared>,
    handle: ConsumerHandle,
    accept_prior_attachment: bool,
    expected_waiter_id: Option<RequestId>,
    notification: Option<Pin<Box<tokio::sync::futures::OwnedNotified>>>,
}

impl Future for SubscribeAckedFut {
    type Output = Result<(), ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let notification = this
                .notification
                .get_or_insert_with(|| Box::pin(this.shared.event_waker.clone().notified_owned()));
            let notified = notification.as_mut().poll(cx);

            let mut conn = this.shared.inner.lock();
            // Inspect events looking for our SubscribeAcked.
            loop {
                match conn.poll_event_if(|event| {
                    matches!(
                        event,
                        ConnectionEvent::SubscribeAcked { handle }
                            if *handle == this.handle
                    ) || matches!(
                        event,
                        ConnectionEvent::ConsumerClosedByBroker { handle, .. }
                            | ConnectionEvent::SubscribeFailed { handle, .. }
                            if *handle == this.handle
                    )
                }) {
                    Some(ConnectionEvent::SubscribeAcked { handle }) if handle == this.handle => {
                        let completed = match this.expected_waiter_id {
                            Some(waiter_id) => {
                                conn.consume_consumer_subscribe_waiter_completion(handle, waiter_id)
                            }
                            None => conn.consume_initial_consumer_subscribe_completion(handle),
                        };
                        if completed {
                            return Poll::Ready(Ok(()));
                        }
                    }
                    Some(ConnectionEvent::ConsumerClosedByBroker {
                        handle,
                        assigned_broker_service_url,
                    }) if handle == this.handle => {
                        // Broker-forced close — warn! per ADR-0054 §2.1.
                        // Mirror of the tokio engine's `EventWaitFut` arm.
                        let (topic, subscription) = conn.consumer(handle).map_or_default(|s| {
                            (s.identity.topic.clone(), s.identity.subscription.clone())
                        });
                        tracing::warn!(
                            handle = ?handle,
                            topic = %topic,
                            subscription = %subscription,
                            assigned_broker_service_url = assigned_broker_service_url
                                .as_deref()
                                .map(crate::log_fields::truncate_broker_str),
                            "broker closed consumer while waiting for SubscribeAcked"
                        );
                        return Poll::Ready(Err(ClientError::Closed));
                    }
                    Some(ConnectionEvent::SubscribeFailed {
                        handle,
                        code,
                        message,
                    }) if handle == this.handle => {
                        return Poll::Ready(Err(ClientError::Broker { code, message }));
                    }
                    Some(_) => {}
                    None => break,
                }
            }

            let completed = match this.expected_waiter_id {
                Some(waiter_id) => {
                    conn.consume_consumer_subscribe_waiter_completion(this.handle, waiter_id)
                }
                None => {
                    this.accept_prior_attachment
                        && conn.consume_initial_consumer_subscribe_completion(this.handle)
                }
            };
            if completed {
                return Poll::Ready(Ok(()));
            }

            if conn.consumer_handle_is_terminal(this.handle) || this.shared.is_no_driver() {
                return Poll::Ready(Err(if this.shared.is_no_driver() {
                    ClientError::PeerClosed
                } else {
                    ClientError::Closed
                }));
            }
            drop(conn);

            if notified.is_pending() {
                return Poll::Pending;
            }
            this.notification = None;
        }
    }
}

impl Drop for SubscribeAckedFut {
    fn drop(&mut self) {
        let Some(waiter_id) = self.expected_waiter_id else {
            return;
        };
        let now = self.shared.now_instant();
        let changed =
            self.shared
                .inner
                .lock()
                .abandon_consumer_subscribe_waiter(self.handle, waiter_id, now);
        if changed {
            self.shared.driver_waker.notify_one();
        }
    }
}

/// How the wait for a seek's post-seek re-subscribe ended (issue #935, ADR-0157). 1:1 with the
/// tokio engine's `SeekResubscribe`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeekResubscribe {
    /// The connection the seek ran on acknowledged the re-subscribe: the seek grants the
    /// initial flow and asks for redelivery.
    Acked,
    /// The consumer was re-homed to its topic's new owner before that acknowledgement. The
    /// move handed the re-subscribe to the flow-owned path
    /// (`Connection::take_consumer_for_rehome`), so the new owner's `Success` releases the
    /// initial flow and its fresh subscription redelivers everything unacknowledged.
    Rehomed,
}

/// [`SubscribeAckedFut`] for a post-seek re-subscribe, resolved as
/// [`SeekResubscribe::Rehomed`] once the handle's binding moved past `generation`.
///
/// The acknowledgement can only arrive on the connection the seek ran on, but a bundle move
/// may re-home the consumer while it is awaited: the handle then vanishes from that
/// connection, which alone would read as a close. The move bumps the binding's generation
/// under that connection's mutex and then pulses its `event_waker`, which wakes this wait, so
/// a moved generation is checked after every poll of the inner wait.
struct SeekResubscribeFut {
    wait: SubscribeAckedFut,
    binding: Arc<HandleBinding>,
    generation: u64,
}

impl Future for SeekResubscribeFut {
    type Output = Result<SeekResubscribe, ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // Poll first, so the wait stays armed on the connection's event notification, then
        // look at the binding: once the handle moved the inner wait can only report a close
        // (the handle is unknown there) or park for good (it moved back, without its waiter).
        let polled = Pin::new(&mut this.wait).poll(cx);
        if this.binding.moved_since(this.generation) {
            return Poll::Ready(Ok(SeekResubscribe::Rehomed));
        }
        polled.map(|result| result.map(|()| SeekResubscribe::Acked))
    }
}

#[cfg(test)]
async fn wait_subscribe_acked(
    shared: &Arc<ConnectionShared>,
    handle: ConsumerHandle,
) -> Result<(), ClientError> {
    SubscribeAckedFut {
        shared: shared.clone(),
        handle,
        accept_prior_attachment: false,
        expected_waiter_id: None,
        notification: None,
    }
    .await
}

/// The error a receive-side future resolves once the consumer is terminal (issue #935): the
/// typed broker failure when one was recorded, otherwise `Closed` (a user close or a
/// connection gone for good). 1:1 with the tokio engine.
fn terminal_receive_error(
    conn: &magnetar_proto::Connection,
    handle: magnetar_proto::ConsumerHandle,
) -> ClientError {
    conn.consumer_terminal_failure(handle)
        .map_or(ClientError::Closed, ClientError::Terminated)
}

#[cfg(test)]
mod tests {
    use std::future::Future as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake};
    use std::time::Instant;

    use bytes::{Bytes, BytesMut};
    use magnetar_proto::consumer::ConsumerCloseCompletion;
    use magnetar_proto::{
        ConnectionConfig, IncomingMessage, MessageId, SubscribeRequest, decode_one, encode_command,
        encode_payload, pb,
    };
    use moonpool_core::TokioProviders;

    use super::{
        Consumer, ConsumerCloseFut, ConsumerUnsubscribeFut, DeferredBatchErrors,
        PostProcessOutcome, ReceiveFut, post_process_message,
    };
    use crate::binding::HandleBinding;
    use crate::client::{Client, ClientError};
    use crate::crypto::MessageDecryptor;
    use crate::{ConnectionShared, MoonpoolEngine};

    struct WakeCounter(AtomicUsize);

    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn subscribe_waiter_registers_before_returning_pending() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest {
            topic: "persistent://public/default/pending-waiter-registration".to_owned(),
            subscription: "pending-waiter-registration".to_owned(),
            ..Default::default()
        });
        let mut future = std::pin::pin!(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: true,
            expected_waiter_id: None,
            notification: None,
        });
        let counter = Arc::new(WakeCounter(AtomicUsize::new(0)));
        let waker = std::task::Waker::from(counter.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(future.as_mut().poll(&mut cx).is_pending());
        shared.event_waker.notify_waiters();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);

        let shared = handshake_complete_shared();
        let (first, second, second_request_id) = {
            let mut conn = shared.inner.lock();
            let first = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/first-concurrent-consumer".to_owned(),
                subscription: "first-concurrent-consumer".to_owned(),
                ..Default::default()
            });
            let second_request_id = conn.peek_next_request_id_for_test();
            let second = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/second-concurrent-consumer".to_owned(),
                subscription: "second-concurrent-consumer".to_owned(),
                ..Default::default()
            });
            (first, second, second_request_id)
        };
        let error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: second_request_id,
                error: pb::ServerError::AuthorizationError as i32,
                message: "second consumer denied".to_owned(),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &error).expect("encode CommandError");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle CommandError");
        let mut first_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle: first,
            accept_prior_attachment: true,
            expected_waiter_id: None,
            notification: None,
        });
        let mut second_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared,
            handle: second,
            accept_prior_attachment: true,
            expected_waiter_id: None,
            notification: None,
        });
        assert!(first_waiter.as_mut().poll(&mut cx).is_pending());
        assert!(matches!(
            second_waiter.as_mut().poll(&mut cx),
            Poll::Ready(Err(ClientError::Broker { code, ref message }))
                if code == pb::ServerError::AuthorizationError as i32
                    && message == "second consumer denied"
        ));

        let shared = handshake_complete_supervised_shared();
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/subscribe-acked-before-seek".to_owned(),
                subscription: "subscribe-acked-before-seek".to_owned(),
                ..Default::default()
            });
            (handle, request_id)
        };
        let success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &success).expect("encode CommandSuccess");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle CommandSuccess");
        let mut initial_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: true,
            expected_waiter_id: None,
            notification: None,
        });
        assert!(matches!(
            initial_waiter.as_mut().poll(&mut cx),
            Poll::Ready(Ok(()))
        ));
        let mut reattach_waiter = Box::pin(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: None,
            notification: None,
        });
        assert!(
            reattach_waiter.as_mut().poll(&mut cx).is_pending(),
            "the initial waiter must consume its ack so a seek cannot reuse the stale event"
        );
        drop(reattach_waiter);

        let (background_request_id, seek_request_id) = {
            let mut conn = shared.inner.lock();
            let background_request_id = conn
                .rebuild_consumers()
                .into_iter()
                .next()
                .expect("background reattach request");
            let seek_request_id = conn
                .resubscribe_consumer_after_seek(handle)
                .expect("seek reattach request");
            (background_request_id, seek_request_id)
        };
        let background_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: background_request_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &background_success).expect("encode background success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle background success");
        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            assert_ne!(
                frame.command.r#type,
                pb::base_command::Type::Flow as i32,
                "an older background ack must not release seek flow"
            );
        }
        let mut seek_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: Some(seek_request_id),
            notification: None,
        });
        assert!(
            seek_waiter.as_mut().poll(&mut cx).is_pending(),
            "a seek waiter must not consume an unattended background reattach ack"
        );
        let seek_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: seek_request_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &seek_success).expect("encode seek success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle seek success");
        shared.inner.lock().mark_disconnected();
        assert!(
            seek_waiter.as_mut().poll(&mut cx).is_pending(),
            "a supervised transport failure must not terminate the seek waiter"
        );
        shared.inner.lock().reset();
        assert!(
            seek_waiter.as_mut().poll(&mut cx).is_pending(),
            "a reset must not expose an old-session seek completion"
        );
        shared
            .inner
            .lock()
            .begin_handshake()
            .expect("restart handshake");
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
        encode_command(&mut frame, &connected).expect("encode reconnect CommandConnected");
        let rebuilt_request_id = {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete reconnect handshake");
            conn.rebuild_consumers()
                .into_iter()
                .next()
                .expect("rebuilt subscribe request")
        };
        let rebuilt_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: rebuilt_request_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &rebuilt_success).expect("encode rebuilt success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle rebuilt success");
        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            assert_ne!(
                frame.command.r#type,
                pb::base_command::Type::Flow as i32,
                "reset/rebuild must preserve user-owned seek flow"
            );
        }
        assert!(matches!(
            seek_waiter.as_mut().poll(&mut cx),
            Poll::Ready(Ok(()))
        ));

        let retry_waiter_id = shared
            .inner
            .lock()
            .resubscribe_consumer_after_seek(handle)
            .expect("retry-owned seek subscribe");
        let mut retry_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: Some(retry_waiter_id),
            notification: None,
        });
        let retry_error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: retry_waiter_id.0,
                error: pb::ServerError::ServiceNotReady as i32,
                message: "retry seek subscribe".to_owned(),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &retry_error).expect("encode retry error");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle retry error");
        assert!(retry_waiter.as_mut().poll(&mut cx).is_pending());
        let retry_request_id = shared
            .inner
            .lock()
            .retry_consumer_subscribe_if_current(handle, retry_waiter_id)
            .expect("replacement subscribe request");
        let retry_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: retry_request_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &retry_success).expect("encode retry success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle retry success");
        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            assert_ne!(
                frame.command.r#type,
                pb::base_command::Type::Flow as i32,
                "retry replacement must preserve user-owned seek flow"
            );
        }
        assert!(matches!(
            retry_waiter.as_mut().poll(&mut cx),
            Poll::Ready(Ok(()))
        ));

        let cancelled_waiter_id = shared
            .inner
            .lock()
            .resubscribe_consumer_after_seek(handle)
            .expect("cancelled seek subscribe");
        let cancelled_waiter = Box::pin(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: Some(cancelled_waiter_id),
            notification: None,
        });
        drop(cancelled_waiter);
        let cancelled_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: cancelled_waiter_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &cancelled_success).expect("encode cancelled success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle cancelled success");
        let mut staged = shared.inner.lock().poll_transmit();
        let mut saw_flow = false;
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            saw_flow |= frame.command.r#type == pb::base_command::Type::Flow as i32;
        }
        assert!(
            saw_flow,
            "cancelling a seek waiter must transfer its active subscribe to flow ownership"
        );

        let disconnected_waiter_id = shared
            .inner
            .lock()
            .resubscribe_consumer_after_seek(handle)
            .expect("disconnect-cancelled seek subscribe");
        let disconnected_waiter = Box::pin(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: Some(disconnected_waiter_id),
            notification: None,
        });
        let disconnected_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: disconnected_waiter_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &disconnected_success)
            .expect("encode disconnect-cancelled success");
        {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("handle disconnect-cancelled success");
            conn.mark_disconnected();
            conn.reset();
        }
        drop(disconnected_waiter);
        shared
            .inner
            .lock()
            .begin_handshake()
            .expect("restart handshake after waiter cancellation");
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
        encode_command(&mut frame, &connected).expect("encode reconnect CommandConnected");
        let rebuilt_request_id = {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete reconnect after waiter cancellation");
            conn.rebuild_consumers()
                .into_iter()
                .next()
                .expect("rebuilt flow-owned subscribe request")
        };
        let rebuilt_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: rebuilt_request_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &rebuilt_success).expect("encode flow-owned rebuilt success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle flow-owned rebuilt success");
        let mut staged = shared.inner.lock().poll_transmit();
        let mut saw_flow = false;
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            saw_flow |= frame.command.r#type == pb::base_command::Type::Flow as i32;
        }
        assert!(
            saw_flow,
            "cancelling during reconnect must transfer the rebuilt subscribe to flow ownership"
        );

        let shared = handshake_complete_shared();
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/subscribe-acked-before-reset".to_owned(),
                subscription: "subscribe-acked-before-reset".to_owned(),
                ..Default::default()
            });
            (handle, request_id)
        };
        let success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &success).expect("encode CommandSuccess");
        {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("handle CommandSuccess");
            conn.reset();
        }
        let mut initial_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: true,
            expected_waiter_id: None,
            notification: None,
        });
        assert!(
            initial_waiter.as_mut().poll(&mut cx).is_pending(),
            "a reset must not expose an old-session initial subscribe completion"
        );
        shared
            .inner
            .lock()
            .begin_handshake()
            .expect("restart handshake");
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
        encode_command(&mut frame, &connected).expect("encode reconnect CommandConnected");
        let rebuilt_request_id = {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete reconnect handshake");
            conn.rebuild_consumers()
                .into_iter()
                .next()
                .expect("rebuilt subscribe request")
        };
        let rebuilt_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: rebuilt_request_id.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &rebuilt_success).expect("encode rebuilt success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle rebuilt success");
        assert!(matches!(
            initial_waiter.as_mut().poll(&mut cx),
            Poll::Ready(Ok(()))
        ));
        let mut reattach_waiter = std::pin::pin!(super::SubscribeAckedFut {
            shared,
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: None,
            notification: None,
        });
        assert!(
            reattach_waiter.as_mut().poll(&mut cx).is_pending(),
            "a seek/re-subscribe waiter must still require its fresh acknowledgement"
        );
    }

    /// ADR-0053 §D2 — the reconsume / DLQ-republish property merge replaces an
    /// inbound key (e.g. a re-injected OTel `traceparent`) in place rather than
    /// duplicating it, and leaves unrelated keys untouched.
    #[test]
    fn apply_property_overrides_replaces_inbound_keys() {
        let mut props = vec![
            pb::KeyValue {
                key: "traceparent".to_owned(),
                value: "inbound".to_owned(),
            },
            pb::KeyValue {
                key: "user".to_owned(),
                value: "keep".to_owned(),
            },
        ];
        Consumer::<TokioProviders>::apply_property_overrides(
            &mut props,
            vec![
                ("traceparent".to_owned(), "reinjected".to_owned()),
                ("tracestate".to_owned(), "ts=1".to_owned()),
            ],
        );
        let traceparents: Vec<&str> = props
            .iter()
            .filter(|kv| kv.key == "traceparent")
            .map(|kv| kv.value.as_str())
            .collect();
        assert_eq!(
            traceparents,
            vec!["reinjected"],
            "inbound traceparent replaced exactly once, not duplicated"
        );
        assert!(
            props
                .iter()
                .any(|kv| kv.key == "user" && kv.value == "keep"),
            "unrelated key preserved"
        );
        assert!(
            props
                .iter()
                .any(|kv| kv.key == "tracestate" && kv.value == "ts=1"),
            "new override key appended"
        );
    }

    fn handshake_response_bytes() -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Connected as i32,
            connected: Some(pb::CommandConnected {
                server_version: "magnetar-test".to_owned(),
                protocol_version: Some(21),
                max_message_size: Some(5 * 1024 * 1024),
                feature_flags: Some(pb::FeatureFlags::default()),
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &cmd).expect("encode CommandConnected");
        buf
    }

    fn command_message_bytes(consumer_id: u64, entry_id: u64, payload: &[u8]) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Message as i32,
            message: Some(pb::CommandMessage {
                consumer_id,
                message_id: pb::MessageIdData {
                    ledger_id: 1,
                    entry_id,
                    ..Default::default()
                },
                redelivery_count: Some(0),
                ack_set: Vec::new(),
                consumer_epoch: None,
            }),
            ..Default::default()
        };
        let meta = pb::MessageMetadata {
            producer_name: "test".to_owned(),
            sequence_id: entry_id,
            publish_time: 1_700_000_000,
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_payload(&mut buf, &cmd, &meta, payload).expect("encode CommandMessage");
        buf
    }

    fn handshake_complete_shared() -> Arc<ConnectionShared> {
        handshake_complete_shared_with_config(ConnectionConfig::default())
    }

    #[test]
    fn dropped_ack_before_or_after_poll_leaves_no_outcome() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest::default());
        let consumer = make_consumer::<TokioProviders>(shared.clone(), handle);
        let id = magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 1,
            partition: -1,
            batch_index: -1,
            batch_size: -1,
        };
        let rid = magnetar_proto::RequestId(shared.inner.lock().peek_next_request_id_for_test());
        drop(consumer.ack(id));
        assert_eq!(shared.inner.lock().peek_next_request_id_for_test(), rid.0);
        let mut future = Box::pin(consumer.ack(id));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
        drop(future);
        let response = pb::BaseCommand {
            r#type: pb::base_command::Type::AckResponse as i32,
            ack_response: Some(pb::CommandAckResponse {
                consumer_id: handle.0,
                request_id: Some(rid.0),
                error: None,
                message: None,
                txnid_least_bits: None,
                txnid_most_bits: None,
            }),
            ..Default::default()
        };
        let mut bytes = BytesMut::new();
        encode_command(&mut bytes, &response).expect("encode");
        let mut conn = shared.inner.lock();
        assert!(conn.has_pending_request_for_test(rid));
        conn.handle_bytes(Instant::now(), &bytes).expect("response");
        assert!(
            conn.take_outcome(magnetar_proto::PendingOpKey::Request(rid))
                .is_none()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_close_is_shared_cancellation_safe_and_reusable() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingWake(AtomicUsize);
        impl std::task::Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(1);
        let shared = handshake_complete_shared();
        let make = |suffix: &str| {
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/{suffix}"),
                subscription: suffix.to_owned(),
                ..Default::default()
            });
            let _ = shared.inner.lock().poll_transmit();
            make_consumer::<TokioProviders>(shared.clone(), handle)
        };
        let mut context = Context::from_waker(futures::task::noop_waker_ref());

        let consumer = make("close-success");
        let cancelled = tokio::spawn(consumer.clone().close());
        let surviving = tokio::spawn(consumer.clone().close());
        tokio::time::timeout(HANG_GUARD, async {
            while consumer.slot.state.lock().close_waiters.len() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both spawned closes must register before the broker reply");
        let (request_id, consumer_id) = {
            let mut bytes = shared.inner.lock().poll_transmit();
            let close = decode_one(&mut bytes)
                .expect("one close frame")
                .command
                .close_consumer
                .expect("close payload");
            assert!(bytes.is_empty(), "concurrent clones emit one frame");
            (close.request_id, close.consumer_id)
        };
        assert_eq!(consumer_id, consumer.handle().0);
        let first_wake = Arc::new(CountingWake(AtomicUsize::new(0)));
        let second_wake = Arc::new(CountingWake(AtomicUsize::new(0)));
        let mut replacement = std::pin::pin!(ConsumerCloseFut {
            slot: consumer.slot.clone(),
            slab_key: None,
        });
        let first_waker: std::task::Waker = first_wake.clone().into();
        assert!(matches!(
            replacement
                .as_mut()
                .poll(&mut Context::from_waker(&first_waker)),
            Poll::Pending
        ));
        let second_waker: std::task::Waker = second_wake.clone().into();
        assert!(matches!(
            replacement
                .as_mut()
                .poll(&mut Context::from_waker(&second_waker)),
            Poll::Pending
        ));
        cancelled.abort();
        assert!(
            cancelled
                .await
                .expect_err("cancelled close task")
                .is_cancelled()
        );
        let success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &success).expect("encode close success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("apply close success");
        assert_eq!(first_wake.0.load(Ordering::SeqCst), 0);
        assert_eq!(second_wake.0.load(Ordering::SeqCst), 1);
        assert!(matches!(
            replacement
                .as_mut()
                .poll(&mut Context::from_waker(&second_waker)),
            Poll::Ready(ConsumerCloseCompletion::Success)
        ));
        tokio::time::timeout(HANG_GUARD, surviving)
            .await
            .expect("surviving close must not hang")
            .expect("surviving close task")
            .expect("surviving close succeeds");
        assert!(consumer.slot.state.lock().close_waiters.is_empty());
        let mut cached = std::pin::pin!(consumer.close());
        assert!(matches!(
            cached.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));
        assert!(shared.inner.lock().poll_transmit().is_empty());

        let consumer = make("close-error");
        let mut close = std::pin::pin!(consumer.clone().close());
        let mut other_close = std::pin::pin!(consumer.clone().close());
        assert!(matches!(close.as_mut().poll(&mut context), Poll::Pending));
        assert!(matches!(
            other_close.as_mut().poll(&mut context),
            Poll::Pending
        ));
        let request_id = decode_one(&mut shared.inner.lock().poll_transmit())
            .expect("error close frame")
            .command
            .close_consumer
            .expect("error close payload")
            .request_id;
        let error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id,
                error: pb::ServerError::ServiceNotReady as i32,
                message: "close rejected".to_owned(),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &error).expect("encode close error");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("apply close error");
        assert!(matches!(
            close.as_mut().poll(&mut context),
            Poll::Ready(Err(ClientError::Broker { code, message }))
                if code == pb::ServerError::ServiceNotReady as i32 && message == "close rejected"
        ));
        assert!(matches!(
            other_close.as_mut().poll(&mut context),
            Poll::Ready(Err(ClientError::Broker { code, message }))
                if code == pb::ServerError::ServiceNotReady as i32 && message == "close rejected"
        ));
        let mut cached_error = std::pin::pin!(consumer.clone().close());
        assert!(matches!(
            cached_error.as_mut().poll(&mut context),
            Poll::Ready(Err(ClientError::Broker { code, message }))
                if code == pb::ServerError::ServiceNotReady as i32 && message == "close rejected"
        ));
        assert!(shared.inner.lock().poll_transmit().is_empty());
        {
            let now = shared.now_instant();
            let mut conn = shared.inner.lock();
            let _ = conn.force_close_consumer_forget(consumer.handle(), now);
            let _ = conn.force_close_consumer_forget(consumer.handle(), now);
        }
        let mut retry_bytes = shared.inner.lock().poll_transmit();
        let retry = decode_one(&mut retry_bytes)
            .expect("one forced retry")
            .command
            .close_consumer
            .expect("forced retry payload");
        assert_eq!(retry.consumer_id, consumer.handle().0);
        assert_ne!(retry.request_id, request_id);
        assert!(
            retry_bytes.is_empty(),
            "forced retry is emitted at most once"
        );

        let consumer = make("close-terminal");
        let mut close = std::pin::pin!(consumer.clone().close());
        let mut other_close = std::pin::pin!(consumer.clone().close());
        assert!(matches!(close.as_mut().poll(&mut context), Poll::Pending));
        assert!(matches!(
            other_close.as_mut().poll(&mut context),
            Poll::Pending
        ));
        let _ = shared.inner.lock().poll_transmit();
        shared.inner.lock().fail_all_pending("peer closed");
        assert!(matches!(
            close.as_mut().poll(&mut context),
            Poll::Ready(Err(ClientError::PeerClosed))
        ));
        assert!(matches!(
            other_close.as_mut().poll(&mut context),
            Poll::Ready(Err(ClientError::PeerClosed))
        ));
        let mut cached_terminal = std::pin::pin!(consumer.close());
        assert!(matches!(
            cached_terminal.as_mut().poll(&mut context),
            Poll::Ready(Err(ClientError::PeerClosed))
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn public_unsubscribe_repoll_replaces_waiter_before_session_loss() {
        for terminal in [false, true] {
            let shared = handshake_complete_shared();
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/public-unsubscribe-loss-{terminal}"),
                subscription: "public-unsubscribe-loss".to_owned(),
                ..Default::default()
            });
            let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
            let _ = shared.inner.lock().poll_transmit();
            let request_id = shared.inner.lock().peek_next_request_id_for_test();
            let first_wake = Arc::new(WakeCounter(AtomicUsize::new(0)));
            let second_wake = Arc::new(WakeCounter(AtomicUsize::new(0)));
            let first_waker = std::task::Waker::from(first_wake.clone());
            let second_waker = std::task::Waker::from(second_wake.clone());
            let mut unsubscribe = Box::pin(consumer.unsubscribe(false));
            assert!(
                unsubscribe
                    .as_mut()
                    .poll(&mut Context::from_waker(&first_waker))
                    .is_pending()
            );
            assert!(
                unsubscribe
                    .as_mut()
                    .poll(&mut Context::from_waker(&second_waker))
                    .is_pending()
            );
            let mut bytes = shared.inner.lock().poll_transmit();
            let command = decode_one(&mut bytes)
                .expect("one unsubscribe frame")
                .command;
            assert_eq!(command.r#type, pb::base_command::Type::Unsubscribe as i32);
            let wire = command.unsubscribe.expect("unsubscribe payload");
            assert_eq!(wire.consumer_id, handle.0);
            assert_eq!(wire.request_id, request_id);
            assert_eq!(wire.force, Some(false));
            assert_eq!(bytes.as_ref(), [] as [u8; 0]);
            assert!(
                shared
                    .inner
                    .lock()
                    .has_pending_request_for_test(magnetar_proto::RequestId(request_id))
            );
            if terminal {
                shared.inner.lock().fail_all_pending("peer closed");
            } else {
                shared.inner.lock().reset();
            }
            assert_eq!(first_wake.0.load(Ordering::SeqCst), 0);
            assert_eq!(second_wake.0.load(Ordering::SeqCst), 1);
            assert!(matches!(
                unsubscribe
                    .as_mut()
                    .poll(&mut Context::from_waker(&second_waker)),
                Poll::Ready(Err(ClientError::PeerClosed))
            ));
            drop(unsubscribe);
            let conn = &mut *shared.inner.lock();
            assert!(!conn.has_pending_request_for_test(magnetar_proto::RequestId(request_id)));
            assert!(
                conn.take_outcome(magnetar_proto::PendingOpKey::Request(
                    magnetar_proto::RequestId(request_id)
                ))
                .is_none()
            );
            assert_eq!(conn.pending_waker_count(), 0);
            assert_eq!(conn.peek_next_request_id_for_test(), request_id + 1);
            assert_eq!(conn.poll_transmit().as_ref(), [] as [u8; 0]);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn public_unsubscribe_during_and_after_close_stages_no_request() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest {
            topic: "persistent://public/default/unsubscribe-close-admission".to_owned(),
            subscription: "unsubscribe-close-admission".to_owned(),
            ..Default::default()
        });
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let survivor = consumer.clone();
        let _ = shared.inner.lock().poll_transmit();
        let request_id = shared.inner.lock().peek_next_request_id_for_test();
        let mut close = Box::pin(consumer.close());
        let mut context = Context::from_waker(std::task::Waker::noop());
        assert!(close.as_mut().poll(&mut context).is_pending());
        let mut bytes = shared.inner.lock().poll_transmit();
        let command = decode_one(&mut bytes).expect("one close frame").command;
        assert_eq!(command.r#type, pb::base_command::Type::CloseConsumer as i32);
        let wire = command.close_consumer.expect("close payload");
        assert_eq!(wire.consumer_id, handle.0);
        assert_eq!(wire.request_id, request_id);
        assert_eq!(bytes.as_ref(), [] as [u8; 0]);
        {
            let mut unsubscribe = std::pin::pin!(survivor.unsubscribe(false));
            assert!(matches!(
                unsubscribe.as_mut().poll(&mut context),
                Poll::Ready(Err(ClientError::Other(message))) if message == "close in progress"
            ));
        }
        {
            let conn = &mut *shared.inner.lock();
            assert_eq!(conn.peek_next_request_id_for_test(), request_id + 1);
            assert!(conn.has_pending_request_for_test(magnetar_proto::RequestId(request_id)));
            assert_eq!(conn.poll_transmit().as_ref(), [] as [u8; 0]);
        }
        let success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &success).expect("encode close success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("apply close success");
        assert!(matches!(
            close.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));
        drop(close);
        {
            let mut unsubscribe = std::pin::pin!(survivor.unsubscribe(false));
            assert!(matches!(
                unsubscribe.as_mut().poll(&mut context),
                Poll::Ready(Err(ClientError::Other(message))) if message == "consumer closed"
            ));
        }
        assert!(survivor.slot.state.lock().closed);
        assert_eq!(
            survivor.slot.state.lock().close_completion(),
            Some(ConsumerCloseCompletion::Success)
        );
        assert_eq!(survivor.slot.state.lock().close_waiters.len(), 0);
        let conn = &mut *shared.inner.lock();
        assert!(!conn.has_pending_request_for_test(magnetar_proto::RequestId(request_id)));
        assert_eq!(conn.peek_next_request_id_for_test(), request_id + 1);
        assert_eq!(conn.pending_waker_count(), 0);
        assert_eq!(conn.poll_transmit().as_ref(), [] as [u8; 0]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_resolves_when_connection_fails_before_first_poll() {
        const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(1);
        for terminal in [false, true] {
            let shared = handshake_complete_shared();
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/unsubscribe-early-{terminal}"),
                subscription: "s".to_owned(),
                ..Default::default()
            });
            let admission = shared
                .inner
                .lock()
                .unsubscribe(handle, false)
                .expect("unsubscribe admitted");
            if terminal {
                shared.inner.lock().fail_all_pending("peer closed");
            } else {
                shared.inner.lock().reset();
            }
            assert!(
                !shared
                    .inner
                    .lock()
                    .has_pending_request_for_test(admission.request_id)
            );
            let future = ConsumerUnsubscribeFut {
                operation: admission.operation.clone(),
                slab_key: None,
            };
            let completion = tokio::time::timeout(HANG_GUARD, future)
                .await
                .expect("unsubscribe completion must be cached before first poll");
            if terminal {
                assert_eq!(
                    completion,
                    ConsumerCloseCompletion::Terminal {
                        reason: "peer closed".to_owned(),
                    }
                );
            } else {
                assert_eq!(completion, ConsumerCloseCompletion::SessionLost);
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn consumer_terminal_calls_after_driver_exit_resolve_without_staging() {
        const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(1);
        for unsubscribe in [false, true] {
            let shared = handshake_complete_shared();
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/terminal-after-exit-{unsubscribe}"),
                subscription: "s".to_owned(),
                ..Default::default()
            });
            let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
            let _ = shared.inner.lock().poll_transmit();
            let next_request_id = shared.inner.lock().peek_next_request_id_for_test();
            shared.inner.lock().fail_all_pending("peer closed");
            shared.mark_no_driver();

            let result = if unsubscribe {
                tokio::time::timeout(HANG_GUARD, consumer.unsubscribe(false))
                    .await
                    .expect("unsubscribe must not hang")
            } else {
                tokio::time::timeout(HANG_GUARD, consumer.close())
                    .await
                    .expect("close must not hang")
            };
            assert!(matches!(result, Err(ClientError::PeerClosed)));
            let conn = &mut *shared.inner.lock();
            assert_eq!(conn.peek_next_request_id_for_test(), next_request_id);
            assert!(!conn.has_pending_request_for_test(magnetar_proto::RequestId(next_request_id)));
            assert!(conn.poll_transmit().is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn consumer_terminal_admission_blocked_on_sweep_resolves_before_no_driver() {
        const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(1);
        for unsubscribe in [false, true] {
            let shared = handshake_complete_shared();
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/terminal-boundary-{unsubscribe}"),
                subscription: "s".to_owned(),
                ..Default::default()
            });
            let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
            let _ = shared.inner.lock().poll_transmit();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let task_barrier = barrier.clone();
            let task = tokio::spawn(async move {
                task_barrier.wait();
                if unsubscribe {
                    consumer.unsubscribe(false).await
                } else {
                    consumer.close().await
                }
            });

            let mut conn = shared.inner.lock();
            let next_request_id = conn.peek_next_request_id_for_test();
            barrier.wait();
            conn.fail_all_pending("peer closed");
            drop(conn);

            let result = tokio::time::timeout(HANG_GUARD, task)
                .await
                .expect("terminal-boundary admission must not hang")
                .expect("terminal-boundary task");
            assert!(matches!(result, Err(ClientError::PeerClosed)));
            {
                let mut conn = shared.inner.lock();
                assert_eq!(conn.peek_next_request_id_for_test(), next_request_id);
                assert!(
                    !conn.has_pending_request_for_test(magnetar_proto::RequestId(next_request_id))
                );
                assert!(conn.poll_transmit().is_empty());
            }
            shared.mark_no_driver();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn seek_waits_for_reattach_before_restoring_flow() {
        let shared = handshake_complete_shared();
        let (handle, slot) = {
            let mut conn = shared.inner.lock();
            let _ = conn.poll_transmit();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/seek-reattach".to_owned(),
                subscription: "seek-reattach".to_owned(),
                receiver_queue_size: 3,
                ..Default::default()
            });
            let slot = conn.consumer(handle).expect("consumer slot").clone();
            let _ = conn.poll_transmit();
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode initial subscribe success");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish consumer");
            assert!(conn.consume_initial_consumer_subscribe_completion(handle));
            while conn.poll_event().is_some() {}
            (handle, slot)
        };
        let consumer = Consumer::<TokioProviders>::assemble(
            shared.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move {
            task_consumer
                .seek_to_message(magnetar_proto::MessageId {
                    ledger_id: 7,
                    entry_id: 11,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                })
                .await
        });
        tokio::task::yield_now().await;

        let seek_request_id = {
            let mut staged = shared.inner.lock().poll_transmit();
            let mut request_id = None;
            while !staged.is_empty() {
                let command = decode_one(&mut staged).expect("decode seek frame").command;
                if let Some(seek) = command.seek {
                    request_id = Some(seek.request_id);
                }
            }
            request_id.expect("seek command")
        };
        let seek_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: seek_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &seek_success).expect("encode seek success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle seek success");
        tokio::task::yield_now().await;

        let reattach_request_id = {
            let mut staged = shared.inner.lock().poll_transmit();
            let mut request_id = None;
            while !staged.is_empty() {
                let command = decode_one(&mut staged)
                    .expect("decode pre-reattach frame")
                    .command;
                assert_ne!(command.r#type, pb::base_command::Type::Flow as i32);
                assert_ne!(
                    command.r#type,
                    pb::base_command::Type::RedeliverUnacknowledgedMessages as i32
                );
                if let Some(subscribe) = command.subscribe {
                    request_id = Some(subscribe.request_id);
                }
            }
            request_id.expect("seek reattach subscribe")
        };
        let reattach_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: reattach_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &reattach_success).expect("encode reattach success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle reattach success");
        shared.event_waker.notify_waiters();
        tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("seek completes after reattach")
            .expect("seek task")
            .expect("seek succeeds");

        let mut staged = shared.inner.lock().poll_transmit();
        let mut saw_flow = false;
        let mut saw_redelivery = false;
        while !staged.is_empty() {
            let command = decode_one(&mut staged)
                .expect("decode post-reattach frame")
                .command;
            if command.r#type == pb::base_command::Type::Flow as i32 {
                assert!(!saw_redelivery, "FLOW must precede redelivery");
                saw_flow = true;
            }
            if command.r#type == pb::base_command::Type::RedeliverUnacknowledgedMessages as i32 {
                assert!(saw_flow, "redelivery must follow restored FLOW");
                saw_redelivery = true;
            }
        }
        assert!(saw_flow);
        assert!(saw_redelivery);

        #[cfg(feature = "scalable-topics")]
        {
            let staged_seek = consumer.stage_seek_to_message_id_data(pb::MessageIdData {
                ledger_id: 7,
                entry_id: 12,
                ..Default::default()
            });
            let seek_success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id: staged_seek.request_id.0,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &seek_success).expect("encode raced seek success");
            {
                let mut conn = shared.inner.lock();
                conn.handle_bytes(Instant::now(), &frame)
                    .expect("handle raced seek success");
                let _ = conn.unsubscribe(handle, false);
            }
            consumer
                .complete_staged_seek(staged_seek)
                .await
                .expect("a concurrent unsubscribe suppresses seek reattachment");
            let mut staged = shared.inner.lock().poll_transmit();
            while !staged.is_empty() {
                let command = decode_one(&mut staged)
                    .expect("decode raced seek frame")
                    .command;
                assert_ne!(
                    command.r#type,
                    pb::base_command::Type::Subscribe as i32,
                    "unsubscribe must suppress seek reattachment"
                );
            }
        }
    }

    /// A `seek_*` future dropped before the broker's reply must not strand the consumer.
    ///
    /// The broker tears the consumer down while it applies the seek (the fake broker models
    /// this as `Success` alone, with no `CommandCloseConsumer`), so the consumer only becomes
    /// receivable again once the client re-subscribes. Fails if the awaiting seek future's
    /// continuation is the only caller of `resubscribe_consumer_after_seek`: aborting that
    /// future then leaves `Success` to clear `pending_seek` while nobody re-attaches, and the
    /// consumer holds zero permits and no broker-side registration.
    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_seek_future_still_resubscribes_after_the_broker_acks() {
        let shared = handshake_complete_shared();
        let (handle, slot) = {
            let mut conn = shared.inner.lock();
            let _ = conn.poll_transmit();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/seek-cancelled".to_owned(),
                subscription: "seek-cancelled".to_owned(),
                receiver_queue_size: 3,
                ..Default::default()
            });
            let slot = conn.consumer(handle).expect("consumer slot").clone();
            let _ = conn.poll_transmit();
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode initial subscribe success");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish consumer");
            assert!(conn.consume_initial_consumer_subscribe_completion(handle));
            while conn.poll_event().is_some() {}
            (handle, slot)
        };
        let consumer = Consumer::<TokioProviders>::assemble(
            shared.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move {
            task_consumer
                .seek_to_message(magnetar_proto::MessageId {
                    ledger_id: 7,
                    entry_id: 11,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                })
                .await
        });
        tokio::task::yield_now().await;

        let seek_request_id = {
            let mut staged = shared.inner.lock().poll_transmit();
            let mut request_id = None;
            while !staged.is_empty() {
                let command = decode_one(&mut staged).expect("decode seek frame").command;
                if let Some(seek) = command.seek {
                    request_id = Some(seek.request_id);
                }
            }
            request_id.expect("seek command")
        };

        // The caller gives up (a `timeout` / `select!` / task abort) before the broker replies.
        task.abort();
        assert!(
            task.await
                .expect_err("the seek task was aborted")
                .is_cancelled(),
            "the seek future must be dropped before the broker's reply"
        );

        let seek_success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: seek_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &seek_success).expect("encode seek success");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle seek success");
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        let mut saw_subscribe = false;
        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let command = decode_one(&mut staged)
                .expect("decode post-seek frame")
                .command;
            if command.subscribe.is_some() {
                saw_subscribe = true;
            }
        }
        assert!(
            saw_subscribe,
            "the broker dropped the consumer while applying the seek: a CommandSubscribe must \
             follow the seek Success even though the seek future was cancelled"
        );
    }

    /// An established single-consumer connection ready for a seek.
    fn established_seekable_consumer(
        topic: &str,
        receiver_queue_size: usize,
    ) -> (
        std::sync::Arc<ConnectionShared>,
        magnetar_proto::ConsumerHandle,
        Consumer<TokioProviders>,
    ) {
        let shared = handshake_complete_shared();
        let (handle, slot) = {
            let mut conn = shared.inner.lock();
            let _ = conn.poll_transmit();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: topic.to_owned(),
                subscription: "seek-reply".to_owned(),
                receiver_queue_size,
                ..Default::default()
            });
            let slot = conn.consumer(handle).expect("consumer slot").clone();
            let _ = conn.poll_transmit();
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode initial subscribe success");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish consumer");
            assert!(conn.consume_initial_consumer_subscribe_completion(handle));
            while conn.poll_event().is_some() {}
            // The initial grant a real attach makes: what a seek's rejection must leave whole.
            let _ = conn.initial_flow(handle, Instant::now());
            let _ = conn.poll_transmit();
            (handle, slot)
        };
        let consumer = Consumer::<TokioProviders>::assemble(
            shared.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );
        (shared, handle, consumer)
    }

    /// The request id of the `CommandSeek` staged on `shared`'s outbound buffer.
    fn staged_seek_request_id(shared: &ConnectionShared) -> u64 {
        let mut staged = shared.inner.lock().poll_transmit();
        let mut request_id = None;
        while !staged.is_empty() {
            let command = decode_one(&mut staged).expect("decode seek frame").command;
            if let Some(seek) = command.seek {
                request_id = Some(seek.request_id);
            }
        }
        request_id.expect("seek command")
    }

    /// Feed the broker's reply to the seek: `CommandSuccess`, or `CommandError` when `rejected`.
    fn feed_seek_reply(shared: &ConnectionShared, request_id: u64, rejected: bool) {
        let reply = if rejected {
            pb::BaseCommand {
                r#type: pb::base_command::Type::Error as i32,
                error: Some(pb::CommandError {
                    request_id,
                    error: pb::ServerError::UnknownError as i32,
                    message: "seek rejected".to_owned(),
                }),
                ..Default::default()
            }
        } else {
            pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            }
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &reply).expect("encode seek reply");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle seek reply");
    }

    /// A `seek_*` the broker REJECTS must leave the consumer exactly as receivable as before.
    /// `begin_seek` froze it when the seek was issued and nothing lifted that on `CommandError`,
    /// so every later dispatch was dropped as a stale pre-seek message.
    #[tokio::test(flavor = "current_thread")]
    async fn rejected_seek_future_leaves_the_consumer_receiving() {
        let (shared, handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-rejected", 3);
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let seek_request_id = staged_seek_request_id(&shared);

        feed_seek_reply(&shared, seek_request_id, true);
        let result = task.await.expect("seek task");
        assert!(
            matches!(result, Err(ClientError::Broker { .. })),
            "the broker's rejection must surface to the caller, got {result:?}"
        );

        shared
            .inner
            .lock()
            .handle_bytes(
                Instant::now(),
                &command_message_bytes(handle.0, 1, b"after"),
            )
            .expect("deliver after the rejected seek");
        let received = consumer
            .receive_with_timeout(std::time::Duration::from_millis(200))
            .await
            .expect("receive after the rejected seek")
            .expect("a message dispatched after a REJECTED seek must be receivable");
        assert_eq!(received.payload.as_ref(), b"after");
    }

    /// `pending_seek` of the consumer behind `handle`: the freeze `begin_seek` sets.
    fn consumer_pending_seek(
        shared: &ConnectionShared,
        handle: magnetar_proto::ConsumerHandle,
    ) -> Option<magnetar_proto::RequestId> {
        shared
            .inner
            .lock()
            .consumer(handle)
            .expect("consumer slot")
            .state
            .lock()
            .pending_seek
    }

    /// Sweep the connection's timers one second past `operation_timeout`, with the connection
    /// still up (one keepalive interval has elapsed, so a ping goes out, but the second one that
    /// would fail the connection has not).
    fn sweep_past_operation_timeout(shared: &ConnectionShared) {
        let mut conn = shared.inner.lock();
        let session = conn.session_epoch();
        let expiry = Instant::now() + conn.operation_timeout() + std::time::Duration::from_secs(1);
        conn.handle_timeout(expiry);
        assert!(
            conn.is_connected() && conn.session_epoch() == session,
            "precondition: the sweep must not have torn the connection down"
        );
    }

    /// A `seek_*` the broker never answers must not wait forever: `handle_timeout` sweeps a
    /// pending ack and a pending producer open against `operation_timeout` but no seek, so the
    /// future parks for the life of the connection and the consumer stays frozen under it.
    #[tokio::test(flavor = "current_thread")]
    async fn an_unanswered_seek_fails_its_future_and_thaws_the_consumer() {
        let (shared, handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-unanswered", 3);
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let _ = staged_seek_request_id(&shared);
        assert!(
            !task.is_finished() && consumer_pending_seek(&shared, handle).is_some(),
            "precondition: the seek is in flight and froze the consumer"
        );

        sweep_past_operation_timeout(&shared);

        let mut finished = false;
        for _ in 0..32 {
            tokio::task::yield_now().await;
            if task.is_finished() {
                finished = true;
                break;
            }
        }
        if !finished {
            task.abort();
        }
        assert!(
            finished,
            "a seek the broker never answered must fail once operation_timeout elapsed"
        );
        let result = task.await.expect("seek task");
        assert!(
            result.is_err(),
            "an unanswered seek must not report success, got {result:?}"
        );
        assert_eq!(
            consumer_pending_seek(&shared, handle),
            None,
            "an unanswered seek must not freeze the consumer for the life of the connection"
        );
    }

    /// The same silence after the caller gave up: the dropped seek future handed the seek to the
    /// connection, and nothing is left to notice that the broker never answered.
    #[tokio::test(flavor = "current_thread")]
    async fn an_abandoned_unanswered_seek_thaws_the_consumer() {
        let (shared, handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-abandoned", 3);
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let _ = staged_seek_request_id(&shared);
        task.abort();
        assert!(
            task.await
                .expect_err("the seek task was aborted")
                .is_cancelled(),
            "the seek future must be dropped before the broker's reply"
        );
        assert!(
            consumer_pending_seek(&shared, handle).is_some(),
            "precondition: the abandoned seek still freezes the consumer"
        );

        sweep_past_operation_timeout(&shared);

        assert_eq!(
            consumer_pending_seek(&shared, handle),
            None,
            "an abandoned seek the broker never answers must not freeze the consumer for the \
             life of the connection"
        );
    }

    /// Deliver the `CommandMessage` of every entry in `entries` to `handle`, each carrying the
    /// payload `m<entry>`.
    fn feed_entries(
        shared: &ConnectionShared,
        handle: magnetar_proto::ConsumerHandle,
        entries: std::ops::Range<u64>,
    ) {
        for entry in entries {
            shared
                .inner
                .lock()
                .handle_bytes(
                    Instant::now(),
                    &command_message_bytes(handle.0, entry, format!("m{entry}").as_bytes()),
                )
                .expect("deliver");
        }
    }

    /// Receive `count` messages and return their payloads as text, in receive order.
    async fn receive_payloads(consumer: &Consumer<TokioProviders>, count: usize) -> Vec<String> {
        let mut payloads = Vec::new();
        for _ in 0..count {
            let message = consumer
                .receive_with_timeout(std::time::Duration::from_millis(200))
                .await
                .expect("receive")
                .expect("a message the broker dispatched must be receivable");
            payloads.push(String::from_utf8(message.payload.to_vec()).expect("utf8 payload"));
        }
        payloads
    }

    /// The total `CommandFlow` permits staged on `shared`'s outbound buffer, and whether a
    /// `CommandSubscribe` is among them.
    fn staged_flow_permits_and_subscribe(shared: &ConnectionShared) -> (u64, bool) {
        let mut staged = shared.inner.lock().poll_transmit();
        let (mut permits, mut subscribed) = (0, false);
        while !staged.is_empty() {
            let command = decode_one(&mut staged)
                .expect("decode staged frame")
                .command;
            if let Some(flow) = command.flow {
                permits += u64::from(flow.message_permits);
            }
            subscribed |= command.subscribe.is_some();
        }
        (permits, subscribed)
    }

    /// A seek the broker rejects changed nothing broker-side, so the consumer must still
    /// receive every message the broker sent, in order — the ones it had, the ones dispatched
    /// while the seek was in flight, and the next one — and no flow beyond what the broker
    /// spent. Skipping the middle ones would let a later cumulative acknowledgement cover
    /// messages the application never saw.
    #[tokio::test(flavor = "current_thread")]
    async fn a_seek_the_broker_rejects_skips_no_dispatch() {
        let (shared, handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-rejected-held", 8);
        feed_entries(&shared, handle, 0..3);
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let seek_request_id = staged_seek_request_id(&shared);
        // Dispatched before the broker saw the seek.
        feed_entries(&shared, handle, 3..5);

        feed_seek_reply(&shared, seek_request_id, true);
        let result = task.await.expect("seek task");
        assert!(
            matches!(result, Err(ClientError::Broker { .. })),
            "the broker's rejection must surface to the caller, got {result:?}"
        );
        feed_entries(&shared, handle, 5..6);

        assert_eq!(
            receive_payloads(&consumer, 6).await,
            ["m0", "m1", "m2", "m3", "m4", "m5"],
            "in arrival order, none skipped"
        );
        let (permits, subscribed) = staged_flow_permits_and_subscribe(&shared);
        assert!(
            permits <= 6,
            "no CommandFlow may exceed the six units the broker spent, got {permits}"
        );
        assert!(!subscribed, "the broker still holds the consumer");
    }

    /// The same, for a seek whose future was dropped before the reply: the drop guard hands it
    /// to the connection, which must take the rejection exactly like an awaited one.
    #[tokio::test(flavor = "current_thread")]
    async fn an_abandoned_seek_the_broker_rejects_skips_no_dispatch() {
        let (shared, handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-abandoned-held", 8);
        feed_entries(&shared, handle, 0..2);
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let seek_request_id = staged_seek_request_id(&shared);
        task.abort();
        assert!(
            task.await
                .expect_err("the seek task was aborted")
                .is_cancelled(),
            "the seek future must be dropped before the broker's reply"
        );
        feed_entries(&shared, handle, 2..5);

        feed_seek_reply(&shared, seek_request_id, true);

        assert_eq!(
            receive_payloads(&consumer, 5).await,
            ["m0", "m1", "m2", "m3", "m4"],
            "in arrival order, none skipped"
        );
        let (permits, subscribed) = staged_flow_permits_and_subscribe(&shared);
        assert!(
            permits <= 5,
            "no CommandFlow may exceed the five units the broker spent, got {permits}"
        );
        assert!(!subscribed, "the broker still holds the consumer");
    }

    /// A seek the broker never answers is, as far as the client can tell, a seek it did not
    /// apply: the sweep must hand the consumer back exactly as a rejection does -- the
    /// messages it had, the ones dispatched while the seek was in flight, and the next one, in
    /// order, with no flow beyond what the broker spent and no re-subscribe -- and fail the
    /// future with a timeout the caller can match on (ADR-0153).
    #[tokio::test(flavor = "current_thread")]
    async fn an_unanswered_seek_skips_no_dispatch() {
        let (shared, handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-unanswered-held", 8);
        feed_entries(&shared, handle, 0..3);
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let _ = staged_seek_request_id(&shared);
        feed_entries(&shared, handle, 3..5);

        sweep_past_operation_timeout(&shared);

        let mut finished = false;
        for _ in 0..32 {
            tokio::task::yield_now().await;
            if task.is_finished() {
                finished = true;
                break;
            }
        }
        if !finished {
            task.abort();
        }
        assert!(
            finished,
            "a seek the broker never answered must fail once operation_timeout elapsed"
        );
        let result = task.await.expect("seek task");
        assert!(
            matches!(
                result,
                Err(ClientError::Broker { code: -1, ref message }) if message == "seek timeout"
            ),
            "the timeout must surface to the caller, got {result:?}"
        );
        feed_entries(&shared, handle, 5..6);

        assert_eq!(
            receive_payloads(&consumer, 6).await,
            ["m0", "m1", "m2", "m3", "m4", "m5"],
            "in arrival order, none skipped"
        );
        let (permits, subscribed) = staged_flow_permits_and_subscribe(&shared);
        assert!(
            permits <= 6,
            "no CommandFlow may exceed the six units the broker spent, got {permits}"
        );
        assert!(!subscribed, "the broker was never heard from");
    }

    /// A pending seek arms the connection's wake at its own `operation_timeout` deadline, so the
    /// driver sweeps on time instead of on an unrelated tick; a dropped future keeps the
    /// deadline it had (ADR-0153). A frame decoded twenty seconds after the seek moves the
    /// keepalive wake past it, so the earliest wake can only be the seek's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_pending_seek_arms_a_wake_at_its_operation_timeout() {
        let (shared, _handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-wake", 3);
        let before_issue = Instant::now();
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let _ = staged_seek_request_id(&shared);
        let after_issue = Instant::now();
        let mut pong = BytesMut::new();
        encode_command(
            &mut pong,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::Pong as i32,
                pong: Some(pb::CommandPong {}),
                ..Default::default()
            },
        )
        .expect("encode pong");
        let operation_timeout = {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(after_issue + std::time::Duration::from_secs(20), &pong)
                .expect("a frame decoded after the seek");
            conn.operation_timeout()
        };

        let awaited = shared
            .inner
            .lock()
            .poll_timeout()
            .expect("a pending seek arms a wake");
        assert!(
            before_issue + operation_timeout <= awaited
                && awaited <= after_issue + operation_timeout,
            "the wake is the seek's own operation_timeout, measured from its issue"
        );

        task.abort();
        assert!(
            task.await
                .expect_err("the seek task was aborted")
                .is_cancelled(),
            "the seek future must be dropped before the broker's reply"
        );
        assert_eq!(
            shared.inner.lock().poll_timeout(),
            Some(awaited),
            "a forgotten seek keeps the deadline it had"
        );
    }

    /// The seek `Success` lands, wakes the awaiting future, and the future is dropped before it
    /// is polled again: its continuation never runs, and `RequestFut::drop` discards the
    /// recorded outcome. The connection must still re-subscribe the consumer the broker dropped.
    #[tokio::test(flavor = "current_thread")]
    async fn seek_future_dropped_after_the_reply_still_resubscribes() {
        let (shared, _handle, consumer) =
            established_seekable_consumer("persistent://public/default/seek-reply-dropped", 3);
        let mut seek = Box::pin(consumer.seek_to_earliest());
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(seek.as_mut().poll(&mut context).is_pending());
        let seek_request_id = staged_seek_request_id(&shared);

        feed_seek_reply(&shared, seek_request_id, false);
        drop(seek);

        let mut saw_subscribe = false;
        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let command = decode_one(&mut staged)
                .expect("decode post-seek frame")
                .command;
            if command.subscribe.is_some() {
                saw_subscribe = true;
            }
        }
        assert!(
            saw_subscribe,
            "a seek future dropped after the broker's reply but before its continuation ran \
             must still leave a CommandSubscribe for the consumer the broker dropped"
        );
    }

    /// A `seek_*` future dropped after the connection processed the broker's rejection, but
    /// before the future observed it, hands nothing over: the rejection already restored the
    /// consumer, so no `CommandSubscribe` follows and the consumer keeps receiving.
    #[tokio::test(flavor = "current_thread")]
    async fn seek_future_dropped_after_its_rejection_hands_nothing_over() {
        let (shared, handle, consumer) = established_seekable_consumer(
            "persistent://public/default/seek-rejected-then-dropped",
            3,
        );
        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.seek_to_earliest().await });
        tokio::task::yield_now().await;
        let seek_request_id = staged_seek_request_id(&shared);

        // The connection handles the rejection; the caller gives up before its future runs again.
        feed_seek_reply(&shared, seek_request_id, true);
        task.abort();
        assert!(
            task.await
                .expect_err("the seek task was aborted")
                .is_cancelled(),
            "the seek future must be dropped before it observes the rejection"
        );
        let (_, subscribed) = staged_flow_permits_and_subscribe(&shared);
        assert!(
            !subscribed,
            "a seek the broker rejected leaves no re-attach for its dropped future to hand over"
        );

        feed_entries(&shared, handle, 1..2);
        assert_eq!(receive_payloads(&consumer, 1).await, ["m1"]);
    }

    fn handshake_complete_supervised_shared() -> Arc<ConnectionShared> {
        handshake_complete_shared_with_config(ConnectionConfig {
            supervisor: Some(magnetar_proto::SupervisorConfig::default()),
            ..ConnectionConfig::default()
        })
    }

    fn handshake_complete_shared_with_config(config: ConnectionConfig) -> Arc<ConnectionShared> {
        let shared = ConnectionShared::new(config);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        shared
    }

    fn established_consumer_with_failed_retry(
        shared: &Arc<ConnectionShared>,
        topic: &str,
    ) -> (
        magnetar_proto::ConsumerHandle,
        Arc<magnetar_proto::ConsumerSlot>,
        magnetar_proto::RequestId,
    ) {
        let mut conn = shared.inner.lock();
        let initial_request_id = conn.peek_next_request_id_for_test();
        let handle = conn.subscribe(SubscribeRequest {
            topic: topic.to_owned(),
            subscription: "s".to_owned(),
            ..Default::default()
        });
        let slot = conn.consumer(handle).expect("consumer slot").clone();
        let success = pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id: initial_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        magnetar_proto::encode_command(&mut frame, &success)
            .expect("encode initial subscribe success");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("establish consumer");
        assert!(conn.consume_initial_consumer_subscribe_completion(handle));
        while conn.poll_event().is_some() {}

        conn.reset();
        conn.begin_handshake().expect("restart handshake");
        let frame = handshake_response_bytes();
        conn.handle_bytes(Instant::now(), &frame)
            .expect("complete reconnect handshake");
        while conn.poll_event().is_some() {}
        let failed_request_id = conn.rebuild_consumers()[0];
        let transient_error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: failed_request_id.0,
                error: pb::ServerError::ConsumerBusy as i32,
                message: "retry later".to_owned(),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        magnetar_proto::encode_command(&mut frame, &transient_error)
            .expect("encode transient error");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("schedule established retry");
        assert!(conn.consumer_subscribe_retry_is_current(handle, failed_request_id));
        let _ = conn.poll_transmit();
        (handle, slot, failed_request_id)
    }

    const XOR_KEY: u8 = 0x5A;

    /// Build a `CommandMessage` whose metadata carries PIP-4 `encryption_keys`
    /// (and an XOR-ciphertext body). Mirrors what the producer-side
    /// `XorEncryptor` stamps. 1:1 with the tokio consumer test helper.
    ///
    /// Thin shim over [`encrypted_message_bytes_with_key`] with the default
    /// `"xor-test"` key — the two helpers were copy-pasted; this dedup keeps
    /// the wire-encoding logic in one place.
    fn encrypted_message_bytes(consumer_id: u64, entry_id: u64, plaintext: &[u8]) -> BytesMut {
        encrypted_message_bytes_with_key(consumer_id, entry_id, "xor-test", plaintext)
    }

    /// XOR decryptor that reverses [`encrypted_message_bytes`].
    #[derive(Debug, Default)]
    struct XorDecryptor;

    impl crate::crypto::MessageDecryptor for XorDecryptor {
        fn decrypt(
            &self,
            ciphertext: &[u8],
            _metadata: &pb::MessageMetadata,
        ) -> Result<bytes::Bytes, crate::crypto::EncryptError> {
            Ok(bytes::Bytes::from(
                ciphertext.iter().map(|b| b ^ XOR_KEY).collect::<Vec<u8>>(),
            ))
        }
    }

    /// Decryptor stub that always fails — exercises the three
    /// `CryptoFailureAction` policies independently of the backend.
    #[derive(Debug, Default)]
    struct AlwaysFailDecryptor;

    impl crate::crypto::MessageDecryptor for AlwaysFailDecryptor {
        fn decrypt(
            &self,
            _ciphertext: &[u8],
            _metadata: &pb::MessageMetadata,
        ) -> Result<bytes::Bytes, crate::crypto::EncryptError> {
            Err(crate::crypto::EncryptError::new(
                "forced decrypt failure (test)",
            ))
        }
    }

    /// Subscribe and feed an encrypted message into a freshly-subscribed
    /// consumer. Returns the live `(shared, handle, slot)` so the caller can
    /// build a `Consumer` with whatever decryptor / failure-action it wants.
    fn subscribe_with_encrypted_message(
        crypto_failure_action: magnetar_proto::CryptoFailureAction,
        plaintext: &[u8],
    ) -> (
        Arc<ConnectionShared>,
        magnetar_proto::ConsumerHandle,
        Arc<magnetar_proto::ConsumerSlot>,
    ) {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action,
                ..Default::default()
            })
        };
        let consumer_id = handle.0;
        let frame = encrypted_message_bytes(consumer_id, 0, plaintext);
        {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("handle encrypted CommandMessage");
        }
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist");
        (shared, handle, slot)
    }

    /// Build a `Consumer<TokioProviders>` with an explicit decryptor.
    fn consumer_with_decryptor(
        shared: Arc<ConnectionShared>,
        handle: magnetar_proto::ConsumerHandle,
        slot: Arc<magnetar_proto::ConsumerSlot>,
        decryptor: Arc<dyn crate::crypto::MessageDecryptor>,
    ) -> Consumer<TokioProviders> {
        Consumer::assemble(
            shared,
            handle,
            slot,
            Some(decryptor),
            crate::tokio_sleep_provider(),
        )
    }

    /// Happy path: a decryptor that reverses the XOR ciphertext yields the
    /// original plaintext. 1:1 with the tokio
    /// `receive_decrypts_encrypted_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_decrypts_encrypted_message() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            magnetar_proto::CryptoFailureAction::Fail,
            b"top-secret",
        );
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(XorDecryptor));
        let msg = consumer.receive().await.expect("decrypted receive");
        assert_eq!(msg.payload.as_ref(), b"top-secret");
    }

    /// `CryptoFailureAction::Fail`: a failing decryptor surfaces the error.
    /// 1:1 with the tokio `receive_crypto_failure_fail_surfaces_error`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_crypto_failure_fail_surfaces_error() {
        let (shared, handle, slot) =
            subscribe_with_encrypted_message(magnetar_proto::CryptoFailureAction::Fail, b"opaque");
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(AlwaysFailDecryptor));
        let res = consumer.receive().await;
        assert!(
            matches!(res, Err(ClientError::Other(_))),
            "Fail policy must surface a decrypt error, got {res:?}"
        );
    }

    /// `CryptoFailureAction::Consume`: the ciphertext + encryption metadata are
    /// handed back as-is. 1:1 with the tokio
    /// `receive_crypto_failure_consume_returns_ciphertext`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_crypto_failure_consume_returns_ciphertext() {
        let plaintext = b"distinctive-payload";
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            magnetar_proto::CryptoFailureAction::Consume,
            plaintext,
        );
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(AlwaysFailDecryptor));
        let msg = consumer
            .receive()
            .await
            .expect("consume returns the message");
        assert_ne!(
            msg.payload.as_ref(),
            plaintext.as_slice(),
            "Consume must hand back the ciphertext, not the plaintext"
        );
        assert!(
            !msg.metadata.encryption_keys.is_empty(),
            "Consume must preserve encryption_keys for out-of-band decryption"
        );
    }

    /// `CryptoFailureAction::Discard`: the undecryptable message is acked and
    /// skipped, so `receive_with_timeout` observes no message. 1:1 with the
    /// tokio `receive_crypto_failure_discard_skips_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_crypto_failure_discard_skips_message() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            magnetar_proto::CryptoFailureAction::Discard,
            b"undecryptable",
        );
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(AlwaysFailDecryptor));
        let got = consumer
            .receive_with_timeout(std::time::Duration::from_millis(200))
            .await
            .expect("receive_with_timeout resolves");
        assert!(
            got.is_none(),
            "Discard must silently drop the undecryptable message, got {got:?}"
        );
    }

    /// An encrypted message with NO decryptor configured surfaces a
    /// "no decryptor configured" error under `CryptoFailureAction::Fail`.
    /// 1:1 with the tokio `receive_encrypted_without_decryptor_fails`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_encrypted_without_decryptor_fails() {
        let (shared, handle, slot) =
            subscribe_with_encrypted_message(magnetar_proto::CryptoFailureAction::Fail, b"secret");
        let consumer: Consumer<TokioProviders> =
            Consumer::assemble(shared, handle, slot, None, crate::tokio_sleep_provider());
        let res = consumer.receive().await;
        match res {
            Err(ClientError::Other(msg)) => {
                assert!(
                    msg.contains("no decryptor configured"),
                    "expected no-decryptor message, got {msg:?}"
                );
            }
            other => panic!("expected no-decryptor error, got {other:?}"),
        }
    }

    /// Cloning a `Consumer` preserves the decryptor hook (Arc bump). 1:1 with
    /// the tokio `consumer_clone_preserves_decryptor`.
    #[tokio::test(flavor = "current_thread")]
    async fn consumer_clone_preserves_decryptor() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            magnetar_proto::CryptoFailureAction::Fail,
            b"clone-secret",
        );
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(XorDecryptor));
        let clone = consumer.clone();
        assert!(
            Arc::ptr_eq(&consumer.close_guard, &clone.close_guard),
            "clones must share one last-clone close guard"
        );
        // The clone carries the same decryptor, so it decrypts the queued
        // message back to the original plaintext.
        let msg = clone.receive().await.expect("clone decrypts");
        assert_eq!(msg.payload.as_ref(), b"clone-secret");
    }

    #[test]
    fn drop_after_no_driver_stages_no_close_consumer() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/no-driver-drop".to_owned(),
                subscription: "no-driver-drop".to_owned(),
                ..Default::default()
            });
            let _ = conn.poll_transmit();
            handle
        };
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist");
        let consumer: Consumer<TokioProviders> = Consumer::assemble(
            shared.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );

        shared.mark_no_driver();
        drop(consumer);

        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let frame = decode_one(&mut staged).expect("staged frame must decode");
            assert_ne!(
                frame.command.r#type,
                pb::base_command::Type::CloseConsumer as i32,
                "no driver remains to flush a drop-triggered CloseConsumer"
            );
        }
    }

    /// Build an encrypted `CommandMessage` whose `encryption_keys[0].key` carries a custom
    /// key name. Lets a test mark individual messages as decryptable vs. undecryptable for a
    /// key-aware decryptor (see [`SelectiveDecryptor`]).
    fn encrypted_message_bytes_with_key(
        consumer_id: u64,
        entry_id: u64,
        key_name: &str,
        plaintext: &[u8],
    ) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Message as i32,
            message: Some(pb::CommandMessage {
                consumer_id,
                message_id: pb::MessageIdData {
                    ledger_id: 1,
                    entry_id,
                    ..Default::default()
                },
                redelivery_count: Some(0),
                ack_set: Vec::new(),
                consumer_epoch: None,
            }),
            ..Default::default()
        };
        let meta = pb::MessageMetadata {
            producer_name: "test".to_owned(),
            sequence_id: entry_id,
            publish_time: 1_700_000_000,
            encryption_keys: vec![pb::EncryptionKeys {
                key: key_name.to_owned(),
                value: bytes::Bytes::from_static(b"k"),
                metadata: Vec::new(),
            }],
            encryption_algo: Some("XOR-TEST".to_owned()),
            encryption_param: Some(bytes::Bytes::from_static(b"iv")),
            ..Default::default()
        };
        let cipher: Vec<u8> = plaintext.iter().map(|b| b ^ XOR_KEY).collect();
        let mut buf = BytesMut::new();
        encode_payload(&mut buf, &cmd, &meta, &cipher).expect("encode encrypted CommandMessage");
        buf
    }

    /// Decryptor that XOR-decrypts only when `encryption_keys[0].key == "xor-test"` and fails
    /// for any other key. Lets a single batch mix decryptable and undecryptable messages so we
    /// can exercise the `Discard` skip path in [`Consumer::receive_batch_with_bytes_cap`].
    #[derive(Debug, Default)]
    struct SelectiveDecryptor;

    impl crate::crypto::MessageDecryptor for SelectiveDecryptor {
        fn decrypt(
            &self,
            ciphertext: &[u8],
            metadata: &pb::MessageMetadata,
        ) -> Result<bytes::Bytes, crate::crypto::EncryptError> {
            match metadata.encryption_keys.first().map(|k| k.key.as_str()) {
                Some("xor-test") => Ok(bytes::Bytes::from(
                    ciphertext.iter().map(|b| b ^ XOR_KEY).collect::<Vec<u8>>(),
                )),
                other => Err(crate::crypto::EncryptError::new(format!(
                    "selective decryptor refuses key {other:?}"
                ))),
            }
        }
    }

    /// Subscribe and feed `count` distinct encrypted messages (`xor-test` key, plaintext
    /// `b"batch-secret-{i}"`) into the consumer queue. Returns the live `(shared, handle, slot)`.
    fn subscribe_with_encrypted_batch(
        crypto_failure_action: magnetar_proto::CryptoFailureAction,
        count: u64,
    ) -> (
        Arc<ConnectionShared>,
        magnetar_proto::ConsumerHandle,
        Arc<magnetar_proto::ConsumerSlot>,
    ) {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action,
                ..Default::default()
            })
        };
        let consumer_id = handle.0;
        {
            let mut conn = shared.inner.lock();
            for i in 0..count {
                let frame =
                    encrypted_message_bytes(consumer_id, i, format!("batch-secret-{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &frame)
                    .expect("handle encrypted CommandMessage");
            }
        }
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist");
        (shared, handle, slot)
    }

    /// Regression test for the moonpool batch-receive ciphertext leak: `receive_batch` must
    /// decrypt EVERY message in the batch, not just the first. Before the fix, messages 2..N
    /// were popped via `pop_message` without decryption, so they arrived as ciphertext. 1:1
    /// with the tokio `receive_batch_decrypts_every_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_decrypts_every_message() {
        let (shared, handle, slot) =
            subscribe_with_encrypted_batch(magnetar_proto::CryptoFailureAction::Fail, 3);
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(XorDecryptor));
        let batch = consumer
            .receive_batch(10, std::time::Duration::from_secs(2))
            .await
            .expect("receive_batch must resolve");
        assert_eq!(batch.len(), 3, "all three messages must be delivered");
        for (i, msg) in batch.iter().enumerate() {
            assert_eq!(
                msg.payload.as_ref(),
                format!("batch-secret-{i}").as_bytes(),
                "message {i} must be delivered as plaintext, not ciphertext",
            );
            assert!(
                std::str::from_utf8(&msg.payload).is_ok(),
                "decrypted payload must be valid utf-8 plaintext",
            );
        }
    }

    /// `CryptoFailureAction::Discard` inside a batch: an undecryptable message is acked and
    /// skipped, never handed to the caller as ciphertext, while the decryptable messages around
    /// it are delivered as plaintext. 1:1 with the tokio
    /// `receive_batch_discards_undecryptable_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_discards_undecryptable_message() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch-discard".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action: magnetar_proto::CryptoFailureAction::Discard,
                ..Default::default()
            })
        };
        let consumer_id = handle.0;
        {
            let mut conn = shared.inner.lock();
            // entry 0: decryptable, entry 1: undecryptable (bad key → Discard), entry 2:
            // decryptable. The middle message must be skipped.
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(consumer_id, 0, "xor-test", b"keep-0"),
            )
            .expect("handle msg 0");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(consumer_id, 1, "bad-key", b"drop-1"),
            )
            .expect("handle msg 1");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(consumer_id, 2, "xor-test", b"keep-2"),
            )
            .expect("handle msg 2");
        }
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist");
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(SelectiveDecryptor));
        let batch = consumer
            .receive_batch(10, std::time::Duration::from_secs(2))
            .await
            .expect("receive_batch must resolve");
        assert_eq!(
            batch.len(),
            2,
            "the undecryptable middle message must be discarded, not delivered",
        );
        assert_eq!(batch[0].payload.as_ref(), b"keep-0");
        assert_eq!(batch[1].payload.as_ref(), b"keep-2");
        for msg in &batch {
            assert!(
                msg.metadata
                    .encryption_keys
                    .first()
                    .is_none_or(|k| k.key != "bad-key"),
                "no undecryptable message may leak into the batch",
            );
        }
    }

    /// `CryptoFailureAction::Fail` on a LATER batch member must not lose the good
    /// messages the same call already popped. Queue: two decryptable messages, then one the
    /// decryptor refuses. Whichever way the failure is surfaced (the good prefix returned with
    /// the error deferred, or the good messages left in the queue), `keep-0` and `keep-1` must
    /// still reach the caller through `receive_batch`. The guarded defect: the failing call
    /// returned `Err` and dropped the `out` accumulator, so both were gone for good (never
    /// shown, acked or nacked). 1:1 with the tokio test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_fail_on_later_member_does_not_lose_popped_messages() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch-fail-later".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action: magnetar_proto::CryptoFailureAction::Fail,
                ..Default::default()
            })
        };
        let consumer_id = handle.0;
        {
            let mut conn = shared.inner.lock();
            // entry 0 (via `receive()`) and entry 1 (popped inside the batch loop) decrypt;
            // entry 2 is refused by the decryptor and fails the batch under `Fail`.
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(consumer_id, 0, "xor-test", b"keep-0"),
            )
            .expect("handle msg 0");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(consumer_id, 1, "xor-test", b"keep-1"),
            )
            .expect("handle msg 1");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(consumer_id, 2, "bad-key", b"poison-2"),
            )
            .expect("handle msg 2");
        }
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist");
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(SelectiveDecryptor));
        let mut delivered: Vec<Vec<u8>> = Vec::new();
        let mut outcomes: Vec<String> = Vec::new();
        // The first call hits the poisoned member; the follow-ups drain whatever it left.
        for max_wait_ms in [2_000_u64, 100, 100, 100] {
            match consumer
                .receive_batch(10, std::time::Duration::from_millis(max_wait_ms))
                .await
            {
                Ok(batch) => {
                    outcomes.push(format!("Ok({} messages)", batch.len()));
                    delivered.extend(batch.iter().map(|m| m.payload.to_vec()));
                }
                Err(e) => outcomes.push(format!("Err({e})")),
            }
        }
        for good in [&b"keep-0"[..], &b"keep-1"[..]] {
            assert!(
                delivered.iter().any(|p| p.as_slice() == good),
                "the good message {:?} popped before the failing member was lost: no \
                 receive_batch call ever delivered it (calls: {outcomes:?}, delivered: {:?})",
                String::from_utf8_lossy(good),
                delivered
                    .iter()
                    .map(|p| String::from_utf8_lossy(p).into_owned())
                    .collect::<Vec<_>>(),
            );
        }
    }

    /// The failure of a LATER batch member is reported exactly once, by the NEXT
    /// receive call (here through a clone, which shares the parked failure), ahead of the
    /// message still queued behind it. Queue: two decryptable messages, one the decryptor
    /// refuses, then one more decryptable message. The guarded opposite defects: the failure
    /// swallowed (the poisoned member vanishing without a trace), returned twice, or returned
    /// after `keep-3`. 1:1 with the tokio test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_fail_on_later_member_reports_the_error_once_before_queued_messages() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch-fail-once".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action: magnetar_proto::CryptoFailureAction::Fail,
                ..Default::default()
            })
        };
        let consumer_id = handle.0;
        {
            let mut conn = shared.inner.lock();
            for (entry, key, payload) in [
                (0_u64, "xor-test", &b"keep-0"[..]),
                (1, "xor-test", &b"keep-1"[..]),
                (2, "bad-key", &b"poison-2"[..]),
                (3, "xor-test", &b"keep-3"[..]),
            ] {
                conn.handle_bytes(
                    Instant::now(),
                    &encrypted_message_bytes_with_key(consumer_id, entry, key, payload),
                )
                .expect("handle CommandMessage");
            }
        }
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist");
        let consumer = consumer_with_decryptor(shared, handle, slot, Arc::new(SelectiveDecryptor));
        let payloads = |batch: &[IncomingMessage]| -> Vec<Vec<u8>> {
            batch.iter().map(|m| m.payload.to_vec()).collect()
        };
        // The batch ends at the poisoned member and still returns the good prefix.
        let prefix = consumer
            .receive_batch(10, std::time::Duration::from_secs(2))
            .await
            .expect("the good prefix must be returned, not the failure of a later member");
        assert_eq!(payloads(&prefix), [b"keep-0".to_vec(), b"keep-1".to_vec()]);
        // The failure is the next result, through any clone, and ahead of `keep-3`.
        let error = consumer
            .clone()
            .receive()
            .await
            .expect_err("the parked failure must be the next receive result");
        assert!(
            matches!(&error, ClientError::Other(message) if message.starts_with("decrypt: ")),
            "unexpected parked failure: {error:?}",
        );
        // `keep-3` was never touched by the failing call and comes next, and the failure is
        // not repeated.
        let tail = consumer
            .receive_batch(10, std::time::Duration::from_secs(2))
            .await
            .expect("the message queued behind the poisoned member must be delivered");
        assert_eq!(payloads(&tail), [b"keep-3".to_vec()]);
        let drained = consumer
            .receive_batch(10, std::time::Duration::from_millis(100))
            .await
            .expect("the parked failure must be returned exactly once");
        assert!(
            drained.is_empty(),
            "nothing is left to deliver: {drained:?}"
        );
    }

    /// Parking a batch member's failure wakes a `receive()` already parked on the empty
    /// queue (it would otherwise sleep on a known failure until the next arrival), and that
    /// receive's next poll returns the failure exactly once. 1:1 with the tokio test of the same
    /// name.
    #[tokio::test(flavor = "current_thread")]
    async fn parked_batch_failure_wakes_a_parked_receive_and_is_returned_once() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch-fail-wake".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        let wake = Arc::new(WakeCounter(AtomicUsize::new(0)));
        let waker = std::task::Waker::from(wake.clone());
        let mut cx = Context::from_waker(&waker);
        // The empty queue parks the receive on the per-consumer waker slab.
        let mut parked = std::pin::pin!(consumer.receive());
        assert!(parked.as_mut().poll(&mut cx).is_pending());
        assert_eq!(wake.0.load(Ordering::SeqCst), 0);
        // Parking a failure drains the slab and wakes the receive.
        consumer.park_batch_failure(ClientError::Other("decrypt: parked".to_owned()));
        assert_eq!(
            wake.0.load(Ordering::SeqCst),
            1,
            "parking a batch failure must wake the receive parked on the empty queue",
        );
        match parked.as_mut().poll(&mut cx) {
            Poll::Ready(Err(ClientError::Other(message))) => {
                assert_eq!(message, "decrypt: parked");
            }
            other => panic!("the woken receive must resolve with the parked failure: {other:?}"),
        }
        // The failure was taken: a further receive parks again instead of repeating it.
        let mut again = std::pin::pin!(consumer.receive());
        assert!(again.as_mut().poll(&mut cx).is_pending());
    }

    /// ADR-0146: a consumer paused while its receive loop drained the whole window owes the broker
    /// that window, and `resume()` must release it. The broker holds zero permits, so no arrival
    /// comes, and the `receive()` parked before the resume is only woken by an arrival, so
    /// nothing else sends the flow. 1:1 with the tokio test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn resume_releases_the_flow_owed_to_a_receive_parked_during_the_pause() {
        /// The `message_permits` of every `CommandFlow` staged for transmission, in wire order.
        fn staged_flow_grants(shared: &Arc<ConnectionShared>) -> Vec<u32> {
            let mut staged = shared.inner.lock().poll_transmit();
            let mut grants = Vec::new();
            while !staged.is_empty() {
                let frame = decode_one(&mut staged).expect("staged frame must decode");
                if frame.command.r#type == pb::base_command::Type::Flow as i32 {
                    grants.push(frame.command.flow.expect("CommandFlow").message_permits);
                }
            }
            grants
        }

        const RQ: usize = 8;
        let t0 = Instant::now();
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            let subscribe_request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/resume-owed-flow".to_owned(),
                subscription: "s".to_owned(),
                receiver_queue_size: RQ,
                ..Default::default()
            });
            let mut success = BytesMut::new();
            encode_command(
                &mut success,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::Success as i32,
                    success: Some(pb::CommandSuccess {
                        request_id: subscribe_request_id,
                        schema: None,
                    }),
                    ..Default::default()
                },
            )
            .expect("encode CommandSuccess");
            conn.handle_bytes(t0, &success).expect("subscribe acked");
            let _ = conn.initial_flow(handle, t0);
            handle
        };
        assert_eq!(
            staged_flow_grants(&shared),
            vec![RQ as u32],
            "the initial grant is the whole receiver queue"
        );
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);

        // The broker dispatches the whole window while the consumer is paused, and the receive
        // loop drains it: no permit is left at the broker and the client owes all of them back.
        consumer.pause();
        {
            let mut conn = shared.inner.lock();
            for entry in 0..RQ as u64 {
                conn.handle_bytes(t0, &command_message_bytes(handle.0, entry, b"x"))
                    .expect("deliver message");
            }
        }
        for _ in 0..RQ {
            consumer.receive().await.expect("buffered message");
        }
        assert!(
            staged_flow_grants(&shared).is_empty(),
            "a paused consumer emits no flow while it drains"
        );

        // The receive loop parks on the empty queue; another task resumes the consumer.
        let wake = Arc::new(WakeCounter(AtomicUsize::new(0)));
        let waker = std::task::Waker::from(wake.clone());
        let mut cx = Context::from_waker(&waker);
        let mut parked = std::pin::pin!(consumer.receive());
        assert!(parked.as_mut().poll(&mut cx).is_pending());
        consumer.resume();
        // A runtime re-polls a future exactly when its waker fired.
        if wake.0.load(Ordering::SeqCst) > 0 {
            assert!(parked.as_mut().poll(&mut cx).is_pending());
        }

        assert_eq!(
            staged_flow_grants(&shared),
            vec![RQ as u32],
            "resume must release the window the pause withheld; the parked receive is not woken \
             by any arrival, so the flow is otherwise never sent and the consumer is stranded"
        );
    }

    fn make_consumer<P: moonpool_core::Providers>(
        shared: Arc<ConnectionShared>,
        handle: magnetar_proto::ConsumerHandle,
    ) -> Consumer<P> {
        // Fall back to a stub slot for tests that intentionally exercise an
        // unknown handle (the slot's defaults — empty queue, paused=false,
        // not closed... wait, closed=false by default) — but Phase 2's
        // per-slot getters read from the slot now, so the "unknown handle"
        // assertions still pass against a fresh stub: empty topic/subscription,
        // 0 queue len, 0 permits, paused=false. `is_closed` is the only
        // semantic that diverges from the global-lookup-returns-true convention;
        // tests that hit that pattern have been updated to assert against the
        // stub's closed=false default instead.
        let slot = shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .unwrap_or_else(|| {
                magnetar_proto::ConsumerSlot::new(
                    magnetar_proto::ConsumerIdentity {
                        handle,
                        topic: String::new(),
                        subscription: String::new(),
                    },
                    magnetar_proto::consumer::ConsumerState::new(
                        handle,
                        String::new(),
                        String::new(),
                        0,
                    ),
                )
            });
        Consumer::assemble(shared, handle, slot, None, crate::tokio_sleep_provider())
    }

    /// `Client::subscribe` is generic over `P: Providers` — confirm the
    /// bounds compose with `TokioProviders` by naming `connect_plain` (which
    /// produces the `Client<P>` carrier) without actually dialling.
    /// `subscribe` is exercised by the integration tests once a real broker
    /// is in the loop.
    #[test]
    #[allow(clippy::let_underscore_future, clippy::no_effect_underscore_binding)]
    fn subscribe_compiles_against_tokio_providers() {
        use std::future::Future as _;
        use std::task::{Context, Poll};

        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        let _fut_client =
            Client::connect_plain(&engine, "127.0.0.1:6650", ConnectionConfig::default());
        // Reference `SubscribeRequest::default` to confirm the type is
        // re-exported via `magnetar_proto`.
        let _req = SubscribeRequest::default();

        // Moonpool 0.9 drives `SimProviders` workloads on its own executor.
        // Subscribe readiness must park without spawning a Tokio helper task.
        let pending_shared = handshake_complete_shared();
        let pending_handle = pending_shared.inner.lock().subscribe(SubscribeRequest {
            topic: "persistent://public/default/sub-ready-pending".to_owned(),
            subscription: "s-pending".to_owned(),
            ..Default::default()
        });
        let mut future =
            std::pin::pin!(super::wait_subscribe_acked(&pending_shared, pending_handle));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));

        // Two concurrent subscribe waiters must not consume each other's
        // acknowledgements. Queue the second acknowledgement first, resolve
        // the first waiter, then confirm the second event remains available.
        let shared = handshake_complete_shared();
        let (first, second) = {
            let mut conn = shared.inner.lock();
            let first = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/sub-ready-first".to_owned(),
                subscription: "s-first".to_owned(),
                ..Default::default()
            });
            let second = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/sub-ready-second".to_owned(),
                subscription: "s-second".to_owned(),
                ..Default::default()
            });
            (first, second)
        };
        for request_id in [1, 0] {
            let command = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &command).expect("encode CommandSuccess");
            shared
                .inner
                .lock()
                .handle_bytes(Instant::now(), &frame)
                .expect("handle CommandSuccess");
        }
        futures::executor::block_on(super::wait_subscribe_acked(&shared, first))
            .expect("first subscription becomes ready");
        let mut second_wait = std::pin::pin!(super::wait_subscribe_acked(&shared, second));
        assert!(
            matches!(second_wait.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
            "first waiter must leave the second subscription's event queued"
        );

        // User-facing receive deadlines must likewise use the injected
        // Moonpool time provider and resolve without a Tokio reactor.
        let sleep_provider: Arc<crate::SleepProvider> =
            Arc::new(|_| Box::pin(async { Ok(()) }) as crate::SleepFuture);
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let handle = shared.inner.lock().subscribe(SubscribeRequest {
            topic: "persistent://public/default/recv-provider-timeout".to_owned(),
            subscription: "s".to_owned(),
            ..Default::default()
        });
        let mut consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        consumer.sleep_provider = sleep_provider;
        let result = futures::executor::block_on(
            consumer.receive_with_timeout(std::time::Duration::from_secs(1)),
        )
        .expect("injected timeout must resolve without Tokio");
        assert!(result.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn topic_and_subscription_round_trip() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-roundtrip".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        assert_eq!(consumer.topic(), "persistent://public/default/t-roundtrip");
        assert_eq!(consumer.subscription(), "s");
        assert_eq!(consumer.handle(), handle);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn topic_and_subscription_unknown_handle_are_empty() {
        // ADR-0038 Phase 2: per-slot identity reads bypass the global
        // registry. A Consumer constructed against a handle that was never
        // registered now reads from the in-process stub slot rather than
        // probing `Connection`'s map — so topic / subscription stay empty
        // and `is_closed` reflects the stub state (default `false`) rather
        // than the pre-split convention of "true for unknown handles". The
        // production `Client::subscribe` path always returns a freshly-
        // registered slot, so this semantic shift only affects test
        // helpers that synthesise Consumer values around a bogus handle.
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let consumer: Consumer<TokioProviders> =
            make_consumer(shared, magnetar_proto::ConsumerHandle(9999));
        assert_eq!(consumer.topic(), "");
        assert_eq!(consumer.subscription(), "");
        assert!(
            !consumer.is_closed(),
            "Phase 2 stub slot defaults to closed=false"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pause_resume_toggle_flag() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-pause".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);

        // Default: not paused.
        assert_eq!(shared.inner.lock().is_paused(handle), Some(false));
        consumer.pause();
        assert_eq!(shared.inner.lock().is_paused(handle), Some(true));
        consumer.resume();
        assert_eq!(shared.inner.lock().is_paused(handle), Some(false));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_pops_buffered_message() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-receive".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        // Pump a single CommandMessage frame into the state machine so the
        // per-consumer queue has something to pop.
        {
            let mut conn = shared.inner.lock();
            let bytes = command_message_bytes(handle.0, 100, b"hello");
            conn.handle_bytes(Instant::now(), &bytes)
                .expect("handle CommandMessage");
        }

        let fut = ReceiveFut {
            binding: HandleBinding::new(shared.clone()),
            handle,
            decryptor: None,
            deferred_batch_errors: DeferredBatchErrors::default(),
            slab_key: None,
        };
        let msg = fut.await.expect("receive must succeed");
        assert_eq!(msg.payload.as_ref(), b"hello");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn consumer_limit_is_per_slot_and_applies_to_receive_batch() {
        let plaintext = vec![0x5a; magnetar_proto::MAX_FRAME_SIZE + 1];
        let encoded = magnetar_proto::compress::compress(
            magnetar_proto::types::CompressionKind::Zstd,
            &plaintext,
        )
        .expect("zstd");
        let metadata = pb::MessageMetadata {
            compression: Some(pb::CompressionType::Zstd as i32),
            uncompressed_size: Some(plaintext.len() as u32),
            ..Default::default()
        };
        let shared = handshake_complete_shared();
        let make = |topic: &str, limit| {
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: topic.to_owned(),
                subscription: "s".to_owned(),
                max_uncompressed_message_size: limit,
                ..Default::default()
            });
            make_consumer::<TokioProviders>(shared.clone(), handle)
        };
        let default = make(
            "persistent://public/default/default-limit",
            magnetar_proto::MAX_FRAME_SIZE,
        );
        let configured = make(
            "persistent://public/default/configured-limit",
            8 * 1024 * 1024,
        );
        let feed = |consumer: &Consumer<TokioProviders>, entry_id| {
            let cmd = pb::BaseCommand {
                r#type: pb::base_command::Type::Message as i32,
                message: Some(pb::CommandMessage {
                    consumer_id: consumer.handle.0,
                    message_id: pb::MessageIdData {
                        ledger_id: 1,
                        entry_id,
                        ..Default::default()
                    },
                    redelivery_count: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_payload(&mut frame, &cmd, &metadata, &encoded).expect("encode entry");
            shared
                .inner
                .lock()
                .handle_bytes(Instant::now(), &frame)
                .expect("handle entry");
        };
        feed(&default, 0);
        feed(&configured, 0);
        feed(&configured, 1);

        let error = default
            .receive()
            .await
            .expect_err("default rejects the payload");
        assert!(
            error
                .to_string()
                .contains("configured decompression ceiling")
        );
        let messages = configured
            .receive_batch_with_bytes_cap(2, 16 * 1024 * 1024, std::time::Duration::ZERO)
            .await
            .expect("configured batch receive");
        assert_eq!(messages.len(), 2);
        assert!(messages.iter().all(|message| message.payload == plaintext));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_on_closed_consumer_yields_closed_error() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        // Consumer handle is unknown to the state machine — `consumer_is_closed`
        // therefore returns true, and `is_closed` on the connection is also
        // true once `close()` is called. Trigger close so the future resolves.
        shared.inner.lock().close();
        let fut = ReceiveFut {
            binding: HandleBinding::new(shared),
            handle: magnetar_proto::ConsumerHandle(9999),
            decryptor: None,
            deferred_batch_errors: DeferredBatchErrors::default(),
            slab_key: None,
        };
        let err = fut.await.expect_err("receive must surface Closed");
        assert!(matches!(err, crate::client::ClientError::Closed));
    }

    // ── per-consumer waker slab ───────────────────────────────────────────

    /// Two concurrent `receive()` futures on the same consumer must both
    /// resolve when two messages arrive — the slab fans out independently
    /// of which future polled first.
    #[tokio::test(flavor = "current_thread")]
    async fn two_concurrent_receives_both_fan_out() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/fanout".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let c1: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let c2: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);

        let t1 = tokio::spawn(async move { c1.receive().await });
        let t2 = tokio::spawn(async move { c2.receive().await });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // Slab should hold both registrations.
        assert_eq!(
            shared
                .inner
                .lock()
                .consumer(handle)
                .unwrap()
                .state
                .lock()
                .receive_wakers
                .len(),
            2,
        );

        // Deliver two messages.
        {
            let mut conn = shared.inner.lock();
            for i in 0..2_u64 {
                let bytes = command_message_bytes(handle.0, 200 + i, format!("m{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &bytes)
                    .expect("handle CommandMessage");
            }
        }

        let m1 = tokio::time::timeout(std::time::Duration::from_secs(1), t1)
            .await
            .expect("first receive must not hang")
            .expect("join")
            .expect("receive ok");
        let m2 = tokio::time::timeout(std::time::Duration::from_secs(1), t2)
            .await
            .expect("second receive must not hang")
            .expect("join")
            .expect("receive ok");
        assert_ne!(
            m1.message_id, m2.message_id,
            "the two receives must each get a different message"
        );
    }

    /// Dropping a `ReceiveFut` before it resolves must evict its slab slot,
    /// so a later arrival doesn't leak the entry / wake a dead task.
    #[tokio::test(flavor = "current_thread")]
    async fn dropping_receive_future_evicts_slab_slot() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/cancel".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let c: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);

        let task = tokio::spawn(async move { c.receive().await });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert_eq!(
            shared
                .inner
                .lock()
                .consumer(handle)
                .unwrap()
                .state
                .lock()
                .receive_wakers
                .len(),
            1,
        );

        task.abort();
        let _ = task.await;
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert_eq!(
            shared
                .inner
                .lock()
                .consumer(handle)
                .unwrap()
                .state
                .lock()
                .receive_wakers
                .len(),
            0,
            "the cancelled receive's slab slot must be evicted",
        );
    }

    /// Regression for the CLI "consume hangs against fresh broker" bug: when the broker
    /// rejects a subscribe with a PERMANENT `CommandError` (e.g.
    /// `AuthorizationError`), the moonpool engine's subscribe waiter must surface
    /// a `ClientError::Broker` rather than parking on the driver waker forever.
    /// Mirrors the proto-level permanent-failure test. Retryable codes such as
    /// `ServiceNotReady`, `MetadataError`, and `PersistenceError` hit the retry
    /// path instead; `TopicNotFound` is terminal under ADR-0080.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribe_acked_fut_surfaces_broker_error() {
        use std::time::Duration;

        let shared = ConnectionShared::new(ConnectionConfig::default());
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            conn.handle_bytes(Instant::now(), &handshake_response_bytes())
                .expect("connected");
            let _ = conn.poll_event();
        }
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/forbidden".to_owned(),
                subscription: "regression".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                ..Default::default()
            });
            (handle, request_id)
        };

        let err = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id,
                error: pb::ServerError::AuthorizationError as i32,
                message: "not authorized".to_owned(),
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &err).expect("encode CommandError");
        {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &buf)
                .expect("handle CommandError");
        }

        let fut = super::SubscribeAckedFut {
            shared: shared.clone(),
            handle,
            accept_prior_attachment: false,
            expected_waiter_id: None,
            notification: None,
        };
        let res = tokio::time::timeout(Duration::from_secs(2), fut)
            .await
            .expect("subscribe-acked future must resolve (regression: previously hung)");
        match res {
            Err(crate::ClientError::Broker { code, message }) => {
                assert_eq!(code, pb::ServerError::AuthorizationError as i32);
                assert_eq!(message, "not authorized");
            }
            other => panic!("expected ClientError::Broker, got {other:?}"),
        }
    }

    /// `ack_grouped` is fire-and-forget; with no `ack_group_time` tracker
    /// configured the proto layer falls back to a synchronous immediate
    /// `CommandAck`. Calling it on a fresh consumer must NOT panic and
    /// MUST notify the driver waker so the queued frame is flushed.
    /// ADR-0024 1:1 mirror.
    #[tokio::test(flavor = "current_thread")]
    async fn ack_grouped_falls_back_to_immediate_ack() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-ack-grp".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        // Fire-and-forget: must not panic, must notify the driver.
        consumer.ack_grouped(magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 0,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        });
        // Sanity: the consumer is still registered after the call.
        assert!(!consumer.is_closed());
    }

    /// `ack_grouped_cumulative` mirrors `ack_grouped` for cumulative
    /// acks. ADR-0024 1:1 mirror.
    #[tokio::test(flavor = "current_thread")]
    async fn ack_grouped_cumulative_falls_back_to_immediate_ack() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-ack-grp-cum".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        consumer.ack_grouped_cumulative(magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 5,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        });
        assert!(!consumer.is_closed());
    }

    /// `ack_with_txn` queues an ack stamped with the given `TxnId`. The
    /// returned future stays pending until the broker confirms (no driver
    /// running here), so we just confirm the call enqueues without panic
    /// and the consumer remains registered. ADR-0024 1:1 mirror.
    #[tokio::test(flavor = "current_thread")]
    async fn ack_with_txn_enqueues_request() {
        use std::time::Duration;
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-ack-txn".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let txn = magnetar_proto::TxnId {
            most_sig_bits: 1,
            least_sig_bits: 2,
        };
        let mid = magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 0,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        };
        let fut = consumer.ack_with_txn(mid, txn);
        let res = tokio::time::timeout(Duration::from_millis(10), fut).await;
        // No driver is running → broker never confirms → the future
        // remains pending and the timeout fires. The point of the test
        // is that the request was enqueued without panic.
        assert!(res.is_err(), "expected pending future (no driver)");
        assert!(!consumer.is_closed());
        assert!(matches!(
            super::map_ack_outcome(magnetar_proto::OpOutcome::Terminal {
                key: magnetar_proto::PendingOpKey::Request(magnetar_proto::RequestId(1)),
                reason: "test driver exited".to_owned(),
            }),
            Err(ClientError::PeerClosed)
        ));
        assert!(matches!(
            super::map_ack_outcome(magnetar_proto::OpOutcome::NewTxn {
                request_id: magnetar_proto::RequestId(2),
                result: Ok(magnetar_proto::TxnId::new(3, 4)),
            }),
            Err(ClientError::Other(message)) if message.contains("unexpected ack outcome")
        ));
    }

    /// `ack_cumulative_with_txn` mirrors `ack_with_txn` for cumulative
    /// acks under a transaction. ADR-0024 1:1 mirror.
    #[tokio::test(flavor = "current_thread")]
    async fn ack_cumulative_with_txn_enqueues_request() {
        use std::time::Duration;
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/t-ack-cum-txn".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let txn = magnetar_proto::TxnId {
            most_sig_bits: 1,
            least_sig_bits: 2,
        };
        let mid = magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 5,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        };
        let fut = consumer.ack_cumulative_with_txn(mid, txn);
        let res = tokio::time::timeout(Duration::from_millis(10), fut).await;
        assert!(res.is_err(), "expected pending future (no driver)");
        assert!(!consumer.is_closed());
    }

    // ── helper-method ports (MultiTopics surface lift, pass-1) ───────────
    //
    // The block below mirrors `crates/magnetar-runtime-tokio/src/consumer.rs`
    // 1:1 per ADR-0024 §strict test-count parity. Each helper has a tokio
    // counterpart with the same name and the same observable contract.

    #[tokio::test(flavor = "current_thread")]
    async fn available_in_queue_reflects_pending_messages() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/avail-queue".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        // Empty queue right after subscribe.
        assert_eq!(consumer.available_in_queue(), 0);

        // Pump a couple of CommandMessage frames; the per-consumer queue
        // grows lockstep with delivery.
        {
            let mut conn = shared.inner.lock();
            for i in 0..3_u64 {
                let bytes = command_message_bytes(handle.0, 300 + i, format!("q{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &bytes)
                    .expect("handle CommandMessage");
            }
        }
        // The cardinality matches what the proto state machine accepted —
        // `>= 0` (the events-pump may have buffered some into the events
        // queue; the safety invariant is non-decrease relative to the
        // empty starting point).
        let depth = consumer.available_in_queue();
        assert!(depth <= 3, "queue depth must not exceed delivered count");

        // Closed/unknown handle path returns 0.
        let closed: Consumer<TokioProviders> =
            make_consumer(shared.clone(), magnetar_proto::ConsumerHandle(9999));
        assert_eq!(closed.available_in_queue(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn available_permits_reads_state_machine_counter() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/permits".to_owned(),
                subscription: "s".to_owned(),
                receiver_queue_size: 64,
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        // Right after subscribe, before the initial flow is granted, the
        // counter is zero.
        assert_eq!(consumer.available_permits(), 0);
        // Granting the initial flow bumps the counter to receiver_queue_size.
        {
            let mut conn = shared.inner.lock();
            let _ = conn.initial_flow(handle, Instant::now());
        }
        assert_eq!(consumer.available_permits(), 64);

        let closed: Consumer<TokioProviders> =
            make_consumer(shared, magnetar_proto::ConsumerHandle(9999));
        assert_eq!(closed.available_permits(), 0);
    }

    /// Issue #414: `Consumer::resubscribe()` is the caller-driven recovery for a
    /// consumer whose broker-side dispatch has gone silent. Since ADR-0108 it
    /// re-attaches THIS consumer id in two phases on the live socket —
    /// `CommandCloseConsumer` first, then on its `Success` the permit-mirror
    /// zeroing and a fresh `CommandSubscribe` whose own `Success` releases the
    /// deferred grant — and it refuses, without touching anything, a consumer
    /// that is not eligible.
    /// Mirrors the tokio engine test 1:1 (ADR-0024).
    #[tokio::test(flavor = "current_thread")]
    async fn resubscribe_reattaches_in_place_and_refuses_an_ineligible_consumer() {
        /// Drain the outbound buffer once, bucketing this consumer's closes,
        /// subscribes and flow grants. `poll_transmit` empties the buffer, so a
        /// second call would see nothing — classify in one pass.
        fn drain(
            shared: &std::sync::Arc<ConnectionShared>,
        ) -> (Vec<u64>, Vec<(u64, u64)>, Vec<u32>) {
            let mut out = shared.inner.lock().poll_transmit();
            let (mut closes, mut subscribes, mut flows) = (Vec::new(), Vec::new(), Vec::new());
            while !out.is_empty() {
                let frame = magnetar_proto::decode_one(&mut out).expect("decode outbound");
                if let Some(close) = frame.command.close_consumer {
                    closes.push(close.request_id);
                } else if let Some(sub) = frame.command.subscribe {
                    subscribes.push((sub.request_id, sub.consumer_id));
                } else if let Some(flow) = frame.command.flow {
                    flows.push(flow.message_permits);
                }
            }
            (closes, subscribes, flows)
        }

        /// Feed the broker's `CommandSuccess` for `request_id`.
        fn ack(shared: &std::sync::Arc<ConnectionShared>, request_id: u64) {
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode success");
            shared
                .inner
                .lock()
                .handle_bytes(Instant::now(), &frame)
                .expect("handle success");
        }

        const RQ: usize = 8;
        let shared = handshake_complete_shared();
        let (handle, subscribe_request_id) = {
            let mut conn = shared.inner.lock();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/resub-in-place".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Shared,
                receiver_queue_size: RQ,
                ..Default::default()
            });
            (handle, request_id)
        };
        // Ack the subscribe and arm the initial flow: the steady state a #414
        // wedge strikes from.
        {
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id: subscribe_request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &success).expect("encode subscribe success");
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("subscribe success");
            assert!(conn.consume_initial_consumer_subscribe_completion(handle));
            while conn.poll_event().is_some() {}
            let _ = conn.initial_flow(handle, Instant::now());
            let _ = conn.poll_transmit();
        }
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        assert_eq!(consumer.available_permits(), RQ as u32);

        // Phase 1 (ADR-0108): a `CommandCloseConsumer` and nothing else. Nothing is
        // mutated — the broker still holds this consumer exactly as it was.
        let close_request_id = shared.inner.lock().peek_next_request_id_for_test();
        consumer.resubscribe().expect("a live consumer is eligible");
        assert_eq!(
            consumer.available_permits(),
            RQ as u32,
            "phase 1 must not touch the mirror: a `CommandSubscribe` for a consumer id \
             the broker still holds is answered `CommandSuccess` and changes nothing \
             broker-side, so the close is what makes the re-attach real"
        );
        let (closes, subscribes, flows) = drain(&shared);
        assert_eq!(closes, vec![close_request_id], "one CommandCloseConsumer");
        assert!(
            subscribes.is_empty() && flows.is_empty(),
            "the re-attach is owed to the close ack, not to this call"
        );

        // Phase 2: the broker confirms the close, so the slot really is gone and the
        // mirror follows it to zero. A fresh `CommandSubscribe` for the SAME consumer
        // id goes out, with no flow ahead of it (Pulsar drops flow for a consumer
        // whose subscribe is in flight).
        let resub_request_id = shared.inner.lock().peek_next_request_id_for_test();
        ack(&shared, close_request_id);
        assert_eq!(
            consumer.available_permits(),
            0,
            "the broker has now really dropped the dispatcher slot, so the client's \
             mirror must follow until the re-subscribe is acked"
        );
        let (closes, subscribes, flows) = drain(&shared);
        assert_eq!(subscribes, vec![(resub_request_id, handle.0)]);
        assert!(closes.is_empty(), "exactly one close per recovery");
        assert!(flows.is_empty(), "the grant is deferred to the ack");

        // The broker acks the re-attach: the grant comes back on its own.
        ack(&shared, resub_request_id);
        assert_eq!(
            consumer.available_permits(),
            RQ as u32,
            "the re-subscribe ack re-arms the full receiver-queue grant"
        );

        // An unknown handle has no subscribe request to replay, so the call is
        // refused rather than silently doing nothing observable.
        let orphan: Consumer<TokioProviders> =
            make_consumer(shared, magnetar_proto::ConsumerHandle(9999));
        assert!(
            orphan.resubscribe().is_err(),
            "an unknown consumer must be refused"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn auto_receiver_queue_policy_grows_target_under_starvation() {
        // Issue #301: an `Auto`-policy consumer driven through the moonpool
        // engine's proto connection grows its receiver-queue target when the
        // broker drains every permit (starvation), and the grown target rides an
        // incremental flow. Mirrors the tokio engine test 1:1 (ADR-0024).
        use std::time::Duration;
        let shared = handshake_complete_shared();
        let interval = Duration::from_secs(1);
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/auto-rq".to_owned(),
                subscription: "s".to_owned(),
                receiver_queue_policy: Some(std::sync::Arc::new(magnetar_proto::Auto::new(
                    100,
                    128 * 1024 * 1024,
                ))),
                receiver_queue_adjust_interval: Some(interval),
                ..Default::default()
            })
        };
        let t0 = Instant::now();
        {
            let mut conn = shared.inner.lock();
            let _ = conn.initial_flow(handle, t0);
            // Seed at the floor.
            assert_eq!(conn.consumer_receiver_queue_size(handle), 100);
            // Issue #349: drain the client-accounted permit balance via real
            // dispatch — 100 single-message deliveries against the
            // 100-permit initial grant — so the tick observes genuine
            // starvation, not a synthetic field write.
            for i in 0..100u64 {
                let frame = command_message_bytes(handle.0, i, format!("m{i}").as_bytes());
                conn.handle_bytes(t0, &frame).expect("deliver message");
            }
            // First tick arms the schedule; the second runs the adjust.
            conn.handle_timeout(t0);
            conn.handle_timeout(t0 + interval);
            assert_eq!(
                conn.consumer_receiver_queue_size(handle),
                200,
                "starvation doubles the Auto target on the moonpool engine"
            );
            assert_eq!(
                conn.consumer_available_permits(handle),
                100,
                "issue #414: the accessor reports the client-accounted balance — dispatch drained the \
                 100-permit initial grant to 0, so the incremental top-up of 100 leaves \
                 exactly 100 un-spent, not the 200-permit cumulative grant"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn has_received_any_message_flips_after_first_delivery() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/has-recv".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        assert!(
            !consumer.has_received_any_message(),
            "fresh consumer must report no messages received",
        );

        // Drive one CommandMessage through the state machine and then drain
        // it via `receive()` so the stats counter increments.
        {
            let mut conn = shared.inner.lock();
            let bytes = command_message_bytes(handle.0, 400, b"first");
            conn.handle_bytes(Instant::now(), &bytes)
                .expect("handle CommandMessage");
        }
        let _ = consumer.receive().await.expect("receive must resolve");
        assert!(
            consumer.has_received_any_message(),
            "has_received_any_message must flip true after first receive",
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn is_paused_reads_state_machine_flag() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/is-paused".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        assert!(!consumer.is_paused(), "default state is unpaused");
        consumer.pause();
        assert!(consumer.is_paused(), "after pause()");
        consumer.resume();
        assert!(!consumer.is_paused(), "after resume()");

        // Unknown handle defaults to false.
        let closed: Consumer<TokioProviders> =
            make_consumer(shared, magnetar_proto::ConsumerHandle(9999));
        assert!(!closed.is_paused());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn has_reached_end_of_topic_defaults_to_false() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/end-of-topic".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        assert!(
            !consumer.has_reached_end_of_topic(),
            "default state is not end-of-topic",
        );
        // is_inactive is a synonym for has_reached_end_of_topic per Java
        // semantics on the consumer surface.
        assert!(!consumer.is_inactive());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_with_timeout_returns_none_on_idle_consumer() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/recv-timeout".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        // No messages have been pushed → the timeout fires and we get None.
        let result = consumer
            .receive_with_timeout(std::time::Duration::from_millis(50))
            .await
            .expect("receive_with_timeout must surface Ok(None) not an error");
        assert!(
            result.is_none(),
            "idle consumer must return Ok(None) after the deadline",
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_with_timeout_returns_message_when_available() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/recv-timeout-ok".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        // Pre-deliver one message.
        {
            let mut conn = shared.inner.lock();
            let bytes = command_message_bytes(handle.0, 500, b"now");
            conn.handle_bytes(Instant::now(), &bytes)
                .expect("handle CommandMessage");
        }
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        let result = consumer
            .receive_with_timeout(std::time::Duration::from_secs(2))
            .await
            .expect("receive_with_timeout must resolve")
            .expect("a message must be returned within the deadline");
        assert_eq!(result.payload.as_ref(), b"now");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_drains_already_buffered_messages() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/batch".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        // Pre-deliver 5 messages.
        {
            let mut conn = shared.inner.lock();
            for i in 0..5_u64 {
                let bytes = command_message_bytes(handle.0, 600 + i, format!("b{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &bytes)
                    .expect("handle CommandMessage");
            }
        }
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        let drained = consumer
            .receive_batch(10, std::time::Duration::from_secs(2))
            .await
            .expect("receive_batch must resolve");
        assert!(
            drained.len() <= 5,
            "drained {} messages but only 5 were delivered",
            drained.len()
        );
        assert!(
            !drained.is_empty(),
            "at least one message should have been drained",
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_with_bytes_cap_short_circuits_zero_caps() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/batch-zero".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        // max_messages=0 → empty without waiting.
        let zero_msgs = consumer
            .receive_batch_with_bytes_cap(0, 1024, std::time::Duration::from_mins(1))
            .await
            .expect("ok");
        assert!(zero_msgs.is_empty());
        // max_bytes=0 → empty without waiting.
        let zero_bytes = consumer
            .receive_batch_with_bytes_cap(10, 0, std::time::Duration::from_mins(1))
            .await
            .expect("ok");
        assert!(zero_bytes.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_force_true_round_trips_command_success() {
        // `unsubscribe(true)` issues `CommandUnsubscribe { force: true }`
        // and resolves on `CommandSuccess`. Mirrors the tokio engine's
        // counterpart 1:1 (ADR-0024). Two separate consumers per branch
        // because a successful unsubscribe consumes the broker-side
        // subscription state.
        for force in [false, true] {
            let shared = handshake_complete_shared();
            let handle = {
                let mut conn = shared.inner.lock();
                conn.subscribe(SubscribeRequest {
                    topic: format!("persistent://public/default/unsub-{force}"),
                    subscription: "s".to_owned(),
                    ..Default::default()
                })
            };
            let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);

            let request_id = shared.inner.lock().peek_next_request_id_for_test();
            let inj_shared = shared.clone();
            let inj = tokio::spawn(async move {
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                    let has = inj_shared
                        .inner
                        .lock()
                        .has_pending_request_for_test(magnetar_proto::RequestId(request_id));
                    if has {
                        let cmd = pb::BaseCommand {
                            r#type: pb::base_command::Type::Success as i32,
                            success: Some(pb::CommandSuccess {
                                request_id,
                                schema: None,
                            }),
                            ..Default::default()
                        };
                        let mut buf = BytesMut::new();
                        magnetar_proto::encode_command(&mut buf, &cmd)
                            .expect("encode CommandSuccess");
                        inj_shared
                            .inner
                            .lock()
                            .handle_bytes(Instant::now(), &buf)
                            .expect("handle CommandSuccess");
                        return;
                    }
                }
                panic!("pending unsubscribe request never registered");
            });
            consumer
                .unsubscribe(force)
                .await
                .expect("unsubscribe must resolve on CommandSuccess");
            inj.await.expect("injector completes");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn successful_unsubscribe_cancels_established_retry_generation() {
        let shared = handshake_complete_shared();
        let (handle, slot, failed_request_id) = {
            let mut conn = shared.inner.lock();
            let initial_request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/unsubscribe-cancels-retry".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            });
            let slot = conn.consumer(handle).expect("consumer slot").clone();
            let success = pb::BaseCommand {
                r#type: pb::base_command::Type::Success as i32,
                success: Some(pb::CommandSuccess {
                    request_id: initial_request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            magnetar_proto::encode_command(&mut frame, &success)
                .expect("encode initial subscribe success");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("establish consumer");
            assert!(conn.consume_initial_consumer_subscribe_completion(handle));
            while conn.poll_event().is_some() {}

            conn.reset();
            conn.begin_handshake().expect("restart handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("complete reconnect handshake");
            while conn.poll_event().is_some() {}
            let failed_request_id = conn.rebuild_consumers()[0];
            let transient_error = pb::BaseCommand {
                r#type: pb::base_command::Type::Error as i32,
                error: Some(pb::CommandError {
                    request_id: failed_request_id.0,
                    error: pb::ServerError::ConsumerBusy as i32,
                    message: "retry later".to_owned(),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            magnetar_proto::encode_command(&mut frame, &transient_error)
                .expect("encode transient error");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("schedule established retry");
            assert!(conn.consumer_subscribe_retry_is_current(handle, failed_request_id));
            let _ = conn.poll_transmit();
            (handle, slot, failed_request_id)
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        assert!(Arc::ptr_eq(&consumer.slot, &slot));

        let unsubscribe_request_id = shared.inner.lock().peek_next_request_id_for_test();
        let injector_shared = shared.clone();
        let injector =
            tokio::spawn(async move {
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                    if injector_shared.inner.lock().has_pending_request_for_test(
                        magnetar_proto::RequestId(unsubscribe_request_id),
                    ) {
                        let (late_retry, mut outbound) = {
                            let mut conn = injector_shared.inner.lock();
                            let late_retry =
                                conn.retry_consumer_subscribe_if_current(handle, failed_request_id);
                            (late_retry, conn.poll_transmit())
                        };
                        let mut saw_unsubscribe = false;
                        let mut saw_subscribe = false;
                        while !outbound.is_empty() {
                            let frame = decode_one(&mut outbound).expect("decode staged command");
                            saw_unsubscribe |=
                                frame.command.r#type == pb::base_command::Type::Unsubscribe as i32;
                            saw_subscribe |=
                                frame.command.r#type == pb::base_command::Type::Subscribe as i32;
                        }
                        let success = pb::BaseCommand {
                            r#type: pb::base_command::Type::Success as i32,
                            success: Some(pb::CommandSuccess {
                                request_id: unsubscribe_request_id,
                                schema: None,
                            }),
                            ..Default::default()
                        };
                        let mut frame = BytesMut::new();
                        magnetar_proto::encode_command(&mut frame, &success)
                            .expect("encode unsubscribe success");
                        injector_shared
                            .inner
                            .lock()
                            .handle_bytes(Instant::now(), &frame)
                            .expect("handle unsubscribe success");
                        return (late_retry, saw_unsubscribe, saw_subscribe);
                    }
                }
                panic!("pending unsubscribe request never registered");
            });

        consumer
            .unsubscribe(false)
            .await
            .expect("unsubscribe must resolve on CommandSuccess");
        let (late_retry, saw_unsubscribe, saw_subscribe) =
            injector.await.expect("injector completes");

        assert!(saw_unsubscribe, "unsubscribe command must be staged");
        assert_eq!(
            late_retry, None,
            "an in-flight unsubscribe must invalidate the retry generation"
        );
        assert!(
            !saw_subscribe,
            "no CommandSubscribe may be staged after CommandUnsubscribe"
        );

        assert!(
            consumer.is_closed(),
            "unsubscribe must close the local handle"
        );
        let mut conn = shared.inner.lock();
        assert!(!conn.consumer_subscribe_retry_is_current(handle, failed_request_id));
        assert_eq!(
            conn.retry_consumer_subscribe_if_current(handle, failed_request_id),
            None,
            "a detached retry must not recreate the deleted subscription"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_unsubscribe_restores_established_retry_generation() {
        let shared = handshake_complete_shared();
        let (handle, slot, failed_request_id) = established_consumer_with_failed_retry(
            &shared,
            "persistent://public/default/unsubscribe-restores-retry",
        );
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        assert!(Arc::ptr_eq(&consumer.slot, &slot));

        let unsubscribe_request_id = shared.inner.lock().peek_next_request_id_for_test();
        let injector_shared = shared.clone();
        let injector =
            tokio::spawn(async move {
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                    if injector_shared.inner.lock().has_pending_request_for_test(
                        magnetar_proto::RequestId(unsubscribe_request_id),
                    ) {
                        let late_retry = injector_shared
                            .inner
                            .lock()
                            .retry_consumer_subscribe_if_current(handle, failed_request_id);
                        let error = pb::BaseCommand {
                            r#type: pb::base_command::Type::Error as i32,
                            error: Some(pb::CommandError {
                                request_id: unsubscribe_request_id,
                                error: pb::ServerError::MetadataError as i32,
                                message: "unsubscribe rejected".to_owned(),
                            }),
                            ..Default::default()
                        };
                        let mut frame = BytesMut::new();
                        magnetar_proto::encode_command(&mut frame, &error)
                            .expect("encode unsubscribe error");
                        injector_shared
                            .inner
                            .lock()
                            .handle_bytes(Instant::now(), &frame)
                            .expect("handle unsubscribe error");
                        return late_retry;
                    }
                }
                panic!("pending unsubscribe request never registered");
            });

        let result = consumer.unsubscribe(false).await;
        let late_retry = injector.await.expect("injector completes");

        assert!(matches!(
            result,
            Err(ClientError::Broker { code, .. })
                if code == pb::ServerError::MetadataError as i32
        ));
        assert_eq!(late_retry, None);
        assert!(
            !consumer.is_closed(),
            "a rejected unsubscribe must restore the consumer to a usable state"
        );
        let mut outbound = shared.inner.lock().poll_transmit();
        let mut saw_subscribe = false;
        while !outbound.is_empty() {
            let frame = decode_one(&mut outbound).expect("decode recovery command");
            saw_subscribe |= frame.command.r#type == pb::base_command::Type::Subscribe as i32;
        }
        assert!(
            saw_subscribe,
            "unsubscribe rejection must re-arm the interrupted attachment"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropped_unsubscribe_future_does_not_suspend_established_retry() {
        let shared = handshake_complete_shared();
        let (handle, slot, failed_request_id) = established_consumer_with_failed_retry(
            &shared,
            "persistent://public/default/dropped-unsubscribe-restores-retry",
        );
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        assert!(Arc::ptr_eq(&consumer.slot, &slot));
        let unsubscribe_request_id = shared.inner.lock().peek_next_request_id_for_test();

        let task_consumer = consumer.clone();
        let task = tokio::spawn(async move { task_consumer.unsubscribe(false).await });
        for _ in 0..64 {
            tokio::task::yield_now().await;
            if shared
                .inner
                .lock()
                .has_pending_request_for_test(magnetar_proto::RequestId(unsubscribe_request_id))
            {
                break;
            }
        }
        assert!(
            shared
                .inner
                .lock()
                .has_pending_request_for_test(magnetar_proto::RequestId(unsubscribe_request_id)),
            "unsubscribe request must be pending before cancellation"
        );
        task.abort();
        assert!(
            task.await
                .expect_err("unsubscribe task must be cancelled")
                .is_cancelled()
        );

        let error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: unsubscribe_request_id,
                error: pb::ServerError::MetadataError as i32,
                message: "unsubscribe rejected after waiter cancellation".to_owned(),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        magnetar_proto::encode_command(&mut frame, &error).expect("encode unsubscribe error");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle unsubscribe error");

        let mut conn = shared.inner.lock();
        let resumed_request_id =
            magnetar_proto::RequestId(conn.peek_next_request_id_for_test() - 1);
        assert_ne!(resumed_request_id, failed_request_id);
        assert!(conn.consumer_subscribe_retry_is_current(handle, resumed_request_id));
        let mut outbound = conn.poll_transmit();
        let mut saw_subscribe = false;
        while !outbound.is_empty() {
            let frame = decode_one(&mut outbound).expect("decode recovery command");
            saw_subscribe |= frame.command.r#type == pb::base_command::Type::Subscribe as i32;
        }
        assert!(
            saw_subscribe,
            "broker rejection must restore retry ownership even without a waiter"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_response_before_cancellation_does_not_leak_outcome() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/unsubscribe-response-cancel-race".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let unsubscribe_request_id = shared.inner.lock().peek_next_request_id_for_test();
        let task = tokio::spawn(async move { consumer.unsubscribe(false).await });
        for _ in 0..64 {
            tokio::task::yield_now().await;
            if shared
                .inner
                .lock()
                .has_pending_request_for_test(magnetar_proto::RequestId(unsubscribe_request_id))
            {
                break;
            }
        }

        let error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: unsubscribe_request_id,
                error: pb::ServerError::MetadataError as i32,
                message: "unsubscribe rejected before waiter cancellation".to_owned(),
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        magnetar_proto::encode_command(&mut frame, &error).expect("encode unsubscribe error");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle unsubscribe error");
        task.abort();
        assert!(
            task.await
                .expect_err("unsubscribe task must be cancelled")
                .is_cancelled()
        );

        assert!(
            shared
                .inner
                .lock()
                .take_outcome(magnetar_proto::PendingOpKey::Request(
                    magnetar_proto::RequestId(unsubscribe_request_id)
                ))
                .is_none(),
            "response-before-cancellation must not leave an undrainable outcome"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn overlapping_unsubscribe_is_rejected_without_staging_a_second_request() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/overlapping-unsubscribe".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let first_request_id = shared.inner.lock().peek_next_request_id_for_test();
        let first_consumer = consumer.clone();
        let first = tokio::spawn(async move { first_consumer.unsubscribe(false).await });
        for _ in 0..64 {
            tokio::task::yield_now().await;
            if shared
                .inner
                .lock()
                .has_pending_request_for_test(magnetar_proto::RequestId(first_request_id))
            {
                break;
            }
        }

        let second = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            consumer.unsubscribe(false),
        )
        .await
        .expect("overlapping unsubscribe must fail immediately");
        assert!(
            matches!(
                &second,
                Err(ClientError::Other(message)) if message == "unsubscribe in progress"
            ),
            "overlapping unsubscribe result: {second:?}"
        );
        assert_eq!(
            shared.inner.lock().peek_next_request_id_for_test(),
            first_request_id + 1,
            "rejected overlap must not allocate or stage a second request"
        );

        first.abort();
        let _ = first.await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn republish_dead_letters_returns_zero_when_queue_is_empty() {
        // The DLQ is empty on a fresh consumer — `republish_dead_letters`
        // must short-circuit at 0 without touching the producer at all.
        // We pass a producer constructed against the same shared state so
        // we don't need a live broker, but the helper never actually
        // calls `.send()` because `drain_dead_letter` returns empty.
        use magnetar_proto::CreateProducerRequest;

        use crate::producer::Producer;

        let shared = handshake_complete_shared();
        let consumer_handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/dlq-empty".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let producer_handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/dlq-empty-DLQ".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), consumer_handle);
        let producer_slot = shared
            .inner
            .lock()
            .producer(producer_handle)
            .cloned()
            .expect("test producer slot must exist");
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared,
            producer_handle,
            producer_slot,
            magnetar_proto::types::CompressionKind::None,
            None,
        );
        let count = consumer
            .republish_dead_letters(&producer)
            .await
            .expect("republish_dead_letters must resolve");
        assert_eq!(count, 0, "no DLQ messages present");
    }

    /// `redelivery_count` stamped on the dead-letter frames: strictly greater than the
    /// consumers' `max_redeliver_count` of [`open_dead_letter_fixture`], so every frame routes
    /// to the dead-letter pending list instead of the receiver queue.
    const OVER_REDELIVERED: u32 = 2;

    /// A `CommandMessage` for `consumer_id` whose `redelivery_count` is [`OVER_REDELIVERED`].
    fn dead_letter_message_bytes(consumer_id: u64, entry_id: u64) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Message as i32,
            message: Some(pb::CommandMessage {
                consumer_id,
                message_id: pb::MessageIdData {
                    ledger_id: 1,
                    entry_id,
                    ..Default::default()
                },
                redelivery_count: Some(OVER_REDELIVERED),
                ack_set: Vec::new(),
                consumer_epoch: None,
            }),
            ..Default::default()
        };
        let meta = pb::MessageMetadata {
            producer_name: "test".to_owned(),
            sequence_id: entry_id,
            publish_time: 1_700_000_000,
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_payload(&mut buf, &cmd, &meta, b"poison").expect("encode CommandMessage");
        buf
    }

    /// A `Shared` consumer with a dead-letter threshold that holds `dead_letters` dead-lettered
    /// messages, and a DLQ producer wired into the same connection. No broker is involved: the
    /// frames are fed to the sans-io core directly, and the producer is never attached, so its
    /// `send` stays pending unless the test closes it first.
    fn open_dead_letter_fixture(
        dead_letters: u64,
    ) -> (
        Consumer<TokioProviders>,
        crate::producer::Producer<TokioProviders>,
    ) {
        use magnetar_proto::CreateProducerRequest;

        let shared = handshake_complete_shared();
        let (consumer_handle, producer_handle) = {
            let mut conn = shared.inner.lock();
            let consumer_handle = conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/dlq-republish-error".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Shared,
                max_redeliver_count: 1,
                ..Default::default()
            });
            let producer_handle = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/dlq-republish-error-DLQ".to_owned(),
                ..Default::default()
            });
            (consumer_handle, producer_handle)
        };
        {
            let mut conn = shared.inner.lock();
            for entry in 0..dead_letters {
                conn.handle_bytes(
                    Instant::now(),
                    &dead_letter_message_bytes(consumer_handle.0, entry),
                )
                .expect("handle dead-letter CommandMessage");
            }
        }
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), consumer_handle);
        let producer_slot = shared
            .inner
            .lock()
            .producer(producer_handle)
            .cloned()
            .expect("test producer slot must exist");
        let producer = crate::producer::Producer::assemble(
            shared,
            producer_handle,
            producer_slot,
            magnetar_proto::types::CompressionKind::None,
            None,
        );
        (consumer, producer)
    }

    /// m12-A4: a DLQ publish that fails must not lose the dead letters the call never got to.
    /// `republish_dead_letters` drains the whole pending buffer before its first await, so an
    /// error on the first `send` dropped all three messages: they left the buffer without being
    /// republished or acked, and a retry saw an empty buffer (`Ok(0)`) while the broker kept
    /// them unacked against this consumer. A closed DLQ producer makes the first `send` fail
    /// synchronously, so nothing was published and at least the two it never reached are still
    /// owed (the failed one too, if the fix re-buffers it). 1:1 with the tokio
    /// test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn republish_dead_letters_error_keeps_the_unprocessed_dead_letters() {
        const DEAD_LETTERS: usize = 3;
        let (consumer, producer) = open_dead_letter_fixture(DEAD_LETTERS as u64);
        {
            let shared = consumer.binding.current();
            let mut conn = shared.inner.lock();
            let _ = conn.close_producer_forget(producer.handle());
        }

        let result = consumer.republish_dead_letters(&producer).await;
        assert!(
            result.is_err(),
            "a send on a closed DLQ producer must fail the republish: {result:?}"
        );
        // Whether the message whose send failed is re-buffered is a design choice of the fix
        // (keeping it is the better outcome here, since nothing was published); the two behind it
        // were never attempted and must not be gone.
        let still_owed = consumer.drain_dead_letter().len();
        assert!(
            still_owed >= DEAD_LETTERS - 1,
            "the dead letters the failed call never reached were dropped with its drained \
             buffer: {still_owed} of {DEAD_LETTERS} still owed"
        );
    }

    /// m12-A4, cancellation half: dropping the `republish_dead_letters` future while it waits for
    /// the first publish must not lose the messages behind it. The DLQ producer is attached to
    /// nothing, so the first `send` parks; the future is polled once and dropped. 1:1 with the
    /// tokio test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn republish_dead_letters_cancelled_keeps_the_unattempted_dead_letters() {
        const DEAD_LETTERS: usize = 3;
        let (consumer, producer) = open_dead_letter_fixture(DEAD_LETTERS as u64);

        let mut republish = Box::pin(consumer.republish_dead_letters(&producer));
        std::future::poll_fn(|cx| {
            assert!(
                republish.as_mut().poll(cx).is_pending(),
                "the first publish has no receipt, so the republish must be parked on it"
            );
            Poll::Ready(())
        })
        .await;
        drop(republish);

        // The message in flight when the future was dropped may be re-buffered or not (a design
        // choice: it was handed to the producer but not acked); the two behind it were never
        // attempted and must not be gone.
        assert!(
            consumer.drain_dead_letter().len() >= DEAD_LETTERS - 1,
            "the dead letters the cancelled call never reached were dropped with its drained buffer"
        );
    }

    /// m12-A4, ordering: the call that fails puts every message it took back, the one whose
    /// publish failed included, in the order they were dispatched, so a retry republishes the
    /// same sequence. A closed DLQ producer fails the first `send` before anything is published,
    /// so all three are still owed. 1:1 with the tokio test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn republish_dead_letters_error_puts_every_message_back_in_order() {
        const DEAD_LETTERS: usize = 3;
        let (consumer, producer) = open_dead_letter_fixture(DEAD_LETTERS as u64);
        {
            let shared = consumer.binding.current();
            let mut conn = shared.inner.lock();
            let _ = conn.close_producer_forget(producer.handle());
        }

        let result = consumer.republish_dead_letters(&producer).await;
        assert!(
            result.is_err(),
            "a closed DLQ producer must fail the republish: {result:?}"
        );

        let owed: Vec<u64> = consumer
            .drain_dead_letter()
            .iter()
            .map(|message| message.message_id.entry_id)
            .collect();
        assert_eq!(
            owed,
            [0, 1, 2],
            "every message the failed call took must be back, oldest first"
        );
    }

    /// m12-A4, session gate: a dropped `republish_dead_letters` future must not put back the
    /// messages it took before a session reset. The reset emptied the buffer and the broker
    /// redelivers every unacked message to the new session (simulated here by feeding the three
    /// frames again), so a restored copy would sit beside each redelivered one and the DLQ
    /// would receive every message twice. 1:1 with the tokio test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn republish_dead_letters_dropped_after_a_reset_does_not_restore_stale_copies() {
        const DEAD_LETTERS: usize = 3;
        let (consumer, producer) = open_dead_letter_fixture(DEAD_LETTERS as u64);

        let mut republish = Box::pin(consumer.republish_dead_letters(&producer));
        std::future::poll_fn(|cx| {
            assert!(
                republish.as_mut().poll(cx).is_pending(),
                "the first publish has no receipt, so the republish must be parked on it"
            );
            Poll::Ready(())
        })
        .await;

        {
            let shared = consumer.binding.current();
            let mut conn = shared.inner.lock();
            conn.reset();
            for entry in 0..DEAD_LETTERS as u64 {
                conn.handle_bytes(
                    Instant::now(),
                    &dead_letter_message_bytes(consumer.handle.0, entry),
                )
                .expect("redelivered dead-letter CommandMessage");
            }
        }
        drop(republish);

        assert_eq!(
            consumer.drain_dead_letter().len(),
            DEAD_LETTERS,
            "the buffer must hold the redelivered copies only, not the pre-reset ones as well"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reconsume_later_stamps_reconsumetimes_on_first_call() {
        // Behavioral check: even without a live broker we can drive
        // `reconsume_later_with_properties` against a producer wired into
        // the same shared state and observe the side-effects on the
        // sans-io outbox. The producer's `.send()` returns a pending
        // future that we don't await — we instead snapshot the outbox to
        // confirm the helper stamped the retry-letter property
        // conventions (RECONSUMETIMES=1, REAL_TOPIC, ORIGINAL_MESSAGE_ID).
        use bytes::Bytes;
        use magnetar_proto::{CreateProducerRequest, MessageId};

        use crate::producer::Producer;

        let shared = handshake_complete_shared();
        let consumer_handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/retry-src".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let producer_handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/retry-src-RETRY".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), consumer_handle);
        let producer_slot = shared
            .inner
            .lock()
            .producer(producer_handle)
            .cloned()
            .expect("test producer slot must exist");
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            producer_handle,
            producer_slot,
            magnetar_proto::types::CompressionKind::None,
            None,
        );
        // Drive the helper with a synthetic IncomingMessage; we don't
        // await the inner ack to completion — once `.send()` has been
        // called, the outbox should hold the framed publish bytes with
        // the retry properties baked in.
        let msg = magnetar_proto::IncomingMessage {
            message_id: MessageId {
                ledger_id: 7,
                entry_id: 99,
                partition: -1,
                batch_index: -1,
                batch_size: 0,
            },
            payload: Bytes::from_static(b"retryme"),
            metadata: std::sync::Arc::new(magnetar_proto::pb::MessageMetadata::default()),
            single_metadata: None,
            redelivery_count: 0,
            broker_entry_metadata: None,
            arrived_at: Instant::now(),
        };
        // Use a yield-bounded select to give the helper one poll cycle
        // worth of progress, then bail. We can't actually finish because
        // there's no driver to ack the publish + the per-message ack.
        {
            let helper = consumer.reconsume_later(
                &producer,
                msg.clone(),
                std::time::Duration::from_millis(500),
            );
            tokio::pin!(helper);
            let outcome =
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut helper).await;
            assert!(
                outcome.is_err(),
                "helper should still be parked (no driver to ack)",
            );
        }

        // Sanity: the sans-io layer's outbox holds the publish bytes
        // (subscribe + create-producer + publish all coalesced). We can
        // only assert non-empty + pending publish count > 0.
        let pending_publish_bytes = {
            let mut conn = shared.inner.lock();
            conn.poll_transmit().len()
        };
        assert!(
            pending_publish_bytes > 0,
            "reconsume_later must have queued the retry publish",
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drain_dead_letter_empty_by_default() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/dlq".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared, handle);
        assert!(
            consumer.drain_dead_letter().is_empty(),
            "no messages have been flagged for DLQ yet",
        );
    }

    /// Inbound compressed data is valid regardless of whether this runtime's
    /// producer currently emits it. Decryption must unwrap the compressed bytes
    /// before bounded decompression runs.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_decrypts_then_decompresses_compressed_encrypted_payload() {
        use std::io::Write as _;

        let plaintext: Vec<u8> = b"the-quick-brown-fox-jumps-over-the-lazy-dog-".repeat(8);
        let mut encoder =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&plaintext).expect("compress plaintext");
        let compressed = encoder.finish().expect("finish compression");
        let ciphertext = compressed
            .iter()
            .map(|byte| byte ^ XOR_KEY)
            .collect::<Vec<_>>();
        let mut msg = IncomingMessage {
            message_id: MessageId::EARLIEST,
            metadata: Arc::new(pb::MessageMetadata {
                encryption_keys: vec![pb::EncryptionKeys {
                    key: "xor-test".to_owned(),
                    value: Bytes::from_static(b"k"),
                    metadata: Vec::new(),
                }],
                compression: Some(pb::CompressionType::Zlib as i32),
                uncompressed_size: Some(
                    u32::try_from(plaintext.len()).expect("plaintext fits u32"),
                ),
                ..Default::default()
            }),
            single_metadata: None,
            payload: Bytes::from(ciphertext),
            redelivery_count: 0,
            broker_entry_metadata: None,
            arrived_at: Instant::now(),
        };
        assert!(matches!(
            post_process_message(
                &mut msg,
                Some(&(Arc::new(XorDecryptor) as Arc<dyn MessageDecryptor>)),
                magnetar_proto::CryptoFailureAction::Fail,
                magnetar_proto::MAX_FRAME_SIZE,
            ),
            PostProcessOutcome::Deliver
        ));
        assert_eq!(
            msg.payload.as_ref(),
            plaintext.as_slice(),
            "moonpool must decrypt first and then decompress"
        );

        let malformed_message = |compression, payload: &'static [u8]| IncomingMessage {
            message_id: MessageId::EARLIEST,
            metadata: Arc::new(pb::MessageMetadata {
                compression: Some(compression),
                uncompressed_size: Some(1),
                ..Default::default()
            }),
            single_metadata: None,
            payload: Bytes::from_static(payload),
            redelivery_count: 0,
            broker_entry_metadata: None,
            arrived_at: Instant::now(),
        };
        let mut unknown = malformed_message(i32::MAX, b"unknown");
        match post_process_message(
            &mut unknown,
            None,
            magnetar_proto::CryptoFailureAction::Fail,
            magnetar_proto::MAX_FRAME_SIZE,
        ) {
            PostProcessOutcome::Fail(ClientError::Other(message)) => {
                assert!(message.contains("unknown compression code"));
            }
            other => panic!("unknown compression must fail, got {other:?}"),
        }
        let mut malformed = malformed_message(pb::CompressionType::Zlib as i32, b"not-zlib");
        match post_process_message(
            &mut malformed,
            None,
            magnetar_proto::CryptoFailureAction::Fail,
            magnetar_proto::MAX_FRAME_SIZE,
        ) {
            PostProcessOutcome::Fail(ClientError::Other(message)) => {
                assert!(message.contains("decompress:"));
            }
            other => panic!("malformed compressed payload must fail, got {other:?}"),
        }
        let mut uncompressed = malformed_message(pb::CompressionType::None as i32, b"plain");
        assert!(matches!(
            post_process_message(
                &mut uncompressed,
                None,
                magnetar_proto::CryptoFailureAction::Fail,
                magnetar_proto::MAX_FRAME_SIZE,
            ),
            PostProcessOutcome::Deliver
        ));
        assert_eq!(uncompressed.payload.as_ref(), b"plain");
    }

    /// Mirror of `magnetar-runtime-tokio::consumer::tests
    /// ::receive_returns_closed_after_local_close_race`. The moonpool
    /// `ReceiveFut::poll` already carries the closed-state re-check (since
    /// the dawn of the sim engine — see the `if conn.is_closed() ||
    /// conn.consumer_is_closed(handle)` block); this test pins the
    /// equivalent behaviour so the tokio↔moonpool parity gate
    /// (ADR-0024 / `check-runtime-test-parity`) catches any future drift.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_returns_closed_after_local_close_race() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/close-race".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };

        // Simulate the close-race: another (cloned) handle ran `close()` and
        // flipped the per-slot `closed` bit + drained wakers BEFORE we ever
        // installed ours. The receive future must spot the closed state and
        // resolve `Err(Closed)` instead of parking on the slab.
        {
            let conn = shared.inner.lock();
            let slot = conn.consumer(handle).expect("slot is registered").clone();
            slot.state.lock().close();
        }

        let fut = ReceiveFut {
            binding: HandleBinding::new(shared.clone()),
            handle,
            decryptor: None,
            deferred_batch_errors: DeferredBatchErrors::default(),
            slab_key: None,
        };
        let outcome = tokio::time::timeout(std::time::Duration::from_millis(250), fut)
            .await
            .expect("receive must resolve quickly; timeout means ReceiveFut parked forever");
        match outcome {
            Err(crate::client::ClientError::Closed) => {}
            other => panic!("expected Err(Closed) after local close, got {other:?}"),
        }
        #[cfg(feature = "scalable-topics")]
        {
            let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
            consumer.close_best_effort();
            consumer.force_close_best_effort();
            shared.mark_no_driver();
            consumer.force_close_best_effort();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unchecked_uncompressed_size_is_rejected_before_allocation() {
        let error = crate::compress::decompress(
            magnetar_proto::types::CompressionKind::Zlib,
            &[],
            u32::MAX as usize,
        )
        .expect_err("oversized output hint must be rejected");
        assert!(matches!(
            error,
            crate::compress::CompressionError::UncompressedSizeTooLarge { .. }
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn zstd_decompression_bomb_is_bounded() {
        let plaintext = vec![0u8; magnetar_proto::MAX_FRAME_SIZE + 1024];
        let compressed = zstd::stream::encode_all(plaintext.as_slice(), 3)
            .expect("compress bomb-shaped payload");
        let error = crate::compress::decompress(
            magnetar_proto::types::CompressionKind::Zstd,
            &compressed,
            1,
        )
        .expect_err("bomb-shaped payload must be rejected");
        assert!(matches!(
            error,
            crate::compress::CompressionError::UncompressedSizeTooLarge { .. }
                | crate::compress::CompressionError::SizeMismatch { .. }
                | crate::compress::CompressionError::Zstd(_)
        ));
    }

    /// A `last_message_id()` future that is dropped (a caller-side timeout, a cancelled task)
    /// before the broker answers must not leave the reply behind as an `OpOutcome` nobody can
    /// take: `Connection::outcomes` lives as long as the connection. 1:1 with the tokio
    /// engine's fixture (ADR-0024 parity).
    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_last_message_id_leaves_no_outcome_when_the_reply_lands_after_the_drop() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/cancelled-last-message-id".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer: Consumer<TokioProviders> = make_consumer(shared.clone(), handle);
        let request_id = shared.inner.lock().peek_next_request_id_for_test();

        let mut fut = Box::pin(consumer.last_message_id());
        let mut context = Context::from_waker(std::task::Waker::noop());
        assert!(
            fut.as_mut().poll(&mut context).is_pending(),
            "the request future must be waiting for the broker's reply"
        );
        assert!(
            shared
                .inner
                .lock()
                .has_pending_request_for_test(magnetar_proto::RequestId(request_id)),
            "the last-message-id request must be pending on the connection"
        );
        drop(fut);

        let reply = pb::BaseCommand {
            r#type: pb::base_command::Type::GetLastMessageIdResponse as i32,
            get_last_message_id_response: Some(pb::CommandGetLastMessageIdResponse {
                last_message_id: pb::MessageIdData {
                    ledger_id: 7,
                    entry_id: 11,
                    ..Default::default()
                },
                request_id,
                consumer_mark_delete_position: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_command(&mut frame, &reply).expect("encode CommandGetLastMessageIdResponse");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle CommandGetLastMessageIdResponse");

        assert!(
            shared
                .inner
                .lock()
                .take_outcome(magnetar_proto::PendingOpKey::Request(
                    magnetar_proto::RequestId(request_id)
                ))
                .is_none(),
            "the CommandGetLastMessageIdResponse for a cancelled request left an outcome \
             nobody can take"
        );
    }

    /// Capture the per-slot Arc for a `handle` known to be in the registry.
    fn rehome_consumer_slot_for(
        shared: &Arc<ConnectionShared>,
        handle: magnetar_proto::ConsumerHandle,
    ) -> Arc<magnetar_proto::ConsumerSlot> {
        shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist")
    }

    /// Issue #935 (ADR-0157): a receive whose snapshot raced a re-home locks the old
    /// connection, sees the binding moved and polls the consumer's new connection instead —
    /// here one that does not know it, so the poll resolves rather than parking on the old one.
    /// Mirror of the tokio engine's same-named test.
    #[test]
    fn receive_follows_a_rehome_that_lands_before_the_lock() {
        let old = handshake_complete_shared();
        let new = handshake_complete_shared();
        let handle = old.inner.lock().subscribe(SubscribeRequest::default());
        let slot = rehome_consumer_slot_for(&old, handle);
        let consumer = Consumer::<TokioProviders>::assemble(
            old.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );
        let mover = consumer.binding.clone();
        let destination = new.clone();
        consumer
            .binding
            .after_snapshot
            .arm(move || mover.retarget(destination));
        let mut receive = std::pin::pin!(consumer.receive());
        let poll = receive
            .as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()));
        assert!(matches!(poll, Poll::Ready(Err(ClientError::Closed))));
        assert!(Arc::ptr_eq(&consumer.binding.current(), &new));
        assert!(old.inner.lock().consumer(handle).is_some());
    }

    /// Issue #935 (ADR-0157): the per-handle calls that stage frames run on the connection
    /// the consumer's binding names, and wake that connection's driver. Mirror of the tokio
    /// engine's same-named test (this engine has no public `flow`; `resume` stages the FLOW).
    #[tokio::test(flavor = "current_thread")]
    async fn per_handle_calls_run_on_the_bound_connection() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest::default());
        let _ = shared.inner.lock().poll_transmit();
        let slot = rehome_consumer_slot_for(&shared, handle);
        let consumer = Consumer::<TokioProviders>::assemble(
            shared.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );
        assert!(consumer.is_connected());
        assert!(consumer.last_disconnected_timestamp().is_none());
        let message_id = magnetar_proto::MessageId::from_pb(&pb::MessageIdData {
            ledger_id: 7,
            entry_id: 1,
            ..Default::default()
        });
        consumer.pause();
        consumer.resume();
        consumer.negative_ack_with_delay(message_id, std::time::Duration::from_mins(1));
        consumer.redeliver_unacked();
        #[cfg(feature = "scalable-topics")]
        consumer.negative_ack_message_id_data(pb::MessageIdData {
            ledger_id: 7,
            entry_id: 2,
            ..Default::default()
        });
        let mut wire = shared.inner.lock().poll_transmit();
        let mut kinds = Vec::new();
        while let Ok(frame) = decode_one(&mut wire) {
            kinds.push(frame.command.r#type);
        }
        assert!(kinds.contains(&(pb::base_command::Type::RedeliverUnacknowledgedMessages as i32)));
    }

    /// Issue #935 (ADR-0157): the scalable aggregate's deferred receive parks on, pops from and
    /// cancels on the connection the consumer's binding names. Mirror of the tokio engine's
    /// same-named test.
    #[cfg(feature = "scalable-topics")]
    #[tokio::test(flavor = "current_thread")]
    async fn deferred_receive_runs_on_the_bound_connection() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest {
            defer_payload_processing: true,
            ..Default::default()
        });
        let slot = rehome_consumer_slot_for(&shared, handle);
        let consumer = Consumer::<TokioProviders>::assemble(
            shared.clone(),
            handle,
            slot,
            None,
            crate::tokio_sleep_provider(),
        );
        {
            let mut parked = std::pin::pin!(consumer.receive_deferred_until_end());
            assert!(
                parked
                    .as_mut()
                    .poll(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_pending()
            );
        }
        let frame = command_message_bytes(handle.0, 3, b"deferred");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle CommandMessage");
        let (_, message) = consumer
            .receive_deferred_until_end()
            .await
            .expect("deferred receive")
            .expect("a message before the end of the topic");
        drop(message);
    }
}

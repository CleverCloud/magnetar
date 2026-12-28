// SPDX-License-Identifier: Apache-2.0

//! Consumer handle exposed to user code.
//!
//! Wraps a binding to the [`ConnectionShared`](crate::ConnectionShared) the consumer currently
//! rides (it can move when the topic's owner changes, issue #935) and a
//! [`magnetar_proto::ConsumerHandle`]. Receiving a message means pulling the next
//! [`magnetar_proto::IncomingMessage`] from the sans-io state machine's per-consumer queue. The
//! state machine refills permits opportunistically via FLOW commands.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use magnetar_proto::consumer::ConsumerCloseCompletion;
use magnetar_proto::{
    AckRequest, ConsumerHandle, IncomingMessage, MessageId, OpOutcome, PendingOpKey, SeekTarget, pb,
};

use crate::ConnectionShared;
use crate::binding::{HandleBinding, HandleKind};
use crate::client::{SeekResubscribe, wait_seek_resubscribe_acked};
use crate::error::ClientError;

/// User-facing consumer handle.
///
/// # Lock-ordering (ADR-0038)
///
/// Identity reads (topic, subscription, handle) go through `slot.identity`
/// with no lock. State-machine reads (`available_in_queue`, `is_closed`,
/// `stats`, etc.) take only the per-slot mutex via `slot.state.lock()`.
/// Operations that drive protocol I/O (`receive`, `ack`, `seek`, `close`)
/// still take `shared.inner.lock()`. Acquisition order: **global → per-slot,
/// never the reverse**.
///
/// # Lifecycle
///
/// [`Self::close`] is the reliable shutdown path: it consumes the handle,
/// waits for the broker acknowledgement, and returns any close error.
/// If callers instead drop every clone, the final clone synchronously stages
/// a best-effort `CloseConsumer` and wakes the existing driver. Dropping an
/// intermediate clone does not close the consumer, and a terminal connection
/// with no remaining driver stages nothing.
#[derive(Debug)]
pub struct Consumer {
    /// The connection this consumer currently rides. An established consumer whose topic
    /// moved to another broker is re-homed by its retry leg, which retargets this binding
    /// (issue #935, ADR-0157), so per-handle work goes through it rather than through a fixed
    /// connection.
    pub(crate) binding: Arc<HandleBinding>,
    pub(crate) handle: ConsumerHandle,
    /// Direct handle to this consumer's per-slot state, cloned from the
    /// Connection's registry at subscribe time.
    pub(crate) slot: Arc<magnetar_proto::ConsumerSlot>,
    /// Optional PIP-4 decryption hook. When the broker delivers a message with
    /// `MessageMetadata.encryption_keys` set, the consumer hands the ciphertext through
    /// this hook before yielding it to the user.
    pub(crate) decryptor: Option<Arc<dyn crate::crypto::MessageDecryptor>>,
    /// Last-clone close guard shared by every `Consumer` clone.
    pub(crate) close_guard: Arc<ConsumerCloseGuard>,
    /// Failures of batch members that were popped after good messages were already in the
    /// batch under construction, shared by every `Consumer` clone and drained, oldest first, by
    /// the next [`ReceiveFut`] poll. See [`Consumer::receive_batch_with_bytes_cap`].
    pub(crate) deferred_batch_errors: DeferredBatchErrors,
}

/// Leaf mutex over the deferred batch-member failures. It is only ever taken while the
/// connection mutex is held (global → leaf, ADR-0038) and nothing is acquired under it.
pub(crate) type DeferredBatchErrors =
    Arc<parking_lot::Mutex<std::collections::VecDeque<ClientError>>>;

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
    request_id: magnetar_proto::RequestId,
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

impl Clone for Consumer {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            handle: self.handle,
            slot: self.slot.clone(),
            decryptor: self.decryptor.clone(),
            close_guard: self.close_guard.clone(),
            deferred_batch_errors: self.deferred_batch_errors.clone(),
        }
    }
}

/// RAII guard admitting the shared best-effort close on last-clone drop.
///
/// Explicit [`Consumer::close`] remains the reliable path because it awaits
/// the broker acknowledgement. This guard admits the same slot-owned operation
/// reliable waiters reuse and wakes the existing driver.
#[derive(Debug)]
pub(crate) struct ConsumerCloseGuard {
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
        let (shared, no_driver) = self.binding.with_locked(|shared, conn| {
            let no_driver = shared.is_no_driver();
            if !no_driver && !already_closed {
                let _ = conn.close_consumer_forget(self.handle, std::time::Instant::now());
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
/// dropped with neither held. 1:1 with `magnetar_runtime_moonpool::Consumer`'s guard of the same
/// name.
struct OwedDeadLetters<'a> {
    consumer: &'a Consumer,
    /// `Connection::session_epoch` read in the same lock section as the drain.
    session_epoch: u64,
    owed: std::collections::VecDeque<IncomingMessage>,
}

impl<'a> OwedDeadLetters<'a> {
    fn take(consumer: &'a Consumer) -> Self {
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

impl Drop for OwedDeadLetters<'_> {
    fn drop(&mut self) {
        let owed = std::mem::take(&mut self.owed).into();
        self.consumer.binding.with_locked(|_, conn| {
            conn.restore_dead_letter(self.consumer.handle, self.session_epoch, owed);
        });
    }
}

impl Consumer {
    /// Assemble a consumer handle and arm its last-clone close guard.
    pub(crate) fn assemble(
        shared: Arc<ConnectionShared>,
        handle: ConsumerHandle,
        slot: Arc<magnetar_proto::ConsumerSlot>,
        decryptor: Option<Arc<dyn crate::crypto::MessageDecryptor>>,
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
        }
    }

    /// The protocol-layer consumer handle this façade wraps.
    pub fn handle(&self) -> ConsumerHandle {
        self.handle
    }

    /// `true` if this consumer has been closed (locally via [`Self::close`] /
    /// [`Self::unsubscribe`] or remotely via a broker `CloseConsumer`). Mirrors Java
    /// `ConsumerImpl#getState() == CLOSED`. Use [`Self::is_connected`] for the live test
    /// — `is_closed` only flips after a terminal close, not on transient disconnects.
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
    /// `CryptoFailureAction::Fail`) and the next `receive()` can still succeed.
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

    /// PIP-180 / ADR-0033: pre-populate shadow-topic metadata so the receive
    /// dispatch surfaces source-topic context on each incoming message.
    ///
    /// Once set, every inbound entry carrying
    /// [`pb::MessageMetadata::replicated_from`] is emitted by the sans-io
    /// state machine as
    /// [`magnetar_proto::ConnectionEvent::MessageReceivedFromShadow`]
    /// rather than the regular
    /// [`magnetar_proto::ConnectionEvent::Message`].
    ///
    /// The event is observational: the connection queues it only when its
    /// `ConnectionConfig::emit_observational_events` is set (ADR-0159), which
    /// neither engine does by default. Delivery through `receive()` is the same
    /// either way.
    ///
    /// Typically called by `Client::subscribe_shadow_aware` (or
    /// `magnetar::Client::subscribe` under the `admin` feature) after a
    /// `magnetar-admin` `get_shadow_source(topic)` lookup resolves a
    /// shadow-attached topic. Direct callers may set it themselves when
    /// they already know the source topic (e.g. tests, integration
    /// scenarios where the admin REST is mocked).
    pub fn set_shadow_source(&self, source_topic: impl Into<String>) {
        // ADR-0038: per-slot write via the direct Arc<ConsumerSlot>, no global lock.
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
    ///
    /// `Some(topic)` ⇒ shadow-attached (broker-side topic is a shadow of
    /// `topic`); `None` ⇒ regular consumer (no shadow translation on the
    /// receive path).
    #[must_use]
    pub fn shadow_source_topic(&self) -> Option<String> {
        // ADR-0038: per-slot read, no global lock.
        self.slot
            .state
            .lock()
            .shadow_metadata
            .as_ref()
            .map(|m| m.source_topic.clone())
    }

    /// PIP-180 / ADR-0033: convenience predicate equivalent to
    /// `shadow_source_topic().is_some()`.
    #[must_use]
    pub fn is_shadow(&self) -> bool {
        self.shadow_source_topic().is_some()
    }

    /// Number of messages currently buffered in this consumer's receiver queue, waiting
    /// for a `receive()` call to pull them out. Mirrors Java
    /// `Consumer#getNumMessagesInQueue`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn available_in_queue(&self) -> usize {
        self.slot.state.lock().queue.len()
    }

    /// Drain up to `max` already-buffered messages from this consumer's receive queue
    /// without awaiting the broker. Returns an empty `Vec` when the queue is empty or
    /// `max == 0`. Does NOT acknowledge — the caller is responsible for acking each
    /// returned [`IncomingMessage`] (or batching them via [`Self::ack_batch`]).
    ///
    /// Mirrors the Java pattern of polling `Consumer#receiveAsync` in a non-blocking loop:
    /// useful for "process whatever's already here, then move on" workloads where blocking
    /// for new arrivals is undesirable.
    ///
    /// Encrypted or compressed payloads are returned as-is — this is a raw drain of the
    /// state-machine queue. Callers that need the decompression / decryption pipeline
    /// should use [`Self::receive`] or [`Self::receive_batch`] instead.
    #[must_use]
    pub fn drain_messages(&self, max: usize) -> Vec<IncomingMessage> {
        if max == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(max.min(64));
        // ADR-0011/ADR-0086: snapshot the host clock at the engine boundary, BEFORE taking the
        // connection mutex (ADR-0038 lock discipline). One timestamp for the whole drain.
        let now = std::time::Instant::now();
        let shared = self.binding.with_locked(|shared, conn| {
            while out.len() < max {
                match conn.pop_message(self.handle, now) {
                    Some(msg) => out.push(msg),
                    None => break,
                }
            }
            shared.clone()
        });
        // `pop_message` may have queued FLOW frames; wake the driver to flush them.
        if !out.is_empty() {
            shared.driver_waker.notify_one();
        }
        out
    }

    /// Client-accounted unspent dispatch permits: locally recorded grants minus
    /// received dispatch units. Mirrors the arithmetic of Java
    /// `ConsumerBase#getAvailablePermits`, not broker admin `availablePermits`.
    ///
    /// Reads `ConsumerState::permit_balance`: the initial / replenishment grants, minus
    /// one per received dispatch unit (plain message, batch
    /// member, buffered chunk, PIP-33 marker), force-zeroed at every churn boundary.
    ///
    /// **Semantic change (issue #414).** This used to read the purely-ADDITIVE
    /// `granted_permits` mirror, which never moves under dispatch and therefore made a
    /// consumer receiving messages indistinguishable from a silent one when polling.
    /// Poll this to see the local balance fall and refill; a balance pinned high while
    /// messages stop arriving signals silence to correlate with broker stats and actual
    /// delivery before attributing a stall. See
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
    /// dispatch has gone silent (issue #414).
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
    /// default [`magnetar_proto::Fixed`] policy this is the constant configured
    /// via the consumer builder's `receiver_queue_size`; for
    /// [`magnetar_proto::Auto`] it is the live, auto-tuned value after the latest
    /// adjust tick. Mirrors Java `ConsumerImpl#getCurrentReceiverQueueSize` under
    /// PIP-74 auto-scaling.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn current_receiver_queue_size(&self) -> usize {
        self.slot.state.lock().receiver_queue_size
    }

    /// `true` if this consumer has received at least one message since opening. Mirrors
    /// Java `Consumer#hasReceivedAnyMessage` — useful as a "did anything ever arrive?"
    /// probe without inspecting the full `ConsumerStats`.
    #[must_use]
    pub fn has_received_any_message(&self) -> bool {
        self.stats().total_msgs_received > 0
    }

    /// Last broker-reported Failover active/standby state (issue #348).
    /// `None` until the first `CommandActiveConsumerChange` lands for this
    /// consumer (e.g. a `Shared` / `Exclusive` subscription never receives
    /// the command). Mirrors the implicit state Java's
    /// `ConsumerEventListener` callbacks track.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_active(&self) -> Option<bool> {
        self.slot.state.lock().is_active
    }

    /// Resolve the next not-yet-observed Failover active/standby transition
    /// (issue #348). Mirrors [`Self::receive`]'s waker-slab parking pattern:
    /// multiple concurrent calls each install their own slot, and a recorded
    /// transition (or a terminal close) drains and wakes every parked one.
    ///
    /// # Errors
    /// Resolves the same error [`Self::receive`] does once the consumer
    /// reaches a terminal state (closed, or a per-handle terminal subscribe
    /// failure) with no unobserved transition buffered.
    pub fn next_active_change(&self) -> ActiveChangeFut {
        ActiveChangeFut {
            binding: self.binding.clone(),
            handle: self.handle,
            slab_key: None,
        }
    }

    /// Receive the next message, bounded by `timeout`. Returns `Ok(None)` if the deadline
    /// elapses with no message. Mirrors Java `Consumer#receive(int timeout, TimeUnit unit)`.
    pub async fn receive_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Option<IncomingMessage>, ClientError> {
        match tokio::time::timeout(timeout, self.receive()).await {
            Ok(Ok(msg)) => Ok(Some(msg)),
            Ok(Err(err)) => Err(err),
            Err(_) => Ok(None),
        }
    }

    /// Receive the next message. Resolves when the broker delivers a `CommandMessage` and the
    /// state machine emits it into this consumer's queue.
    ///
    /// Multiple concurrent `receive()` calls on the same consumer are
    /// supported: each future installs its own waker into the per-consumer
    /// slab on [`magnetar_proto::consumer::ConsumerState`]; arrival drains the slab and
    /// every parked future is re-polled. The first to acquire the connection
    /// lock pops the message; the others observe an empty queue and re-park.
    ///
    /// A batch member that failed post-processing after good messages were already in its
    /// batch (see [`Self::receive_batch_with_bytes_cap`]) is reported here first, before any
    /// message still queued.
    pub fn receive(&self) -> ReceiveFut {
        ReceiveFut {
            binding: self.binding.clone(),
            handle: self.handle,
            decryptor: self.decryptor.clone(),
            deferred_batch_errors: self.deferred_batch_errors.clone(),
            slab_key: None,
        }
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

    #[cfg(any(feature = "scalable-topics", test))]
    pub(crate) fn close_best_effort(&self) {
        if !self.binding.current().is_no_driver() && !self.is_closed() {
            let shared = self.binding.with_locked(|shared, conn| {
                let _ = conn.close_consumer_forget(self.handle, std::time::Instant::now());
                shared.clone()
            });
            shared.operation_cancel_notify.notify_waiters();
            shared.driver_waker.notify_one();
        }
    }

    #[cfg(any(feature = "scalable-topics", test))]
    pub(crate) fn force_close_best_effort(&self) {
        if !self.binding.current().is_no_driver() {
            let shared = self.binding.with_locked(|shared, conn| {
                let _ = conn.force_close_consumer_forget(self.handle, std::time::Instant::now());
                shared.clone()
            });
            shared.operation_cancel_notify.notify_waiters();
            shared.driver_waker.notify_one();
        }
    }

    /// Acknowledge a single message (individual ack).
    ///
    /// Returns a future that resolves when the broker confirms (`CommandAckResponse`).
    pub fn ack(&self, message_id: MessageId) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many(vec![message_id], pb::command_ack::AckType::Individual)
    }

    /// Acknowledge multiple messages in a single round-trip. Mirrors Java
    /// `Consumer#acknowledgeAsync(List<MessageId>)`. Returns a future that resolves when the
    /// broker confirms (`CommandAckResponse`).
    pub fn ack_batch(
        &self,
        message_ids: Vec<MessageId>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many(message_ids, pb::command_ack::AckType::Individual)
    }

    /// Acknowledge a cumulative position.
    pub fn ack_cumulative(
        &self,
        message_id: MessageId,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many(vec![message_id], pb::command_ack::AckType::Cumulative)
    }

    /// Acknowledge a single message with caller-supplied properties. Mirrors Java
    /// `Consumer#acknowledgeAsync(MessageId, Map<String, Long>)`. The broker stores the
    /// properties alongside the cursor (no semantic effect at the dispatch layer; useful
    /// for diagnostics and replay tooling).
    pub fn ack_with_properties(
        &self,
        message_id: MessageId,
        properties: Vec<(String, i64)>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with(
            vec![message_id],
            pb::command_ack::AckType::Individual,
            properties,
            None,
        )
    }

    /// Acknowledge a single message as part of a Pulsar transaction (PIP-31). The ack only
    /// takes effect once the transaction commits. Mirrors Java
    /// `Consumer#acknowledgeAsync(MessageId, Transaction)`.
    pub fn ack_with_txn(
        &self,
        message_id: MessageId,
        txn_id: magnetar_proto::TxnId,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with(
            vec![message_id],
            pb::command_ack::AckType::Individual,
            Vec::new(),
            Some(txn_id),
        )
    }

    /// Acknowledge a batch of messages as part of a Pulsar transaction (PIP-31). Mirrors
    /// Java `Consumer#acknowledgeAsync(List<MessageId>, Transaction)`.
    pub fn ack_batch_with_txn(
        &self,
        message_ids: Vec<MessageId>,
        txn_id: magnetar_proto::TxnId,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with(
            message_ids,
            pb::command_ack::AckType::Individual,
            Vec::new(),
            Some(txn_id),
        )
    }

    /// Stage an individual ack into the consumer's ack-grouping tracker (opt-in via
    /// `ConsumerBuilder::ack_group_time`). Fire-and-forget: the call returns immediately
    /// without a future, and the coalesced `CommandAck` is emitted by the state machine
    /// once `ack_group_time` has elapsed. Mirrors Java's `acknowledgmentGroupTime` path
    /// — trades broker-confirmation guarantees for lower ack bandwidth on high-throughput
    /// consumers. With no tracker configured, falls back to a synchronous immediate
    /// `CommandAck` so the message is never silently dropped.
    pub fn ack_grouped(&self, message_id: MessageId) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(handle = ?self.handle, message_id = %message_id, "grouped ack staged");
        let now = std::time::Instant::now();
        self.binding.with_locked_then_wake(|conn| {
            conn.ack_grouped_individual(self.handle, message_id, now);
        });
    }

    /// Stage a cumulative ack into the consumer's ack-grouping tracker. See
    /// [`Self::ack_grouped`] for the semantics.
    pub fn ack_grouped_cumulative(&self, message_id: MessageId) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(
            handle = ?self.handle,
            message_id = %message_id,
            "grouped cumulative ack staged"
        );
        let now = std::time::Instant::now();
        self.binding.with_locked_then_wake(|conn| {
            conn.ack_grouped_cumulative(self.handle, message_id, now);
        });
    }

    /// Cumulative ack with caller-supplied properties. Mirrors Java
    /// `Consumer#acknowledgeCumulativeAsync(MessageId, Map<String, Long>)`. The broker
    /// stores the properties alongside the cursor (no semantic effect at the dispatch
    /// layer; useful for diagnostics and replay tooling).
    pub fn ack_cumulative_with_properties(
        &self,
        message_id: MessageId,
        properties: Vec<(String, i64)>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with(
            vec![message_id],
            pb::command_ack::AckType::Cumulative,
            properties,
            None,
        )
    }

    /// Cumulative ack as part of a Pulsar transaction (PIP-31). Mirrors Java
    /// `Consumer#acknowledgeCumulativeAsync(MessageId, Transaction)`.
    pub fn ack_cumulative_with_txn(
        &self,
        message_id: MessageId,
        txn_id: magnetar_proto::TxnId,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with(
            vec![message_id],
            pb::command_ack::AckType::Cumulative,
            Vec::new(),
            Some(txn_id),
        )
    }

    fn ack_many(
        &self,
        message_ids: Vec<MessageId>,
        ack_type: pb::command_ack::AckType,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with(message_ids, ack_type, Vec::new(), None)
    }

    fn ack_many_with(
        &self,
        message_ids: Vec<MessageId>,
        ack_type: pb::command_ack::AckType,
        properties: Vec<(String, i64)>,
        txn_id: Option<magnetar_proto::TxnId>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with_message_id_data(message_ids, ack_type, properties, txn_id, None)
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn ack_stream_component(
        &self,
        message_ids: Vec<MessageId>,
        message_id_data: Vec<pb::MessageIdData>,
        ack_type: pb::command_ack::AckType,
        txn_id: Option<magnetar_proto::TxnId>,
    ) -> impl Future<Output = Result<(), ClientError>> {
        self.ack_many_with_message_id_data(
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

    fn ack_many_with_message_id_data(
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
        // ADR-0011: host clock snapshot at the call site — the tokio engine has
        // no virtual clock to inject (see `negative_ack` above for the same
        // pattern).
        let now = std::time::Instant::now();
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
            match outcome {
                OpOutcome::Success { .. } => Ok(()),
                OpOutcome::Error { code, message, .. } => {
                    Err(ClientError::Broker { code, message })
                }
                OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
                other => Err(ClientError::Other(format!(
                    "unexpected ack outcome: {other:?}"
                ))),
            }
        }
    }

    /// Issue an explicit FLOW (permit refill) for this consumer.
    pub fn flow(&self, permits: u32) {
        // Flow-permit accounting — `trace!` per ADR-0054 §2.1.
        tracing::trace!(handle = ?self.handle, permits, "flow permits issued");
        self.binding
            .with_locked_then_wake(|conn| conn.flow(self.handle, permits));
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

    /// Negatively acknowledge a single message. The broker will redeliver it (subject to
    /// `maxRedeliverCount` and any DLQ policy configured server-side). Fire-and-forget.
    pub fn negative_ack(&self, message_id: MessageId) {
        self.negative_ack_many(vec![message_id]);
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn negative_ack_message_id_data(&self, message_id: pb::MessageIdData) {
        self.binding.with_locked_then_wake(|conn| {
            conn.negative_ack_with_message_id_data(
                self.handle,
                vec![message_id],
                std::time::Instant::now(),
            );
        });
    }

    /// Negatively acknowledge a batch of messages.
    pub fn negative_ack_many(&self, message_ids: Vec<MessageId>) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1. An
        // empty list is Pulsar's "redeliver all unacked" wildcard.
        tracing::trace!(
            handle = ?self.handle,
            count = message_ids.len(),
            "negative ack enqueued"
        );
        let now = std::time::Instant::now();
        self.binding
            .with_locked_then_wake(|conn| conn.negative_ack(self.handle, message_ids, now));
    }

    /// Negatively acknowledge a single message with an explicit per-message redelivery
    /// delay. Mirrors Java's PIP-37 backoff path — pair with
    /// `magnetar_proto::trackers::nack::MultiplierRedeliveryBackoff::delay_for` to compute
    /// the delay from the broker-reported redelivery count.
    pub fn negative_ack_with_delay(&self, message_id: MessageId, delay: std::time::Duration) {
        // Per-message hot-path record — `trace!` per ADR-0054 §2.1.
        tracing::trace!(
            handle = ?self.handle,
            message_id = %message_id,
            delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            "negative ack with delay enqueued"
        );
        let now = std::time::Instant::now();
        self.binding.with_locked_then_wake(|conn| {
            conn.negative_ack_with_delay(self.handle, message_id, delay, now);
        });
    }

    /// Ask the broker to redeliver *every* unacked message on this consumer. Useful when a
    /// consumer detects it has lost local state and wants the broker to replay.
    pub fn redeliver_unacked(&self) {
        self.negative_ack_many(Vec::new());
    }

    /// Ask the broker for the topic's last-published message id. Mirrors
    /// `org.apache.pulsar.client.api.Consumer#getLastMessageId`. Useful for "more messages
    /// available?" checks against the consumer's most-recently-received id.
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

    /// Convenience: returns `true` if the broker has a message strictly past `cursor`
    /// (i.e. there is at least one more message to receive). `cursor` is typically the
    /// last [`MessageId`] this consumer received.
    ///
    /// Returns `false` if the broker reports an equal or earlier last-id (the comparison
    /// is `>` not `>=` — exact equality means "you've consumed up to here").
    pub async fn has_message_after(&self, cursor: MessageId) -> Result<bool, ClientError> {
        let last = self.last_message_id().await?;
        Ok(message_id_greater(&last, &cursor))
    }

    /// Look up the broker-registered schema for the consumer's topic (PIP-87).
    ///
    /// Issues a `CommandGetSchema` for the topic this consumer is bound to and awaits the
    /// `CommandGetSchemaResponse`. Returns the registry-resolved [`pb::Schema`] on success or
    /// [`ClientError::Broker`] when the broker rejects the lookup (e.g. `TopicNotFound`).
    /// Mirrors Java `PulsarClientImpl#getSchema(TopicName, Optional<byte[]>)`.
    ///
    /// `version = None` asks the broker for the topic's current schema; pass
    /// `Some(schema_version_bytes)` to re-resolve a historical schema (used by replay paths).
    ///
    /// The result is **not** cached here — callers that need a per-instance cache (e.g.
    /// [`magnetar_proto::schema::AutoConsumeSchema`]) push the resolved schema into their own
    /// `Arc<Mutex<…>>` after this future resolves.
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

    /// Seek this consumer to a specific message id. The broker replays from there.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Consumer#seek(MessageId)`.
    pub async fn seek_to_message(&self, message_id: MessageId) -> Result<(), ClientError> {
        self.seek_inner(SeekTarget::MessageId(message_id)).await
    }

    #[cfg(any(feature = "scalable-topics", test))]
    pub(crate) fn stage_seek_to_message_id_data(
        &self,
        message_id: pb::MessageIdData,
    ) -> StagedConsumerSeek {
        let mut staged = self.stage_seek(SeekTarget::MessageIdData(message_id));
        staged.cancel_on_drop = Some(staged.issued_on.clone());
        staged
    }

    /// Seek this consumer to a specific publish timestamp (millis since the UNIX epoch).
    pub async fn seek_to_timestamp(&self, publish_time_ms: u64) -> Result<(), ClientError> {
        self.seek_inner(SeekTarget::PublishTime(publish_time_ms))
            .await
    }

    /// Seek to the earliest available message in the topic. Mirrors Java
    /// `Consumer#seek(MessageId.earliest)`. After this resolves, the next `receive()`
    /// returns the oldest message the broker still has.
    pub async fn seek_to_earliest(&self) -> Result<(), ClientError> {
        self.seek_to_message(MessageId::EARLIEST).await
    }

    /// Seek to the latest position (i.e. the broker's current head — skip any pending
    /// backlog). Mirrors Java `Consumer#seek(MessageId.latest)`.
    pub async fn seek_to_latest(&self) -> Result<(), ClientError> {
        self.seek_to_message(MessageId::LATEST).await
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
        let now = std::time::Instant::now();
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
                // Pulsar's broker disconnects the consumer as part of `CommandSeek`
                // processing (it has to quiesce the subscription before resetting
                // the cursor) but does NOT send `CommandCloseConsumer` on the wire
                // — the client is expected to re-establish. Without this, the
                // broker's internal consumer-id map no longer has us, and any
                // subsequent `CommandFlow` silently no-ops; `receive()` then hangs
                // forever.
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
                    // Must wait for the broker to ACK the re-subscribe before
                    // sending Flow + Redeliver. Pulsar's `ServerCnx.handleFlow`
                    // silently drops `CommandFlow` for a consumer that doesn't
                    // exist yet — sending it inline (before SubscribeSuccess
                    // arrives) loses the permits and the broker creates the
                    // consumer with `available_permits = 0` so no dispatch
                    // ever happens. The previous in-proto-layer order
                    // (subscribe + flow + redeliver in one shot) tripped this
                    // race and was the real root cause of #67's "broker
                    // confirms backlog but no message dispatches".
                    //
                    // A bundle move can re-home the consumer before that ACK (issue #935): the
                    // move hands the re-subscribe to the new owner's flow-owned path, which
                    // grants the permits on its own `Success`, and the fresh subscription
                    // there redelivers everything unacknowledged. Granting here as well would
                    // race that subscribe and double the window.
                    match wait_seek_resubscribe_acked(
                        &shared,
                        &self.binding,
                        generation,
                        self.handle,
                        waiter_id,
                    )
                    .await?
                    {
                        SeekResubscribe::Acked => {
                            let now = std::time::Instant::now();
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
                // Lifecycle record (ADR-0054) — carries the implicit
                // resubscribe context: the broker quiesces the subscription
                // on seek without a `CommandCloseConsumer`, so the engine
                // re-subscribes, replays the initial flow permits, and asks
                // for full redelivery unless the consumer resumes by
                // itself (ADR-0167).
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

    /// Unsubscribe this consumer's subscription from the broker. Unlike
    /// [`close`](Self::close) which only tears down the consumer instance,
    /// `unsubscribe` deletes the subscription cursor entirely.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Consumer#unsubscribe`. After a
    /// successful call the consumer is unusable; a broker rejection leaves it
    /// available and restores any interrupted reattachment retry.
    ///
    /// `force=true` (PIP-313) drops the subscription even if other consumers
    /// are still attached to the same subscription name.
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

    /// Reliably close this consumer.
    ///
    /// Consumes the handle, wakes the connection driver, and resolves only
    /// after the broker acknowledges `CloseConsumer`. This confirmation-bearing
    /// path is preferred whenever resource release must be observed.
    ///
    /// Dropping the final clone is a separate best-effort safety net: it
    /// stages the close without waiting and cannot report broker errors.
    pub async fn close(self) -> Result<(), ClientError> {
        let (shared, admission) = self.binding.with_locked(|shared, conn| {
            (
                shared.clone(),
                conn.close_consumer(self.handle, std::time::Instant::now()),
            )
        });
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

    /// Mirrors `org.apache.pulsar.client.api.Consumer#isConnected`. Returns `true` while the
    /// underlying broker connection is up.
    pub fn is_connected(&self) -> bool {
        self.binding.current().inner.lock().is_connected()
    }

    /// Mirrors `org.apache.pulsar.client.api.Consumer#getLastDisconnectedTimestamp`: wall-clock
    /// time at which the underlying connection most recently went down. `None` while the
    /// connection has never been disconnected.
    pub fn last_disconnected_timestamp(&self) -> Option<std::time::SystemTime> {
        self.binding
            .current()
            .inner
            .lock()
            .last_disconnected_timestamp()
    }

    /// Snapshot of this consumer's cumulative counters. Mirrors Java
    /// `org.apache.pulsar.client.api.Consumer#getStats`. Returns a zeroed snapshot if the
    /// consumer handle is no longer registered (closed).
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn stats(&self) -> magnetar_proto::ConsumerStats {
        self.slot.state.lock().stats()
    }

    /// Clone of this consumer's live receive-latency histogram (issue #347).
    /// `None` if the histogram was never initialised (constructor failure,
    /// statically impossible). Backs the façade's `ConsumerApi::
    /// receive_latency_histogram` — used by `MultiTopicsConsumer::
    /// aggregate_stats` / `PartitionedConsumer::aggregate_stats` (in the
    /// `magnetar` façade crate) to merge several consumers' distributions
    /// via [`magnetar_proto::ConsumerStats::fold`].
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn receive_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
        self.slot.state.lock().receive_latency_histogram()
    }

    /// Capture a rolling-window sample for this consumer. Mirrors Java
    /// `ConsumerStatsRecorderImpl#updateNumMsgsReceived` — call periodically (e.g.
    /// once per second) to refresh [`magnetar_proto::ConsumerStats::msgs_per_sec`]
    /// and [`magnetar_proto::ConsumerStats::bytes_per_sec`]. The first call only
    /// seeds the baseline (rates stay at `0.0`); the second and subsequent calls
    /// compute the per-second deltas between consecutive samples.
    ///
    /// Per-slot write — does NOT take the global Connection mutex.
    pub fn record_rate_window(&self, now: std::time::Instant) {
        self.slot.state.lock().record_rate_window(now);
    }

    /// Mirrors `org.apache.pulsar.client.api.Consumer#pause`. Stops automatic flow refills so
    /// the broker stops dispatching new messages once already-issued permits drain. Buffered
    /// messages remain receivable.
    ///
    /// Per-slot write — does NOT take the global Connection mutex.
    pub fn pause(&self) {
        self.slot.state.lock().paused = true;
    }

    /// Mirrors `org.apache.pulsar.client.api.Consumer#resume`. Re-enables automatic flow
    /// refills and releases the flow the pause withheld: a receive loop that drained the window
    /// while paused owes the broker all of it, the broker holds no permit, and neither an arrival
    /// nor a pop is left to send it ([`magnetar_proto::Connection::set_paused`]).
    ///
    /// Takes the connection mutex, then the slot's (global → per-slot, ADR-0038), because it
    /// stages a `CommandFlow` in the connection's outbound buffer.
    pub fn resume(&self) {
        // Nudge the driver — it has a flow to write now that we're un-paused.
        self.binding
            .with_locked_then_wake(|conn| conn.set_paused(self.handle, false));
    }

    /// Returns `true` if the consumer is currently paused.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn is_paused(&self) -> bool {
        self.slot.state.lock().paused
    }

    /// Returns `true` once the broker has indicated end-of-topic for this consumer (no
    /// further messages will be dispatched). Mirrors Java
    /// `Consumer#hasReachedEndOfTopic`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn has_reached_end_of_topic(&self) -> bool {
        self.slot.state.lock().reached_end_of_topic
    }

    /// Topic name this consumer is bound to. Returns an empty string if the consumer is
    /// no longer registered (closed).
    ///
    /// Identity-only read — takes no lock.
    pub fn topic(&self) -> String {
        self.slot.identity.topic.clone()
    }

    /// Subscription name. Empty string if the consumer is no longer registered.
    ///
    /// Identity-only read — takes no lock.
    pub fn subscription(&self) -> String {
        self.slot.identity.subscription.clone()
    }

    /// Caller-supplied consumer name. Empty string if no name was supplied at subscribe
    /// time, or if the consumer is no longer registered. Mirrors Java
    /// `Consumer#getConsumerName`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn name(&self) -> String {
        self.slot
            .state
            .lock()
            .consumer_name
            .clone()
            .unwrap_or_default()
    }

    /// Drain every message the state machine has flagged as dead-letter (redelivery count
    /// greater than the configured `max_redeliver_count`). The caller is responsible for
    /// republishing them to the configured DLQ topic. Returns an empty `Vec` when DLQ
    /// routing is disabled or no messages have been flagged.
    pub fn drain_dead_letter(&self) -> Vec<IncomingMessage> {
        self.binding
            .with_locked(|_, conn| conn.drain_dead_letter(self.handle))
    }

    /// Drain the per-consumer dead-letter queue and republish every entry via `dlq_producer`,
    /// preserving each message's `partition_key`, `ordering_key`, `event_time`, and
    /// `properties`. After successful republish each original is acked so the consumer's
    /// cursor advances. Returns the number of messages republished.
    ///
    /// Pairs with [`crate::consumer::Consumer::drain_dead_letter`] for callers that want
    /// to inspect the messages before republishing — this helper is the "just republish
    /// transparently" convenience.
    ///
    /// # Errors
    ///
    /// Returns the first [`ClientError`] encountered. Already-republished messages stay
    /// republished — partial progress is not rolled back — and the ones the call did not get
    /// to stay owed: they are put back in the consumer's dead-letter buffer, so
    /// [`Self::drain_dead_letter`] and a retry see them, whether the call failed or its future
    /// was dropped (see [`Self::republish_dead_letters_with_properties`]).
    pub async fn republish_dead_letters(
        &self,
        dlq_producer: &crate::Producer,
    ) -> Result<usize, ClientError> {
        self.republish_dead_letters_with_properties(dlq_producer, Vec::new())
            .await
    }

    /// Same as [`Self::republish_dead_letters`] but stamps `extra_properties` on every
    /// republished message (override on key collision). The façade uses this to re-inject
    /// the current OpenTelemetry span context (`traceparent` / `tracestate`) onto the
    /// dead-letter copy so the republished message is traced under the republish span
    /// instead of carrying the stale inbound trace (ADR-0053 §D2). Correlation back to the
    /// source is preserved via the `REAL_TOPIC` / `ORIGINAL_MESSAGE_ID` stamps.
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
    /// Returns the first [`ClientError`] encountered. Already-republished messages stay
    /// republished — partial progress is not rolled back — and the ones the call did not get
    /// to stay owed, as above.
    pub async fn republish_dead_letters_with_properties(
        &self,
        dlq_producer: &crate::Producer,
        extra_properties: Vec<(String, String)>,
    ) -> Result<usize, ClientError> {
        let mut owed = OwedDeadLetters::take(self);
        let mut count = 0;
        while let Some(msg) = owed.oldest() {
            let mut metadata = msg.republish_metadata();
            // Re-inject / override (e.g. OTel traceparent) before the correlation stamps.
            // Mirrors Java's DeadLetterTopicMessageId property convention.
            Self::apply_property_overrides(&mut metadata.properties, extra_properties.clone());
            // Stamp REAL_TOPIC + ORIGINAL_MESSAGE_ID through the override helper so the
            // correlation stamps always win over (and never duplicate) a caller-supplied value.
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
            // back (it would be published twice). `ack` stages the ack when called, which is
            // the very next step, so the message is acked unless the ack itself fails.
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

    /// Merge `extra` properties into `props`, replacing any existing entry with the same
    /// key (override on collision) rather than appending a duplicate. Shared by the
    /// reconsume / DLQ-republish paths so a re-injected OTel `traceparent` / `tracestate`
    /// overwrites the inbound value (ADR-0053 §D2).
    fn apply_property_overrides(
        props: &mut Vec<magnetar_proto::pb::KeyValue>,
        extra: Vec<(String, String)>,
    ) {
        for (k, v) in extra {
            props.retain(|kv| kv.key != k);
            props.push(magnetar_proto::pb::KeyValue { key: k, value: v });
        }
    }

    /// Republish a single message via `retry_producer` with a delay deadline, then ack
    /// the original. Mirrors Java `Consumer#reconsumeLater(Message, long, TimeUnit)`.
    ///
    /// The broker holds the republished message in the retry-letter topic until
    /// `delay` has elapsed, then dispatches it normally. A `RECONSUMETIMES` property is
    /// incremented on each redelivery so consumers can implement a maximum-retry policy
    /// above this layer. The original `partition_key`, `ordering_key`, `event_time`, and
    /// properties are preserved; `REAL_TOPIC` and `ORIGINAL_MESSAGE_ID` are stamped for
    /// correlation back to the source topic.
    ///
    /// # Errors
    ///
    /// Returns the first [`ClientError`] from the republish or the subsequent ack.
    pub async fn reconsume_later(
        &self,
        retry_producer: &crate::Producer,
        msg: IncomingMessage,
        delay: std::time::Duration,
    ) -> Result<(), ClientError> {
        self.reconsume_later_with_properties(retry_producer, msg, Vec::new(), delay)
            .await
    }

    /// Same as [`Self::reconsume_later`] but lets the caller stamp additional custom
    /// properties on the republished message. Custom entries are merged with the original
    /// message's properties — on a key collision, the custom value takes precedence.
    /// Mirrors Java
    /// `Consumer#reconsumeLater(Message, Map<String, String> customProperties, long, TimeUnit)`.
    pub async fn reconsume_later_with_properties(
        &self,
        retry_producer: &crate::Producer,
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
        // Bump the RECONSUMETIMES property if present, otherwise stamp it at 1. Mirrors
        // the Java retry-letter convention so downstream consumers can enforce caps.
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
        // Stamp RECONSUMETIMES + REAL_TOPIC + ORIGINAL_MESSAGE_ID through the override helper
        // so they always win over (and never duplicate) a caller-supplied value, and consumers
        // of the retry topic can correlate back to the source.
        Self::apply_property_overrides(
            &mut metadata.properties,
            vec![
                ("RECONSUMETIMES".to_owned(), reconsumetimes.to_string()),
                ("REAL_TOPIC".to_owned(), real_topic),
                ("ORIGINAL_MESSAGE_ID".to_owned(), msg.message_id.to_string()),
            ],
        );
        // Set deliver_at_time so the broker queues the message for `delay` past now.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0i64, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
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

    /// Mirrors Java `Consumer#isInactive`. Returns `true` once the consumer has reached
    /// end-of-topic on its subscription (no more messages will be dispatched). Note: a
    /// closed consumer is not represented as "inactive" here; check the connection state
    /// machine if you need to detect close.
    pub fn is_inactive(&self) -> bool {
        self.has_reached_end_of_topic()
    }

    /// Park the failure of a batch member for the next [`ReceiveFut`] poll of any clone of this
    /// consumer, and wake every `receive()` already parked on the slab so that one of them
    /// reports it instead of sleeping until the next arrival.
    ///
    /// The push and the drain share one connection-lock section, the section a [`ReceiveFut`]
    /// poll reads the parked failures, pops and registers its waker in: a poll that ran before
    /// it has its waker in the slab and is woken here, a poll that runs after it sees the
    /// failure. Wakers run after the locks are released.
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
    /// `Consumer#batchReceive`. Waits up to `max_wait` for the first message, then drains any
    /// additional already-buffered messages without further waiting.
    ///
    /// Returns an empty `Vec` if the timeout elapses with no messages. A later member that fails
    /// post-processing does not discard the messages already popped; see
    /// [`Self::receive_batch_with_bytes_cap`].
    pub async fn receive_batch(
        &self,
        max_messages: usize,
        max_wait: std::time::Duration,
    ) -> Result<Vec<IncomingMessage>, ClientError> {
        self.receive_batch_with_bytes_cap(max_messages, usize::MAX, max_wait)
            .await
    }

    /// Same as [`Self::receive_batch`] but stops once the accumulated payload size would
    /// exceed `max_bytes`. Mirrors Java's `BatchReceivePolicy` — the broker-side policy
    /// supports three caps (max messages, max bytes, max wait) and stops on whichever
    /// fires first. Pass `usize::MAX` to disable a cap. The first message is always
    /// included even if it alone exceeds `max_bytes` (matches Java's "deliver at least
    /// one" semantic), but subsequent ones obey the cap strictly.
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
        let first = tokio::time::timeout(max_wait, self.receive()).await;
        let first = match first {
            Ok(Ok(m)) => m,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Ok(Vec::new()),
        };
        let mut acc_bytes = first.payload.len();
        let mut out = Vec::with_capacity(max_messages.min(64));
        out.push(first);
        while out.len() < max_messages {
            // Peek at the next message's payload size; if popping it would exceed the
            // byte cap, leave it for the next batch.
            let next_size = self
                .binding
                .with_locked(|_, conn| conn.peek_message_payload_size(self.handle));
            let Some(next_size) = next_size else { break };
            if acc_bytes.saturating_add(next_size) > max_bytes {
                break;
            }
            // ADR-0011/ADR-0086: host-clock snapshot at the engine boundary, taken before the
            // connection mutex (ADR-0038).
            let now = std::time::Instant::now();
            let (msg, action, limit) = self.binding.with_locked(|_, conn| {
                let action = conn.consumer_crypto_failure_action(self.handle);
                let limit = conn.consumer_max_uncompressed_message_size(self.handle);
                (conn.pop_message(self.handle, now), action, limit)
            });
            let Some(mut msg) = msg else { break };
            // PIP-4: honor the per-consumer crypto failure action for any encrypted message
            // popped here (the first message went through `receive()` which already does
            // this).
            match post_process_message(&mut msg, self.decryptor.as_ref(), action, limit) {
                PostProcessOutcome::Deliver => {
                    acc_bytes = acc_bytes.saturating_add(msg.payload.len());
                    out.push(msg);
                }
                PostProcessOutcome::Discard => {
                    // Ack and continue — the caller should never see this message.
                    self.binding.with_locked_then_wake(|conn| {
                        conn.ack_forget(
                            self.handle,
                            magnetar_proto::AckRequest {
                                message_ids: vec![msg.message_id],
                                ack_type: magnetar_proto::pb::command_ack::AckType::Individual,
                                properties: Vec::new(),
                                txn_id: None,
                            },
                            std::time::Instant::now(),
                        );
                    });
                }
                PostProcessOutcome::Fail(err) => {
                    // `out` already holds the first message, so returning `Err` here would drop
                    // every good message this call popped (never shown, acked or nacked). Hand
                    // the good prefix back now and park the error for the next `receive*` call,
                    // which keeps one error per failing message and the arrival order. The
                    // failing member itself is dropped unacked, exactly as in `receive()`.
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
        Ok(out)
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

/// Outcome returned by [`post_process_message`].
#[derive(Debug)]
pub(crate) enum PostProcessOutcome {
    /// The message is ready for the caller (plaintext, or — under `Consume` — ciphertext).
    Deliver,
    /// Decryption failed and the policy is [`magnetar_proto::CryptoFailureAction::Discard`].
    /// The caller should ack the message and continue.
    Discard,
    /// Either decryption failed and the policy is `Fail`, or another step (decompression,
    /// unknown compression code) hit an unrecoverable error. The caller should surface this
    /// error.
    Fail(ClientError),
}

/// Apply the consumer-side PIP-4 decryption + decompression pipeline to a message popped
/// straight from the sans-io state machine. Mirrors the inline logic in [`ReceiveFut::poll`].
///
/// **Order matters: decrypt FIRST, decompress SECOND.** The tokio producer applies the
/// inverse order on send — `compression → encryption` (see
/// `magnetar-runtime-tokio/src/producer.rs:194-230`, which mirrors Java
/// `ProducerImpl.java:986-1003`) — so the wire payload is ciphertext wrapping the
/// compressed bytes. Decompressing first would feed ciphertext into the codec and fail
/// (silently bypassing the PIP-4 [`CryptoFailureAction`] policy). Decrypt first to
/// recover the compressed plaintext, then decompress to get the user payload.
///
/// `crypto_failure_action` governs what happens when the decryption step fails (see
/// [`magnetar_proto::CryptoFailureAction`]).
///
/// A member of a compressed batch arrives with `compression = None`: the state machine decoded
/// the whole batch before splitting it (ADR-0112), so the decompression step below only ever
/// runs for an unbatched message.
fn post_process_message(
    msg: &mut IncomingMessage,
    decryptor: Option<&Arc<dyn crate::crypto::MessageDecryptor>>,
    crypto_failure_action: magnetar_proto::CryptoFailureAction,
    max_uncompressed_message_size: usize,
) -> PostProcessOutcome {
    // Step 1 — PIP-4 decryption (outermost wrapper on the wire).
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
                    // to the caller that the bytes are still encrypted. We deliberately skip
                    // decompression too — the bytes are still ciphertext, no codec could
                    // interpret them.
                    return PostProcessOutcome::Deliver;
                }
            },
        }
    }
    // Step 2 — decompression (compression was applied first on send, so it lives INSIDE
    // the encryption envelope). After step 1 `msg.payload` is compressed plaintext.
    if let Some(kind_i32) = msg.metadata.compression {
        let Ok(pb_kind) = magnetar_proto::pb::CompressionType::try_from(kind_i32) else {
            return PostProcessOutcome::Fail(ClientError::Other(format!(
                "unknown compression code {kind_i32}"
            )));
        };
        let kind = crate::compress::kind_from_pb(pb_kind);
        if kind != magnetar_proto::types::CompressionKind::None {
            let expected = msg
                .metadata
                .uncompressed_size
                .map_or(msg.payload.len(), |s| s as usize);
            match crate::compress::decompress_with_limit(
                kind,
                &msg.payload,
                expected,
                max_uncompressed_message_size,
            ) {
                Ok(plain) => msg.payload = plain,
                Err(err) => {
                    return PostProcessOutcome::Fail(ClientError::Other(format!(
                        "decompress: {err}"
                    )));
                }
            }
        }
    }
    PostProcessOutcome::Deliver
}

/// Future returned by [`Consumer::receive`].
///
/// Parks on the per-consumer waker slab exposed by
/// [`magnetar_proto::Connection::register_consumer_receive_waker`]. On drop,
/// the future evicts its slot via
/// [`magnetar_proto::Connection::cancel_consumer_receive_waker`] so cancelled
/// receives don't leak entries until the next arrival.
#[derive(Debug)]
pub struct ReceiveFut {
    binding: Arc<HandleBinding>,
    handle: ConsumerHandle,
    decryptor: Option<Arc<dyn crate::crypto::MessageDecryptor>>,
    /// The owning [`Consumer`]'s deferred batch-member failures, drained before any message.
    deferred_batch_errors: DeferredBatchErrors,
    /// Slab key of the currently-installed waker, if any. `Some` once we've
    /// registered on the per-consumer slab; cleared on cancel / wake.
    slab_key: Option<usize>,
}

impl Drop for ReceiveFut {
    fn drop(&mut self) {
        if let Some(key) = self.slab_key.take() {
            // Cancel the slab registration so a future arrival doesn't wake a
            // dropped task. Idempotent on the proto side.
            self.binding
                .with_locked(|_, conn| conn.cancel_consumer_receive_waker(self.handle, key));
        }
    }
}

impl Future for ReceiveFut {
    type Output = Result<IncomingMessage, ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Loop so that PIP-4 `Discard` can ack the undecryptable message and immediately try
        // the next queued one without bouncing back to the executor — otherwise the caller
        // would need to re-poll just to skip a single dropped message.
        let this = self.get_mut();
        let handle = this.handle;
        loop {
            // ADR-0011/ADR-0086: host-clock snapshot at the engine boundary, taken before the
            // connection mutex (ADR-0038).
            let now = std::time::Instant::now();
            // Lock the connection the consumer rides now; a re-home that slipped in before the
            // lock retries on the new one (issue #935).
            let (shared, generation) = this.binding.snapshot();
            let mut conn = shared.inner.lock();
            if this.binding.moved_since(generation) {
                continue;
            }
            // A batch member that failed after good messages were already in its batch parked
            // its error (`Consumer::park_batch_failure`); it was popped before anything still
            // queued, so its error is delivered before the next message. Read in the same
            // connection-lock section that pops and registers the waker below, so a failure
            // parked meanwhile is either seen here or wakes the slot installed below. A slab
            // slot an earlier poll installed is evicted by `Drop`.
            let deferred = this.deferred_batch_errors.lock().pop_front();
            if let Some(err) = deferred {
                return Poll::Ready(Err(err));
            }
            let max_uncompressed_message_size = conn.consumer_max_uncompressed_message_size(handle);
            let Some(mut msg) = conn.pop_message(handle, now) else {
                // No message ready. First, check whether this consumer handle
                // has reached a GENUINELY-terminal state — a graceful close, a
                // non-supervised `Failed`, a per-handle terminal subscribe
                // failure (issue #302), or the slot being removed. `close()` on
                // a cloned handle flips this synchronously and drains every
                // parked waker BEFORE we install ours; without the pre-check the
                // freshly-installed slab slot would never be woken, parking the
                // receive future forever.
                //
                // CRITICAL (issue #299): we gate on
                // `consumer_handle_is_terminal`, NOT `is_closed()`. A transport
                // drop sets `HandshakeState::Failed` for the WHOLE supervised
                // backoff + redial + re-handshake window, and `reset()` wakes
                // the parked receive wakers WHILE still `Failed`. The old
                // `is_closed()` guard erroneously resolved `Err(Closed)` during
                // that recoverable window; gating on the terminal predicate
                // re-parks instead, so `receive()` transparently resumes once
                // the supervisor reconnects and the rebuild replays
                // `CommandSubscribe`.
                if conn.consumer_handle_is_terminal(handle) || shared.is_no_driver() {
                    if let Some(old_key) = this.slab_key.take() {
                        conn.cancel_consumer_receive_waker(handle, old_key);
                    }
                    return Poll::Ready(Err(terminal_receive_error(&conn, handle)));
                }
                // Install (or refresh) our per-consumer waker slab slot so the
                // state machine wakes us when a new `CommandMessage` arrives.
                // If the consumer has been closed since we last polled,
                // register_consumer_receive_waker returns `None` and we
                // surface the terminal state immediately.
                if let Some(old_key) = this.slab_key.take() {
                    conn.cancel_consumer_receive_waker(handle, old_key);
                }
                if let Some(key) = conn.register_consumer_receive_waker(handle, cx.waker().clone())
                {
                    // Re-check the queue + closed state under the lock so an
                    // arrival OR a close() that landed between the pre-check
                    // above and the slab insert doesn't wake a (now-evicted)
                    // earlier slot — or strand us on a slot that close() has
                    // already drained.
                    if conn.peek_message_payload_size(handle).is_some() {
                        // Cancel our just-installed slot and loop to pop.
                        conn.cancel_consumer_receive_waker(handle, key);
                        continue;
                    }
                    // Same terminal-vs-recoverable distinction as the pre-check
                    // above (issue #299): re-check under the lock so a terminal
                    // close that landed between the pre-check and the slab
                    // insert is still observed, while a recoverable `Failed`
                    // window keeps us parked.
                    if conn.consumer_handle_is_terminal(handle) || shared.is_no_driver() {
                        conn.cancel_consumer_receive_waker(handle, key);
                        return Poll::Ready(Err(ClientError::Closed));
                    }
                    this.slab_key = Some(key);
                    drop(conn);
                    return Poll::Pending;
                }
                // Consumer removed (closed connection). Fall through to the
                // closed-handling path: a follow-up poll will observe the
                // closed event and resolve.
                drop(conn);
                cx.waker().wake_by_ref();
                return Poll::Pending;
            };
            // We popped a message; clear any stale slab registration.
            if let Some(key) = this.slab_key.take() {
                conn.cancel_consumer_receive_waker(handle, key);
            }
            drop(conn);
            // `pop_message` crossed the half-queue threshold inside `maybe_flow`
            // and queued a replenishment `CommandFlow` onto the connection
            // outbound buffer (conn.rs `pop_message`). That buffer is only
            // flushed by the driver task's top-of-loop `poll_transmit`, which
            // runs when the driver is woken. Under sustained one-directional
            // inbound load the wedge is: the broker dispatches exactly its
            // granted window, the last few pops queue the replenishing flow, the
            // buffered inbound runs dry so NO further read-arm wakeup fires, and
            // — without this notify — the queued flow is never flushed. The
            // broker then sits at zero permits and goes quiet forever
            // (availablePermits=0, msgRateOut=0, no close/reconnect). Waking the
            // driver here flushes the flow so replenishment reaches the broker
            // even when the consumer never acks. `drain_messages` /
            // `receive_batch` already do this; the single-message `receive()`
            // success path was the gap (issue #307).
            shared.driver_waker.notify_one();
            // Decrypt FIRST, then decompress. The producer applies the inverse order on send
            // — `compression → encryption` (see `producer::Producer::send` and Java
            // `ProducerImpl.java:986-1003`) — so the wire payload is ciphertext wrapping the
            // compressed bytes. Decompressing first would feed ciphertext into the codec and
            // fail silently (bypassing the PIP-4 `CryptoFailureAction` policy entirely).
            // Step 1 — PIP-4 decryption (outermost wrapper on the wire). The decryption
            // failure policy is per-consumer (PIP-4); we resolve it now — before attempting
            // decrypt — so even the "no decryptor configured" path can honor
            // `Discard` / `Consume` instead of unconditionally failing.
            if !msg.metadata.encryption_keys.is_empty() {
                let action = this
                    .binding
                    .with_locked(|_, conn| conn.consumer_crypto_failure_action(handle));
                let decrypt_result: Result<bytes::Bytes, ClientError> =
                    match this.decryptor.as_ref() {
                        Some(decryptor) => decryptor
                            .decrypt(&msg.payload, &msg.metadata)
                            .map_err(|err| ClientError::Other(format!("decrypt: {err}"))),
                        None => Err(ClientError::Other(
                            "received encrypted message but consumer has no decryptor configured"
                                .to_owned(),
                        )),
                    };
                match decrypt_result {
                    Ok(plaintext) => {
                        msg.payload = plaintext;
                    }
                    Err(err) => match action {
                        magnetar_proto::CryptoFailureAction::Fail => {
                            return Poll::Ready(Err(err));
                        }
                        magnetar_proto::CryptoFailureAction::Discard => {
                            // Ack the undecryptable message so the broker doesn't redeliver it
                            // (the only consumer of this subscription couldn't read it
                            // anyway), then loop to try the next queued message. Mirrors
                            // Java's `ConsumerImpl#decryptPayloadIfNeeded` which calls
                            // `discardMessage(...)` (an explicit ack) when the policy is
                            // `DISCARD`.
                            this.binding.with_locked_then_wake(|conn| {
                                conn.ack_forget(
                                    handle,
                                    magnetar_proto::AckRequest {
                                        message_ids: vec![msg.message_id],
                                        ack_type:
                                            magnetar_proto::pb::command_ack::AckType::Individual,
                                        properties: Vec::new(),
                                        txn_id: None,
                                    },
                                    std::time::Instant::now(),
                                );
                            });
                            continue;
                        }
                        magnetar_proto::CryptoFailureAction::Consume => {
                            // Hand the ciphertext + `encryption_keys` metadata back to the
                            // caller untouched, so they can attempt out-of-band decryption.
                            // We deliberately SKIP decompression — the bytes are still
                            // ciphertext, no codec could interpret them.
                            return Poll::Ready(Ok(msg));
                        }
                    },
                }
            }
            // Step 2 — decompression. Compression was applied first on send, so it lives
            // INSIDE the encryption envelope: after step 1 the payload is compressed
            // plaintext. `uncompressed_size` is mandatory when `compression` is set (per
            // `MessageMetadata` semantics); if it is absent we treat the payload as
            // already-plain bytes.
            if let Some(kind_i32) = msg.metadata.compression {
                let pb_kind =
                    magnetar_proto::pb::CompressionType::try_from(kind_i32).map_err(|_| {
                        ClientError::Other(format!(
                            "unknown compression code {kind_i32} on inbound message"
                        ))
                    })?;
                let kind = crate::compress::kind_from_pb(pb_kind);
                if kind != magnetar_proto::types::CompressionKind::None {
                    let expected_size = msg
                        .metadata
                        .uncompressed_size
                        .map_or(msg.payload.len(), |s| s as usize);
                    let plain = crate::compress::decompress_with_limit(
                        kind,
                        &msg.payload,
                        expected_size,
                        max_uncompressed_message_size,
                    )
                    .map_err(|err| ClientError::Other(format!("decompress: {err}")))?;
                    msg.payload = plain;
                }
            }
            return Poll::Ready(Ok(msg));
        }
    }
}

/// Raw receive used only by the scalable aggregate. Payload transformation is
/// deliberately deferred until the aggregate has reserved its complete
/// workspace in `StreamConsumerModel`.
#[cfg(feature = "scalable-topics")]
#[derive(Debug)]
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
        let now = std::time::Instant::now();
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

/// Future returned by [`Consumer::next_active_change`] (issue #348).
///
/// Parks on the per-consumer active-change waker slab exposed by
/// [`magnetar_proto::Connection::register_consumer_active_change_waker`]. On
/// drop, the future evicts its slot via
/// [`magnetar_proto::Connection::cancel_consumer_active_change_waker`] so
/// cancelled waits don't leak entries until the next transition. 1:1 mirror
/// of [`ReceiveFut`], minus the PIP-4 decrypt loop (an active-change
/// transition has no payload to post-process).
#[derive(Debug)]
pub struct ActiveChangeFut {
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
        // #299): gate on `consumer_handle_is_terminal`, not `is_closed()`, so
        // a recoverable supervised `Failed` window re-parks instead of
        // erroring.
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

struct RequestFut {
    shared: Arc<ConnectionShared>,
    request_id: magnetar_proto::RequestId,
}

impl Future for RequestFut {
    type Output = OpOutcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut conn = self.shared.inner.lock();
        let key = PendingOpKey::Request(self.request_id);
        if let Some(outcome) = conn.take_outcome(key) {
            drop(conn);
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
    /// none. A seek is left to its [`SeekAbandonGuard`]. See
    /// [`magnetar_proto::Connection::abandon_request_waiter`] and the matching docstring on
    /// [`crate::client::RequestFut::drop`] for the rationale and the lookup multi-agent review
    /// MEDIUM-4 finding.
    fn drop(&mut self) {
        self.shared
            .inner
            .lock()
            .abandon_request_waiter(self.request_id);
    }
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
struct SeekAbandonGuard {
    shared: Arc<ConnectionShared>,
    handle: ConsumerHandle,
    request_id: magnetar_proto::RequestId,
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

/// Compare two message ids lexicographically by `(ledger_id, entry_id, partition, batch_index)`.
/// Returns `true` iff `lhs` is strictly greater than `rhs` (i.e. is from a later position in the
/// log). Matches Java's `MessageId#compareTo` semantics.
fn message_id_greater(lhs: &MessageId, rhs: &MessageId) -> bool {
    (lhs.ledger_id, lhs.entry_id, lhs.partition, lhs.batch_index)
        > (rhs.ledger_id, rhs.entry_id, rhs.partition, rhs.batch_index)
}

/// The error a receive-side future resolves once the consumer is terminal (issue #935): the
/// typed broker failure when one was recorded, otherwise `Closed` (a user close or a
/// connection gone for good).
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
    use std::task::{Context, Poll};
    use std::time::Instant;

    use bytes::BytesMut;
    use magnetar_proto::consumer::ConsumerCloseCompletion;
    use magnetar_proto::{
        ConnectionConfig, SubscribeRequest, decode_one, encode_command, encode_payload, pb,
    };

    use super::{Consumer, ConsumerCloseFut, ConsumerUnsubscribeFut};
    use crate::ConnectionShared;
    use crate::error::ClientError;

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
        Consumer::apply_property_overrides(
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

    const XOR_KEY: u8 = 0x5A;

    /// Build a `CommandMessage` whose metadata carries PIP-4 `encryption_keys`
    /// (and an XOR-ciphertext body). Mirrors what the producer-side
    /// `XorEncryptor` stamps. 1:1 with the moonpool consumer test helper.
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

    /// Feed an encrypted message into a freshly-subscribed consumer.
    /// Returns the live `(shared, handle, slot)` so the caller can build a
    /// `Consumer` with whatever decryptor / failure-action it wants.
    fn subscribe_with_encrypted_message(
        action: pb::command_subscribe::SubType,
        crypto_failure_action: magnetar_proto::CryptoFailureAction,
        plaintext: &[u8],
    ) -> (
        std::sync::Arc<ConnectionShared>,
        magnetar_proto::ConsumerHandle,
        std::sync::Arc<magnetar_proto::ConsumerSlot>,
    ) {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto".to_owned(),
                subscription: "s".to_owned(),
                sub_type: action,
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
        let slot = consumer_slot_for(&shared, handle);
        (shared, handle, slot)
    }

    /// Happy path: a decryptor that reverses the XOR ciphertext yields the
    /// original plaintext. 1:1 with the moonpool
    /// `receive_decrypts_encrypted_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_decrypts_encrypted_message() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            pb::command_subscribe::SubType::Exclusive,
            magnetar_proto::CryptoFailureAction::Fail,
            b"top-secret",
        );
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(XorDecryptor)),
        );
        let msg = consumer.receive().await.expect("decrypted receive");
        assert_eq!(msg.payload.as_ref(), b"top-secret");
    }

    /// `CryptoFailureAction::Fail`: a failing decryptor surfaces the error.
    /// 1:1 with the moonpool `receive_crypto_failure_fail_surfaces_error`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_crypto_failure_fail_surfaces_error() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            pb::command_subscribe::SubType::Exclusive,
            magnetar_proto::CryptoFailureAction::Fail,
            b"opaque",
        );
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(AlwaysFailDecryptor)),
        );
        let res = consumer.receive().await;
        assert!(
            matches!(res, Err(ClientError::Other(_))),
            "Fail policy must surface a decrypt error, got {res:?}"
        );
    }

    /// `CryptoFailureAction::Consume`: the ciphertext + encryption metadata are
    /// handed back as-is. 1:1 with the moonpool
    /// `receive_crypto_failure_consume_returns_ciphertext`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_crypto_failure_consume_returns_ciphertext() {
        let plaintext = b"distinctive-payload";
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            pb::command_subscribe::SubType::Exclusive,
            magnetar_proto::CryptoFailureAction::Consume,
            plaintext,
        );
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(AlwaysFailDecryptor)),
        );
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
    /// moonpool `receive_crypto_failure_discard_skips_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_crypto_failure_discard_skips_message() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            pb::command_subscribe::SubType::Exclusive,
            magnetar_proto::CryptoFailureAction::Discard,
            b"undecryptable",
        );
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(AlwaysFailDecryptor)),
        );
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
    /// 1:1 with the moonpool `receive_encrypted_without_decryptor_fails`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_encrypted_without_decryptor_fails() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            pb::command_subscribe::SubType::Exclusive,
            magnetar_proto::CryptoFailureAction::Fail,
            b"secret",
        );
        let consumer = Consumer::assemble(shared, handle, slot, None);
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
    /// the moonpool `consumer_clone_preserves_decryptor`.
    #[tokio::test(flavor = "current_thread")]
    async fn consumer_clone_preserves_decryptor() {
        let (shared, handle, slot) = subscribe_with_encrypted_message(
            pb::command_subscribe::SubType::Exclusive,
            magnetar_proto::CryptoFailureAction::Fail,
            b"clone-secret",
        );
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(XorDecryptor)),
        );
        let clone = consumer.clone();
        assert!(
            Arc::ptr_eq(&consumer.close_guard, &clone.close_guard),
            "clones must share one last-clone close guard"
        );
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);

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

    fn handshake_complete_shared() -> std::sync::Arc<ConnectionShared> {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        shared
    }

    #[test]
    fn dropped_ack_before_or_after_poll_leaves_no_outcome() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest::default());
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
        let id = magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 1,
            partition: -1,
            batch_index: -1,
            batch_size: -1,
        };
        for polled in [false, true] {
            let rid =
                magnetar_proto::RequestId(shared.inner.lock().peek_next_request_id_for_test());
            let mut future = Box::pin(consumer.ack(id));
            if polled {
                let mut cx = Context::from_waker(std::task::Waker::noop());
                assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
            }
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
        let make_consumer = |suffix: &str| {
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/{suffix}"),
                subscription: suffix.to_owned(),
                ..Default::default()
            });
            let slot = consumer_slot_for(&shared, handle);
            let _ = shared.inner.lock().poll_transmit();
            Consumer::assemble(shared.clone(), handle, slot, None)
        };
        let waker = std::task::Waker::noop();
        let mut context = Context::from_waker(waker);

        let consumer = make_consumer("close-success");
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

        let consumer = make_consumer("close-error");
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
        consumer.force_close_best_effort();
        consumer.force_close_best_effort();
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

        let consumer = make_consumer("close-terminal");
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
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingWake(AtomicUsize);
        impl std::task::Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        for terminal in [false, true] {
            let shared = handshake_complete_shared();
            let handle = shared.inner.lock().subscribe(SubscribeRequest {
                topic: format!("persistent://public/default/public-unsubscribe-loss-{terminal}"),
                subscription: "public-unsubscribe-loss".to_owned(),
                ..Default::default()
            });
            let slot = consumer_slot_for(&shared, handle);
            let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
            let _ = shared.inner.lock().poll_transmit();
            let request_id = shared.inner.lock().peek_next_request_id_for_test();
            let first_wake = Arc::new(CountingWake(AtomicUsize::new(0)));
            let second_wake = Arc::new(CountingWake(AtomicUsize::new(0)));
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
            let slot = consumer_slot_for(&shared, handle);
            let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
            let slot = consumer_slot_for(&shared, handle);
            let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
        Consumer,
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
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
    async fn receive_payloads(consumer: &Consumer, count: usize) -> Vec<String> {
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

    /// Capture the per-slot Arc for a `handle` known to be in the registry.
    fn consumer_slot_for(
        shared: &std::sync::Arc<ConnectionShared>,
        handle: magnetar_proto::ConsumerHandle,
    ) -> std::sync::Arc<magnetar_proto::ConsumerSlot> {
        shared
            .inner
            .lock()
            .consumer(handle)
            .cloned()
            .expect("test consumer slot must exist")
    }

    fn established_consumer_with_failed_retry(
        shared: &std::sync::Arc<ConnectionShared>,
        topic: &str,
    ) -> (
        magnetar_proto::ConsumerHandle,
        std::sync::Arc<magnetar_proto::ConsumerSlot>,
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
        encode_command(&mut frame, &success).expect("encode initial subscribe success");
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
        encode_command(&mut frame, &transient_error).expect("encode transient error");
        conn.handle_bytes(Instant::now(), &frame)
            .expect("schedule established retry");
        assert!(conn.consumer_subscribe_retry_is_current(handle, failed_request_id));
        let _ = conn.poll_transmit();
        (handle, slot, failed_request_id)
    }

    /// Placeholder slot for tests that intentionally hold an unknown handle.
    fn stub_consumer_slot_for_test(
        handle: magnetar_proto::ConsumerHandle,
    ) -> std::sync::Arc<magnetar_proto::ConsumerSlot> {
        magnetar_proto::ConsumerSlot::new(
            magnetar_proto::ConsumerIdentity {
                handle,
                topic: String::new(),
                subscription: String::new(),
            },
            magnetar_proto::consumer::ConsumerState::new(handle, String::new(), String::new(), 0),
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drain_messages_with_zero_returns_empty_vec() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/drain-zero".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
        assert!(
            consumer.drain_messages(0).is_empty(),
            "max=0 must short-circuit to an empty vec"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drain_messages_with_unknown_handle_returns_empty() {
        // Even when the underlying handle is unknown to the sans-io layer (e.g. closed
        // consumer), `drain_messages` returns an empty `Vec` rather than panicking.
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let bogus_handle = magnetar_proto::ConsumerHandle(9999);
        let consumer = Consumer::assemble(
            shared,
            bogus_handle,
            stub_consumer_slot_for_test(bogus_handle),
            None,
        );
        assert!(consumer.drain_messages(10).is_empty());
    }

    fn get_schema_response_bytes(request_id: u64, schema: Option<pb::Schema>) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::GetSchemaResponse as i32,
            get_schema_response: Some(pb::CommandGetSchemaResponse {
                request_id,
                schema,
                schema_version: Some(bytes::Bytes::from_static(b"v1")),
                error_code: None,
                error_message: None,
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &cmd).expect("encode CommandGetSchemaResponse");
        buf
    }

    fn get_schema_error_bytes(request_id: u64, code: i32, message: &str) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::GetSchemaResponse as i32,
            get_schema_response: Some(pb::CommandGetSchemaResponse {
                request_id,
                schema: None,
                schema_version: None,
                error_code: Some(code),
                error_message: Some(message.to_owned()),
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &cmd).expect("encode CommandGetSchemaResponse error");
        buf
    }

    #[tokio::test(flavor = "current_thread")]
    async fn consumer_get_schema_round_trip_resolves_with_cached_schema() {
        // End-to-end: Consumer::get_schema issues a CommandGetSchema, the broker replies with a
        // CommandGetSchemaResponse, and the future resolves with the broker-resolved pb::Schema.
        // Mirrors the PIP-87 runtime path used by AutoConsumeSchema's on-first-receive lookup.
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/auto-schema-ok".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );

        let request_id = shared.inner.lock().peek_next_request_id_for_test();
        let response_schema = pb::Schema {
            name: "persistent://public/default/auto-schema-ok-schema".to_owned(),
            schema_data: bytes::Bytes::from_static(
                b"{\"type\":\"record\",\"name\":\"X\",\"fields\":[]}",
            ),
            r#type: pb::schema::Type::Avro as i32,
            properties: Vec::new(),
        };

        // Spawn a task that injects the broker response once the request has been registered.
        let injector_shared = shared.clone();
        let injector_schema = response_schema.clone();
        let injector = tokio::spawn(async move {
            // Yield until the get_schema future has registered the pending request — then feed
            // the response back through `handle_bytes`. Bounded retries so we don't spin forever
            // if the wiring breaks.
            for _ in 0..32 {
                tokio::task::yield_now().await;
                let has_pending = injector_shared
                    .inner
                    .lock()
                    .has_pending_request_for_test(magnetar_proto::RequestId(request_id));
                if has_pending {
                    let frame = get_schema_response_bytes(request_id, Some(injector_schema));
                    injector_shared
                        .inner
                        .lock()
                        .handle_bytes(Instant::now(), &frame)
                        .expect("handle CommandGetSchemaResponse");
                    return;
                }
            }
            panic!("pending get_schema request was never registered");
        });

        let resolved = consumer
            .get_schema(None)
            .await
            .expect("get_schema resolves with broker reply");
        injector.await.expect("injector task completes");

        assert_eq!(resolved.name, response_schema.name);
        assert_eq!(resolved.schema_data, response_schema.schema_data);
        assert_eq!(resolved.r#type, response_schema.r#type);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn consumer_get_schema_surfaces_broker_error() {
        // Error path: broker returns CommandGetSchemaResponse with error_code set —
        // Consumer::get_schema surfaces a ClientError::Broker carrying both code and message.
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/auto-schema-missing".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );

        let request_id = shared.inner.lock().peek_next_request_id_for_test();
        let injector_shared = shared.clone();
        let injector = tokio::spawn(async move {
            for _ in 0..32 {
                tokio::task::yield_now().await;
                let has_pending = injector_shared
                    .inner
                    .lock()
                    .has_pending_request_for_test(magnetar_proto::RequestId(request_id));
                if has_pending {
                    let frame = get_schema_error_bytes(request_id, 13, "TopicNotFound");
                    injector_shared
                        .inner
                        .lock()
                        .handle_bytes(Instant::now(), &frame)
                        .expect("handle CommandGetSchemaResponse error");
                    return;
                }
            }
            panic!("pending get_schema request was never registered");
        });

        let err = consumer
            .get_schema(None)
            .await
            .expect_err("get_schema must surface broker error");
        injector.await.expect("injector task completes");
        match err {
            crate::error::ClientError::Broker { code, message } => {
                assert_eq!(
                    code, 13,
                    "code propagates from CommandGetSchemaResponse.error_code"
                );
                assert_eq!(
                    message, "TopicNotFound",
                    "message propagates from CommandGetSchemaResponse.error_message"
                );
            }
            other => panic!("expected ClientError::Broker, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn drain_messages_respects_the_cap_when_messages_are_in_flight() {
        // Pump CommandMessage frames through `handle_bytes` to materialise per-consumer
        // delivery state, then assert the drain never exceeds the requested cap. Even if
        // the burst-emit shape of `handle_bytes` routes the message bytes through the
        // events queue (current scaffolding behavior, see conn.rs:825-833), the
        // cardinality invariant `len <= max` must hold — that's the safety guarantee
        // callers rely on.
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/drain-cap".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        {
            let mut conn = shared.inner.lock();
            for i in 0..5_u64 {
                let bytes = command_message_bytes(handle.0, 100 + i, format!("m{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &bytes)
                    .expect("handle CommandMessage");
            }
        }

        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);

        for cap in [0_usize, 1, 3, 100] {
            let drained = consumer.drain_messages(cap);
            assert!(
                drained.len() <= cap,
                "drain_messages({cap}) returned {} items, exceeds the cap",
                drained.len()
            );
        }
    }

    // ── per-consumer waker slab ───────────────────────────────────────────

    /// Two concurrent `receive()` futures on the same consumer must both
    /// resolve when two messages arrive — neither's waker may be clobbered
    /// by the other's registration. Pre-slab implementation, this hung
    /// indefinitely because the single `Option<Waker>` field on
    /// `ConsumerState` was overwritten by the second poll.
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );

        // Spawn two parallel receive tasks before any message arrives so
        // both park on the slab.
        let c1 = consumer.clone();
        let c2 = consumer.clone();
        let t1 = tokio::spawn(async move { c1.receive().await });
        let t2 = tokio::spawn(async move { c2.receive().await });
        // Yield so the spawned tasks actually poll and register on the slab.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // Slab should hold both registrations now.
        {
            let conn = shared.inner.lock();
            let slot = conn.consumer(handle).expect("consumer still alive");
            assert_eq!(
                slot.state.lock().receive_wakers.len(),
                2,
                "both in-flight receives must be parked on the slab",
            );
        }

        // Deliver two messages; both receives must resolve.
        {
            let mut conn = shared.inner.lock();
            for i in 0..2 {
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
    /// so a later arrival doesn't wake a dead task and leak the entry.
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );

        let c1 = consumer.clone();
        let task = tokio::spawn(async move { c1.receive().await });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // Slab must have exactly one registration now.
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

        // Cancel the receive; the Drop impl must evict the slab slot.
        task.abort();
        let _ = task.await; // wait for the cancel to actually run Drop
        // Give the runtime a tick to settle.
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

    /// `ack_grouped` is fire-and-forget; with no `ack_group_time` tracker
    /// configured the proto layer falls back to a synchronous immediate
    /// `CommandAck`. Calling it on a fresh consumer must NOT panic and
    /// MUST leave the consumer registered. ADR-0024 1:1 mirror.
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
        consumer.ack_grouped(magnetar_proto::MessageId {
            ledger_id: 1,
            entry_id: 0,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        });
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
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
        assert!(res.is_err(), "expected pending future (no driver)");
        assert!(!consumer.is_closed());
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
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
    // The block below mirrors `crates/magnetar-runtime-moonpool/src/consumer.rs`
    // 1:1 per ADR-0024 §strict test-count parity.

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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
        assert_eq!(consumer.available_in_queue(), 0);

        {
            let mut conn = shared.inner.lock();
            for i in 0..3_u64 {
                let bytes = command_message_bytes(handle.0, 300 + i, format!("q{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &bytes)
                    .expect("handle CommandMessage");
            }
        }
        let depth = consumer.available_in_queue();
        assert!(depth <= 3, "queue depth must not exceed delivered count");

        let bogus = magnetar_proto::ConsumerHandle(9999);
        let closed = Consumer::assemble(shared, bogus, stub_consumer_slot_for_test(bogus), None);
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
        // Right after subscribe, before the initial flow is granted, the
        // counter is zero.
        assert_eq!(consumer.available_permits(), 0);
        // Granting the initial flow bumps the counter to receiver_queue_size.
        {
            let mut conn = shared.inner.lock();
            let _ = conn.initial_flow(handle, Instant::now());
        }
        assert_eq!(consumer.available_permits(), 64);

        let bogus = magnetar_proto::ConsumerHandle(9999);
        let closed = Consumer::assemble(shared, bogus, stub_consumer_slot_for_test(bogus), None);
        assert_eq!(closed.available_permits(), 0);
    }

    /// Issue #414: `Consumer::resubscribe()` is the caller-driven recovery for a
    /// consumer whose broker-side dispatch has gone silent. Since ADR-0108 it
    /// re-attaches THIS consumer id in two phases on the live socket —
    /// `CommandCloseConsumer` first, then on its `Success` the permit-mirror
    /// zeroing and a fresh `CommandSubscribe` whose own `Success` releases the
    /// deferred grant — and it refuses, without touching anything, a consumer
    /// that is not eligible.
    /// Mirrors the moonpool engine test 1:1 (ADR-0024).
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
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
        let bogus = magnetar_proto::ConsumerHandle(9999);
        let orphan = Consumer::assemble(shared, bogus, stub_consumer_slot_for_test(bogus), None);
        assert!(
            orphan.resubscribe().is_err(),
            "an unknown consumer must be refused"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn auto_receiver_queue_policy_grows_target_under_starvation() {
        // Issue #301: an `Auto`-policy consumer driven through the tokio engine's
        // proto connection grows its receiver-queue target when the broker
        // drains every permit (starvation), and the grown target rides an
        // incremental flow. Mirrors the moonpool engine test 1:1 (ADR-0024).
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
                "starvation doubles the Auto target on the tokio engine"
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
        assert!(
            !consumer.has_received_any_message(),
            "fresh consumer must report no messages received",
        );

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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
        assert!(!consumer.is_paused(), "default state is unpaused");
        consumer.pause();
        assert!(consumer.is_paused(), "after pause()");
        consumer.resume();
        assert!(!consumer.is_paused(), "after resume()");

        let bogus = magnetar_proto::ConsumerHandle(9999);
        let closed = Consumer::assemble(shared, bogus, stub_consumer_slot_for_test(bogus), None);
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
        assert!(
            !consumer.has_reached_end_of_topic(),
            "default state is not end-of-topic",
        );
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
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
        {
            let mut conn = shared.inner.lock();
            let bytes = command_message_bytes(handle.0, 500, b"now");
            conn.handle_bytes(Instant::now(), &bytes)
                .expect("handle CommandMessage");
        }
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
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
        {
            let mut conn = shared.inner.lock();
            for i in 0..5_u64 {
                let bytes = command_message_bytes(handle.0, 600 + i, format!("b{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &bytes)
                    .expect("handle CommandMessage");
            }
        }
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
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

    /// Build an encrypted `CommandMessage` whose `encryption_keys[0].key` carries a custom
    /// key name. Lets a test mark individual messages as decryptable vs. undecryptable for a
    /// key-aware decryptor (see [`SelectiveDecryptor`]). 1:1 with the moonpool helper.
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
    /// can exercise the `Discard` skip path in [`Consumer::receive_batch_with_bytes_cap`]. 1:1
    /// with the moonpool helper.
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

    /// Regression mirror for the moonpool batch-receive ciphertext leak: `receive_batch` must
    /// decrypt EVERY message in the batch, not just the first. 1:1 with the moonpool
    /// `receive_batch_decrypts_every_message`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_decrypts_every_message() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action: magnetar_proto::CryptoFailureAction::Fail,
                ..Default::default()
            })
        };
        {
            let mut conn = shared.inner.lock();
            for i in 0..3_u64 {
                let frame =
                    encrypted_message_bytes(handle.0, i, format!("batch-secret-{i}").as_bytes());
                conn.handle_bytes(Instant::now(), &frame)
                    .expect("handle encrypted CommandMessage");
            }
        }
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(XorDecryptor)),
        );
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
    /// it are delivered as plaintext. 1:1 with the moonpool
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
        {
            let mut conn = shared.inner.lock();
            // entry 0: decryptable, entry 1: undecryptable (bad key → Discard), entry 2:
            // decryptable. The middle message must be skipped.
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(handle.0, 0, "xor-test", b"keep-0"),
            )
            .expect("handle msg 0");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(handle.0, 1, "bad-key", b"drop-1"),
            )
            .expect("handle msg 1");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(handle.0, 2, "xor-test", b"keep-2"),
            )
            .expect("handle msg 2");
        }
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(SelectiveDecryptor)),
        );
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
    /// shown, acked or nacked). 1:1 with the moonpool test of the same name.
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
        {
            let mut conn = shared.inner.lock();
            // entry 0 (via `receive()`) and entry 1 (popped inside the batch loop) decrypt;
            // entry 2 is refused by the decryptor and fails the batch under `Fail`.
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(handle.0, 0, "xor-test", b"keep-0"),
            )
            .expect("handle msg 0");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(handle.0, 1, "xor-test", b"keep-1"),
            )
            .expect("handle msg 1");
            conn.handle_bytes(
                Instant::now(),
                &encrypted_message_bytes_with_key(handle.0, 2, "bad-key", b"poison-2"),
            )
            .expect("handle msg 2");
        }
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(SelectiveDecryptor)),
        );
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
    /// after `keep-3`. 1:1 with the moonpool test of the same name.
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
                    &encrypted_message_bytes_with_key(handle.0, entry, key, payload),
                )
                .expect("handle CommandMessage");
            }
        }
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(SelectiveDecryptor)),
        );
        let payloads = |batch: &[magnetar_proto::IncomingMessage]| -> Vec<Vec<u8>> {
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
    /// receive's next poll returns the failure exactly once. 1:1 with the moonpool test of the
    /// same name.
    #[tokio::test(flavor = "current_thread")]
    async fn parked_batch_failure_wakes_a_parked_receive_and_is_returned_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingWake(AtomicUsize);
        impl std::task::Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-batch-fail-wake".to_owned(),
                subscription: "s".to_owned(),
                ..Default::default()
            })
        };
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
        let wake = Arc::new(CountingWake(AtomicUsize::new(0)));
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
    /// nothing else sends the flow. 1:1 with the moonpool test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn resume_releases_the_flow_owed_to_a_receive_parked_during_the_pause() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingWake(AtomicUsize);
        impl std::task::Wake for CountingWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);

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
        let wake = Arc::new(CountingWake(AtomicUsize::new(0)));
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
        let zero_msgs = consumer
            .receive_batch_with_bytes_cap(0, 1024, std::time::Duration::from_mins(1))
            .await
            .expect("ok");
        assert!(zero_msgs.is_empty());
        let zero_bytes = consumer
            .receive_batch_with_bytes_cap(10, 0, std::time::Duration::from_mins(1))
            .await
            .expect("ok");
        assert!(zero_bytes.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_force_true_round_trips_command_success() {
        // `unsubscribe(true)` issues `CommandUnsubscribe { force: true }`
        // and resolves on `CommandSuccess`. Mirrors
        // `magnetar-runtime-moonpool` 1:1 (ADR-0024).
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
            let consumer = Consumer::assemble(
                shared.clone(),
                handle,
                consumer_slot_for(&shared, handle),
                None,
            );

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
                        encode_command(&mut buf, &cmd).expect("encode CommandSuccess");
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
            encode_command(&mut frame, &success).expect("encode initial subscribe success");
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
            encode_command(&mut frame, &transient_error).expect("encode transient error");
            conn.handle_bytes(Instant::now(), &frame)
                .expect("schedule established retry");
            assert!(conn.consumer_subscribe_retry_is_current(handle, failed_request_id));
            let _ = conn.poll_transmit();
            (handle, slot, failed_request_id)
        };
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);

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
                        encode_command(&mut frame, &success).expect("encode unsubscribe success");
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
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);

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
                        encode_command(&mut frame, &error).expect("encode unsubscribe error");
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
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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
        encode_command(&mut frame, &error).expect("encode unsubscribe error");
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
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
        encode_command(&mut frame, &error).expect("encode unsubscribe error");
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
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
        // Mirror of the moonpool engine's identically-named test
        // (ADR-0024). DLQ is empty → helper returns 0 without invoking
        // `Producer::send`.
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
        let consumer = Consumer::assemble(
            shared.clone(),
            consumer_handle,
            consumer_slot_for(&shared, consumer_handle),
            None,
        );
        let producer_slot = shared
            .inner
            .lock()
            .producer(producer_handle)
            .cloned()
            .expect("producer slot must exist");
        let producer = Producer::assemble(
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
    fn open_dead_letter_fixture(dead_letters: u64) -> (Consumer, crate::producer::Producer) {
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
        let consumer = Consumer::assemble(
            shared.clone(),
            consumer_handle,
            consumer_slot_for(&shared, consumer_handle),
            None,
        );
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
    /// owed (the failed one too, if the fix re-buffers it). 1:1 with the
    /// moonpool test of the same name.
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
    /// moonpool test of the same name.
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
    /// so all three are still owed. 1:1 with the moonpool test of the same name.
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
    /// would receive every message twice. 1:1 with the moonpool test of the same name.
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
        // Mirror of the moonpool engine's identically-named test
        // (ADR-0024). Drives `reconsume_later` against a producer wired
        // into the same shared state; the helper queues the retry-letter
        // publish into the outbox (verified non-empty after one poll
        // cycle).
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
        let consumer = Consumer::assemble(
            shared.clone(),
            consumer_handle,
            consumer_slot_for(&shared, consumer_handle),
            None,
        );
        let producer_slot = shared
            .inner
            .lock()
            .producer(producer_handle)
            .cloned()
            .expect("producer slot must exist");
        let producer = Producer::assemble(
            shared.clone(),
            producer_handle,
            producer_slot,
            magnetar_proto::types::CompressionKind::None,
            None,
        );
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

        let pending_publish_bytes = {
            let mut conn = shared.inner.lock();
            conn.poll_transmit().len()
        };
        assert!(
            pending_publish_bytes > 0,
            "reconsume_later must have queued the retry publish",
        );
    }

    /// Regression for the decompress-vs-decrypt ordering bug: the producer
    /// applies `compression → encryption` on send, so the wire payload is
    /// ciphertext-of-compressed-data. The consumer MUST decrypt FIRST and
    /// decompress SECOND. The legacy "decompress first" order would feed
    /// ciphertext into the codec and silently bypass `CryptoFailureAction`.
    ///
    /// This test pins the corrected order by building a wire frame the same
    /// way the producer would: zstd-compress the plaintext, then XOR-encrypt
    /// the result; stamp both `metadata.compression` + `encryption_keys`.
    /// A consumer with the matching XOR decryptor must deliver the original
    /// plaintext.
    ///
    /// The Moonpool runtime mirrors this inbound path even though its producer
    /// still refuses compressed sends: broker-authored compressed deliveries
    /// are valid independently of producer support.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_decrypts_then_decompresses_compressed_encrypted_payload() {
        use magnetar_proto::types::CompressionKind;

        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.subscribe(SubscribeRequest {
                topic: "persistent://public/default/crypto-compress-order".to_owned(),
                subscription: "s".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                crypto_failure_action: magnetar_proto::CryptoFailureAction::Fail,
                ..Default::default()
            })
        };
        let plaintext: Vec<u8> = b"the-quick-brown-fox-jumps-over-the-lazy-dog-".repeat(8);
        // Mimic producer: compression → encryption.
        let compressed =
            crate::compress::compress(CompressionKind::Zstd, &plaintext).expect("zstd compress");
        let ciphertext: Vec<u8> = compressed.iter().map(|b| b ^ XOR_KEY).collect();

        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Message as i32,
            message: Some(pb::CommandMessage {
                consumer_id: handle.0,
                message_id: pb::MessageIdData {
                    ledger_id: 1,
                    entry_id: 0,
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
            sequence_id: 0,
            publish_time: 1_700_000_000,
            compression: Some(pb::CompressionType::Zstd as i32),
            uncompressed_size: Some(plaintext.len() as u32),
            encryption_keys: vec![pb::EncryptionKeys {
                key: "xor-test".to_owned(),
                value: bytes::Bytes::from_static(b"k"),
                metadata: Vec::new(),
            }],
            encryption_algo: Some("XOR-TEST".to_owned()),
            encryption_param: Some(bytes::Bytes::from_static(b"iv")),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_payload(&mut buf, &cmd, &meta, &ciphertext)
            .expect("encode compressed+encrypted CommandMessage");
        {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &buf)
                .expect("handle compressed+encrypted CommandMessage");
        }

        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(
            shared,
            handle,
            slot,
            Some(std::sync::Arc::new(XorDecryptor)),
        );
        let msg = consumer
            .receive()
            .await
            .expect("decrypt-then-decompress must yield the original plaintext");
        assert_eq!(
            msg.payload.as_ref(),
            plaintext.as_slice(),
            "consumer must decrypt first (ciphertext → compressed plaintext) THEN \
             decompress (compressed plaintext → user plaintext); legacy reverse \
             order would have failed at decompress on raw ciphertext"
        );

        let mut uncompressed = magnetar_proto::IncomingMessage {
            message_id: magnetar_proto::MessageId::EARLIEST,
            metadata: Arc::new(pb::MessageMetadata {
                compression: Some(pb::CompressionType::None as i32),
                ..Default::default()
            }),
            single_metadata: None,
            payload: bytes::Bytes::from_static(b"plain"),
            redelivery_count: 0,
            broker_entry_metadata: None,
            arrived_at: Instant::now(),
        };
        assert!(matches!(
            super::post_process_message(
                &mut uncompressed,
                None,
                magnetar_proto::CryptoFailureAction::Fail,
                magnetar_proto::MAX_FRAME_SIZE,
            ),
            super::PostProcessOutcome::Deliver
        ));
        assert_eq!(uncompressed.payload.as_ref(), b"plain");
    }

    /// Subscribe a consumer on a handshaken connection and feed it one inbound entry carrying
    /// `metadata` over `body`. Returns the assembled tokio `Consumer`.
    fn consumer_fed_with(topic: &str, metadata: &pb::MessageMetadata, body: &[u8]) -> Consumer {
        consumer_fed_with_limit(topic, metadata, body, magnetar_proto::MAX_FRAME_SIZE)
    }

    fn consumer_fed_with_limit(
        topic: &str,
        metadata: &pb::MessageMetadata,
        body: &[u8],
        max_uncompressed_message_size: usize,
    ) -> Consumer {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest {
            topic: topic.to_owned(),
            subscription: "s".to_owned(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            max_uncompressed_message_size,
            ..Default::default()
        });
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Message as i32,
            message: Some(pb::CommandMessage {
                consumer_id: handle.0,
                message_id: pb::MessageIdData {
                    ledger_id: 1,
                    entry_id: 0,
                    ..Default::default()
                },
                redelivery_count: Some(0),
                ack_set: Vec::new(),
                consumer_epoch: None,
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_payload(&mut buf, &cmd, metadata, body).expect("encode inbound entry");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &buf)
            .expect("handle inbound entry");
        let slot = consumer_slot_for(&shared, handle);
        Consumer::assemble(shared, handle, slot, None)
    }

    fn feed_compressed_message(
        consumer: &Consumer,
        entry_id: u64,
        metadata: &pb::MessageMetadata,
        body: &[u8],
    ) {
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
                ack_set: Vec::new(),
                consumer_epoch: None,
            }),
            ..Default::default()
        };
        let mut frame = BytesMut::new();
        encode_payload(&mut frame, &cmd, metadata, body).expect("encode compressed message");
        consumer
            .binding
            .current()
            .inner
            .lock()
            .handle_bytes(Instant::now(), &frame)
            .expect("handle compressed message");
    }

    /// Issue #860 / ADR-0112: a NON-batched compressed message is still decompressed after the
    /// pop, exactly as before — only batched entries moved into `ConsumerState::deliver`.
    /// Both runtimes use the shared bounded decompression kernel after popping an unbatched
    /// entry; batched entries are expanded by `ConsumerState::deliver`.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_decompresses_an_unbatched_compressed_message() {
        use magnetar_proto::types::CompressionKind;

        let plaintext = b"unbatched-compressed|".repeat(16);
        let body = crate::compress::compress(CompressionKind::Snappy, &plaintext).expect("snappy");
        let consumer = consumer_fed_with(
            "persistent://public/default/unbatched-860",
            &pb::MessageMetadata {
                producer_name: "java".to_owned(),
                compression: Some(pb::CompressionType::Snappy as i32),
                uncompressed_size: Some(plaintext.len() as u32),
                ..Default::default()
            },
            &body,
        );
        let msg = consumer.receive().await.expect("decompressed receive");
        assert_eq!(msg.payload.as_ref(), plaintext.as_slice());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn consumer_limit_is_per_slot_and_applies_to_receive_batch() {
        use magnetar_proto::types::CompressionKind;

        let plaintext = vec![0x5a; magnetar_proto::MAX_FRAME_SIZE + 1];
        let encoded = crate::compress::compress(CompressionKind::Zstd, &plaintext).expect("zstd");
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
                sub_type: pb::command_subscribe::SubType::Exclusive,
                max_uncompressed_message_size: limit,
                ..Default::default()
            });
            let slot = consumer_slot_for(&shared, handle);
            Consumer::assemble(shared.clone(), handle, slot, None)
        };
        let default = make(
            "persistent://public/default/default-limit",
            magnetar_proto::MAX_FRAME_SIZE,
        );
        let configured = make(
            "persistent://public/default/configured-limit",
            8 * 1024 * 1024,
        );
        feed_compressed_message(&default, 0, &metadata, &encoded);
        feed_compressed_message(&configured, 0, &metadata, &encoded);
        feed_compressed_message(&configured, 1, &metadata, &encoded);

        let error = default
            .receive()
            .await
            .expect_err("default limit rejects the payload");
        assert!(
            error
                .to_string()
                .contains("configured decompression ceiling")
        );
        let messages = configured
            .receive_batch_with_bytes_cap(2, 16 * 1024 * 1024, std::time::Duration::ZERO)
            .await
            .expect("batch receives both configured payloads");
        assert_eq!(messages.len(), 2);
        assert!(messages.iter().all(|message| message.payload == plaintext));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unchecked_uncompressed_size_is_rejected_before_allocation() {
        let consumer = consumer_fed_with(
            "persistent://public/default/uncompressed-size-bound",
            &pb::MessageMetadata {
                compression: Some(pb::CompressionType::Zlib as i32),
                uncompressed_size: Some(u32::MAX),
                ..Default::default()
            },
            &[],
        );
        let error = consumer
            .receive()
            .await
            .expect_err("oversized broker hint rejected");
        let expected = crate::compress::CompressionError::UncompressedSizeTooLarge {
            got: u32::MAX as usize,
            ceiling: magnetar_proto::MAX_FRAME_SIZE,
        };
        assert_eq!(error.to_string(), format!("other: decompress: {expected}"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn zstd_decompression_bomb_is_bounded() {
        let payload = vec![0_u8; magnetar_proto::MAX_FRAME_SIZE + 1024];
        let encoded =
            crate::compress::compress(magnetar_proto::types::CompressionKind::Zstd, &payload)
                .expect("encode highly compressible entry");
        let consumer = consumer_fed_with(
            "persistent://public/default/zstd-size-bound",
            &pb::MessageMetadata {
                compression: Some(pb::CompressionType::Zstd as i32),
                uncompressed_size: Some(1),
                ..Default::default()
            },
            &encoded,
        );
        let error = consumer
            .receive()
            .await
            .expect_err("overexpansion rejected");
        assert!(
            matches!(error, ClientError::Other(message) if message.starts_with("decompress: "))
        );
    }

    /// Issue #860 / ADR-0112: a Java-layout compressed batch — the WHOLE packed body compressed
    /// once — reaches `receive_batch` as plaintext members, through both post-pop paths
    /// (`ReceiveFut` for the first, `post_process_message` for the rest), neither of which may
    /// decompress a member a second time. Before ADR-0112 nothing surfaced at all.
    /// The shared expansion path supplies already-decoded members to both runtimes.
    #[tokio::test(flavor = "current_thread")]
    async fn receive_batch_hands_back_java_layout_members_decoded_once() {
        use magnetar_proto::types::CompressionKind;
        use prost::Message as _;

        let members: Vec<Vec<u8>> = (0..4)
            .map(|i| format!("java-member-{i}|").repeat(12).into_bytes())
            .collect();
        let mut packed = BytesMut::new();
        for member in &members {
            let single = pb::SingleMessageMetadata {
                payload_size: member.len() as i32,
                ..Default::default()
            };
            packed.extend_from_slice(&(single.encoded_len() as u32).to_be_bytes());
            single
                .encode(&mut packed)
                .expect("encode SingleMessageMetadata");
            packed.extend_from_slice(member);
        }
        let body = crate::compress::compress(CompressionKind::Lz4, &packed).expect("lz4");
        let consumer = consumer_fed_with(
            "persistent://public/default/java-batch-860",
            &pb::MessageMetadata {
                producer_name: "java".to_owned(),
                num_messages_in_batch: Some(4),
                compression: Some(pb::CompressionType::Lz4 as i32),
                uncompressed_size: Some(packed.len() as u32),
                ..Default::default()
            },
            &body,
        );
        let batch = consumer
            .receive_batch(8, std::time::Duration::from_secs(1))
            .await
            .expect("receive_batch");
        let payloads: Vec<Vec<u8>> = batch.iter().map(|m| m.payload.to_vec()).collect();
        assert_eq!(payloads, members, "every member, once decoded, in order");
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared, handle, slot, None);
        assert!(
            consumer.drain_dead_letter().is_empty(),
            "no messages have been flagged for DLQ yet",
        );
    }

    /// Close-race regression: a [`Consumer::receive`] in progress on one
    /// cloned handle must NOT park forever when [`Consumer::close`] runs on
    /// another cloned handle. The narrow window is:
    ///
    /// 1. Thread B calls `close()`, which (synchronously, under the global lock) flips
    ///    `consumer_is_closed` and drains every parked waker — but Thread A's waker isn't parked
    ///    yet.
    /// 2. Thread A's `ReceiveFut::poll` enters its critical section, sees `pop_message == None`,
    ///    registers its waker, and parks.
    /// 3. No future close fires → Thread A waits forever.
    ///
    /// The fix in `ReceiveFut::poll` re-checks `is_closed() ||
    /// consumer_is_closed()` BEFORE handing back `Poll::Pending` so the
    /// already-closed state is surfaced as `Err(Closed)`. To reproduce the
    /// race deterministically we don't drive the async close path (which
    /// would deadlock the test on its own broker-ack RequestFut); we mark
    /// the consumer locally via the proto API — the same observable effect
    /// `close()` produces under the global lock — and then await the
    /// `receive()` future with a tokio timeout. If the fix regressed, the
    /// test would hang and the timeout would fire instead of `Err(Closed)`.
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
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot.clone(), None);

        // Simulate the close-race: another (cloned) handle ran `close()` and
        // flipped the per-slot `closed` bit + drained wakers BEFORE we ever
        // installed ours. The receive future must spot the closed state and
        // resolve `Err(Closed)` — without the fix it would register a waker
        // that no later wake_one() will service and `tokio::time::timeout`
        // would elapse.
        slot.state.lock().close();

        let outcome =
            tokio::time::timeout(std::time::Duration::from_millis(250), consumer.receive())
                .await
                .expect("receive must resolve quickly; timeout means ReceiveFut parked forever");
        match outcome {
            Err(ClientError::Closed) => {}
            other => panic!("expected Err(Closed) after local close, got {other:?}"),
        }
        consumer.close_best_effort();
        consumer.force_close_best_effort();
        shared.mark_no_driver();
        consumer.force_close_best_effort();
    }

    /// A `last_message_id()` future that is dropped (a caller-side timeout, a cancelled task)
    /// before the broker answers must not leave the reply behind as an `OpOutcome` nobody can
    /// take: `Connection::outcomes` lives as long as the connection. 1:1 with the moonpool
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
        let consumer = Consumer::assemble(
            shared.clone(),
            handle,
            consumer_slot_for(&shared, handle),
            None,
        );
        let request_id = shared.inner.lock().peek_next_request_id_for_test();

        let mut fut = Box::pin(consumer.last_message_id());
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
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

    /// Issue #935 (ADR-0157): a receive whose snapshot raced a re-home locks the old
    /// connection, sees the binding moved and polls the consumer's new connection instead —
    /// here one that does not know it, so the poll resolves rather than parking on the old one.
    #[test]
    fn receive_follows_a_rehome_that_lands_before_the_lock() {
        let old = handshake_complete_shared();
        let new = handshake_complete_shared();
        let handle = old.inner.lock().subscribe(SubscribeRequest::default());
        let slot = consumer_slot_for(&old, handle);
        let consumer = Consumer::assemble(old.clone(), handle, slot, None);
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
    /// the consumer's binding names, and wake that connection's driver.
    #[tokio::test(flavor = "current_thread")]
    async fn per_handle_calls_run_on_the_bound_connection() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest::default());
        let _ = shared.inner.lock().poll_transmit();
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
        assert!(consumer.is_connected());
        assert!(consumer.last_disconnected_timestamp().is_none());
        let message_id = magnetar_proto::MessageId::from_pb(&pb::MessageIdData {
            ledger_id: 7,
            entry_id: 1,
            ..Default::default()
        });
        consumer.flow(3);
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
        assert!(kinds.contains(&(pb::base_command::Type::Flow as i32)));
        assert!(kinds.contains(&(pb::base_command::Type::RedeliverUnacknowledgedMessages as i32)));
    }

    /// Issue #935 (ADR-0157): the scalable aggregate's deferred receive parks on, pops from and
    /// cancels on the connection the consumer's binding names.
    #[cfg(feature = "scalable-topics")]
    #[tokio::test(flavor = "current_thread")]
    async fn deferred_receive_runs_on_the_bound_connection() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().subscribe(SubscribeRequest {
            defer_payload_processing: true,
            ..Default::default()
        });
        let slot = consumer_slot_for(&shared, handle);
        let consumer = Consumer::assemble(shared.clone(), handle, slot, None);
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

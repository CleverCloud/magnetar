// SPDX-License-Identifier: Apache-2.0

//! Producer façade for the moonpool engine.
//!
//! Mirrors [`magnetar_runtime_tokio::Producer`] but is generic over
//! [`moonpool_core::Providers`] so the same façade runs on production Tokio
//! sockets and on a `moonpool-sim` deterministic substrate.
//!
//! ## Public surface
//!
//! - [`Client::open_producer`] — `CommandProducer` round-trip.
//! - [`Producer::send`] / [`Producer::flush`] / [`Producer::close`].
//! - Introspection: [`Producer::topic`], [`Producer::name`], [`Producer::is_closed`],
//!   [`Producer::pending_count`], [`Producer::last_sequence_id`], [`Producer::stats`].
//!
//! ## No-channels invariant
//!
//! Futures here follow the same pattern as the tokio engine: park on the
//! sans-io [`Connection`]'s `Waker` slab via
//! [`Connection::register_waker`], plus a single
//! [`tokio::sync::Notify`] (`driver_waker`) used as a wake-up signal across
//! the protocol-level pending queue. No `mpsc` / `oneshot` / `watch` /
//! `broadcast` channels of any flavour. See `GUIDELINES.md`
//! §"No-channels rule".
//!
//! ## Compression
//!
//! The user-facing [`Producer`] stores the [`CompressionKind`] it was opened
//! with so the broker sees the same compression metadata the state machine
//! stamps. Compression is not yet wired on the moonpool engine; calling
//! [`Producer::send`] with anything other than [`CompressionKind::None`]
//! refuses synchronously with [`ClientError::Other`]. The tokio engine's
//! ordering (compression → encryption → state machine) is mirrored so the
//! codec swap will be a drop-in once it lands.
//!
//! [`Connection`]: magnetar_proto::Connection
//! [`Connection::register_waker`]: magnetar_proto::Connection::register_waker

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::types::CompressionKind;
use magnetar_proto::{
    ConnectionEvent, CreateProducerRequest, MessageId, OpOutcome, PendingOpKey, ProducerHandle,
    ProducerStats, SequenceId,
};
use moonpool_core::Providers;

use crate::binding::{HandleBinding, HandleKind};
use crate::client::{
    Client, ClientError, OwnerRouting, operation_deadline_error, operation_deadline_expired,
};
use crate::crypto::MessageEncryptor;
use crate::{ConnectionShared, EngineError};

/// User-facing producer handle, moonpool engine flavour.
///
/// Holds a binding to the [`ConnectionShared`] the producer currently rides (it can move when
/// the topic's owner changes, issue #935) plus a [`magnetar_proto::ProducerHandle`]
/// — cheap to clone (Arc bump). Caller-facing futures park on the sans-io
/// state machine's `Waker` slab, never on channels.
///
/// # Lock-ordering (ADR-0038)
///
/// Identity reads (topic, access mode, handle) go through `slot.identity`
/// without locking. State-machine reads take only the per-slot mutex via
/// `slot.state.lock()`, except `pending_count`, which also counts the sends a
/// reset relocated into the connection's snapshot bucket (ADR-0137) and so
/// takes the global mutex first. Operations that mutate the connection-wide
/// state (`send`, `flush`, `close`, …) take `shared.inner.lock()`. Acquisition
/// order: **global → per-slot, never the reverse**.
pub struct Producer<P: Providers> {
    /// The connection this producer currently rides. An established producer whose topic
    /// moved to another broker is re-homed by its retry leg, which retargets this binding
    /// (issue #935, ADR-0157), so per-handle work goes through it rather than through a fixed
    /// connection. 1:1 with the tokio engine.
    pub(crate) binding: Arc<HandleBinding>,
    pub(crate) handle: ProducerHandle,
    /// Direct handle to this producer's per-slot state, cloned from the
    /// Connection's registry at create time.
    pub(crate) slot: Arc<magnetar_proto::ProducerSlot>,
    pub(crate) compression: CompressionKind,
    /// Optional PIP-4 encryption hook. When present, the producer encrypts every
    /// outbound payload after compression but before handing it to the sans-io
    /// layer. 1:1 mirror of `magnetar_runtime_tokio::Producer::encryptor`.
    pub(crate) encryptor: Option<Arc<dyn MessageEncryptor>>,
    /// Last-clone close guard. `Producer` is cheap-clone, so the broker-side
    /// best-effort close must fire exactly once — when the **last** clone
    /// drops. See [`ProducerCloseGuard`]. 1:1 mirror of
    /// `magnetar_runtime_tokio::Producer::close_guard`.
    pub(crate) close_guard: Arc<ProducerCloseGuard>,
    /// Held only so `Producer` is generic over `P` without leaking the
    /// driver-handle type parameter. The driver itself has already consumed
    /// the providers.
    pub(crate) _providers: std::marker::PhantomData<fn() -> P>,
}

/// RAII guard arming a best-effort `CommandCloseProducer` on last-clone drop
/// (ADR-0057).
///
/// Every [`Producer`] clone shares one guard behind an `Arc`; the `Drop`
/// below therefore runs exactly once, when the last clone goes away.
/// Without it, dropping a producer without an explicit [`Producer::close`]
/// leaks the broker-side registration for as long as the shared TCP
/// connection stays open — recreating a producer with the same
/// user-provided name then fails forever with `NamingException`
/// (broker error code 16).
///
/// The explicit-close path stays the reliable one: [`Producer::close`]
/// awaits the broker ack. This guard fires
/// [`magnetar_proto::Connection::close_producer_forget`] — encode the frame
/// and wake the driver, never await. The proto layer consumes the broker
/// ack in-place (no orphaned `OpOutcome` entry) and surfaces a rejection as
/// a `warn!`.
///
/// Dedup is best-effort, not a hard invariant: the slot's `closed` flag
/// (set synchronously by `Connection::close_producer`) dedups a *preceding
/// completed* client-initiated close as observed here. It does NOT cover
/// broker-initiated detach — `handle_close_producer` deliberately keeps
/// `closed = false` so `rebuild_producers` can re-attach on PIP-188
/// migration / failover — and the check+act below is non-atomic against a
/// concurrent `close()` on another clone. Both residual cases emit one
/// redundant `CloseProducer` frame, which the broker tolerates. 1:1 mirror
/// of `magnetar_runtime_tokio::producer::ProducerCloseGuard`.
#[derive(Debug)]
pub(crate) struct ProducerCloseGuard {
    binding: Arc<HandleBinding>,
    handle: ProducerHandle,
    slot: Arc<magnetar_proto::ProducerSlot>,
}

impl Drop for ProducerCloseGuard {
    fn drop(&mut self) {
        // Issue #935: the last clone is gone, so no retry leg may re-home this producer.
        if let Some(routing) = self
            .binding
            .current()
            .routing
            .get()
            .and_then(std::sync::Weak::upgrade)
        {
            routing.unregister_binding(HandleKind::Producer, self.handle.0);
        }
        // ADR-0038 lock order: the per-slot probe drops its guard before the
        // global Connection mutex is taken (sequential, never nested).
        let already_closed = self.slot.state.lock().closed;
        if already_closed {
            return;
        }
        let shared = self.binding.with_locked(|shared, conn| {
            let _ = conn.close_producer_forget(self.handle);
            shared.clone()
        });
        shared.operation_cancel_notify.notify_waiters();
        shared.driver_waker.notify_one();
        tracing::debug!(
            topic = %self.slot.identity.topic,
            handle = ?self.handle,
            "producer dropped without explicit close — best-effort CloseProducer enqueued"
        );
    }
}

impl<P: Providers> Clone for Producer<P> {
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            handle: self.handle,
            slot: self.slot.clone(),
            compression: self.compression,
            encryptor: self.encryptor.clone(),
            close_guard: self.close_guard.clone(),
            _providers: std::marker::PhantomData,
        }
    }
}

impl<P: Providers> std::fmt::Debug for Producer<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Producer")
            .field("handle", &self.handle)
            .field("compression", &self.compression)
            .finish_non_exhaustive()
    }
}

impl<P: Providers> Producer<P> {
    /// Assemble a producer handle and arm its last-clone close guard.
    ///
    /// Single construction point — keeps the [`ProducerCloseGuard`] wiring
    /// in one place for every producer the engine hands out. 1:1 mirror of
    /// `magnetar_runtime_tokio::Producer::assemble`.
    pub(crate) fn assemble(
        shared: Arc<ConnectionShared>,
        handle: ProducerHandle,
        slot: Arc<magnetar_proto::ProducerSlot>,
        compression: CompressionKind,
        encryptor: Option<Arc<dyn MessageEncryptor>>,
    ) -> Self {
        let binding = HandleBinding::new(shared);
        let close_guard = Arc::new(ProducerCloseGuard {
            binding: binding.clone(),
            handle,
            slot: slot.clone(),
        });
        Self {
            binding,
            handle,
            slot,
            compression,
            encryptor,
            close_guard,
            _providers: std::marker::PhantomData,
        }
    }

    /// The protocol-layer producer handle this façade wraps.
    #[must_use]
    pub fn handle(&self) -> ProducerHandle {
        self.handle
    }

    /// Compression codec this producer was opened with. Mirrors Java
    /// `ProducerImpl#conf.getCompressionType()`. Returns
    /// [`CompressionKind::None`] when the producer was opened without
    /// explicit compression.
    #[must_use]
    pub fn compression(&self) -> CompressionKind {
        self.compression
    }

    /// Topic name this producer is bound to. Returns an empty string if the
    /// producer is no longer registered (closed).
    ///
    /// Identity-only read — takes no lock (ADR-0038).
    #[must_use]
    pub fn topic(&self) -> String {
        self.slot.identity.topic.clone()
    }

    /// Broker-assigned producer name. Returns an empty string until the
    /// broker assigns one (typically right after the `ProducerSuccess`
    /// round-trip) or if the producer is no longer registered.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn name(&self) -> String {
        self.slot.state.lock().name.clone().unwrap_or_default()
    }

    /// `true` if this producer has been closed (locally via
    /// [`Self::close`] or remotely via a broker `CloseProducer`). Mirrors
    /// Java `ProducerImpl#getState() == CLOSED`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.slot.state.lock().closed
    }

    /// `true` while the underlying broker connection is up. Connection-level: the producer
    /// lives on the shared client connection, so a producer detached by a bundle unload on a
    /// live connection still reports `true` (ADR-0110). Java `Producer#isConnected` is
    /// per-producer; its equivalent here is [`Self::is_ready`], and [`Self::state`] reports
    /// the full per-producer lifecycle.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.binding.current().inner.lock().is_connected()
    }

    /// `true` once this producer can never send again because of the broker or the
    /// connection: the broker terminally failed it (see [`Self::terminal_failure`]) or the
    /// connection is gone for good, with no driver or swept by its terminal exit (ADR-0166). A user
    /// close is reported by [`Self::is_closed`] instead. 1:1 with the tokio engine.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        self.slot.terminal_failure().is_some()
            || self
                .binding
                .current()
                .no_driver
                .load(std::sync::atomic::Ordering::SeqCst)
            || self.slot.closed_by_terminal_sweep()
    }

    /// The typed reason the broker terminally failed this producer (issue #935), or `None`.
    /// Every send on a terminated producer resolves [`ClientError::Terminated`] with it.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn terminal_failure(&self) -> Option<magnetar_proto::TerminalFailure> {
        self.slot.terminal_failure()
    }

    /// Lifecycle state of this producer (issue #935): ready, re-attaching (with the attempt
    /// count and last broker error), terminated, or closed.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn state(&self) -> magnetar_proto::HandleState {
        self.slot.handle_state()
    }

    /// `true` only when the connection is up and this producer's own broker
    /// attachment has acknowledged its current `CommandProducer`. A live
    /// connection can still carry a detached producer awaiting re-attachment.
    /// Reads the slot's atomic routing hint; no connection or slot lock on the
    /// partitioned producer's send path (ADR-0110).
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.slot.is_routing_ready()
    }

    /// Wall-clock timestamp of the last broker disconnection
    /// observed by this connection, or `None` if no disconnect has
    /// happened yet. Mirrors Java
    /// `Producer#getLastDisconnectedTimestamp`.
    #[must_use]
    pub fn last_disconnected_timestamp(&self) -> Option<std::time::SystemTime> {
        self.binding
            .current()
            .inner
            .lock()
            .last_disconnected_timestamp()
    }

    /// Number of in-flight sends (queued and not yet acked by the broker).
    /// Mirrors the un-batched view of Java
    /// `ProducerStats#getPendingQueueSize`.
    ///
    /// A send that a supervised reconnect relocated into the connection's
    /// reset snapshot stays counted until the broker acknowledges its
    /// replay, so this can exceed `self.stats().pending_queue_size`, which
    /// reports the live queue only.
    ///
    /// Takes the global Connection mutex (global → per-slot, ADR-0038): the
    /// relocated sends live in the connection, and reading them together
    /// with the live queue must be atomic against the re-attachment
    /// acknowledgement that moves them back (ADR-0137).
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.binding
            .with_locked(|_, conn| conn.producer_unacknowledged_count(self.handle))
    }

    /// Last sequence id this client has pushed onto the wire. Returns `-1`
    /// if the producer has never sent. Mirrors
    /// `org.apache.pulsar.client.api.Producer#getLastSequenceId`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn last_sequence_id(&self) -> i64 {
        self.slot.state.lock().last_sequence_id_pushed
    }

    /// Last sequence id the broker has acknowledged via
    /// `CommandSendReceipt`. Returns `-1` if no sends have been acked
    /// yet and the producer has no resume point. A producer opened with
    /// `initial_sequence_id` reports `initial_sequence_id - 1` until the first
    /// receipt, and the `last_sequence_id` a broker with deduplication state
    /// returns at attach can raise the value; neither the attach nor a
    /// re-attach ever lowers it. Mirrors
    /// `org.apache.pulsar.client.api.Producer#getLastSequenceIdPublished`.
    /// Useful for resume-from-checkpoint flows.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn last_sequence_id_published(&self) -> i64 {
        self.slot.state.lock().last_sequence_id_published
    }

    /// Number of messages currently buffered in the batch container,
    /// waiting for the next flush cycle. Returns `0` when batching is
    /// disabled or the batch is empty. Mirrors the tokio runtime's
    /// `Producer::batch_len`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn batch_len(&self) -> usize {
        self.slot.state.lock().batch.len()
    }

    /// Sum of payload bytes currently buffered in the batch container.
    /// Mirrors the tokio runtime's `Producer::batch_bytes`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn batch_bytes(&self) -> usize {
        self.slot.state.lock().batch.current_size_bytes
    }

    /// Snapshot of this producer's cumulative counters. Mirrors Java
    /// `org.apache.pulsar.client.api.Producer#getStats`. Returns a zeroed
    /// snapshot if the producer handle is no longer registered (closed).
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn stats(&self) -> ProducerStats {
        self.slot.state.lock().stats()
    }

    /// Clone of this producer's live send-latency histogram (issue #347).
    /// `None` if the histogram was never initialised (constructor failure,
    /// statically impossible). Backs the façade's `ProducerApi::
    /// send_latency_histogram` — used by `PartitionedProducer::
    /// aggregate_stats` (in the `magnetar` façade crate) to merge several
    /// producers' distributions via [`magnetar_proto::producer::ProducerStats::fold`].
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn send_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
        self.slot.state.lock().send_latency_histogram()
    }

    /// Enqueue a send. The returned future resolves when the broker
    /// acknowledges the publish (a `CommandSendReceipt`) or rejects it (a
    /// `CommandSendError`).
    ///
    /// # Memory limit
    ///
    /// When the client has a [`memory_limit`](magnetar_proto::MemoryLimitController),
    /// the payload is reserved against the ONE client-wide budget before it is
    /// queued, and the reservation is held until the broker answers or the
    /// send is failed — dropping the returned future does not release it
    /// (ADR-0111). 1:1 with the tokio engine.
    ///
    /// Under `MemoryLimitPolicy::ProducerBlock`, a send that does not fit yet
    /// is held back in the returned future until a release makes room. **If
    /// that future is dropped before it reserved, the send is cancelled and
    /// the message is never published**, with no error surfaced (a `debug!`
    /// records it). A fire-and-forget producer — one that drops the futures
    /// `send` returns — reaches that state as soon as its in-flight publishes
    /// fill the budget. Await the future, or use
    /// `MemoryLimitPolicy::FailImmediately` and observe the
    /// `EngineError::MemoryLimitExceeded` it resolves with instead.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Other`] if compression is requested but no codec is wired into the moonpool
    ///   engine yet.
    /// - [`ClientError::Other`] wrapping a [`magnetar_proto::ProtocolError`] if the state machine
    ///   rejects the send (e.g. closed producer, unknown handle).
    /// - [`ClientError::Broker`] if the broker subsequently rejects the publish.
    pub fn send(&self, mut msg: OutgoingMessage) -> SendFut {
        // ADR-0011 — invariant #3. Read the engine-provided wall clock
        // (moonpool TimeProvider-driven atomic) instead of the host
        // SystemTime so deterministic-simulation runs reproduce
        // bit-for-bit on the `publish_time` field. Mirrors the tokio
        // engine's snapshot semantics — same callsite, different
        // backing clock.
        let publish_time_ms = self.binding.current().now_wall_clock_ms();

        // The moonpool engine does not yet ship a compression codec stack.
        // The state machine still stamps `metadata.compression` based on the
        // configured `CompressionKind`; until the runtime codec lands, we
        // refuse non-`None` codecs so the broker never sees mis-labelled
        // bytes. Mirrors the tokio engine's ordering — compression goes
        // first, before the sans-io enqueue.
        if self.compression != CompressionKind::None {
            // Pre-enqueue rejection — expected anomaly surfaced as `Err` to
            // the caller, so `debug!` per ADR-0054 §2.1.
            tracing::debug!(
                compression = ?self.compression,
                "send rejected: compression not yet wired on the moonpool engine"
            );
            return SendFut {
                handle: self.handle,
                state: SendState::Failed {
                    error: Some(ClientError::Other(format!(
                        "moonpool engine: compression {:?} not yet wired; \
                         use CompressionKind::None for now",
                        self.compression
                    ))),
                },
            };
        }

        // Encrypt the (post-compression) payload if a PIP-4 encryptor is wired. 1:1 mirror of
        // the tokio engine's ordering (`magnetar_runtime_tokio::Producer::send`,
        // `ProducerImpl.java:986-1003`): compression first (refused above on moonpool until
        // codecs land), encryption second, so the broker sees ciphertext and the consumer
        // reverses the order on receive. Encryption failure surfaces synchronously as a
        // `SendFut` that resolves to `ClientError::Other` on the first poll.
        if let Some(encryptor) = self.encryptor.as_ref() {
            match encryptor.encrypt(&msg.payload, &mut msg.metadata) {
                Ok(ciphertext) => msg.payload = ciphertext,
                Err(err) => {
                    // Pre-enqueue rejection — `debug!` per ADR-0054 §2.1.
                    // Payload and key material are never logged.
                    tracing::debug!(error = %err, "send rejected: encryption failed");
                    return SendFut {
                        handle: self.handle,
                        state: SendState::Failed {
                            error: Some(ClientError::Other(format!("encrypt: {err}"))),
                        },
                    };
                }
            }
        }

        // Reserve the payload against the client-wide budget BEFORE handing
        // it to the sans-io state machine (Java
        // `MemoryLimitController.reserveMemory`, issue #867, ADR-0111). 1:1
        // mirror of the tokio engine: the controller is shared by every
        // connection of the client, what is counted is the payload length
        // after encryption, and a limit of `0` reserves nothing.
        //  - `FailImmediately`: an overflow surfaces synchronously as
        //    `EngineError::MemoryLimitExceeded` wrapped in `ClientError::Engine`.
        //  - `ProducerBlock`: the send parks in `SendState::Reserving` until a release anywhere in
        //    the client makes room. Wake order under `SimProviders` is registration order
        //    (ADR-0022).
        let payload_len = msg.payload.len() as u64;
        let memory_limit = self.binding.current().memory_limit.clone();
        match memory_limit.try_reserve(payload_len) {
            Ok(reservation) => self.queue_send(msg, publish_time_ms, reservation),
            Err(exceeded)
                if memory_limit.policy() == magnetar_proto::MemoryLimitPolicy::FailImmediately =>
            {
                // Caller-visible rejection whose rate scales with send
                // throughput under overload — `debug!` per ADR-0054 §2.1
                // (never `warn!` on a per-message path).
                tracing::debug!(payload_len, "send rejected: memory limit exceeded");
                SendFut {
                    handle: self.handle,
                    state: SendState::Failed {
                        error: Some(ClientError::Engine(EngineError::MemoryLimitExceeded {
                            current: exceeded.current,
                            limit: exceeded.limit,
                            requested: exceeded.requested,
                        })),
                    },
                }
            }
            // `ProducerBlock`: no synchronous park here, so callers that
            // never `.await` (e.g. `Pin::poll` from a custom executor) still
            // get a future they can drive.
            Err(_) => SendFut {
                handle: self.handle,
                state: SendState::Reserving {
                    msg: Box::new(msg),
                    publish_time_ms,
                    bytes: payload_len,
                    waiter: None,
                    slot: self.slot.clone(),
                    binding: self.binding.clone(),
                },
            },
        }
    }

    /// PIP-180 / ADR-0033: replicator-style send that propagates a
    /// source-topic `MessageId` on the wire (`CommandSend.message_id`).
    /// 1:1 mirror of `magnetar_runtime_tokio::Producer::send_with_source_message_id`.
    /// Used by producers writing to a shadow topic to preserve the
    /// source-topic id chain.
    ///
    /// Bypasses batching by design — mirrors Java
    /// `org.apache.pulsar.broker.service.persistent.Replicator`. The broker
    /// echoes the asserted source id back on the resulting
    /// `CommandSendReceipt`, so the returned [`SendFut`] resolves to a
    /// [`MessageId`](magnetar_proto::MessageId) structurally equal to
    /// `source_msg_id`.
    pub fn send_with_source_message_id(
        &self,
        source_msg_id: magnetar_proto::MessageId,
        payload: impl Into<bytes::Bytes>,
        metadata: magnetar_proto::pb::MessageMetadata,
    ) -> SendFut {
        let payload = payload.into();
        let uncompressed_size = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        self.send(OutgoingMessage {
            payload,
            metadata,
            uncompressed_size,
            num_messages: 1,
            txn_id: None,
            source_message_id: Some(source_msg_id),
        })
    }

    /// Hand the (compressed/encrypted) message to the sans-io state
    /// machine together with its memory `reservation`, which moves into the
    /// publish's pending op and is released when that op leaves the client
    /// (ADR-0111). On a synchronous rejection the state machine releases it
    /// before this returns. Mirrors the tokio engine's helper of the same
    /// name.
    ///
    /// ADR-0038 Phase 3 hot path: takes only the per-slot mutex via
    /// [`magnetar_proto::ProducerSlot::queue_send`] — does NOT acquire the
    /// global Connection mutex. The moonpool driver merges per-slot staged
    /// frames into the connection-wide outbound buffer on its next tick.
    fn queue_send(
        &self,
        msg: OutgoingMessage,
        publish_time_ms: u64,
        reservation: magnetar_proto::MemoryReservation,
    ) -> SendFut {
        // Precondition (ADR-0038): the per-slot Arc this `Producer` was built
        // with must denote the same producer as `self.handle`. The hot path
        // routes the send through `self.slot` (per-slot lock only) while the
        // eventual `SendFut` correlates the receipt by `self.handle`; a
        // mismatch would silently queue against the wrong slot. Identity read
        // takes no lock, so this cannot self-deadlock. 1:1 with the tokio
        // engine's `queue_send` precondition.
        debug_assert_eq!(
            self.slot.identity.handle, self.handle,
            "producer slot/handle mismatch: slot is for {:?} but handle is {:?}",
            self.slot.identity.handle, self.handle,
        );

        // ADR-0011 — invariant #3. The proto state machine's monotonic
        // input flows through the engine-supplied clock provider: under
        // production TokioProviders it tracks the host clock; under
        // SimProviders it advances only as the simulator ticks. Mirrors
        // the tokio engine which captures `Instant::now` directly.
        let payload_len = msg.payload.len();
        let now = self.binding.current().now_instant();
        let result = self
            .slot
            .try_queue_send_reserved(msg, reservation, publish_time_ms, now);

        // Wake the driver so it can drain the freshly-queued frame. The binding is read after
        // the queue: a re-home that moved the slot before this read already woke the new
        // owner's driver (issue #935).
        let shared = self.binding.current();
        shared.driver_waker.notify_one();

        match result {
            Ok(seq) => {
                // NOTE: no cross-lock postcondition assert here (1:1 with the
                // tokio engine). The returned seq is computed under the
                // per-slot guard INSIDE `ProducerSlot::queue_send`; re-locking
                // afterwards to compare against `last_sequence_id_pushed`
                // raced the driver's reset/replay machinery during supervised
                // reconnects and panicked debug builds on a legal schedule.
                // The contract is pinned in the proto unit tests, under a
                // single guard.
                // ADR-0054 hot-path record: no lock is held here (the
                // per-slot guard inside `ProducerSlot::queue_send` has been
                // released), two integer fields, and the disabled-level cost
                // is a cached callsite check (ADR-0038 stays intact).
                tracing::trace!(sequence_id = seq.0, payload_len, "send queued");
                SendFut {
                    handle: self.handle,
                    state: SendState::Pending {
                        sequence_id: seq,
                        slot: self.slot.clone(),
                        binding: self.binding.clone(),
                    },
                }
            }
            Err(err) => {
                // The state machine rejected the send (e.g. producer not
                // yet open) and already released the reservation.
                // Expected anomaly surfaced as `Err` to the caller —
                // `debug!` per ADR-0054 §2.1.
                tracing::debug!(error = %err, "send rejected by producer state machine");
                // Issue #935: map the rejection by its cause, in a fixed order shared with
                // the reserving path and the tokio engine — a broker-terminal slot, then a
                // driver-less connection (ADR-0059's `no_driver` latch, set only on a terminal
                // drop that also closed the slot), then a user-closed clone. Anything else is
                // a per-message rejection (e.g. message too large).
                let error = rejected_send_error(&shared, &self.slot, &err);
                SendFut {
                    handle: self.handle,
                    state: SendState::Failed { error: Some(error) },
                }
            }
        }
    }

    /// Flush this producer: force any pending batch to flush and wait for
    /// every in-flight send to be acknowledged by the broker. Idempotent —
    /// calling `flush()` on a quiescent producer returns immediately.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Producer#flushAsync`. Use
    /// before `close()` if you want at-least-once semantics on the trailing
    /// sends.
    ///
    /// # Errors
    ///
    /// Currently infallible. The signature returns
    /// `Result<(), ClientError>` for parity with the tokio engine and so
    /// future drop-detection / disconnect-detection can surface errors
    /// without a breaking change.
    pub async fn flush(&self) -> Result<(), ClientError> {
        // ADR-0011 — invariant #3. Both clocks routed through the
        // engine's providers (host clock under TokioProviders, virtual
        // clock under SimProviders).
        let current = self.binding.current();
        let publish_time_ms = current.now_wall_clock_ms();
        let now = current.now_instant();
        self.binding.with_locked_then_wake(|conn| {
            conn.flush_producer(self.handle, publish_time_ms, now);
        });

        // Drain by waiting on the driver waker until the producer has no
        // unacknowledged send: neither in its live pending queue nor in the
        // reset snapshot bucket, where a supervised reconnect parks a send
        // until the broker acknowledges the re-attachment (ADR-0137). Each
        // `CommandSendReceipt` decrements the pending count inside the
        // sans-io layer; the per-send `Waker`s registered by [`SendFut`]
        // wake their owners directly, and any user code calling `flush`
        // repolls the count after every `driver_waker` notification. The
        // notify cell is set by user-facing futures (`send`,
        // `close_producer`); the driver itself sets it on every loop tick.
        //
        // The `Notified` is created BEFORE the count is read. The driver ends every inbound
        // packet with `notify_waiters()`, which stores no permit, so a pulse that lands after
        // the read of a non-zero count but before the `Notified` exists would be lost and
        // leave this flush parked, with nothing to acknowledge, until the next inbound frame.
        // A `Notified` created ahead of the read still observes a pulse that lands between the
        // read and the first poll: it snapshots the `notify_waiters()` call count at creation.
        // It is deliberately not `enable()`d ahead of the read: `enable()` would take a
        // `notify_one` permit another task's `send` or `close` stored for the driver even when
        // the read finds nothing to wait for (ADR-0155).
        //
        // A re-home (issue #935, ADR-0157) retargets the binding and then pulses the old
        // connection's waiters, never the new one's. So the `Notified` is taken on the
        // snapshotted connection and the generation is re-checked once it exists: a move that
        // landed before it would have pulsed nobody this flush listens to, so the loop re-reads
        // the binding instead of parking on a connection the producer has left; a move that
        // lands after it pulses this very `Notified`. 1:1 with the tokio engine.
        loop {
            let (shared, generation) = self.binding.snapshot();
            let notified = shared.driver_waker.notified();
            if self.binding.moved_since(generation) {
                continue;
            }
            if self.pending_count() == 0 {
                return Ok(());
            }
            notified.await;
        }
    }

    /// Close this producer. The returned future resolves when the broker
    /// acknowledges the close.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Broker`] if the broker returns an error correlated with the close.
    /// - [`ClientError::Other`] if an unexpected outcome arrives on the close request id.
    pub async fn close(self) -> Result<(), ClientError> {
        // ADR-0059: a `producer.close()` issued after a plain
        // connection has gone terminal with no driver would register a
        // `CommandCloseProducer` request that never resolves (no driver left).
        // Fast-fail synchronously with `PeerClosed` instead. The guard fires
        // only when `is_closed()` AND `no_driver`, so a supervised connection
        // mid reconnect still closes the producer transparently. 1:1 with the
        // tokio engine.
        self.binding.current().fail_if_no_driver()?;
        // Snapshot identity for the lifecycle record before the round-trip.
        let topic = self.slot.identity.topic.clone();
        let producer_name = self.slot.state.lock().name.clone().unwrap_or_default();
        // The close is a request: it is answered on the connection it was issued on.
        let (shared, request_id) = self
            .binding
            .with_locked(|shared, conn| (shared.clone(), conn.close_producer(self.handle)));
        shared.operation_cancel_notify.notify_waiters();
        shared.driver_waker.notify_one();
        let outcome = RequestFut { shared, request_id }.await;
        match outcome {
            OpOutcome::Success { .. } => {
                // Lifecycle record (ADR-0054).
                tracing::info!(
                    topic = %topic,
                    producer_name = %producer_name,
                    handle = ?self.handle,
                    access_mode = ?self.slot.identity.access_mode,
                    "producer closed"
                );
                Ok(())
            }
            OpOutcome::Error { code, message, .. } => Err(ClientError::Broker { code, message }),
            OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
            other => Err(ClientError::Other(format!(
                "unexpected outcome for close request {request_id}: {other:?}"
            ))),
        }
    }

    /// Look up the broker-registered schema for the producer's topic
    /// (PIP-87). Mirrors Java
    /// `PulsarClientImpl#getSchema(TopicName, Optional<byte[]>)`. Used
    /// by `magnetar_proto::schema::AutoProduceBytesSchema` to warm its
    /// cache on first send.
    ///
    /// `version = None` asks for the current schema; pass
    /// `Some(schema_version_bytes)` to re-resolve a historical schema.
    ///
    /// # Errors
    /// - [`ClientError::Broker`] when the broker rejects the lookup.
    /// - [`ClientError::Other`] when the producer handle is no longer registered or an unexpected
    ///   outcome arrives.
    pub async fn get_schema(
        &self,
        version: Option<bytes::Bytes>,
    ) -> Result<magnetar_proto::pb::Schema, ClientError> {
        let topic = self
            .binding
            .with_locked(|_, conn| conn.producer_topic(self.handle).map(str::to_owned))
            .ok_or_else(|| {
                ClientError::Other(format!(
                    "get_schema: producer handle {:?} is no longer registered",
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
}

impl<P: Providers + Send + Sync> Client<P> {
    /// Open a producer.
    ///
    /// Returns once the broker has sent `CommandProducerSuccess`.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Closed`] if the broker closes the producer before it becomes ready (or
    ///   while we wait for the success ack).
    /// - [`ClientError::Other`] if the connection drops mid-open.
    /// - [`ClientError::Broker`] after retryable broker refusals exhaust `OperationRetryConfig`.
    /// - [`ClientError::Other`] when the deadline expires before any broker error is recorded.
    pub async fn open_producer(
        &self,
        req: CreateProducerRequest,
    ) -> Result<Producer<P>, ClientError> {
        let mut deadline = self.operation_timer();
        let mut last_broker_error = None;
        self.open_producer_with_operation_deadline(
            req,
            None,
            deadline.as_mut(),
            &mut last_broker_error,
        )
        .await
    }

    /// Same as [`Self::open_producer`] but with an optional PIP-4 encryption hook.
    /// 1:1 mirror of `magnetar_runtime_tokio::Client::open_producer_with`.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Closed`] if the broker closes the producer before it becomes ready.
    /// - [`ClientError::Other`] if the connection drops mid-open.
    /// - [`ClientError::Broker`] after retryable broker refusals exhaust `OperationRetryConfig`.
    pub async fn open_producer_with(
        &self,
        req: CreateProducerRequest,
        encryptor: Option<Arc<dyn MessageEncryptor>>,
    ) -> Result<Producer<P>, ClientError> {
        let mut deadline = self.operation_timer();
        let mut last_broker_error = None;
        self.open_producer_with_operation_deadline(
            req,
            encryptor,
            deadline.as_mut(),
            &mut last_broker_error,
        )
        .await
    }

    /// Deadline-aware producer-open seam used by the engine-generic façade.
    #[doc(hidden)]
    pub async fn open_producer_with_operation_deadline(
        &self,
        req: CreateProducerRequest,
        encryptor: Option<Arc<dyn MessageEncryptor>>,
        mut deadline: Pin<&mut (dyn Future<Output = ()> + Send)>,
        last_broker_error: &mut Option<(i32, String)>,
    ) -> Result<Producer<P>, ClientError> {
        let compression = req.compression;
        let retry_config = self.shared().inner.lock().operation_retry_config().clone();
        let mut attachment_failures = 0_u32;
        // Pulsar requires a `CommandLookupTopic` round-trip before opening a producer or
        // consumer: lookup is what triggers the broker to acquire ownership of the topic's
        // namespace bundle. Skipping it works only when the bundle has already been activated
        // by some prior operation; a fresh broker rejects `CommandProducer` with
        // `ServerError::ServiceNotReady` ("not served by this instance, please redo the
        // lookup"). Mirrors `magnetar-runtime-tokio`'s `Client::open_producer_with` and Java's
        // `PulsarClientImpl#createProducerAsync`.
        //
        // ADR-0039 routing: detect `proxy_through_service_url = true` via
        // [`Routing::lookup_topic_target_with_operation_deadline`], then dispatch via
        // [`Routing::resolve_target`].
        // On a client built via `connect_plain_supervised`, the `Proxy` branch routes
        // through the per-broker connection pool (`crate::pool`); on `connect_plain` /
        // `from_parts` clients the pool is `None` and the branch surfaces
        // `ProxyUnsupportedOnUnsupervisedClient`.
        loop {
            let (target, landed_on) = self
                .routing
                .lookup_topic_target_with_operation_deadline(
                    &req.topic,
                    deadline.as_mut(),
                    last_broker_error,
                )
                .await?;
            let target_shared = moonpool_core::select! {
                biased;
                () = deadline.as_mut() => {
                    return Err(operation_deadline_error(
                        "producer target resolution",
                        last_broker_error.clone(),
                    ));
                }
                result = self.routing.resolve_target(&target, &landed_on, &req.topic) => result?,
            };
            target_shared.fail_if_no_driver()?;
            if operation_deadline_expired(deadline.as_mut()) {
                return Err(operation_deadline_error(
                    "producer open",
                    last_broker_error.clone(),
                ));
            }
            let (handle, slot) = {
                let mut conn = target_shared.inner.lock();
                let handle = conn.create_producer(req.clone());
                let slot = conn
                    .producer(handle)
                    .cloned()
                    .expect("just-created producer slot must exist");
                (handle, slot)
            };
            target_shared.driver_waker.notify_one();
            let mut guard = PendingProducerOpenGuard::new(target_shared.clone(), handle);
            let wait_shared = target_shared.clone();
            let ready = wait_producer_ready(&wait_shared, handle);
            tokio::pin!(ready);
            let ready_result = moonpool_core::select! {
                biased;
                () = deadline.as_mut() => {
                    let last = target_shared
                        .inner
                        .lock()
                        .producer_last_open_error(handle)
                        .or_else(|| last_broker_error.clone());
                    Err(operation_deadline_error("producer open", last))
                }
                result = ready.as_mut() => result,
            };
            match ready_result {
                Ok(()) => {
                    guard.disarm();
                    let producer_name = slot.state.lock().name.clone().unwrap_or_default();
                    tracing::info!(
                        topic = %slot.identity.topic,
                        producer_name = %producer_name,
                        handle = ?handle,
                        access_mode = ?slot.identity.access_mode,
                        "producer created"
                    );
                    let producer =
                        Producer::assemble(target_shared, handle, slot, compression, encryptor);
                    self.routing.register_binding(
                        HandleKind::Producer,
                        handle.0,
                        &producer.binding,
                    );
                    return Ok(producer);
                }
                Err(ClientError::Broker { code, message })
                    if magnetar_proto::is_retryable_broker_error(
                        magnetar_proto::OperationKind::ProducerOpen,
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
                                "producer open retry",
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

struct PendingProducerOpenGuard {
    shared: Arc<ConnectionShared>,
    handle: ProducerHandle,
    armed: bool,
}

impl PendingProducerOpenGuard {
    fn new(shared: Arc<ConnectionShared>, handle: ProducerHandle) -> Self {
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

impl Drop for PendingProducerOpenGuard {
    fn drop(&mut self) {
        if self.armed {
            self.shared.inner.lock().cancel_producer_open(self.handle);
            self.shared.operation_cancel_notify.notify_waiters();
            self.shared.driver_waker.notify_one();
        }
    }
}

/// Future returned by [`Producer::send`].
///
/// Polls until the matching [`OpOutcome::SendReceipt`] /
/// [`OpOutcome::SendError`] lands inside the sans-io state machine. NO
/// channel.
///
/// The future holds no memory reservation once the publish is queued: the
/// reservation travels with the publish's pending op and is released when
/// the broker answers, the send times out, or the producer or connection
/// fails it — dropping this future does not release it (issue #867,
/// [ADR-0111](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0111-share-one-memory-limit-controller-per-client.md)).
/// `FailImmediately` surfaces an [`EngineError::MemoryLimitExceeded`] on
/// overflow, while `ProducerBlock` parks the future on the client-wide
/// [`ConnectionShared::memory_limit`] until a release anywhere in the
/// client; while parked it owns only its waiter, which `Drop` cancels. See
/// [ADR-0022](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0022-memory-limit-producer-block-moonpool.md)
/// for the moonpool-specific fairness contract under
/// [`moonpool_core::Providers`]. 1:1 mirror of the tokio engine.
///
/// [`EngineError::MemoryLimitExceeded`]: crate::EngineError::MemoryLimitExceeded
/// [`ConnectionShared::memory_limit`]: crate::ConnectionShared::memory_limit
#[derive(Debug)]
pub struct SendFut {
    handle: ProducerHandle,
    state: SendState,
}

#[derive(Debug)]
enum SendState {
    Completed,
    Pending {
        sequence_id: SequenceId,
        /// The producer slot, to type a terminal outcome (issue #935).
        slot: Arc<magnetar_proto::ProducerSlot>,
        /// The producer's binding: a re-home moves the send's outcome and waker with the
        /// producer, so the outcome is read wherever the producer rides now (issue #935).
        binding: Arc<HandleBinding>,
    },
    /// `send()` returned an error synchronously (e.g. producer not yet
    /// open, compression not wired). We surface it on the first `poll`.
    Failed {
        error: Option<ClientError>,
    },
    /// `MemoryLimitPolicy::ProducerBlock` saw the client-wide budget full on
    /// the synchronous fast path. Each `poll` retries through
    /// `MemoryLimitController::poll_reserve`; on success the reserved message
    /// is queued and the state transitions to `Pending`; on failure the waker
    /// stays parked under `waiter` until a release anywhere in the client.
    /// `msg` is boxed so this variant doesn't dominate the `SendState`
    /// discriminant size.
    Reserving {
        msg: Box<OutgoingMessage>,
        publish_time_ms: u64,
        bytes: u64,
        waiter: Option<magnetar_proto::MemoryWaiterId>,
        /// The producer slot, to map a rejection by its cause (issue #935).
        slot: Arc<magnetar_proto::ProducerSlot>,
        /// The producer's binding, which names the connection to wake once queued (issue #935).
        binding: Arc<HandleBinding>,
    },
}

impl Drop for SendFut {
    fn drop(&mut self) {
        if let SendState::Pending {
            sequence_id,
            binding,
            ..
        } = &self.state
        {
            binding.with_locked(|_, conn| conn.abandon_send(self.handle, *sequence_id));
        }
        // Dropped while `ProducerBlock` still held the send back: the
        // message never reached the state machine, so it is cancelled —
        // never published, no error surfaced (ADR-0111). Cancel the
        // registration so a later release does not wake a dead future; a
        // drained (stale) id is a no-op. 1:1 with the tokio engine.
        if let SendState::Reserving {
            bytes,
            waiter,
            binding,
            ..
        } = &self.state
        {
            tracing::debug!(
                producer_id = self.handle.0,
                payload_len = *bytes,
                "send dropped while waiting for memory budget; message not published"
            );
            if let Some(waiter) = waiter {
                binding.current().memory_limit.cancel_waiter(*waiter);
            }
        }
    }
}

impl Future for SendFut {
    type Output = Result<MessageId, ClientError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Snapshot fields before borrowing `state` mutably to keep the
        // borrow checker happy.
        let handle = self.handle;

        // `Reserving` needs to move `msg` out of `self.state`; handle it
        // before the borrow.
        if let SendState::Reserving {
            bytes,
            waiter,
            binding,
            ..
        } = &mut self.state
        {
            let memory_limit = binding.current().memory_limit.clone();
            let Poll::Ready(reservation) = memory_limit.poll_reserve(*bytes, waiter, cx.waker())
            else {
                return Poll::Pending;
            };
            // Reserved (and the registration removed): move the message out
            // of the state.
            let reserved = std::mem::replace(&mut self.state, SendState::Failed { error: None });
            if let SendState::Reserving {
                msg,
                publish_time_ms,
                slot,
                binding,
                ..
            } = reserved
            {
                // ADR-0011 — invariant #3. Engine-provided monotonic clock so
                // `Reserving → Pending` transitions stamp deterministic Instants into the
                // proto state machine. The same per-slot hot path as
                // `Producer::queue_send` (ADR-0038), so a rejection keeps its typed cause
                // and maps exactly like the fast path (issue #935). Mirror of tokio.
                let now = binding.current().now_instant();
                let result = slot.try_queue_send_reserved(*msg, reservation, publish_time_ms, now);
                let shared = binding.current();
                shared.driver_waker.notify_one();
                match result {
                    // Fall through to the normal match so we attempt to
                    // take the outcome immediately.
                    Ok(seq) => {
                        self.state = SendState::Pending {
                            sequence_id: seq,
                            slot,
                            binding,
                        };
                    }
                    // The state machine rejected the send and released the
                    // reservation. Mapped by cause exactly like the fast path (issue #935).
                    Err(err) => {
                        return Poll::Ready(Err(rejected_send_error(&shared, &slot, &err)));
                    }
                }
            }
        }

        match &mut self.state {
            SendState::Failed { error } => {
                let err = error
                    .take()
                    .unwrap_or_else(|| ClientError::Other("send future polled after error".into()));
                Poll::Ready(Err(err))
            }
            SendState::Pending {
                sequence_id,
                slot,
                binding,
            } => {
                let key = PendingOpKey::Send(handle, *sequence_id);
                let slot = slot.clone();
                let outcome = binding.with_locked(|_, conn| {
                    let outcome = conn.take_outcome(key);
                    if outcome.is_none() {
                        conn.register_waker(key, cx.waker().clone());
                    }
                    outcome
                });
                if let Some(outcome) = outcome {
                    self.state = SendState::Completed;
                    Poll::Ready(translate_send_outcome(outcome, &slot))
                } else {
                    Poll::Pending
                }
            }
            SendState::Reserving { .. } => unreachable!("Reserving handled above"),
            SendState::Completed => Poll::Ready(Err(ClientError::Other(
                "send future polled after completion".into(),
            ))),
        }
    }
}

/// Map a synchronous send rejection by its cause (issue #935): a broker-terminal slot
/// surfaces its typed failure, a driver-less connection or a slot its connection's terminal
/// sweep closed `PeerClosed` (ADR-0059, ADR-0166), a user-closed producer `Closed`; any other
/// rejection concerns the message itself (e.g. too large with chunking disabled) and is
/// `Other("send: …")`. Shared by the fast path and the memory-reserving path so one condition has
/// one error shape. 1:1 with the tokio engine.
///
/// Takes only the per-slot mutex, never the global one (ADR-0038).
fn rejected_send_error(
    shared: &ConnectionShared,
    slot: &magnetar_proto::ProducerSlot,
    err: &magnetar_proto::ProducerError,
) -> ClientError {
    if let Some(failure) = slot.terminal_failure() {
        return ClientError::Terminated(failure);
    }
    // ADR-0166: the terminal sweep wakes the in-flight sends before the driver latches
    // `no_driver`, so a send issued in between must read the sweep's own per-slot marker.
    if shared.no_driver.load(std::sync::atomic::Ordering::SeqCst) || slot.closed_by_terminal_sweep()
    {
        return ClientError::PeerClosed;
    }
    match err {
        magnetar_proto::ProducerError::Closed => ClientError::Closed,
        other => ClientError::Other(format!("send: {other}")),
    }
}

fn translate_send_outcome(
    outcome: OpOutcome,
    slot: &magnetar_proto::ProducerSlot,
) -> Result<MessageId, ClientError> {
    match outcome {
        OpOutcome::SendReceipt { message_id, .. } => Ok(message_id),
        OpOutcome::SendError { code, message, .. } => Err(ClientError::Broker { code, message }),
        // Issue #935: a broker-terminalized producer types the drained send; a
        // connection-level terminal drop stays `PeerClosed`.
        OpOutcome::Terminal { .. } => Err(slot
            .terminal_failure()
            .map_or(ClientError::PeerClosed, ClientError::Terminated)),
        other => Err(ClientError::Other(format!(
            "unexpected send outcome: {other:?}"
        ))),
    }
}

/// Helper future to wait for a generic request outcome.
struct RequestFut {
    shared: Arc<ConnectionShared>,
    request_id: magnetar_proto::RequestId,
}

impl Future for RequestFut {
    type Output = OpOutcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let key = PendingOpKey::Request(self.request_id);
        let mut conn = self.shared.inner.lock();
        if let Some(outcome) = conn.take_outcome(key) {
            drop(conn);
            return Poll::Ready(outcome);
        }
        conn.register_waker(key, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for RequestFut {
    /// Drop-time cleanup: hand a cancelled producer-side request future (close-producer,
    /// get-schema) to the connection, which clears its waker, discards an outcome that landed
    /// just before the drop and arranges for the broker's reply to record none. A cancelled
    /// `close()` keeps failing the producer's pending sends when the broker answers it. Mirrors
    /// the tokio engine's
    /// [`magnetar_runtime_tokio::producer::RequestFut::drop`]; see
    /// [`magnetar_proto::Connection::abandon_request_waiter`]. Lookup multi-agent review
    /// MEDIUM-4; ADR-0024 four-layer parity.
    fn drop(&mut self) {
        self.shared
            .inner
            .lock()
            .abandon_request_waiter(self.request_id);
    }
}

/// Future that selectively removes this producer's events from the
/// connection's semantic event queue until the expected
/// [`ConnectionEvent::ProducerReady`] (or a terminal
/// `ProducerClosedByBroker` / `Closed`) lands for the given handle.
///
/// Mirrors the tokio engine's `EventWaitFut::ProducerReady`. Unlike
/// [`RequestFut`] this watches an event stream, not a single outcome
/// slot, because the broker emits `CommandProducerSuccess` separately
/// from any request-correlated outcome — the sans-io layer surfaces it
/// as `ProducerReady`.
///
/// The dedicated event notification is owned and polled before connection
/// state is inspected. It therefore remains registered across `Pending` and
/// cannot miss a driver `notify_waiters()` that races with the state check.
/// Keeping it separate from `driver_waker` also prevents this waiter from
/// consuming outbound-work permits intended for the driver loop.
/// Events for other producer handles remain queued for their owning waiters.
struct ProducerReadyFut {
    shared: Arc<ConnectionShared>,
    handle: ProducerHandle,
    notification: Option<Pin<Box<tokio::sync::futures::OwnedNotified>>>,
}

impl Future for ProducerReadyFut {
    type Output = Result<(), ClientError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let notification = this
                .notification
                .get_or_insert_with(|| Box::pin(this.shared.event_waker.clone().notified_owned()));
            let notified = notification.as_mut().poll(cx);

            let mut conn = this.shared.inner.lock();
            loop {
                match conn.poll_event_if(|event| {
                    matches!(
                        event,
                        ConnectionEvent::ProducerReady { handle, .. }
                            | ConnectionEvent::ProducerClosedByBroker { handle, .. }
                            | ConnectionEvent::ProducerOpenFailed { handle, .. }
                            if *handle == this.handle
                    )
                }) {
                    Some(ConnectionEvent::ProducerReady { handle, .. }) => {
                        if handle == this.handle {
                            return Poll::Ready(Ok(()));
                        }
                    }
                    Some(ConnectionEvent::ProducerClosedByBroker {
                        handle,
                        assigned_broker_service_url,
                    }) => {
                        if handle == this.handle {
                            // Broker-forced close — degraded-but-recovering
                            // (warn! per ADR-0054 §2.1); the open future
                            // surfaces `Closed` and the caller decides. Mirror
                            // of the tokio engine's `EventWaitFut` arm.
                            let topic = conn
                                .producer(handle)
                                .map_or_default(|s| s.identity.topic.clone());
                            tracing::warn!(
                                handle = ?handle,
                                topic = %topic,
                                assigned_broker_service_url = assigned_broker_service_url
                                    .as_deref()
                                    .map(crate::log_fields::truncate_broker_str),
                                "broker closed producer while waiting for ProducerReady"
                            );
                            return Poll::Ready(Err(ClientError::Closed));
                        }
                    }
                    Some(ConnectionEvent::ProducerOpenFailed {
                        handle,
                        code,
                        message,
                    }) => {
                        if handle == this.handle {
                            return Poll::Ready(Err(ClientError::Broker { code, message }));
                        }
                    }
                    Some(_) => {}
                    None => break,
                }
            }

            // The durable bit is a reset-race fallback. Drain a queued
            // ProducerReady first so readiness events do not accumulate.
            if conn.producer_has_ever_attached(this.handle) {
                return Poll::Ready(Ok(()));
            }

            if conn.is_closed() {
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

async fn wait_producer_ready(
    shared: &Arc<ConnectionShared>,
    handle: ProducerHandle,
) -> Result<(), ClientError> {
    ProducerReadyFut {
        shared: shared.clone(),
        handle,
        notification: None,
    }
    .await
}

#[cfg(test)]
mod tests {
    use std::future::Future as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake};
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use magnetar_proto::producer::OutgoingMessage;
    use magnetar_proto::types::{CompressionKind, ProducerHandle};
    use magnetar_proto::{ConnectionConfig, CreateProducerRequest, encode_command, pb};
    use moonpool_core::TokioProviders;

    use super::Producer;
    use crate::client::{Client, ClientError};
    use crate::{ConnectionShared, MoonpoolEngine};

    struct WakeCounter(AtomicUsize);

    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn producer_ready_waiter_registers_before_returning_pending() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let mut future = std::pin::pin!(super::ProducerReadyFut {
            shared: shared.clone(),
            handle: ProducerHandle(42),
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
            let first = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/first-concurrent-producer".to_owned(),
                ..Default::default()
            });
            let second_request_id = conn.peek_next_request_id_for_test();
            let second = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/second-concurrent-producer".to_owned(),
                ..Default::default()
            });
            (first, second, second_request_id)
        };
        let error = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id: second_request_id,
                error: pb::ServerError::AuthorizationError as i32,
                message: "second producer denied".to_owned(),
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
        let mut first_waiter = std::pin::pin!(super::ProducerReadyFut {
            shared: shared.clone(),
            handle: first,
            notification: None,
        });
        let mut second_waiter = std::pin::pin!(super::ProducerReadyFut {
            shared,
            handle: second,
            notification: None,
        });
        assert!(first_waiter.as_mut().poll(&mut cx).is_pending());
        assert!(matches!(
            second_waiter.as_mut().poll(&mut cx),
            Poll::Ready(Err(ClientError::Broker { code, ref message }))
                if code == pb::ServerError::AuthorizationError as i32
                    && message == "second producer denied"
        ));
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

    /// `CommandSendReceipt` for `sequence_id` of `handle`, as the broker
    /// would send it.
    fn receipt_bytes(handle: ProducerHandle, sequence_id: u64) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::SendReceipt as i32,
            send_receipt: Some(pb::CommandSendReceipt {
                producer_id: handle.0,
                sequence_id,
                message_id: Some(pb::MessageIdData {
                    ledger_id: 1,
                    entry_id: sequence_id,
                    ..Default::default()
                }),
                highest_sequence_id: None,
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &cmd).expect("encode CommandSendReceipt");
        buf
    }

    /// Spin up a `ConnectionShared` whose inner state machine has completed
    /// the handshake, so `create_producer` runs cleanly without erroring
    /// on protocol-state checks.
    fn handshake_complete_shared() -> Arc<ConnectionShared> {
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
    fn dropped_pending_send_does_not_retain_receipt_outcome() {
        let shared = handshake_complete_shared();
        let handle = shared
            .inner
            .lock()
            .create_producer(CreateProducerRequest::default());
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let future = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"payload"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 7,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        let sequence_id = match &future.state {
            super::SendState::Pending { sequence_id, .. } => *sequence_id,
            _ => panic!("send must be pending"),
        };
        drop(future);
        let receipt = pb::BaseCommand {
            r#type: pb::base_command::Type::SendReceipt as i32,
            send_receipt: Some(pb::CommandSendReceipt {
                producer_id: handle.0,
                sequence_id: sequence_id.0,
                message_id: Some(pb::MessageIdData {
                    ledger_id: 1,
                    entry_id: 1,
                    ..Default::default()
                }),
                highest_sequence_id: None,
            }),
            ..Default::default()
        };
        let mut bytes = BytesMut::new();
        encode_command(&mut bytes, &receipt).expect("encode receipt");
        let mut conn = shared.inner.lock();
        conn.handle_bytes(Instant::now(), &bytes).expect("receipt");
        assert_eq!(conn.producer_pending_count(handle), 0);
        assert!(
            conn.take_outcome(magnetar_proto::PendingOpKey::Send(handle, sequence_id))
                .is_none()
        );
    }

    #[test]
    fn completed_send_no_longer_owns_pending_operation() {
        use std::future::Future;
        let shared = handshake_complete_shared();
        let handle = shared
            .inner
            .lock()
            .create_producer(CreateProducerRequest::default());
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let mut future = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"payload"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 7,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        let sequence_id = match &future.state {
            super::SendState::Pending { sequence_id, .. } => *sequence_id,
            _ => panic!("pending"),
        };
        let receipt = pb::BaseCommand {
            r#type: pb::base_command::Type::SendReceipt as i32,
            send_receipt: Some(pb::CommandSendReceipt {
                producer_id: handle.0,
                sequence_id: sequence_id.0,
                message_id: Some(pb::MessageIdData {
                    ledger_id: 1,
                    entry_id: 1,
                    ..Default::default()
                }),
                highest_sequence_id: None,
            }),
            ..Default::default()
        };
        let mut bytes = BytesMut::new();
        encode_command(&mut bytes, &receipt).expect("encode");
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &bytes)
            .expect("receipt");
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            std::pin::Pin::new(&mut future).poll(&mut cx),
            std::task::Poll::Ready(Ok(_))
        ));
        assert!(!matches!(future.state, super::SendState::Pending { .. }));
        assert!(matches!(
            std::pin::Pin::new(&mut future).poll(&mut cx),
            std::task::Poll::Ready(Err(ClientError::Other(message)))
                if message == "send future polled after completion"
        ));
    }

    /// Capture the per-slot Arc for a `handle` known to be in the registry.
    fn slot_for(
        shared: &Arc<ConnectionShared>,
        handle: ProducerHandle,
    ) -> Arc<magnetar_proto::ProducerSlot> {
        shared
            .inner
            .lock()
            .producer(handle)
            .cloned()
            .expect("test producer slot must exist")
    }

    /// Placeholder slot for tests that intentionally use an unknown handle.
    fn stub_slot_for_test(handle: ProducerHandle) -> Arc<magnetar_proto::ProducerSlot> {
        magnetar_proto::ProducerSlot::new(
            magnetar_proto::ProducerIdentity {
                handle,
                topic: String::new(),
                access_mode: pb::ProducerAccessMode::Shared,
            },
            magnetar_proto::producer::ProducerState::new(
                handle,
                String::new(),
                CompressionKind::None,
                0,
            ),
        )
    }

    /// Deterministic, dependency-free PIP-4 encryptor stub: XORs every payload
    /// byte with a fixed key and stamps the canonical encryption metadata
    /// fields. Records the last plaintext it saw so tests can assert the
    /// encrypt hook ran on the pre-encryption bytes. 1:1 mirror of the tokio
    /// engine's stub (ADR-0024 cross-runtime parity).
    #[derive(Debug, Default)]
    struct XorEncryptor {
        seen_plaintext: std::sync::Mutex<Option<Vec<u8>>>,
    }

    const XOR_KEY: u8 = 0x5A;

    impl crate::crypto::MessageEncryptor for XorEncryptor {
        fn encrypt(
            &self,
            plaintext: &[u8],
            metadata: &mut pb::MessageMetadata,
        ) -> Result<Bytes, crate::crypto::EncryptError> {
            *self.seen_plaintext.lock().unwrap() = Some(plaintext.to_vec());
            metadata.encryption_keys.push(pb::EncryptionKeys {
                key: "xor-test".to_owned(),
                value: Bytes::from_static(b"k"),
                metadata: Vec::new(),
            });
            metadata.encryption_algo = Some("XOR-TEST".to_owned());
            metadata.encryption_param = Some(Bytes::from_static(b"iv"));
            Ok(Bytes::from(
                plaintext.iter().map(|b| b ^ XOR_KEY).collect::<Vec<u8>>(),
            ))
        }
    }

    /// `send` with a PIP-4 encryptor wired stamps the encryption metadata and
    /// hands the ciphertext (not the plaintext) to the sans-io layer. We observe
    /// the encrypt hook fired against the original plaintext; the resulting send
    /// enqueues a pending op (no driver running drains it). 1:1 with the tokio
    /// `send_encrypts_payload_and_stamps_metadata`.
    #[tokio::test(flavor = "current_thread")]
    async fn send_encrypts_payload_and_stamps_metadata() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/encrypt".to_owned(),
                ..Default::default()
            })
        };
        let encryptor = Arc::new(XorEncryptor::default());
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            Some(encryptor.clone()),
        );
        let _fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"plain-secret"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 12,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        assert_eq!(
            encryptor.seen_plaintext.lock().unwrap().as_deref(),
            Some(b"plain-secret".as_slice()),
            "encrypt hook must see the pre-encryption payload",
        );
        assert!(
            producer.pending_count() >= 1,
            "expected pending encrypted send; got {}",
            producer.pending_count()
        );
    }

    /// Encryptor that always fails. Exercises the producer-side encrypt-error
    /// branch (`send` surfaces `ClientError::Other("encrypt: …")`). 1:1 with the
    /// tokio `send_encrypt_failure_surfaces_error`.
    #[derive(Debug, Default)]
    struct FailingEncryptor;

    impl crate::crypto::MessageEncryptor for FailingEncryptor {
        fn encrypt(
            &self,
            _plaintext: &[u8],
            _metadata: &mut pb::MessageMetadata,
        ) -> Result<Bytes, crate::crypto::EncryptError> {
            Err(crate::crypto::EncryptError::new(
                "forced encrypt failure (test)",
            ))
        }
    }

    /// A failing encryptor makes `send` resolve to `ClientError::Other` and the
    /// payload never reaches the sans-io layer (no pending op). 1:1 with the
    /// tokio `send_encrypt_failure_surfaces_error`.
    #[tokio::test(flavor = "current_thread")]
    async fn send_encrypt_failure_surfaces_error() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/encrypt-fail".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            Some(Arc::new(FailingEncryptor)),
        );
        let res = producer
            .send(OutgoingMessage {
                payload: Bytes::from_static(b"plain"),
                metadata: pb::MessageMetadata::default(),
                uncompressed_size: 5,
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            })
            .await;
        let err = res.expect_err("encrypt failure must surface");
        assert!(
            format!("{err}").contains("encrypt:"),
            "expected encrypt-error message, got {err:?}"
        );
        assert_eq!(
            producer.pending_count(),
            0,
            "a failed encrypt must not enqueue a send"
        );
    }

    /// Smoke test: a freshly-constructed producer reports defaults that
    /// match the sans-io layer (no sends pushed, none pending, no name).
    #[tokio::test(flavor = "current_thread")]
    async fn fresh_producer_reports_defaults() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/defaults".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        assert_eq!(producer.pending_count(), 0);
        assert_eq!(producer.last_sequence_id(), -1);
        assert!(!producer.is_closed());
        assert_eq!(producer.name(), "");
        assert_eq!(producer.topic(), "persistent://public/default/defaults");
        assert_eq!(producer.compression(), CompressionKind::None);
        let stats = producer.stats();
        assert_eq!(stats.total_msgs_sent, 0);
        assert_eq!(stats.pending_queue_size, 0);
    }

    /// `send` on a freshly-opened (post-handshake) producer enqueues the
    /// frame into the sans-io state machine; `pending_count` flips to 1
    /// because no driver is running to drain the `CommandSendReceipt`.
    #[tokio::test(flavor = "current_thread")]
    async fn send_enqueues_pending_op() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/enqueue".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        let _fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"hello"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 5,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        assert!(
            producer.pending_count() >= 1,
            "expected pending send; got {}",
            producer.pending_count()
        );
    }

    /// ADR-0166 (issue #956): the terminal sweep wakes the in-flight send before the driver
    /// latches `no_driver`, so its caller can send again in between. That later send must fail
    /// with `PeerClosed` like the in-flight one, not with the user-close `Closed`, and the
    /// producer must already report itself terminal. The sweep is run by hand and the latch
    /// left unset, which is exactly the window. 1:1 with the tokio engine.
    #[tokio::test(flavor = "current_thread")]
    async fn send_rejected_behind_the_terminal_sweep_is_peer_closed() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().create_producer(CreateProducerRequest {
            topic: "persistent://public/default/behind-the-sweep".to_owned(),
            ..Default::default()
        });
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let message = |payload: &'static [u8]| OutgoingMessage {
            payload: Bytes::from_static(payload),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: payload.len() as u32,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        };
        let in_flight = producer.send(message(b"in-flight"));
        {
            let mut conn = shared.inner.lock();
            conn.mark_disconnected();
            conn.fail_all_pending("peer closed");
        }
        assert!(
            !shared.is_no_driver(),
            "the driver has not latched no_driver yet"
        );
        let in_flight = in_flight.await;
        assert!(
            matches!(in_flight, Err(ClientError::PeerClosed)),
            "the swept in-flight send is a peer loss, got {in_flight:?}"
        );
        assert!(
            producer.is_terminal(),
            "a producer its connection's sweep closed is terminal before the latch"
        );
        let behind = producer.send(message(b"behind-the-sweep")).await;
        assert!(
            matches!(behind, Err(ClientError::PeerClosed)),
            "a send issued behind the terminal sweep must fail with PeerClosed, got {behind:?}"
        );
    }

    /// `send` with a non-`None` compression codec yields a `SendFut` that
    /// resolves to `ClientError::Other` on the first poll. Until the
    /// moonpool engine ships a runtime codec, the producer refuses to
    /// hand mis-labelled bytes to the state machine.
    #[tokio::test(flavor = "current_thread")]
    async fn send_with_compression_returns_error() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/zstd".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::Zstd, None);
        let res = producer
            .send(OutgoingMessage {
                payload: Bytes::from_static(b"hello"),
                metadata: pb::MessageMetadata::default(),
                uncompressed_size: 5,
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            })
            .await;
        let err = res.expect_err("expected error for unwired compression");
        let s = format!("{err}");
        assert!(
            s.contains("not yet wired"),
            "expected compression-not-wired message, got {s:?}"
        );
    }

    /// `flush()` on a quiescent producer returns immediately. Idempotency
    /// guarantee mirrored from the tokio engine.
    #[tokio::test(flavor = "current_thread")]
    async fn flush_quiescent_is_noop() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/flush-ok".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(producer.pending_count(), 0);
        tokio::time::timeout(Duration::from_secs(1), producer.flush())
            .await
            .expect("flush should resolve on quiescent producer")
            .expect("flush ok");
    }

    /// A producer with one queued send that a supervised reset then moved out of the live
    /// `pending` queue into the connection's snapshot bucket, where it stays until the
    /// re-attachment is acknowledged: the send is still unacknowledged by the broker.
    fn producer_with_send_relocated_by_reset() -> (Arc<ConnectionShared>, Producer<TokioProviders>)
    {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            let h = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/flush-relocated".to_owned(),
                ..Default::default()
            });
            let _ = conn.send(
                h,
                OutgoingMessage {
                    payload: Bytes::from_static(b"x"),
                    metadata: pb::MessageMetadata::default(),
                    uncompressed_size: 1,
                    num_messages: 1,
                    txn_id: None,
                    source_message_id: None,
                },
                1_700_000_000_000,
                Instant::now(),
            );
            conn.reset();
            h
        };
        assert_eq!(
            shared.inner.lock().in_flight_publish_snapshot_len(handle),
            1,
            "precondition: the reset must relocate the send into the snapshot bucket"
        );
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared.clone(), handle, slot, CompressionKind::None, None);
        (shared, producer)
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn flush_with_timeout_times_out_while_a_reset_holds_the_send_in_the_snapshot() {
        let (_shared, producer) = producer_with_send_relocated_by_reset();
        // No driver runs, so the re-attachment is never acknowledged and the send never is.
        let outcome = tokio::time::timeout(Duration::from_millis(50), producer.flush()).await;
        assert!(
            outcome.is_err(),
            "flush must keep waiting while the send is unacknowledged in the reset snapshot \
             bucket, got {outcome:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pending_count_includes_the_send_a_reset_moved_into_the_snapshot() {
        let (_shared, producer) = producer_with_send_relocated_by_reset();
        assert_eq!(
            producer.pending_count(),
            1,
            "a send relocated by a reset is still queued and unacknowledged by the broker"
        );
    }

    /// Producer façade is `Clone` (cheap Arc bump). Confirm both clones
    /// share the same handle.
    #[test]
    fn producer_clones_share_handle() {
        use std::future::Future as _;
        use std::task::{Context, Poll};

        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/clone".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        let clone = producer.clone();
        assert_eq!(producer.handle(), clone.handle());
        assert_eq!(producer.compression(), clone.compression());

        // Moonpool 0.9 drives `SimProviders` workloads on its own executor,
        // with no ambient Tokio runtime. A producer-open waiter must therefore
        // be able to park without spawning a Tokio helper task.
        let pending_shared = ConnectionShared::new(ConnectionConfig::default());
        let mut future = std::pin::pin!(super::wait_producer_ready(
            &pending_shared,
            ProducerHandle(0),
        ));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));

        // Two concurrent producer-open waiters must not consume each other's
        // readiness events. Queue the second producer's acknowledgement first,
        // wait for the first producer, then confirm the second waiter can still
        // observe its already-queued event.
        let shared = handshake_complete_shared();
        let (first, second) = {
            let mut conn = shared.inner.lock();
            let first = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/ready-first".to_owned(),
                ..Default::default()
            });
            let second = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/ready-second".to_owned(),
                ..Default::default()
            });
            (first, second)
        };
        for request_id in [1, 0] {
            let command = pb::BaseCommand {
                r#type: pb::base_command::Type::ProducerSuccess as i32,
                producer_success: Some(pb::CommandProducerSuccess {
                    request_id,
                    producer_name: format!("producer-{request_id}"),
                    last_sequence_id: Some(-1),
                    schema_version: None,
                    producer_ready: Some(true),
                    topic_epoch: Some(0),
                }),
                ..Default::default()
            };
            let mut frame = BytesMut::new();
            encode_command(&mut frame, &command).expect("encode CommandProducerSuccess");
            shared
                .inner
                .lock()
                .handle_bytes(Instant::now(), &frame)
                .expect("handle CommandProducerSuccess");
        }
        futures::executor::block_on(super::wait_producer_ready(&shared, first))
            .expect("first producer becomes ready");
        let mut second_wait = std::pin::pin!(super::wait_producer_ready(&shared, second));
        assert!(
            matches!(second_wait.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
            "first waiter must leave the second producer's event queued"
        );
    }

    /// `Client::open_producer` against `TokioProviders` resolves at the
    /// type level. We can't construct a `Client` without a real
    /// connection, so the bound is checked through the free function
    /// below.
    #[allow(dead_code)]
    fn _open_producer_bounds<P: moonpool_core::Providers>(
        client: &Client<P>,
        req: CreateProducerRequest,
    ) -> impl std::future::Future<Output = Result<super::Producer<P>, super::ClientError>> + '_
    {
        client.open_producer(req)
    }

    /// Smoke: `Client::connect_plain` is generic over `TokioProviders` and
    /// the engine's surface composes with the producer module.
    #[test]
    #[allow(clippy::let_underscore_future, clippy::no_effect_underscore_binding)]
    fn open_producer_compiles_against_tokio_providers() {
        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        let _client_fut =
            Client::connect_plain(&engine, "127.0.0.1:6650", ConnectionConfig::default());
    }

    /// `send` reserves payload bytes against the configured memory budget
    /// (FailImmediately policy). Once enqueued, `ConnectionShared::memory_limit`
    /// reflects the reservation. The reservation belongs to the queued
    /// publish (ADR-0111): dropping the `SendFut` keeps it, the broker's
    /// receipt releases it.
    #[tokio::test(flavor = "current_thread")]
    async fn send_reserves_and_releases_memory_budget() {
        let cfg = ConnectionConfig {
            memory_limit_bytes: 1024,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        // Seed the handshake by hand so create_producer succeeds.
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/budget".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"abcdef"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 6,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        assert_eq!(
            shared.memory_limit.used_bytes(),
            6,
            "payload bytes must be reserved against the budget"
        );
        // ADR-0111 (op-scoped lifetime, replacing the pre-#867 "dropping the
        // SendFut releases" contract): the bytes belong to the queued publish,
        // so dropping its future keeps them reserved…
        drop(fut);
        assert_eq!(
            shared.memory_limit.used_bytes(),
            6,
            "dropping the SendFut of a queued publish must keep its bytes reserved"
        );
        // …until the broker's receipt takes the publish out of the client.
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &receipt_bytes(handle, 0))
            .expect("receipt");
        assert_eq!(
            shared.memory_limit.used_bytes(),
            0,
            "the receipt releases the reservation"
        );
    }

    /// `send` with a payload larger than the memory budget refuses
    /// synchronously (FailImmediately policy). The budget counter stays at
    /// zero — the reservation never lands.
    #[tokio::test(flavor = "current_thread")]
    async fn send_fails_when_memory_budget_would_overflow() {
        let cfg = ConnectionConfig {
            memory_limit_bytes: 4,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/overflow".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let res = producer
            .send(OutgoingMessage {
                payload: Bytes::from_static(b"too-big-payload"),
                metadata: pb::MessageMetadata::default(),
                uncompressed_size: 15,
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            })
            .await;
        assert!(matches!(
            res,
            Err(super::ClientError::Engine(
                super::super::EngineError::MemoryLimitExceeded { .. }
            ))
        ));
        assert_eq!(
            shared.memory_limit.used_bytes(),
            0,
            "rejected sends must not bump the budget counter"
        );
    }

    /// Regression for the CLI "produce hangs against fresh broker" bug: when the broker
    /// rejects a producer-open with a PERMANENT `CommandError` (e.g.
    /// `AuthorizationError`), the moonpool engine's `wait_producer_ready` must surface
    /// a `ClientError::Broker { code, message }` rather than parking on the driver
    /// waker forever. Mirrors the proto-level
    /// `command_error_on_producer_open_with_permanent_code_emits_producer_open_failed`
    /// test, but covers the engine-side bridge from event to future-result.
    /// `ServiceNotReady` / `MetadataError` / `PersistenceError` are deliberately
    /// NOT used here — those are retryable for producer-open. `TopicNotFound`
    /// is terminal under ADR-0080, but authorization is the sharper regression
    /// case for this bridge.
    #[tokio::test(flavor = "current_thread")]
    async fn wait_producer_ready_surfaces_broker_error() {
        let shared = handshake_complete_shared();
        let (handle, request_id) = {
            let mut conn = shared.inner.lock();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/forbidden".to_owned(),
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

        // The fix replaces an unbounded wait with a typed Broker error. Hard-cap the await
        // with a tight timeout so a regression would surface as `Elapsed`, not as a hung
        // test process.
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            super::wait_producer_ready(&shared, handle),
        )
        .await
        .expect("producer-ready future must resolve (regression: previously hung)");
        match res {
            Err(super::ClientError::Broker { code, message }) => {
                assert_eq!(code, pb::ServerError::AuthorizationError as i32);
                assert_eq!(message, "not authorized");
            }
            other => panic!("expected ClientError::Broker, got {other:?}"),
        }
    }

    /// `ProducerBlock`: an overflowing send must NOT error synchronously.
    /// The `SendFut` parks in the `Reserving` state with a waiter
    /// registered on the client-wide `ConnectionShared::memory_limit`. We
    /// poll the future once via `noop_waker` to land it in `Pending`, then
    /// verify the controller carries our registration.
    #[tokio::test(flavor = "current_thread")]
    async fn producer_block_parks_on_overflow_instead_of_erroring() {
        use std::future::Future as _;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let cfg = ConnectionConfig {
            memory_limit_bytes: 4,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        // Pre-fill the budget so the next `send` cannot reserve.
        let _seed = shared
            .memory_limit
            .try_reserve(4)
            .expect("seeding the budget at the limit");

        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/block".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let mut fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"overflow"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 8,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        // Poll once: the future must park a waiter on the budget and
        // return `Poll::Pending`.
        let waker = futures_task_waker();
        let mut cx = Context::from_waker(&waker);
        let poll = Pin::new(&mut fut).poll(&mut cx);
        assert!(
            matches!(poll, Poll::Pending),
            "ProducerBlock must park instead of erroring (got {poll:?})"
        );
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            1,
            "Reserving must register exactly one waiter"
        );
        // Drop the future: the registered waiter must be cancelled so the
        // next release does not wake a dead future.
        drop(fut);
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            0,
            "dropping the SendFut must cancel its registration"
        );
    }

    /// `ProducerBlock`: releasing the held budget drains every parked
    /// waiter, so a later release does not double-wake.
    #[tokio::test(flavor = "current_thread")]
    async fn producer_block_release_drains_wakers() {
        use std::future::Future as _;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let cfg = ConnectionConfig {
            memory_limit_bytes: 4,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        // Saturate the budget so the next `send` parks.
        let seed = shared
            .memory_limit
            .try_reserve(4)
            .expect("seeding the budget at the limit");

        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/release".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let mut fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"AB"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 2,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        let waker = futures_task_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(shared.memory_limit.parked_waiters(), 1);

        // Release the seed reservation. The drain must empty the waiters.
        drop(seed);
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            0,
            "a release must drain every parked waiter"
        );

        // The future never reserved: dropping it leaves nothing behind.
        drop(fut);
        assert_eq!(shared.memory_limit.used_bytes(), 0);
    }

    /// `ProducerBlock`: a fully-released budget completes the parked
    /// reservation on the next poll. We park the future, drop the prior
    /// holder, then re-poll: the future advances from `Reserving` to
    /// `Pending`, the budget counter reflects the new reservation, and no
    /// waiter is left parked.
    #[tokio::test(flavor = "current_thread")]
    async fn producer_block_completes_when_budget_frees_up() {
        use std::future::Future as _;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let cfg = ConnectionConfig {
            memory_limit_bytes: 4,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        let seed = shared.memory_limit.try_reserve(4).expect("seed budget");

        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/free".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let mut fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"ab"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 2,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        let waker = futures_task_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));

        // Free the seed; the drain wakes every parked future.
        drop(seed);
        assert_eq!(shared.memory_limit.used_bytes(), 0);

        // Re-poll: the future reserves its 2 bytes, transitions to
        // `Pending`, and stays pending waiting for the broker receipt
        // (no driver is running here).
        let poll = Pin::new(&mut fut).poll(&mut cx);
        assert!(
            matches!(poll, Poll::Pending),
            "still waiting on broker receipt"
        );
        assert_eq!(
            shared.memory_limit.used_bytes(),
            2,
            "the released budget must have been re-reserved by the parked send"
        );
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            0,
            "successful reservation must remove the registration"
        );

        // ADR-0111: dropping the future keeps the queued publish's bytes;
        // the receipt releases them.
        drop(fut);
        assert_eq!(shared.memory_limit.used_bytes(), 2);
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), &receipt_bytes(handle, 0))
            .expect("receipt");
        assert_eq!(shared.memory_limit.used_bytes(), 0);
    }

    /// `ProducerBlock`: fast-path success when the budget has room takes
    /// the synchronous `queue_send` return on line 242 (no `SendFut` slow
    /// path, no slab insert). Mirrors the `FailImmediately` fast path but
    /// proves the early return on the `ProducerBlock` side.
    #[tokio::test(flavor = "current_thread")]
    async fn producer_block_fast_path_when_budget_available() {
        let cfg = ConnectionConfig {
            memory_limit_bytes: 1024,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/fast".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        // Budget has 1024 free bytes; the 4-byte payload reserves
        // synchronously and takes the fast-path `queue_send` return.
        let fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"fast"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 4,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        assert_eq!(
            shared.memory_limit.used_bytes(),
            4,
            "ProducerBlock fast path must reserve synchronously",
        );
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            0,
            "fast path must not park a waiter",
        );
        // ADR-0111: the reservation belongs to the queued publish, not to the future.
        drop(fut);
        assert_eq!(
            shared.memory_limit.used_bytes(),
            4,
            "dropping the future of a queued publish keeps its bytes reserved",
        );
        assert_eq!(producer.pending_count(), 1);
    }

    /// `ProducerBlock`: when the per-slot queue rejects a publish after a
    /// successful memory reservation, [`SendFut::poll`] must release the
    /// reservation and surface a [`ClientError::Other`] (the `Err` arm of the
    /// inner `match result {}`). We force the error with a stub slot whose
    /// `max_message_size` is 0, so the 3-byte payload is too large. Mirrors
    /// the tokio engine's unit test of the same name (issue #935).
    #[tokio::test(flavor = "current_thread")]
    async fn producer_block_send_error_releases_reservation() {
        use std::future::Future as _;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let cfg = ConnectionConfig {
            memory_limit_bytes: 16,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        // Saturate the budget so the first `send` lands in `Reserving`,
        // then release and re-poll: this drives the future through the
        // `Reserving → Ready(reservation) → conn.send_reserved → Err(_)` path.
        let seed = shared.memory_limit.try_reserve(16).expect("seed budget");
        // Fabricate a producer handle that the state machine does NOT know
        // about. `ProducerHandle` is a transparent wrapper around `u64`; we
        // pick an id that the `create_producer` path won't have allocated.
        let bogus_handle = ProducerHandle(u64::MAX);
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            bogus_handle,
            stub_slot_for_test(bogus_handle),
            CompressionKind::None,
            None,
        );
        let mut fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"err"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 3,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        let waker = futures_task_waker();
        let mut cx = Context::from_waker(&waker);
        // First poll: budget full → park a waiter → Pending.
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(shared.memory_limit.parked_waiters(), 1);

        // Release the seed so the next poll reserves AND lands the
        // synchronous per-slot rejection.
        drop(seed);
        let outcome = Pin::new(&mut fut).poll(&mut cx);
        match outcome {
            Poll::Ready(Err(ClientError::Other(msg))) => {
                assert!(
                    msg.starts_with("send: message is too large"),
                    "expected the typed too-large rejection, got {msg:?}",
                );
            }
            other => panic!("expected Ready(Err(Other(...))), got {other:?}"),
        }
        // The reservation must have been released along the error path.
        assert_eq!(
            shared.memory_limit.used_bytes(),
            0,
            "Err arm must release the reservation it took",
        );
        assert_eq!(shared.memory_limit.parked_waiters(), 0);
    }

    /// `ProducerBlock`: re-polling a `Reserving` future while the budget
    /// is still full refreshes its one registration instead of adding a
    /// second, and dropping the future cancels it (ADR-0111 owner-safe
    /// waiter ids). Mirrors the tokio engine's unit test of the same name.
    #[tokio::test(flavor = "current_thread")]
    async fn producer_block_re_park_keeps_one_registration() {
        use std::future::Future as _;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let cfg = ConnectionConfig {
            memory_limit_bytes: 4,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        {
            let mut conn = shared.inner.lock();
            conn.begin_handshake().expect("handshake");
            let frame = handshake_response_bytes();
            conn.handle_bytes(Instant::now(), &frame)
                .expect("connected");
        }
        let _seed = shared.memory_limit.try_reserve(4).expect("seed budget");

        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/repark".to_owned(),
                ..Default::default()
            })
        };
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let mut fut = producer.send(OutgoingMessage {
            payload: Bytes::from_static(b"hi"),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: 2,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        });
        let waker = futures_task_waker();
        let mut cx = Context::from_waker(&waker);
        // First poll: lands in `Reserving { waiter: Some(_) }`.
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(shared.memory_limit.parked_waiters(), 1);
        // Second poll: the budget is still full, so the registration is
        // refreshed in place.
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            1,
            "re-park must refresh the registration, not add a second one",
        );
        drop(fut);
        assert_eq!(
            shared.memory_limit.parked_waiters(),
            0,
            "dropping a parked send cancels its registration",
        );
    }

    /// Build a no-op `Waker` suitable for synchronously polling futures
    /// in tests. We rely on `tokio`'s public re-export rather than
    /// hand-rolling unsafe raw-waker glue. `tokio::sync::Notify` already
    /// drives the production wake path; this helper is test-only so we
    /// can drive `SendFut::poll` deterministically without spinning up
    /// the executor.
    fn futures_task_waker() -> std::task::Waker {
        // `noop_waker` is stable via `std::task::Waker::noop`
        // (Rust 1.85+). The workspace MSRV is 1.85 per ADR-0007 so we
        // can use it directly.
        std::task::Waker::noop().clone()
    }

    /// `last_sequence_id_published` reports `-1` until the broker has
    /// acked at least one send. Mirrors the tokio runtime's
    /// `Producer::last_sequence_id_published`. ADR-0024 1:1 mirror.
    #[tokio::test(flavor = "current_thread")]
    async fn last_sequence_id_published_defaults_to_minus_one() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/last-seq-pub".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(
            producer.last_sequence_id_published(),
            -1,
            "no broker ack yet → -1 (parity with tokio engine + Java)"
        );
    }

    /// `batch_len` reports `0` on a producer opened without batching.
    /// Mirrors the tokio runtime's `Producer::batch_len`. ADR-0024 1:1.
    #[tokio::test(flavor = "current_thread")]
    async fn batch_len_reports_zero_when_batching_disabled() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/batch-len".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(
            producer.batch_len(),
            0,
            "batching disabled → batch_len == 0"
        );
    }

    /// `batch_bytes` reports `0` on a producer opened without batching.
    /// Mirrors the tokio runtime's `Producer::batch_bytes`. ADR-0024 1:1.
    #[tokio::test(flavor = "current_thread")]
    async fn batch_bytes_reports_zero_when_batching_disabled() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/batch-bytes".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer: Producer<TokioProviders> =
            Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(
            producer.batch_bytes(),
            0,
            "batching disabled → batch_bytes == 0"
        );
    }

    // ------------------------------------------------------------------
    // Cancelled request futures. A `Producer::close()` or `get_schema()` future that is dropped
    // (a caller-side timeout, a cancelled task) must not leave the broker's reply behind as an
    // `OpOutcome` that nobody can take: `Connection::outcomes` lives as long as the connection.
    // 1:1 with the tokio engine's fixtures (ADR-0024 parity).

    /// A producer on a handshaken connection, for the request-future cancellation fixtures.
    fn producer_for_request_futures(shared: &Arc<ConnectionShared>) -> Producer<TokioProviders> {
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/cancelled-request".to_owned(),
                ..Default::default()
            })
        };
        Producer::assemble(
            shared.clone(),
            handle,
            slot_for(shared, handle),
            CompressionKind::None,
            None,
        )
    }

    /// Encode the broker's `CommandGetSchemaResponse` for `request_id`.
    fn get_schema_response_bytes(request_id: u64, schema: Option<pb::Schema>) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::GetSchemaResponse as i32,
            get_schema_response: Some(pb::CommandGetSchemaResponse {
                request_id,
                schema,
                schema_version: Some(Bytes::from_static(b"v1")),
                error_code: None,
                error_message: None,
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &cmd).expect("encode CommandGetSchemaResponse");
        buf
    }

    /// Encode the broker's `CommandSuccess` for `request_id`.
    fn success_bytes(request_id: u64) -> BytesMut {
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
        buf
    }

    /// Encode the broker's `CommandError` for `request_id`.
    fn error_bytes(request_id: u64) -> BytesMut {
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id,
                error: pb::ServerError::UnknownError as i32,
                message: "rejected".to_owned(),
            }),
            ..Default::default()
        };
        let mut buf = BytesMut::new();
        encode_command(&mut buf, &cmd).expect("encode CommandError");
        buf
    }

    /// Polls `fut` once and proves it is parked on the broker's reply to `request_id`.
    fn assert_parked_on_request<F: std::future::Future>(
        shared: &Arc<ConnectionShared>,
        fut: std::pin::Pin<&mut F>,
        request_id: u64,
    ) {
        let mut context = Context::from_waker(std::task::Waker::noop());
        assert!(
            fut.poll(&mut context).is_pending(),
            "the request future must be waiting for the broker's reply"
        );
        assert!(
            shared
                .inner
                .lock()
                .has_pending_request_for_test(magnetar_proto::RequestId(request_id)),
            "the request must be pending on the connection"
        );
    }

    /// Delivers a broker frame to the connection, as the driver's read loop does.
    fn deliver(shared: &Arc<ConnectionShared>, frame: &BytesMut) {
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), frame)
            .expect("handle the broker frame");
    }

    /// Asserts the connection holds no outcome for `request_id`.
    fn assert_no_outcome(shared: &Arc<ConnectionShared>, request_id: u64, reply: &str) {
        assert!(
            shared
                .inner
                .lock()
                .take_outcome(magnetar_proto::PendingOpKey::Request(
                    magnetar_proto::RequestId(request_id)
                ))
                .is_none(),
            "{reply} for a cancelled request left an outcome nobody can take"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_get_schema_leaves_no_outcome_when_the_reply_lands_after_the_drop() {
        let shared = handshake_complete_shared();
        let producer = producer_for_request_futures(&shared);
        let request_id = shared.inner.lock().peek_next_request_id_for_test();

        let mut fut = Box::pin(producer.get_schema(None));
        assert_parked_on_request(&shared, fut.as_mut(), request_id);
        drop(fut);

        let schema = pb::Schema {
            name: "cancelled-get-schema".to_owned(),
            schema_data: Bytes::from_static(b"{}"),
            r#type: pb::schema::Type::Json as i32,
            properties: Vec::new(),
        };
        deliver(
            &shared,
            &get_schema_response_bytes(request_id, Some(schema)),
        );

        assert_no_outcome(&shared, request_id, "the CommandGetSchemaResponse");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_close_leaves_no_outcome_when_the_broker_acks_after_the_drop() {
        let shared = handshake_complete_shared();
        let producer = producer_for_request_futures(&shared);
        let request_id = shared.inner.lock().peek_next_request_id_for_test();

        let mut fut = Box::pin(producer.close());
        assert_parked_on_request(&shared, fut.as_mut(), request_id);
        drop(fut);

        deliver(&shared, &success_bytes(request_id));

        assert_no_outcome(&shared, request_id, "the CommandSuccess");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_close_leaves_no_outcome_when_the_broker_rejects_after_the_drop() {
        let shared = handshake_complete_shared();
        let producer = producer_for_request_futures(&shared);
        let request_id = shared.inner.lock().peek_next_request_id_for_test();

        let mut fut = Box::pin(producer.close());
        assert_parked_on_request(&shared, fut.as_mut(), request_id);
        drop(fut);

        deliver(&shared, &error_bytes(request_id));

        assert_no_outcome(&shared, request_id, "the CommandError");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropped_request_future_discards_an_outcome_that_landed_before_the_drop() {
        let shared = handshake_complete_shared();
        let producer = producer_for_request_futures(&shared);
        let request_id = shared.inner.lock().peek_next_request_id_for_test();

        let mut fut = Box::pin(producer.get_schema(None));
        assert_parked_on_request(&shared, fut.as_mut(), request_id);
        // The reply lands and wakes the parked task, but the future is dropped before the task
        // polls it again, so nothing ever takes the outcome.
        deliver(&shared, &get_schema_response_bytes(request_id, None));
        drop(fut);

        assert_no_outcome(
            &shared,
            request_id,
            "the CommandGetSchemaResponse that landed before the drop",
        );
    }

    /// Marks the stand-in driver as woken: `flush`'s own `driver_waker.notify_one()` is the
    /// first thing the driver, parked in its `select!`, hears from a flush.
    struct DriverWoken(std::sync::atomic::AtomicBool);

    impl Wake for DriverWoken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// `flush` reads the unacknowledged count first and only then creates the `Notified` it parks
    /// on. The driver ends every inbound packet with `notify_waiters()`, which stores no permit,
    /// so a pulse that lands between the count read and the creation of that `Notified` is lost:
    /// a flush that read `1` parks with nothing left to acknowledge, and nothing wakes it until
    /// the next inbound frame.
    ///
    /// No lock sits in that window, so a test cannot pin the flush inside it; it races it with
    /// real threads. Other threads contending for the connection mutex raise the hit rate by a
    /// large factor (measured; the race also hits without them, far less often). The likely
    /// reason is that an unlock with a parked waiter takes `parking_lot`'s slow path, which frees
    /// the lock before it wakes that waiter, so a driver stand-in spinning on `try_lock` can take
    /// the lock inside that gap, apply the last receipt and pulse before the flush has created
    /// its `Notified`. The stand-in starts spinning when the flush's own `notify_one()` reaches
    /// it, so it is already in position when the flush reaches its read. The test is a bounded
    /// race: on a host with few parallel CPUs or under heavy oversubscription it can pass against
    /// the defect, but it cannot fail once the flush enrols before it reads.
    ///
    /// A flush is stranded when it is still pending a second after the pulse that followed the
    /// final receipt, with nothing left unacknowledged. A flush that enrols before it reads cannot
    /// be: the pulse either finds it parked or has already moved the `Notified`'s creation
    /// snapshot. The stand-in pulses what the driver pulses after an inbound packet; a fix that
    /// parks `flush` on a new `Notify` must pulse it here as well.
    #[test]
    fn flush_is_not_stranded_by_a_pulse_between_its_count_and_its_park() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, AtomicU64};

        const CONTENDERS: usize = 16;
        const ITERATIONS: u64 = 10_000;
        const STRANDED_AFTER: Duration = Duration::from_secs(1);

        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().create_producer(CreateProducerRequest {
            topic: "persistent://public/default/flush-pulse-race".to_owned(),
            ..Default::default()
        });
        let producer: Producer<TokioProviders> = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );

        let stop = Arc::new(AtomicBool::new(false));
        let stranded = Arc::new(AtomicBool::new(false));
        let pulsed = Arc::new(AtomicBool::new(false));
        let driver_woken = Arc::new(DriverWoken(AtomicBool::new(false)));
        let sequence_id = Arc::new(AtomicU64::new(0));
        let start = Arc::new(Barrier::new(3));
        let done = Arc::new(Barrier::new(3));
        let mut threads = Vec::new();

        // Other users of the connection mutex (further producers, consumers, the driver itself).
        for _ in 0..CONTENDERS {
            let shared = shared.clone();
            let stop = stop.clone();
            threads.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    drop(shared.inner.lock());
                }
            }));
        }

        // The flushing task.
        {
            let producer = producer.clone();
            let stop = stop.clone();
            let stranded = stranded.clone();
            let pulsed = pulsed.clone();
            let start = start.clone();
            let done = done.clone();
            threads.push(std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("build the flushing runtime");
                loop {
                    start.wait();
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    // Only a wait that began after the pulse counts: a stand-in descheduled under
                    // load pulses late, not never, so the same flush is kept and waited on again.
                    let is_stranded = runtime.block_on(async {
                        let mut flush = std::pin::pin!(producer.flush());
                        loop {
                            let pulse_preceded = pulsed.load(Ordering::SeqCst);
                            match tokio::time::timeout(STRANDED_AFTER, flush.as_mut()).await {
                                Ok(_) => break false,
                                Err(_) if pulse_preceded => break producer.pending_count() == 0,
                                Err(_) => {}
                            }
                        }
                    });
                    if is_stranded {
                        stranded.store(true, Ordering::SeqCst);
                    }
                    done.wait();
                }
            }));
        }

        // The stand-in for the driver: applies the receipt and pulses, in that order.
        {
            let shared = shared.clone();
            let stop = stop.clone();
            let pulsed = pulsed.clone();
            let driver_woken = driver_woken.clone();
            let sequence_id = sequence_id.clone();
            let start = start.clone();
            let done = done.clone();
            threads.push(std::thread::spawn(move || {
                loop {
                    start.wait();
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let spin_started = Instant::now();
                    while !driver_woken.0.load(Ordering::SeqCst)
                        && spin_started.elapsed() < Duration::from_millis(2)
                    {
                        std::hint::spin_loop();
                    }
                    let receipt = {
                        let cmd = pb::BaseCommand {
                            r#type: pb::base_command::Type::SendReceipt as i32,
                            send_receipt: Some(pb::CommandSendReceipt {
                                producer_id: handle.0,
                                sequence_id: sequence_id.load(Ordering::SeqCst),
                                message_id: Some(pb::MessageIdData {
                                    ledger_id: 1,
                                    entry_id: sequence_id.load(Ordering::SeqCst),
                                    ..Default::default()
                                }),
                                highest_sequence_id: None,
                            }),
                            ..Default::default()
                        };
                        let mut buf = BytesMut::new();
                        encode_command(&mut buf, &cmd).expect("encode CommandSendReceipt");
                        buf
                    };
                    loop {
                        if let Some(mut conn) = shared.inner.try_lock() {
                            conn.handle_bytes(Instant::now(), &receipt)
                                .expect("handle CommandSendReceipt");
                            break;
                        }
                        std::hint::spin_loop();
                    }
                    shared.event_waker.notify_waiters();
                    shared.driver_waker.notify_waiters();
                    pulsed.store(true, Ordering::SeqCst);
                    done.wait();
                }
            }));
        }

        for iteration in 0..ITERATIONS {
            let _ = shared.inner.lock().send(
                handle,
                OutgoingMessage {
                    payload: Bytes::from_static(b"x"),
                    metadata: pb::MessageMetadata::default(),
                    uncompressed_size: 1,
                    num_messages: 1,
                    txn_id: None,
                    source_message_id: None,
                },
                1_700_000_000_000,
                Instant::now(),
            );
            assert_eq!(
                producer.pending_count(),
                1,
                "iteration {iteration}: one send"
            );
            sequence_id.store(iteration, Ordering::SeqCst);
            pulsed.store(false, Ordering::SeqCst);
            driver_woken.0.store(false, Ordering::SeqCst);
            let waker = std::task::Waker::from(driver_woken.clone());
            let mut cx = Context::from_waker(&waker);
            // Take the permit an earlier notify_one left, then park the stand-in driver on the
            // same `Notify` the real one parks on, ahead of the flush.
            drop({
                let mut leftover = Box::pin(shared.driver_waker.notified());
                let _ = leftover.as_mut().poll(&mut cx);
                leftover
            });
            let mut parked_driver = Box::pin(shared.driver_waker.notified());
            let _ = parked_driver.as_mut().poll(&mut cx);
            start.wait();
            done.wait();
            // Consume the wake the stand-in was handed, so dropping it does not forward it.
            let _ = parked_driver.as_mut().poll(&mut cx);
            drop(parked_driver);
            if stranded.load(Ordering::SeqCst) {
                break;
            }
        }

        stop.store(true, Ordering::SeqCst);
        start.wait();
        for thread in threads {
            thread.join().expect("join a race thread");
        }
        assert!(
            !stranded.load(Ordering::SeqCst),
            "flush stayed pending for {STRANDED_AFTER:?} after the pulse that followed the final \
             receipt, with nothing unacknowledged: the pulse landed between flush's read of the \
             pending count and the creation of the Notified it parks on, and notify_waiters() \
             stores no permit"
        );
    }
}

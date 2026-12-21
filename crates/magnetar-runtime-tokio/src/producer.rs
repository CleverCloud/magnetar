// SPDX-License-Identifier: Apache-2.0

//! Producer handle exposed to user code.
//!
//! Wraps a binding to the [`ConnectionShared`](crate::ConnectionShared) the producer currently
//! rides (it can move when the topic's owner changes, issue #935) and a
//! [`magnetar_proto::ProducerHandle`]. Cheap to clone (Arc bump). User-facing futures lock the
//! shared state machine directly to enqueue sends; the driver task picks the frames up via
//! [`magnetar_proto::Connection::poll_transmit`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::types::CompressionKind;
use magnetar_proto::{MessageId, OpOutcome, PendingOpKey, ProducerHandle, SequenceId, pb};

use crate::ConnectionShared;
use crate::binding::{HandleBinding, HandleKind};
use crate::crypto::MessageEncryptor;
use crate::error::ClientError;

/// User-facing producer handle.
///
/// # Lock-ordering (ADR-0038)
///
/// Identity reads (topic, access mode, handle) go through `slot.identity` and
/// take **no lock at all**. State-machine reads (`batch_len`,
/// `last_sequence_id_*`, `stats`, `is_closed`) take only the per-slot mutex
/// via `slot.state.lock()` — they do **not** acquire the global Connection
/// mutex. `pending_count` is the exception: it also counts the sends a reset
/// relocated into the connection's snapshot bucket (ADR-0137), so it takes the
/// global mutex and then the slot's. Operations that drive protocol I/O
/// (`send`, `flush`, `close`, `get_schema`) still take `shared.inner.lock()`
/// because they mutate the connection-wide state machine. Acquisition order is
/// always **global → per-slot, never the reverse**.
#[derive(Debug)]
pub struct Producer {
    /// The connection this producer currently rides. An established producer whose topic
    /// moved to another broker is re-homed by its retry leg, which retargets this binding
    /// (issue #935, ADR-0157), so per-handle work goes through it rather than through a fixed
    /// connection.
    pub(crate) binding: Arc<HandleBinding>,
    pub(crate) handle: ProducerHandle,
    /// Direct handle to this producer's per-slot state, cloned from the
    /// Connection's registry at create time. Identity reads bypass any lock;
    /// hot-state reads/writes take only `slot.state.lock()`.
    pub(crate) slot: Arc<magnetar_proto::ProducerSlot>,
    pub(crate) compression: CompressionKind,
    /// Optional encryption hook (PIP-4). When present, the producer encrypts every
    /// outbound payload after compression but before handing it to the sans-io layer.
    pub(crate) encryptor: Option<Arc<dyn MessageEncryptor>>,
    /// Last-clone close guard. `Producer` is cheap-clone, so the broker-side
    /// best-effort close must fire exactly once — when the **last** clone
    /// drops. See [`ProducerCloseGuard`]. The hand-written [`Clone`] below
    /// reads this `Arc` by name to share it across clones, so the field needs
    /// no `#[allow(dead_code)]` — 1:1 with the moonpool engine, which also
    /// hand-writes `Clone` and reads `self.close_guard.clone()`.
    pub(crate) close_guard: Arc<ProducerCloseGuard>,
}

impl Clone for Producer {
    /// Hand-written (rather than `#[derive(Clone)]`) so the `close_guard`
    /// field is read by name — keeping it free of an `#[allow(dead_code)]` and
    /// symmetric with the moonpool engine's manual `Clone`. Every clone shares
    /// the one `Arc<ProducerCloseGuard>`, so the guard's `Drop` fires exactly
    /// once, on the last clone.
    fn clone(&self) -> Self {
        Self {
            binding: self.binding.clone(),
            handle: self.handle,
            slot: self.slot.clone(),
            compression: self.compression,
            encryptor: self.encryptor.clone(),
            close_guard: self.close_guard.clone(),
        }
    }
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
/// redundant `CloseProducer` frame, which the broker tolerates.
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

impl Producer {
    /// Assemble a producer handle and arm its last-clone close guard.
    ///
    /// Single construction point — keeps the [`ProducerCloseGuard`] wiring
    /// in one place for every producer the engine hands out.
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
        }
    }

    /// The protocol-layer producer handle this façade wraps.
    pub fn handle(&self) -> ProducerHandle {
        self.handle
    }

    /// Compression codec this producer was opened with. Mirrors Java
    /// `ProducerImpl#conf.getCompressionType()`. Returns `CompressionKind::None` when
    /// the producer was opened without explicit compression.
    #[must_use]
    pub fn compression(&self) -> CompressionKind {
        self.compression
    }

    /// Access mode the producer was opened with (`Shared`, `Exclusive`,
    /// `WaitForExclusive`, `ExclusiveWithFencing`). Mirrors Java
    /// `Producer#getProducerAccessMode`.
    ///
    /// Identity-only read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn access_mode(&self) -> magnetar_proto::pb::ProducerAccessMode {
        self.slot.identity.access_mode
    }

    /// `true` if this producer has been closed (locally via [`Self::close`] or remotely
    /// via a broker `CloseProducer`). Mirrors Java `ProducerImpl#getState() == CLOSED`.
    /// Use [`Self::is_connected`] for the live test — `is_closed` only flips after a
    /// terminal close, not on transient disconnects.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.slot.state.lock().closed
    }

    /// Last sequence id this client has pushed onto the wire. Returns `-1` if the producer
    /// has never sent. Mirrors `org.apache.pulsar.client.api.Producer#getLastSequenceId`.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn last_sequence_id(&self) -> i64 {
        self.slot.state.lock().last_sequence_id_pushed
    }

    /// Number of in-flight sends (queued and not yet acked by the broker). Mirrors the
    /// un-batched view of Java `ProducerStats#getPendingQueueSize`.
    ///
    /// A send that a supervised reconnect relocated into the connection's reset snapshot stays
    /// counted until the broker acknowledges its replay, so this can exceed
    /// `self.stats().pending_queue_size`, which reports the live queue only.
    ///
    /// Takes the global Connection mutex (global → per-slot, ADR-0038): the relocated sends live
    /// in the connection, and reading them together with the live queue must be atomic against
    /// the re-attachment acknowledgement that moves them back (ADR-0137).
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.binding
            .with_locked(|_, conn| conn.producer_unacknowledged_count(self.handle))
    }

    /// Number of messages currently buffered in the batch container, waiting for the next
    /// flush cycle. Returns `0` when batching is disabled or the batch is empty.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn batch_len(&self) -> usize {
        self.slot.state.lock().batch.len()
    }

    /// Sum of payload bytes currently buffered in the batch container.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn batch_bytes(&self) -> usize {
        self.slot.state.lock().batch.current_size_bytes
    }

    /// Last sequence id the broker has acknowledged via `CommandSendReceipt`. Returns `-1`
    /// if no sends have been acked yet and the producer has no resume point. A producer opened
    /// with `initial_sequence_id` reports `initial_sequence_id - 1` until the first receipt, and
    /// the `last_sequence_id` a broker with deduplication state returns at attach can raise the
    /// value; neither the attach nor a re-attach ever lowers it. Useful for
    /// resume-from-checkpoint flows.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn last_sequence_id_published(&self) -> i64 {
        self.slot.state.lock().last_sequence_id_published
    }

    /// Convenience: publish raw payload bytes with no extra metadata. Mirrors Java
    /// `Producer#sendAsync(byte[])`. For richer metadata (keys, properties, deliver-at,
    /// etc.) construct an [`OutgoingMessage`] explicitly and call [`Self::send`].
    pub fn send_bytes(&self, payload: impl Into<bytes::Bytes>) -> SendFut {
        let payload = payload.into();
        let uncompressed_size = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        self.send(OutgoingMessage {
            payload,
            metadata: magnetar_proto::pb::MessageMetadata::default(),
            uncompressed_size,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        })
    }

    /// PIP-180 / ADR-0033: replicator-style send that propagates a source-topic
    /// `MessageId` on the wire (`CommandSend.message_id`). Used by producers
    /// writing to a shadow topic to preserve the source-topic id chain.
    ///
    /// The broker echoes the asserted source id back on the resulting
    /// `CommandSendReceipt` (PIP-180 §"Wire protocol"), so the returned
    /// [`SendFut`] resolves to a [`MessageId`] structurally equal to
    /// `source_msg_id`.
    ///
    /// Bypasses batching by design — mirrors Java
    /// `org.apache.pulsar.broker.service.persistent.Replicator` which writes
    /// each replicated entry as an individual `CommandSend`. Chunking still
    /// applies for payloads larger than `max_message_size`; in that case the
    /// same `source_msg_id` is stamped on every chunk (one logical message,
    /// multiple frames).
    ///
    /// Caveat: the source id is **client-asserted** — the broker validates
    /// write authorisation on the shadow topic but does not cryptographically
    /// prove the source-message-id matches a real source entry (upstream
    /// PIP-180 behaviour, mirrored verbatim — see
    /// [`docs/shadow-topic.md`](../../docs/shadow-topic.md)).
    pub fn send_with_source_message_id(
        &self,
        source_msg_id: MessageId,
        payload: impl Into<bytes::Bytes>,
        metadata: pb::MessageMetadata,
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

    /// Enqueue a send. The returned future resolves when the broker acknowledges the publish
    /// (a `CommandSendReceipt`) or rejects it (a `CommandSendError`).
    ///
    /// # Memory limit
    ///
    /// When the client has a [`memory_limit`](magnetar_proto::MemoryLimitController), the
    /// payload is reserved against the ONE client-wide budget before it is queued, and the
    /// reservation is held until the broker answers or the send is failed — dropping the
    /// returned future does not release it (ADR-0111).
    ///
    /// Under `MemoryLimitPolicy::ProducerBlock`, a send that does not fit yet is held back in
    /// the returned future until a release makes room. **If that future is dropped before it
    /// reserved, the send is cancelled and the message is never published**, with no error
    /// surfaced (a `debug!` records it). A fire-and-forget producer — one that drops the
    /// futures `send` returns — reaches that state as soon as its in-flight publishes fill
    /// the budget. Await the future, or use `MemoryLimitPolicy::FailImmediately` and observe
    /// the `ClientError::MemoryLimitExceeded` it resolves with instead.
    pub fn send(&self, mut msg: OutgoingMessage) -> SendFut {
        let publish_time_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);

        // ADR-0112: the sans-io producer compresses — a batched message together with its whole
        // batch body in `flush_batch`, an unbatched one on its own in `queue_send` — because only
        // it knows, under the per-slot lock, whether the message joins a batch. Deciding here
        // instead would race that decision. An ENCRYPTING producer is the exception: PIP-4 puts
        // the compressed bytes inside the envelope (`ProducerImpl.java:986-1003`), so the codec
        // has to run here, before `encrypt`, and the codec is named on the metadata right here.
        // The state machine sees that stamp and the `encryption_keys` the encryptor adds, and
        // neither compresses the ciphertext again nor batches it (a batch would drop the keys).
        // Compression failure bubbles up as a SendError so the caller can retry or surface it.
        let engine_compresses =
            self.compression != CompressionKind::None && self.encryptor.is_some();
        if engine_compresses {
            match crate::compress::compress(self.compression, &msg.payload) {
                Ok(compressed) => {
                    msg.uncompressed_size = u32::try_from(msg.payload.len()).unwrap_or(u32::MAX);
                    msg.payload = compressed;
                }
                Err(err) => {
                    // Pre-enqueue rejection — expected anomaly surfaced as
                    // `Err` to the caller, so `debug!` per ADR-0054 §2.1.
                    tracing::debug!(
                        compression = ?self.compression,
                        error = %err,
                        "send rejected: compression failed"
                    );
                    return SendFut {
                        handle: self.handle,
                        state: SendState::Failed {
                            error: Some(ClientError::Other(format!("compress: {err}"))),
                        },
                    };
                }
            }
        }

        // The engine names the codec it applied; otherwise the caller's stamp (if any) stands.
        msg.metadata.compression = engine_compresses
            .then_some(self.compression.to_pb() as i32)
            .or(msg.metadata.compression);

        // Encrypt the (compressed) payload if a PIP-4 encryptor is wired. Mirrors the Java
        // `ProducerImpl.java:986-1003` ordering — compression first, encryption second so the
        // broker sees ciphertext and the consumer reverses the order on receive.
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

        // Reserve the payload against the client-wide budget BEFORE handing it to the sans-io
        // state machine (Java `MemoryLimitController.reserveMemory`, issue #867, ADR-0111). The
        // controller is shared by every connection of the client, so this charges the one
        // budget whichever connection the producer rides. What is counted is the payload
        // length after compression and encryption. A limit of `0` reserves nothing.
        //  - `FailImmediately`: an overflow surfaces synchronously as
        //    `ClientError::MemoryLimitExceeded`.
        //  - `ProducerBlock`: the send parks in `SendState::Reserving` until a release anywhere in
        //    the client makes room.
        let payload_len = msg.payload.len() as u64;
        let memory_limit = self.binding.current().memory_limit.clone();
        match memory_limit.try_reserve(payload_len) {
            Ok(reservation) => self.queue_send(msg, publish_time_ms, reservation),
            Err(exceeded)
                if memory_limit.policy() == magnetar_proto::MemoryLimitPolicy::FailImmediately =>
            {
                // Caller-visible rejection whose rate scales with send throughput under
                // overload — `debug!` per ADR-0054 §2.1 (never `warn!` on a per-message path).
                tracing::debug!(payload_len, "send rejected: memory limit exceeded");
                SendFut {
                    handle: self.handle,
                    state: SendState::Failed {
                        error: Some(ClientError::MemoryLimitExceeded {
                            current: exceeded.current,
                            limit: exceeded.limit,
                            requested: exceeded.requested,
                        }),
                    },
                }
            }
            // `ProducerBlock`: no synchronous park here, so callers that never `.await`
            // (e.g. `Pin::poll` from a custom executor) still get a future they can drive.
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

    /// Hand the message to the sans-io state machine — uncompressed, or compressed and then
    /// encrypted by an encrypting producer (the state machine compresses everything else,
    /// ADR-0112) — together with its memory `reservation`, which moves into the publish's
    /// pending op and is released when that op leaves the client (ADR-0111). On a synchronous
    /// rejection the state machine releases it before this returns.
    ///
    /// ADR-0038 Phase 3 hot path: takes only the per-slot mutex via
    /// [`magnetar_proto::ProducerSlot::queue_send`] — does NOT acquire the
    /// global Connection mutex. The driver merges per-slot staged frames
    /// into the connection-wide outbound buffer on its next tick (it calls
    /// `Connection::drain_producer_outbound` right before `poll_transmit`).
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
        // takes no lock, so this cannot self-deadlock.
        debug_assert_eq!(
            self.slot.identity.handle, self.handle,
            "producer slot/handle mismatch: slot is for {:?} but handle is {:?}",
            self.slot.identity.handle, self.handle,
        );

        let payload_len = msg.payload.len();
        let now = std::time::Instant::now();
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
                // NOTE: no cross-lock postcondition assert here. The returned
                // seq is computed under the per-slot guard INSIDE
                // `ProducerSlot::queue_send`; re-locking afterwards to compare
                // against `last_sequence_id_pushed` raced the driver's
                // reset/replay machinery (snapshot + ack-gated re-emit can
                // interleave between the two acquisitions during a supervised
                // reconnect) and panicked debug builds on a perfectly legal
                // schedule. The contract is pinned where it is sound — in the
                // proto unit tests, under a single guard.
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
                // The state machine rejected the send (e.g. producer not yet open) and already
                // released the reservation. Expected anomaly surfaced as `Err` to the caller —
                // `debug!` per ADR-0054 §2.1.
                tracing::debug!(error = %err, "send rejected by producer state machine");
                // Issue #935: map the rejection by its cause, in a fixed order shared with
                // the reserving path and the moonpool engine — a broker-terminal slot, then a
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

    /// Flush this producer: force any pending batch to flush and wait for every in-flight
    /// send to be acknowledged by the broker. Idempotent — calling `flush()` on a quiescent
    /// producer returns immediately.
    ///
    /// Mirrors `org.apache.pulsar.client.api.Producer#flushAsync`. Use before `close()` if
    /// you want at-least-once semantics on the trailing sends.
    pub async fn flush(&self) -> Result<(), ClientError> {
        let publish_time_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let now = std::time::Instant::now();
        self.binding.with_locked_then_wake(|conn| {
            conn.flush_producer(self.handle, publish_time_ms, now);
        });

        // Drain by waiting on the driver waker until the producer has no unacknowledged send:
        // neither in its live pending queue nor in the reset snapshot bucket, where a
        // supervised reconnect parks a send until the broker acknowledges the re-attachment
        // (ADR-0137). The driver task notifies all parked tasks after every inbound packet,
        // so each `CommandSendReceipt` (and the re-attachment acknowledgement) wakes us; we
        // re-check the count and re-park if needed.
        //
        // The probe takes the global Connection lock, briefly and never across an `.await`
        // (global → per-slot, ADR-0038): the snapshot bucket lives in the connection, and
        // reading it beside the live queue must be atomic against the re-attachment
        // acknowledgement that moves the sends back. `Producer::send` stays lock-free on the
        // global mutex.
        //
        // The `Notified` is created BEFORE the count is read. `notify_waiters()` stores no
        // permit, so a pulse that lands after the read of a non-zero count but before the
        // `Notified` exists would be lost and leave this flush parked, with nothing to
        // acknowledge, until the next inbound frame. A `Notified` created ahead of the read
        // still observes a pulse that lands between the read and the first poll: it snapshots
        // the `notify_waiters()` call count at creation. It is deliberately not `enable()`d
        // ahead of the read: `enable()` would take a `notify_one` permit another task's `send`
        // or `close` stored for the driver even when the read finds nothing to wait for
        // (ADR-0155).
        //
        // A re-home (issue #935, ADR-0157) retargets the binding and then pulses the old
        // connection's waiters, never the new one's. So the `Notified` is taken on the
        // snapshotted connection and the generation is re-checked once it exists: a move that
        // landed before it would have pulsed nobody this flush listens to, so the loop re-reads
        // the binding instead of parking on a connection the producer has left; a move that
        // lands after it pulses this very `Notified`.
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

    /// Flush this producer, bounded by `timeout`. Wraps [`Self::flush`] in
    /// [`tokio::time::timeout`]. If every in-flight send is acknowledged within the deadline
    /// the call resolves with `Ok(())`; if the deadline elapses with sends still pending the
    /// call resolves with [`ClientError::Timeout`].
    ///
    /// The pending sends are *not* cancelled — they remain in flight and may still be acked
    /// (or rejected) by the broker afterwards. Callers that need cancellation semantics must
    /// drop the producer or call [`Self::close`].
    ///
    /// Mirrors the Java pattern `producer.flushAsync().get(timeout, TimeUnit.MILLIS)`.
    pub async fn flush_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<(), ClientError> {
        if let Ok(res) = tokio::time::timeout(timeout, self.flush()).await {
            res
        } else {
            let pending = self.pending_count();
            Err(ClientError::Timeout(format!(
                "producer flush exceeded {timeout:?} with {pending} sends still pending"
            )))
        }
    }

    /// Close this producer. The returned future resolves when the broker acknowledges the close.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Broker`] if the broker returns an error correlating to the close.
    pub async fn close(self) -> Result<(), ClientError> {
        // ADR-0059: a `producer.close()` issued after a plain
        // connection has gone terminal with no driver would register a
        // `CommandCloseProducer` request that never resolves (no driver left).
        // Fast-fail synchronously with `PeerClosed` instead. The guard fires
        // only when `is_closed()` AND `no_driver`, so a supervised connection
        // mid reconnect still closes the producer transparently.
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
        let result = wait_request(&shared, request_id).await;
        if result.is_ok() {
            // Lifecycle record (ADR-0054).
            tracing::info!(
                topic = %topic,
                producer_name = %producer_name,
                handle = ?self.handle,
                access_mode = ?self.slot.identity.access_mode,
                "producer closed"
            );
        }
        result
    }

    /// `true` while the underlying broker connection is up. Connection-level: the producer
    /// lives on the shared client connection, so a producer detached by a bundle unload on a
    /// live connection still reports `true` (ADR-0110). Java `Producer#isConnected` is
    /// per-producer; its equivalent here is [`Self::is_ready`], and [`Self::state`] reports
    /// the full per-producer lifecycle.
    pub fn is_connected(&self) -> bool {
        self.binding.current().inner.lock().is_connected()
    }

    /// `true` once this producer can never send again because of the broker or the
    /// connection: the broker terminally failed it (see [`Self::terminal_failure`]) or the
    /// connection is gone for good, with no driver or swept by its terminal exit (ADR-0166). A user
    /// close is reported by [`Self::is_closed`] instead.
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

    /// Mirrors `org.apache.pulsar.client.api.Producer#getLastDisconnectedTimestamp`: wall-clock
    /// time at which the underlying connection most recently went down. `None` if the
    /// connection has never been disconnected.
    pub fn last_disconnected_timestamp(&self) -> Option<std::time::SystemTime> {
        self.binding
            .current()
            .inner
            .lock()
            .last_disconnected_timestamp()
    }

    /// Snapshot of this producer's cumulative counters. Mirrors Java
    /// `org.apache.pulsar.client.api.Producer#getStats`. Returns a zeroed snapshot if the
    /// producer handle is no longer registered (closed).
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn stats(&self) -> magnetar_proto::ProducerStats {
        self.slot.state.lock().stats()
    }

    /// Clone of this producer's live send-latency histogram (issue #347).
    /// `None` if the histogram was never initialised (constructor failure,
    /// statically impossible). Backs the façade's `ProducerApi::
    /// send_latency_histogram` — used by `PartitionedProducer::
    /// aggregate_stats` (in the `magnetar` façade crate) to merge several
    /// producers' distributions via [`magnetar_proto::ProducerStats::fold`].
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    #[must_use]
    pub fn send_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
        self.slot.state.lock().send_latency_histogram()
    }

    /// Capture a rolling-window sample for this producer. Mirrors Java
    /// `ProducerStatsRecorderImpl#updateNumMsgsSent` — call periodically (e.g. once
    /// per second) to refresh [`magnetar_proto::ProducerStats::msgs_per_sec`] and
    /// [`magnetar_proto::ProducerStats::bytes_per_sec`]. The first call only seeds
    /// the baseline (rates stay at `0.0`); the second and subsequent calls compute
    /// the per-second deltas between consecutive samples.
    ///
    /// Per-slot write — does NOT take the global Connection mutex.
    pub fn record_rate_window(&self, now: std::time::Instant) {
        self.slot.state.lock().record_rate_window(now);
    }

    /// Topic name this producer is bound to. Returns an empty string if the producer is no
    /// longer registered (closed).
    ///
    /// Identity-only read — does NOT take any lock.
    pub fn topic(&self) -> String {
        self.slot.identity.topic.clone()
    }

    /// Broker-assigned producer name. Returns an empty string until the broker assigns one
    /// (typically right after the ProducerSuccess round-trip) or if the producer is no
    /// longer registered.
    ///
    /// Per-slot read — does NOT take the global Connection mutex.
    pub fn name(&self) -> String {
        self.slot.state.lock().name.clone().unwrap_or_default()
    }

    /// Look up the broker-registered schema for the producer's topic (PIP-87).
    ///
    /// Issues a `CommandGetSchema` for the topic this producer is bound to and awaits the
    /// `CommandGetSchemaResponse`. Returns the registry-resolved [`pb::Schema`] on success or
    /// [`ClientError::Broker`] when the broker rejects the lookup (e.g. `TopicNotFound`).
    /// Mirrors Java `PulsarClientImpl#getSchema(TopicName, Optional<byte[]>)`, used on the
    /// producer side by `AutoProduceBytesSchema` to warm its diagnostic cache on first send.
    ///
    /// `version = None` asks the broker for the topic's current schema; pass
    /// `Some(schema_version_bytes)` to re-resolve a historical schema.
    ///
    /// The result is **not** cached here — callers that need a per-instance cache (e.g.
    /// [`magnetar_proto::schema::AutoProduceBytesSchema`]) push the resolved schema into
    /// their own `Arc<Mutex<…>>` after this future resolves.
    pub async fn get_schema(
        &self,
        version: Option<bytes::Bytes>,
    ) -> Result<pb::Schema, ClientError> {
        // ADR-0038: identity-only read, no global lock.
        let topic = self.slot.identity.topic.clone();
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

async fn wait_request(
    shared: &Arc<ConnectionShared>,
    request_id: magnetar_proto::RequestId,
) -> Result<(), ClientError> {
    let outcome = RequestFut {
        shared: shared.clone(),
        request_id,
    }
    .await;
    match outcome {
        OpOutcome::Success { .. } => Ok(()),
        OpOutcome::Error { code, message, .. } => Err(ClientError::Broker { code, message }),
        OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
        // Any other shape means the connection layer corrupted the request-id space — surface as
        // a protocol violation rather than silently succeeding.
        other => Err(ClientError::Other(format!(
            "unexpected outcome for request {request_id}: {other:?}"
        ))),
    }
}

/// Future returned by [`Producer::send`].
///
/// Polls until the matching [`OpOutcome::SendReceipt`] / [`OpOutcome::SendError`] lands inside
/// the sans-io state machine. NO oneshot channel.
///
/// The future holds no memory reservation once the publish is queued: the reservation
/// travels with the publish's pending op and is released when the broker answers, the send
/// times out, or the producer or connection fails it — dropping this future does not release
/// it, exactly like Java, where a publish's memory is released by `ProducerImpl` and not by its
/// `CompletableFuture` (issue #867, ADR-0111). While `ProducerBlock` holds the send back, the
/// future owns only its parked waiter, which `Drop` cancels.
#[derive(Debug)]
pub struct SendFut {
    handle: ProducerHandle,
    state: SendState,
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
        // Dropped while `ProducerBlock` still held the send back: the message never reached
        // the state machine, so it is cancelled — never published, no error surfaced (ADR-0111).
        // Cancel the registration so a later release does not wake a dead future; a drained
        // (stale) id is a no-op.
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
    /// `send()` returned an error synchronously (e.g. producer not yet open). We surface it on
    /// the first `poll`.
    Failed {
        error: Option<ClientError>,
    },
    /// `MemoryLimitPolicy::ProducerBlock` saw the client-wide budget full on the synchronous
    /// fast path. Each `poll` retries through `MemoryLimitController::poll_reserve`; on
    /// success the reserved message is queued and the state transitions to `Pending`; on
    /// failure the waker stays parked under `waiter` until a release anywhere in the client.
    /// `msg` is boxed so this variant doesn't dominate the `SendState` discriminant size.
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

impl Future for SendFut {
    type Output = Result<MessageId, ClientError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Snapshot fields before borrowing `state` mutably to keep the borrow checker happy.
        let handle = self.handle;

        // `Reserving` needs to move out of `self.state`; handle it before the borrow.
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
            // Reserved (and the registration removed): move the message out of the state.
            let reserved = std::mem::replace(&mut self.state, SendState::Failed { error: None });
            if let SendState::Reserving {
                msg,
                publish_time_ms,
                slot,
                binding,
                ..
            } = reserved
            {
                // The same per-slot hot path as `Producer::queue_send` (ADR-0038), so a
                // rejection keeps its typed cause and maps exactly like the fast path
                // (issue #935).
                let now = std::time::Instant::now();
                let result = slot.try_queue_send_reserved(*msg, reservation, publish_time_ms, now);
                let shared = binding.current();
                shared.driver_waker.notify_one();
                match result {
                    // Fall through to the normal match so the outcome is taken immediately.
                    Ok(seq) => {
                        self.state = SendState::Pending {
                            sequence_id: seq,
                            slot,
                            binding,
                        };
                    }
                    // The state machine rejected the send and released the reservation.
                    // Mapped by cause exactly like the fast path (issue #935).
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
/// one error shape.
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
        OpOutcome::SendError { code, message, .. } => {
            Err(ClientError::SendRejected { code, message })
        }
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
    /// `close()` keeps failing the producer's pending sends when the broker answers it. See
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

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use magnetar_proto::producer::OutgoingMessage;
    use magnetar_proto::types::{CompressionKind, ProducerHandle};
    use magnetar_proto::{ConnectionConfig, CreateProducerRequest, encode_command, pb};

    use super::Producer;
    use crate::ConnectionShared;
    use crate::error::ClientError;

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

    /// Spin up a `ConnectionShared` whose inner state machine has completed the handshake, so
    /// `create_producer` runs cleanly without erroring on protocol-state checks.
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
    fn dropped_pending_send_does_not_retain_receipt_outcome() {
        let shared = handshake_complete_shared();
        let handle = shared
            .inner
            .lock()
            .create_producer(CreateProducerRequest::default());
        let producer = Producer::assemble(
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
        let producer = Producer::assemble(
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

    /// Capture the per-slot Arc for `handle`, panicking if the slot is gone
    /// (caller must hold a fresh handle from `create_producer`). Tests that
    /// intentionally exercise an unknown handle use [`stub_slot_for_test`].
    fn slot_for(
        shared: &std::sync::Arc<ConnectionShared>,
        handle: ProducerHandle,
    ) -> std::sync::Arc<magnetar_proto::ProducerSlot> {
        shared
            .inner
            .lock()
            .producer(handle)
            .cloned()
            .expect("test producer slot must exist")
    }

    /// For tests that deliberately construct a `Producer` whose handle is not
    /// in the registry (e.g. the bogus-handle stats-fallback case). The slot's
    /// `state.lock()` will never be inspected because the caller never reaches
    /// the per-slot paths; only used as a placeholder to satisfy the struct
    /// initializer.
    fn stub_slot_for_test(handle: ProducerHandle) -> std::sync::Arc<magnetar_proto::ProducerSlot> {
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
    /// encrypt hook ran on the pre-encryption bytes. 1:1 mirror of the moonpool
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
    /// enqueues a pending op (no driver running drains it). 1:1 with the moonpool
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
        let encryptor = std::sync::Arc::new(XorEncryptor::default());
        let producer = Producer::assemble(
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
        // The encryptor must have run against the original plaintext.
        assert_eq!(
            encryptor.seen_plaintext.lock().unwrap().as_deref(),
            Some(b"plain-secret".as_slice()),
            "encrypt hook must see the pre-encryption payload",
        );
        // The send enqueued a pending op against the per-slot queue.
        assert!(
            producer.pending_count() >= 1,
            "expected pending encrypted send; got {}",
            producer.pending_count()
        );
    }

    /// Encryptor that always fails. Exercises the producer-side encrypt-error
    /// branch (`send` surfaces `ClientError::Other("encrypt: …")`). 1:1 with the
    /// moonpool `send_encrypt_failure_surfaces_error`.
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
    /// moonpool `send_encrypt_failure_surfaces_error`.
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
        let producer = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            Some(std::sync::Arc::new(FailingEncryptor)),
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

    /// An uncompressed send of `payload` with default metadata.
    fn plain_send(payload: &[u8]) -> OutgoingMessage {
        OutgoingMessage {
            payload: Bytes::copy_from_slice(payload),
            metadata: pb::MessageMetadata::default(),
            uncompressed_size: payload.len() as u32,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        }
    }

    /// Split a packed batch body back into its payloads.
    fn unpack_batch(mut body: Bytes) -> Vec<Vec<u8>> {
        use bytes::Buf as _;
        let mut out = Vec::new();
        while body.has_remaining() {
            let size = body.get_u32() as usize;
            let single: pb::SingleMessageMetadata =
                prost::Message::decode(body.split_to(size)).expect("SingleMessageMetadata");
            out.push(body.split_to(single.payload_size as usize).to_vec());
        }
        out
    }

    /// A tokio producer opened with `codec` (both the engine and the state machine see it,
    /// as `open_producer` arranges) and the given batching cap / encryptor.
    fn codec_producer(
        codec: CompressionKind,
        max_messages_in_batch: Option<usize>,
        encryptor: Option<std::sync::Arc<dyn crate::crypto::MessageEncryptor>>,
    ) -> (Producer, std::sync::Arc<magnetar_proto::ProducerSlot>) {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().create_producer(CreateProducerRequest {
            topic: "persistent://public/default/codec-860".to_owned(),
            compression: codec,
            enable_batching: max_messages_in_batch.is_some(),
            max_messages_in_batch: max_messages_in_batch.unwrap_or(1000),
            ..Default::default()
        });
        let slot = slot_for(&shared, handle);
        let producer = Producer::assemble(shared, handle, slot.clone(), codec, encryptor);
        (producer, slot)
    }

    /// Issue #860 / ADR-0112: a batching tokio producer hands its payloads to the state machine
    /// UNCOMPRESSED, so the flushed batch is ONE compressed body — the layout a Java consumer
    /// decompresses before it splits. Before ADR-0112 the engine compressed every member on its
    /// own and the concatenation went out raw under a batch-level codec stamp; Java
    /// `pulsar-client consume` read 0/100 of such a topic. Tokio-only: the moonpool producer
    /// refuses any codec, so it has no send path to mirror.
    #[tokio::test(flavor = "current_thread")]
    async fn send_leaves_batched_compression_to_the_state_machine() {
        let (producer, slot) = codec_producer(CompressionKind::Lz4, Some(3), None);
        let members: Vec<Vec<u8>> = (0..3)
            .map(|i| format!("batched-{i}|").repeat(16).into_bytes())
            .collect();
        let _pending: Vec<_> = members
            .iter()
            .map(|m| producer.send(plain_send(m)))
            .collect();
        let frame = slot
            .state
            .lock()
            .next_outbound_frame()
            .expect("the third send fills the batch");
        let packed_len = frame.metadata.uncompressed_size.expect("uncompressed_size") as usize;
        let packed = crate::compress::decompress(CompressionKind::Lz4, &frame.payload, packed_len)
            .expect("the batch body must be ONE LZ4 block");
        assert_eq!(unpack_batch(packed), members);
    }

    /// An unbatched tokio send is compressed exactly once — by the state machine now, no longer
    /// by the engine — so the frame decodes in one codec call. Tokio-only for the same reason
    /// as above.
    #[tokio::test(flavor = "current_thread")]
    async fn unbatched_send_is_compressed_exactly_once() {
        let (producer, slot) = codec_producer(CompressionKind::Zstd, None, None);
        let payload = b"unbatched|".repeat(32);
        let _pending = producer.send(plain_send(&payload));
        let frame = slot.state.lock().next_outbound_frame().expect("one frame");
        assert_eq!(frame.metadata.uncompressed_size, Some(payload.len() as u32));
        let plain =
            crate::compress::decompress(CompressionKind::Zstd, &frame.payload, payload.len())
                .expect("one Zstd frame, not two nested ones");
        assert_eq!(plain.as_ref(), payload.as_slice());
    }

    /// The ADR-0112 exception: an ENCRYPTING producer still compresses in the engine, because
    /// PIP-4 puts the compressed bytes inside the envelope (`ProducerImpl.java:986-1003`). The
    /// encryptor must see the compressed bytes, the engine names the codec on the metadata, and
    /// the state machine ships the ciphertext untouched — and, even on a BATCHING producer,
    /// unbatched: a batch would drop the members' `encryption_keys` (the batched + encrypted
    /// follow-up), so every encrypted message is its own decryptable entry. Tokio-only: the
    /// moonpool producer refuses any codec.
    #[tokio::test(flavor = "current_thread")]
    async fn encrypting_send_compresses_before_encrypting() {
        let encryptor = std::sync::Arc::new(XorEncryptor::default());
        let (producer, slot) =
            codec_producer(CompressionKind::Lz4, Some(3), Some(encryptor.clone()));
        let payloads: Vec<Vec<u8>> = (0..3)
            .map(|i| format!("secret-{i}|").repeat(32).into_bytes())
            .collect();
        let _pending: Vec<_> = payloads
            .iter()
            .map(|p| producer.send(plain_send(p)))
            .collect();
        let seen = encryptor
            .seen_plaintext
            .lock()
            .unwrap()
            .clone()
            .expect("encrypt ran");
        let last = crate::compress::compress(CompressionKind::Lz4, &payloads[2]).expect("lz4");
        assert_eq!(
            seen,
            last.to_vec(),
            "the encryptor sees the COMPRESSED bytes"
        );
        for payload in &payloads {
            let frame = slot
                .state
                .lock()
                .next_outbound_frame()
                .expect("one frame per encrypted send");
            assert_eq!(
                frame.metadata.num_messages_in_batch, None,
                "an encrypted message is never batched"
            );
            assert_ne!(
                frame.metadata.encryption_keys,
                Vec::new(),
                "the keys reach the wire"
            );
            assert_eq!(
                frame.metadata.compression,
                Some(pb::CompressionType::Lz4 as i32)
            );
            assert_eq!(frame.metadata.uncompressed_size, Some(payload.len() as u32));
            // What a decrypt-first consumer does: decrypt, THEN decompress.
            let compressed: Vec<u8> = frame.payload.iter().map(|b| b ^ XOR_KEY).collect();
            let plain =
                crate::compress::decompress(CompressionKind::Lz4, &compressed, payload.len())
                    .expect("ciphertext wraps exactly one LZ4 block");
            assert_eq!(plain.as_ref(), payload.as_slice());
        }
    }

    /// ADR-0166 (issue #956): the terminal sweep wakes the in-flight send before the driver
    /// latches `no_driver`, so its caller can send again in between. That later send must fail
    /// with `PeerClosed` like the in-flight one, not with the user-close `Closed`, and the
    /// producer must already report itself terminal. The sweep is run by hand and the latch
    /// left unset, which is exactly the window. 1:1 with the moonpool engine.
    #[tokio::test(flavor = "current_thread")]
    async fn send_rejected_behind_the_terminal_sweep_is_peer_closed() {
        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().create_producer(CreateProducerRequest {
            topic: "persistent://public/default/behind-the-sweep".to_owned(),
            ..Default::default()
        });
        let producer = Producer::assemble(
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

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn flush_with_timeout_returns_timeout_when_nothing_acks() {
        let shared = handshake_complete_shared();
        // Register a producer and queue a send. No driver task is running, so the broker
        // will never respond with `CommandSendReceipt` — `pending_count` stays at 1 forever.
        let handle = {
            let mut conn = shared.inner.lock();
            let h = conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/flush-timeout".to_owned(),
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
                std::time::Instant::now(),
            );
            h
        };
        let producer = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        // Pre-condition: at least one in-flight send.
        assert!(
            producer.pending_count() >= 1,
            "expected pending send; got {}",
            producer.pending_count()
        );

        match producer.flush_with_timeout(Duration::from_millis(50)).await {
            Err(ClientError::Timeout(msg)) => {
                assert!(
                    msg.contains("pending"),
                    "timeout message should mention pending sends: {msg}"
                );
            }
            other => panic!("expected ClientError::Timeout, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn flush_with_timeout_returns_ok_on_quiescent_producer() {
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/flush-ok".to_owned(),
                ..Default::default()
            })
        };
        let slot = slot_for(&shared, handle);
        let producer = Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(producer.pending_count(), 0);
        producer
            .flush_with_timeout(Duration::from_secs(5))
            .await
            .expect("idempotent flush on quiescent producer must succeed");
    }

    /// A producer with one queued send that a supervised reset then moved out of the live
    /// `pending` queue into the connection's snapshot bucket, where it stays until the
    /// re-attachment is acknowledged: the send is still unacknowledged by the broker.
    fn producer_with_send_relocated_by_reset() -> (std::sync::Arc<ConnectionShared>, Producer) {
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
                std::time::Instant::now(),
            );
            conn.reset();
            h
        };
        assert_eq!(
            shared.inner.lock().in_flight_publish_snapshot_len(handle),
            1,
            "precondition: the reset must relocate the send into the snapshot bucket"
        );
        let producer = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        (shared, producer)
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn flush_with_timeout_times_out_while_a_reset_holds_the_send_in_the_snapshot() {
        let (_shared, producer) = producer_with_send_relocated_by_reset();
        // No driver runs, so the re-attachment is never acknowledged and the send never is.
        let outcome = producer.flush_with_timeout(Duration::from_millis(50)).await;
        assert!(
            matches!(outcome, Err(ClientError::Timeout(_))),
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
    async fn producer_get_schema_round_trip_resolves_with_cached_schema() {
        // End-to-end: Producer::get_schema issues a CommandGetSchema, the broker replies with a
        // CommandGetSchemaResponse, and the future resolves with the broker-resolved pb::Schema.
        // Mirrors the PIP-87 runtime path used by AutoProduceBytesSchema's on-first-send lookup.
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/auto-produce-ok".to_owned(),
                ..Default::default()
            })
        };
        let producer = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );

        let request_id = shared.inner.lock().peek_next_request_id_for_test();
        let response_schema = pb::Schema {
            name: "persistent://public/default/auto-produce-ok-schema".to_owned(),
            schema_data: bytes::Bytes::from_static(
                b"{\"type\":\"record\",\"name\":\"X\",\"fields\":[]}",
            ),
            r#type: pb::schema::Type::Avro as i32,
            properties: Vec::new(),
        };

        let injector_shared = shared.clone();
        let injector_schema = response_schema.clone();
        let injector = tokio::spawn(async move {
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

        let resolved = producer
            .get_schema(None)
            .await
            .expect("get_schema resolves with broker reply");
        injector.await.expect("injector task completes");

        assert_eq!(resolved.name, response_schema.name);
        assert_eq!(resolved.schema_data, response_schema.schema_data);
        assert_eq!(resolved.r#type, response_schema.r#type);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn producer_get_schema_surfaces_broker_error() {
        // Error path: broker returns CommandGetSchemaResponse with error_code set —
        // Producer::get_schema surfaces a ClientError::Broker carrying both code and message.
        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/auto-produce-missing".to_owned(),
                ..Default::default()
            })
        };
        let producer = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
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

        let err = producer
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
    async fn producer_get_schema_caches_into_auto_produce_bytes_schema() {
        // Integration with the proto-side `AutoProduceBytesSchema`: the runtime `get_schema`
        // future resolves, the caller pushes the schema into the schema's cache via the
        // `Schema::store_resolved_schema` hook, and subsequent calls to
        // `needs_broker_schema()` correctly report `false`. This is the exact sequence the
        // `TypedProducer::send` warm-up path runs on first send.
        use magnetar_proto::schema::{AutoProduceBytesSchema, Schema as SchemaTrait};

        let shared = handshake_complete_shared();
        let handle = {
            let mut conn = shared.inner.lock();
            conn.create_producer(CreateProducerRequest {
                topic: "persistent://public/default/auto-produce-cache".to_owned(),
                ..Default::default()
            })
        };
        let producer = Producer::assemble(
            shared.clone(),
            handle,
            slot_for(&shared, handle),
            CompressionKind::None,
            None,
        );
        let schema = AutoProduceBytesSchema::new();
        assert!(
            schema.needs_broker_schema(),
            "fresh AutoProduceBytesSchema must require a broker lookup"
        );

        let request_id = shared.inner.lock().peek_next_request_id_for_test();
        let response_schema = pb::Schema {
            name: "persistent://public/default/auto-produce-cache-schema".to_owned(),
            schema_data: bytes::Bytes::from_static(b"avro-schema-bytes"),
            r#type: pb::schema::Type::Avro as i32,
            properties: Vec::new(),
        };

        let injector_shared = shared.clone();
        let injector_schema = response_schema.clone();
        let injector = tokio::spawn(async move {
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

        let resolved = producer
            .get_schema(None)
            .await
            .expect("get_schema resolves with broker reply");
        injector.await.expect("injector task completes");
        schema.store_resolved_schema(resolved);

        assert!(
            !schema.needs_broker_schema(),
            "cache must be populated after store_resolved_schema"
        );
        assert_eq!(
            schema.schema_data().as_ref(),
            response_schema.schema_data.as_ref(),
            "cached schema_data must round-trip from the broker reply"
        );
        // Encode remains pass-through whether or not the cache is populated (Java parity).
        let payload = bytes::Bytes::from_static(b"already-encoded-bytes");
        let encoded = schema.encode(&payload).expect("encode pass-through");
        assert_eq!(
            encoded, payload,
            "AutoProduceBytesSchema::encode is pure pass-through"
        );
    }

    // ------------------------------------------------------------------
    // ProducerBlock race / error-path coverage. These three tests mirror
    // the moonpool engine's equivalent fixtures 1:1 so the tokio runtime
    // carries the same regression guard for the three previously-
    // uncovered ProducerBlock paths (fast-path early-return, send-error
    // releases reservation, re-park cancels prior slot). ADR-0024
    // parity gate requires the test count to stay 1:1 between runtimes.

    /// Build a `tokio::sync::Notify`-free noop waker for direct
    /// `SendFut::poll` driving. Stable on Rust 1.85+ (workspace MSRV).
    fn futures_task_waker() -> std::task::Waker {
        std::task::Waker::noop().clone()
    }

    /// `ProducerBlock`: fast-path success when the budget has room takes
    /// the synchronous `queue_send` return (no `SendFut` slow path, no
    /// slab insert). Mirrors `FailImmediately`'s fast path on the
    /// `ProducerBlock` side.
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
        let producer = Producer::assemble(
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
    /// successful memory reservation, the state machine releases the
    /// reservation and [`SendFut::poll`] surfaces the error (the `Err` arm of
    /// the inner `match result {}`). We force the error with a stub slot whose
    /// `max_message_size` is 0, so the 3-byte payload is too large; the
    /// shared send-rejection mapping makes that `ClientError::Other("send: …")`,
    /// exactly as on the fast path and in the moonpool engine (issue #935).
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
        let seed = shared.memory_limit.try_reserve(16).expect("seed budget");
        let bogus_handle = ProducerHandle(u64::MAX);
        let producer = Producer::assemble(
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
    /// waiter ids).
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
        let producer = Producer::assemble(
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

    /// `last_sequence_id_published` reports `-1` until the broker has
    /// acked at least one send. ADR-0024 1:1 mirror of the moonpool
    /// runtime test.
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
        let producer = Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(
            producer.last_sequence_id_published(),
            -1,
            "no broker ack yet → -1 (parity with moonpool engine + Java)"
        );
    }

    /// `batch_len` reports `0` on a producer opened without batching.
    /// ADR-0024 1:1 mirror.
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
        let producer = Producer::assemble(shared, handle, slot, CompressionKind::None, None);
        assert_eq!(
            producer.batch_len(),
            0,
            "batching disabled → batch_len == 0"
        );
    }

    /// `batch_bytes` reports `0` on a producer opened without batching.
    /// ADR-0024 1:1 mirror.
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
        let producer = Producer::assemble(shared, handle, slot, CompressionKind::None, None);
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
    // 1:1 with the moonpool engine's fixtures (ADR-0024 parity).

    /// A producer on a handshaken connection, for the request-future cancellation fixtures.
    fn producer_for_request_futures(shared: &std::sync::Arc<ConnectionShared>) -> Producer {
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
        shared: &std::sync::Arc<ConnectionShared>,
        fut: std::pin::Pin<&mut F>,
        request_id: u64,
    ) {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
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
    fn deliver(shared: &std::sync::Arc<ConnectionShared>, frame: &BytesMut) {
        shared
            .inner
            .lock()
            .handle_bytes(Instant::now(), frame)
            .expect("handle the broker frame");
    }

    /// Asserts the connection holds no outcome for `request_id`.
    fn assert_no_outcome(shared: &std::sync::Arc<ConnectionShared>, request_id: u64, reply: &str) {
        assert!(
            shared
                .inner
                .lock()
                .take_outcome(magnetar_proto::PendingOpKey::Request(
                    magnetar_proto::RequestId(request_id,)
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

    impl std::task::Wake for DriverWoken {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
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
        use std::future::Future as _;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::sync::{Arc, Barrier};
        use std::task::Context;

        const CONTENDERS: usize = 16;
        const ITERATIONS: u64 = 10_000;
        const STRANDED_AFTER: Duration = Duration::from_secs(1);

        let shared = handshake_complete_shared();
        let handle = shared.inner.lock().create_producer(CreateProducerRequest {
            topic: "persistent://public/default/flush-pulse-race".to_owned(),
            ..Default::default()
        });
        let producer = Producer::assemble(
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

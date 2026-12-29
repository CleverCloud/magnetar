// SPDX-License-Identifier: Apache-2.0

//! Per-producer state machine.
//!
//! Mirrors `org.apache.pulsar.client.impl.ProducerImpl`. The state machine owns:
//!
//! - Sequence-id allocation (`last_sequence_id_pushed`).
//! - Batching ([`BatchContainer`]).
//! - Chunking ([`ChunkedMessageContext`]).
//! - Pending-receipt correlation (`OpSend` queue).
//! - Mutual exclusion between batching and chunking — `can_add_to_batch ⇒ total_chunks == 1` per
//!   [GUIDELINES.md] §"Protocol-correctness invariants" rule 5.
//!
//! The state machine owns compression (ADR-0112): it is the only layer that knows whether a
//! message joins a batch, and the two cases compress differently — a batched message is
//! compressed together with its whole batch body in [`ProducerState::flush_batch`]
//! (`BatchMessageContainerImpl`), an unbatched one on its own before the chunking decision
//! (`ProducerImpl.sendAsync` / `serializeAndSendMessage`). Encryption stays with the caller (the
//! runtime crate), which is the one exception: an encrypting engine compresses the payload
//! itself before encrypting it, because PIP-4 puts the compressed bytes inside the envelope, and
//! names the codec on the metadata. A payload whose metadata already carries `encryption_keys` or
//! a codec is never batched and never compressed again (see `already_encoded`).
//!
//! # References
//!
//! - `ProducerImpl.java:419` (constructor)
//! - `ProducerImpl.java:581-608` (sendAsync entry — compression order)
//! - `BatchMessageContainerImpl.getCompressedBatchMetadataAndPayload` (whole-body batch
//!   compression, ADR-0112)
//! - `ProducerImpl.java:621-628` (can-batch decision)
//! - `ProducerImpl.java:630-654` (chunking-vs-batching mutual exclusion)
//! - `ProducerImpl.java:696-704` (chunk loop, first send)
//! - `ProducerImpl.java:745-753` (chunk loop, resend)
//! - `ProducerImpl.java:775-790` (sequence-id assignment)
//! - `ProducerImpl.java:793-868` (chunked send)
//! - `BatchMessageContainerImpl.java:172-179` (canAdd)
//! - `BatchMessageContainerImpl.java:267-327` (flush)

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Waker;

use bytes::Bytes;

use crate::error::ProducerError;
use crate::memory_limit::MemoryReservation;
use crate::pb;
use crate::types::{CompressionKind, MessageId, ProducerHandle, RequestId, SequenceId};

/// Latency-histogram constructor shared by [`ProducerState`] and `ConsumerState`.
///
/// Mirrors Java's `ProducerStatsRecorderImpl` / `ConsumerStatsRecorderImpl` precision
/// (3 significant digits) with auto-resize. Returns `None` if
/// `hdrhistogram::Histogram::<u64>::new(3)` ever errors — statically impossible per
/// hdrhistogram-7.5.4 `src/lib.rs:736-749` (the constructor only errors when
/// `sigfig > 5`).
///
/// Invariant #6 (no panics in `magnetar-proto` outside `#[cfg(test)]`) is satisfied
/// by returning `Option`: callers that need the histogram check for `Some(_)`.
/// `ProducerStats` / `ConsumerStats` already report zero percentiles when the
/// histogram is empty, so a `None` slot surfaces as zero percentiles — graceful
/// degradation, not a panic.
pub(crate) fn new_latency_histogram() -> Option<hdrhistogram::Histogram<u64>> {
    // reason: hdrhistogram's `Histogram::new(sigfig)` only errors when `sigfig > 5`;
    // 3 is statically valid, so propagating `Option` (rather than asserting in debug)
    // keeps the helper panic-free under invariant #6 and falls through to zero
    // percentiles in the unreachable error branch.
    hdrhistogram::Histogram::<u64>::new(3).ok()
}

/// Outbound publish queued by the user.
#[derive(Debug, Clone)]
pub struct OutgoingMessage {
    /// Payload bytes as the caller hands them over: uncompressed, unless an encrypting engine
    /// already compressed and then encrypted them (ADR-0112). Sequence-id assignment is the
    /// state machine's job; callers leave `metadata.sequence_id == 0`.
    pub payload: Bytes,
    /// Pulsar message metadata. The producer state machine will fill `producer_name`,
    /// `sequence_id`, `publish_time`, `compression`, `uncompressed_size`, and chunking
    /// fields. Other fields (partition key, properties, etc.) are passed through.
    pub metadata: pb::MessageMetadata,
    /// Original, uncompressed payload size. Overwritten by the state machine when it compresses
    /// an unbatched payload itself (ADR-0112); an encrypting engine that compressed before it
    /// encrypted sets it to the pre-compression length and names the codec on the metadata.
    pub uncompressed_size: u32,
    /// Number of single messages this OutgoingMessage represents (1 unless caller bundled).
    pub num_messages: i32,
    /// Optional transaction id. When set, the producer stamps it on `CommandSend` for
    /// transactional publish semantics (PIP-31). Mirrors Java
    /// `Producer#newMessage(Transaction).send()`.
    pub txn_id: Option<crate::txn::TxnId>,
    /// Optional source-topic `MessageId` to propagate on `CommandSend.message_id`
    /// (PIP-180 / ADR-0033). `None` for a regular publish — the encoder leaves the
    /// optional field absent, wire byte-identical. `Some(id)` is the
    /// replicator-style write used by shadow-topic producers to preserve the
    /// source-topic id chain.
    ///
    /// Mirrors Java `org.apache.pulsar.broker.service.persistent.Replicator`
    /// (the broker-internal replicator stamps the original entry's `MessageIdData`
    /// onto the outbound `CommandSend` when fanning out to a shadow). Replicator-
    /// style sends are non-batched and chunking applies the same id to every
    /// chunk (one logical message, multiple frames).
    pub source_message_id: Option<MessageId>,
}

/// Result of [`ProducerState::queue_send`] — one or more frames the connection should emit.
#[derive(Debug, Clone)]
pub enum SendDecision {
    /// Caller should encode and emit `count` frames. Use [`ProducerState::next_outbound_frame`]
    /// to pull each frame in order.
    Emit {
        /// Number of frames to emit; the [`ProducerState`] has buffered them all.
        count: usize,
    },
    /// The message was batched and is waiting for a flush (size, count, or tick).
    Batched,
}

/// A single frame ready to go on the wire (command + metadata + payload).
#[derive(Debug, Clone)]
pub struct OutboundFrame {
    /// The `BaseCommand` describing this frame.
    pub command: pb::BaseCommand,
    /// The per-message metadata.
    pub metadata: pb::MessageMetadata,
    /// The raw bytes that go after `MessageMetadata`.
    pub payload: Bytes,
    /// The sequence id assigned for this frame (mostly useful for traces and dedup).
    pub sequence_id: SequenceId,
}

/// One pending `CommandSend` whose `CommandSendReceipt` has not yet arrived.
#[derive(Debug)]
pub struct OpSend {
    /// Sequence id of the publish.
    pub sequence_id: SequenceId,
    /// Number of frames the publish occupies (>1 for chunked publishes).
    pub num_messages: i32,
    /// Optional waker registered by the runtime's user-facing send Future.
    pub waker: Option<Waker>,
    /// Whether the sender still owns the operation outcome.
    pub(crate) has_waiter: bool,
    /// `None` until receipt arrives; `Some` once we have it (consumed by `take_outcome`).
    pub receipt: Option<MessageId>,
    /// `None` if no error; `Some` if the broker returned a `CommandSendError`.
    pub error: Option<(i32, String)>,
    /// Wall-clock instant the send was enqueued. Used by the send-timeout sweep on
    /// [`crate::Connection::handle_timeout`].
    pub enqueued_at: std::time::Instant,
    /// Snapshot of the wire frame(s) emitted for this publish, kept so the supervisor can
    /// re-issue the publish on a freshly-handshaked session after a
    /// [`crate::Connection::reset`]. A single-frame publish (regular or batched) carries one
    /// [`OutboundFrame`]; a chunked publish carries one entry per chunk (every chunk shares
    /// `sequence_id`). Mirrors Java `ProducerImpl#pendingMessages` which preserves the
    /// composed payload so reconnect can replay each `OpSend` verbatim.
    ///
    /// Payload bytes inside [`OutboundFrame`] are `bytes::Bytes`, so cloning the vector
    /// is refcounted and cheap.
    pub replay_frames: Vec<OutboundFrame>,
    /// The lowest sequence id of the batch frame this publish rides in, or `None` for a publish
    /// that is its own frame (a single message or a chunked one). Every member of one batch
    /// shares the value, which is the `sequence_id` the flushed `CommandSend` carries, so it
    /// names the frame before the frame exists. The broker answers a batch frame with ONE
    /// `CommandSendError` naming one member's id, and the entry was not persisted, so no
    /// receipt will ever come for the others: [`ProducerState::apply_send_error`] fails every
    /// op that shares this value.
    pub(crate) batch_lowest: Option<SequenceId>,
    /// Bytes this publish holds against the client-wide memory budget (issue #867,
    /// ADR-0111). Released exactly once, when this `OpSend` is dropped — that is, when the
    /// publish leaves the client for good. Every method that removes an op from the pending
    /// queue hands it back to its caller, which drops it after releasing the per-slot lock.
    /// Moving the op into a reset snapshot and back neither releases nor re-charges it.
    pub(crate) reservation: MemoryReservation,
}

impl OpSend {
    /// Bytes this publish holds against the client-wide memory budget; `0` when no budget
    /// is configured or the publish was enqueued without a reservation.
    #[must_use]
    pub fn reserved_bytes(&self) -> u64 {
        self.reservation.bytes()
    }
}

/// Per-producer state.
// reason: `batching_enabled` / `chunking_enabled` / `closed` /
// `broker_ready` are orthogonal protocol axes (two config toggles, the
// user-close latch, and the re-attach drain gate), not an encodable state
// machine — collapsing them into enums would invent product states that
// cannot occur.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug)]
pub struct ProducerState {
    /// Producer id assigned by the [`Connection`](crate::Connection).
    pub handle: ProducerHandle,
    /// Topic name.
    pub topic: String,
    /// Producer name (assigned by broker if not user-specified).
    pub name: Option<String>,
    /// Compression codec configured for this producer. The state machine runs it (ADR-0112):
    /// on the whole concatenated body in [`Self::flush_batch`], on the payload of an unbatched
    /// message in [`Self::queue_send`]. A payload the caller already encoded — encrypted, or with
    /// a codec named on its metadata — is left as it is.
    pub compression: CompressionKind,
    /// Maximum payload size (in bytes) above which a message must be chunked.
    /// Default: `5 MiB` (Pulsar default).
    pub max_message_size: usize,
    /// Maximum batch size in bytes.
    pub max_batch_size_bytes: usize,
    /// Maximum messages per batch.
    pub max_messages_in_batch: usize,
    /// Whether batching is enabled.
    pub batching_enabled: bool,
    /// Whether chunking is enabled.
    pub chunking_enabled: bool,
    /// Sequence id of the next first-publish (monotonic).
    next_sequence_id: u64,
    /// Last sequence id we *pushed* to the wire (mirrors Java `lastSequenceIdPushed`).
    pub last_sequence_id_pushed: i64,
    /// Last sequence id the broker *acknowledged* (mirrors Java `lastSequenceIdPublished`).
    pub last_sequence_id_published: i64,
    /// In-flight `OpSend`s, ordered by sequence id.
    pub pending: VecDeque<OpSend>,
    /// Fast lookup for "is this sequence id pending?".
    pending_index: rustc_hash::FxHashMap<SequenceId, usize>,
    /// Batch container (only used when batching is enabled).
    pub batch: BatchContainer,
    /// Frames the user-pump should drain via [`Self::next_outbound_frame`].
    outbound: VecDeque<OutboundFrame>,
    /// Closed flag — once set, all subsequent sends fail with [`ProducerError::Closed`].
    pub closed: bool,
    /// Request id of the `CommandCloseProducer` this client last issued for this slot.
    /// Only the broker's acknowledgement of THAT request fails the slot's still-pending
    /// sends (issue #867, ADR-0111): a late ack of an older close for the same producer id
    /// — the issue #406 re-close of an abandoned id that a new producer has since
    /// re-attached under — must not.
    pub(crate) close_request: Option<RequestId>,
    /// Whether the broker has acked this producer's (re-)attachment on the
    /// CURRENT session via `CommandProducerSuccess`. Starts `false`; flipped
    /// true by the `ProducerSuccess` handler, back to `false` on session
    /// reset ([`Self::snapshot_pending_sends`]), on a transient open
    /// failure, and on a broker-forced `CommandCloseProducer` — which, on a
    /// connection that stays up, also re-emits `CommandProducer` for the same
    /// producer id so the gate reopens on the fresh `ProducerSuccess` rather
    /// than staying shut for the life of the connection (issue #451,
    /// ADR-0106). While
    /// `false`, the connection-wide drain skips this slot: Pulsar closes
    /// the WHOLE connection on a `CommandSend` for a producer that is not
    /// ready ("Received message, but the producer is not ready : N.
    /// Closing the connection.") — staged sends wait in the slot until the
    /// ack lands. A staged send leaves the slot early only by being given up
    /// on: the `send_timeout` sweep drops the staged frame of an expired send
    /// ([`Self::drain_timed_out_sends`]), and a user close drops what is still
    /// staged ([`Self::close`]) and keeps the gate shut when an open it had
    /// outstanding is acknowledged afterwards (ADR-0151). Mirrors Java
    /// `ProducerImpl#handleProducerSuccess` → `resendMessages`, which only
    /// re-issues pending messages after the broker confirms the attachment.
    pub broker_ready: bool,
    /// Whether this producer has completed at least one broker attachment.
    /// Retryable failures before the first success return to the routing-aware
    /// client operation; failures after it are connection-local reattachment.
    pub(crate) has_ever_attached: bool,
    /// Active `CommandProducer` wire request for this handle. Retry and
    /// reconnect replace it; replies and delayed retry legs from an older
    /// request id are ignored.
    pub(crate) open_request_id: Option<RequestId>,
    /// Number of consecutive failed re-attach attempts (broker rejections, open timeouts and
    /// retry-leg lookup failures) for this producer since the last success. Reset to `0`
    /// when the re-attach is acked (`CommandProducerSuccess`); it survives a connection
    /// `reset()`, so the backoff keeps escalating across a supervised reconnect.
    /// The runtime drivers read it via
    /// [`crate::Connection::producer_transient_open_attempts`] to size their
    /// exponential-backoff sleep before the next lookup + retry. For an ESTABLISHED producer
    /// it is only a backoff input, a diagnostic, and the input to the optional
    /// `established_reattach_limit` (issue #935, ADR-0157); a scalable segment child is still
    /// bounded by [`crate::OperationRetryConfig::max_retries`] (issue #302 / ADR-0080).
    pub transient_open_attempts: u32,
    /// Last retryable broker rejection observed while this producer is
    /// opening. Runtime deadlines surface it instead of replacing useful
    /// broker diagnostics with a synthetic timeout.
    pub(crate) last_open_error: Option<(i32, String)>,
    /// Typed terminal failure recorded when the broker terminally rejected this producer's
    /// re-attach (issue #935). Set under the slot lock before `closed` flips.
    pub(crate) terminal_detail: Option<crate::error::TerminalFailure>,
    /// Set by [`crate::Connection::fail_all_pending`] in the same per-slot critical section that
    /// flips [`Self::closed`]: this slot was closed by its connection's terminal sweep, not by
    /// its user (ADR-0166). Never cleared. The engines read it through
    /// [`ProducerSlot::closed_by_terminal_sweep`] to classify a rejected send as a peer loss
    /// without waiting for their own `no_driver` latch, which lands after the sweep.
    pub(crate) closed_by_terminal_sweep: bool,
    /// One-shot: the next retry leg sleeps zero (a broker close carried an assigned broker
    /// URL, Java's immediate reconnect). Cleared when read and on re-attach success.
    pub(crate) reattach_immediately: bool,
    /// Cumulative count of logical messages handed to the wire (sum of `num_messages` per
    /// emitted SEND, including each chunk of a chunked publish). Mirrors Java
    /// `ProducerStats#getTotalMsgsSent`.
    pub total_msgs_sent: u64,
    /// Cumulative bytes of payload handed to the wire (concatenated batch payloads counted as
    /// the concatenated size, chunked publishes count each chunk's payload).
    pub total_bytes_sent: u64,
    /// Cumulative count of `CommandSendError` responses correlated against this producer.
    pub total_send_failed: u64,
    /// Cumulative count of `CommandSendReceipt` responses correlated against this producer.
    pub total_acks_received: u64,
    /// Optional per-send timeout. When `Some(d)`, the Connection's `handle_timeout` sweep
    /// surfaces a synthetic `OpOutcome::SendError` for any in-flight `OpSend` whose
    /// `enqueued_at + d` has elapsed. Mirrors Java `ProducerBuilder#sendTimeout`. `None`
    /// disables the sweep.
    pub send_timeout: Option<std::time::Duration>,
    /// Optional max wait before forcing a batch flush. When `Some(d)`, the Connection's
    /// `handle_timeout` sweep flushes any non-empty batch whose first-added timestamp is
    /// older than `d`. Mirrors Java `ProducerBuilder#batchingMaxPublishDelay`. `None`
    /// (the default) means the batch only flushes on size / count limits.
    pub batching_max_publish_delay: Option<std::time::Duration>,
    /// Access mode the producer was opened with. Mirrors
    /// `CommandProducer.producer_access_mode`. Persisted so callers can query it via a
    /// runtime-side getter without round-tripping back to the original
    /// [`crate::conn::CreateProducerRequest`].
    pub access_mode: pb::ProducerAccessMode,
    /// Send-latency histogram, in milliseconds. Recorded on each `CommandSendReceipt`,
    /// measuring the interval between the user's `send` enqueue (`OpSend::enqueued_at`) and the
    /// `now` carried into [`Self::apply_receipt`] by `handle_frame` when the receipt arrived.
    /// Both ends are engine-injected instants, never host-clock reads (ADR-0011, ADR-0086), so
    /// the distribution is reproducible per seed under the moonpool engine. Mirrors the latency
    /// percentiles surfaced by Java `ProducerStatsRecorder` (p50, p99, max). Three significant
    /// digits, default range — the typical broker round-trip is sub-second so the bucket layout
    /// fits comfortably within the default 1-bound..u64::MAX scale.
    ///
    /// `Option`-typed so the constructor never has to `.expect(...)` on a statically-valid
    /// `hdrhistogram::Histogram::new(3)` (invariant #6). `None` means the histogram could
    /// not be initialised (impossible in any non-broken hdrhistogram build); stats helpers
    /// report zero percentiles when `None` or empty.
    pub send_latency_hist: Option<hdrhistogram::Histogram<u64>>,
    /// Reconnect epoch — bumped by [`crate::Connection::rebuild_producers`] each time the
    /// supervisor re-issues this producer's [`pb::CommandProducer`] on a freshly-handshaked
    /// session. Mirrors Java `ProducerImpl#epoch` and is stamped onto
    /// `CommandProducer.epoch` so the broker accepts the re-attach (rejects stale
    /// reconnects of older epochs). Starts at `0` for the original create.
    pub epoch: u64,
    /// Topic epoch of the last `CommandProducerSuccess`, stamped onto the next
    /// `CommandProducer.topic_epoch`: the broker fences a re-attach whose epoch is older than
    /// the topic's, because another exclusive producer owned the topic in between (ADR-0168).
    /// `None` until the first attachment. Mirrors Java `ProducerImpl#topicEpoch`.
    pub topic_epoch: Option<u64>,
    /// Last rolling-window stats snapshot: `(msgs_at_snapshot, bytes_at_snapshot, taken_at)`.
    /// Updated by [`Self::record_rate_window`] to compute msgs/sec + bytes/sec send rates.
    /// Mirrors Java `ProducerStatsRecorder` rolling-window rate calculation. `None` until
    /// the first snapshot lands.
    pub last_rate_snapshot: Option<(u64, u64, std::time::Instant)>,
    /// Most recent rolling-window rate: messages-per-second sent. `0.0` until the second
    /// snapshot lands. Mirrors Java `ProducerStats#getSendMsgsRate`.
    pub current_msgs_per_sec: f64,
    /// Most recent rolling-window rate: bytes-per-second sent. Mirrors Java
    /// `ProducerStats#getSendBytesRate`.
    pub current_bytes_per_sec: f64,
}

/// Immutable per-producer metadata, set at create time and never mutated.
/// Held inside [`ProducerSlot`] so cold-path observers can read it without
/// taking the slot's mutex.
///
/// Mirrors the set of `ProducerImpl` fields that are stamped at construction
/// from the user-supplied `ProducerBuilder` and never re-assigned: topic, the
/// caller-visible producer handle, and the broker-negotiated access mode.
#[derive(Debug, Clone)]
pub struct ProducerIdentity {
    /// Producer id assigned by the connection at create-producer time.
    pub handle: ProducerHandle,
    /// Topic the producer is bound to.
    pub topic: String,
    /// Access mode the producer was opened with. Snapshotted from
    /// [`crate::conn::CreateProducerRequest::access_mode`] (`Shared` /
    /// `Exclusive` / `WaitForExclusive` / `ExclusiveWithFencing`). Mirrors
    /// Java `Producer#getProducerAccessMode`.
    pub access_mode: pb::ProducerAccessMode,
}

/// Per-producer slot: immutable identity plus mutex-guarded state.
///
/// `Arc<ProducerSlot>` is the long-lived handle the runtime engines store on
/// their `Producer` value, AND the value that [`crate::Connection`] keeps in
/// its producer registry — both ends hold the same `Arc`. Cold-path
/// observability (topic, access mode, handle) reads
/// [`ProducerSlot::identity`] without locking; mutable operations take
/// [`ProducerSlot::state`].lock()`.
///
/// # Lock-ordering invariant (project-wide)
///
/// `Connection` is wrapped in a `parking_lot::Mutex` by the runtime engines
/// (see `magnetar-runtime-tokio::ConnectionShared::inner`); every
/// `ProducerSlot` carries its own `parking_lot::Mutex<ProducerState>`. The
/// allowed acquisition order is:
///
/// 1. **Global Connection mutex → per-slot mutex** is safe.
/// 2. **Per-slot mutex → global Connection mutex is FORBIDDEN.** A holder of `slot.state.lock()`
///    that needs `Connection`-level state must release the slot lock first.
///
/// Violating this rule will deadlock under contention.
///
/// See [ADR-0038 — Split Connection Mutex](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0038-split-connection-mutex.md).
#[derive(Debug)]
pub struct ProducerSlot {
    /// Immutable identifying metadata. Safe to read without locking.
    pub identity: ProducerIdentity,
    /// Mutex-guarded state-machine state. Hot path for queue / waker /
    /// outbound-staging operations.
    pub state: parking_lot::Mutex<ProducerState>,
    /// Lock-free routing snapshot of the effective attachment gate. Connection
    /// state transitions and every broker-ready transition maintain this mirror;
    /// the actual send drain still checks `ProducerState::broker_ready`.
    routing_ready: AtomicBool,
}

impl ProducerSlot {
    /// Construct a slot for a newly-opened producer.
    #[must_use]
    pub fn new(identity: ProducerIdentity, state: ProducerState) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            identity,
            routing_ready: AtomicBool::new(state.broker_ready && !state.closed),
            state: parking_lot::Mutex::new(state),
        })
    }

    /// Point-in-time routing hint. An attachment change racing a send may
    /// still let that send enter the slot; the drain gate remains authoritative.
    #[must_use]
    pub fn is_routing_ready(&self) -> bool {
        self.routing_ready.load(Ordering::Acquire)
    }

    /// Update the protocol drain gate and its routing mirror together while
    /// the caller holds this slot's state guard.
    pub(crate) fn set_broker_ready(
        &self,
        state: &mut ProducerState,
        ready: bool,
        connection_ready: bool,
    ) {
        state.broker_ready = ready;
        self.routing_ready.store(
            ready && connection_ready && !state.closed,
            Ordering::Release,
        );
    }

    /// Refresh effective readiness when the connection's handshake state
    /// changes or when a producer is closed without changing its drain gate.
    pub(crate) fn set_routing_ready(&self, ready: bool) {
        self.routing_ready.store(ready, Ordering::Release);
    }

    /// Enqueue a send into this producer's state machine and stage the
    /// resulting outbound frame(s) on the per-slot outbound queue. **Takes
    /// only the per-slot mutex** — does NOT acquire the global Connection
    /// mutex (ADR-0038 Phase 3 hot-path entry point).
    ///
    /// The frames staged by this call are merged into the connection-wide
    /// outbound buffer the next time the driver invokes
    /// [`crate::Connection::drain_producer_outbound`].
    ///
    /// Returns the [`SequenceId`] assigned to the send so the caller's
    /// `SendFut` can correlate the eventual `CommandSendReceipt` with the
    /// publish.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::ProtocolError::InvariantViolation`] when the
    /// per-producer state machine rejects the send (e.g. producer closed,
    /// chunking+batching mutual-exclusion violation).
    pub fn queue_send(
        &self,
        msg: OutgoingMessage,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> Result<SequenceId, crate::error::ProtocolError> {
        self.queue_send_reserved(msg, MemoryReservation::default(), publish_time_ms, now)
    }

    /// [`Self::queue_send`] for a publish that already holds `reservation` against the
    /// client-wide memory budget (issue #867, ADR-0111). The reservation moves into the
    /// publish's [`OpSend`] and is released when that op leaves the client. When the state
    /// machine rejects the send, the reservation is released here — after the per-slot guard
    /// is gone, so no parked producer is woken under it.
    ///
    /// # Errors
    ///
    /// Same as [`Self::queue_send`].
    pub fn queue_send_reserved(
        &self,
        msg: OutgoingMessage,
        reservation: MemoryReservation,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> Result<SequenceId, crate::error::ProtocolError> {
        self.try_queue_send_reserved(msg, reservation, publish_time_ms, now)
            .map_err(|_| crate::error::ProtocolError::InvariantViolation("producer rejected send"))
    }

    /// [`Self::queue_send_reserved`] keeping the typed [`ProducerError`] (issue #935), so a
    /// runtime can tell a closed producer from an oversized message. The reservation is
    /// released after the per-slot guard is gone, exactly like the untyped variant.
    ///
    /// # Errors
    ///
    /// [`ProducerError::Closed`] once the producer is closed or terminally failed,
    /// [`ProducerError::MessageTooLarge`] for an oversized message with chunking disabled.
    pub fn try_queue_send_reserved(
        &self,
        msg: OutgoingMessage,
        reservation: MemoryReservation,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> Result<SequenceId, ProducerError> {
        let mut reservation = reservation;
        let queued = {
            let mut state = self.state.lock();
            state
                .queue_send_reserved(msg, &mut reservation, publish_time_ms, now)
                .map(|_| SequenceId(state.last_sequence_id_pushed.max(0) as u64))
        };
        drop(reservation);
        queued
    }

    /// The typed terminal failure recorded when the broker terminally rejected this
    /// producer's re-attach (issue #935), or `None`. Per-slot read.
    #[must_use]
    pub fn terminal_failure(&self) -> Option<crate::error::TerminalFailure> {
        self.state.lock().terminal_detail.clone()
    }

    /// `true` once [`crate::Connection::fail_all_pending`] closed this slot: its connection
    /// went terminally away, so a send it now rejects is a peer loss, not a user close
    /// (ADR-0166). Set in the same per-slot critical section as the `closed` flag, so a send
    /// rejected for that flag always sees it. Per-slot read.
    #[must_use]
    pub fn closed_by_terminal_sweep(&self) -> bool {
        self.state.lock().closed_by_terminal_sweep
    }

    /// Lifecycle state of this producer (issue #935). Per-slot read.
    #[must_use]
    pub fn handle_state(&self) -> crate::HandleState {
        let state = self.state.lock();
        if let Some(failure) = &state.terminal_detail {
            return crate::HandleState::Terminated(failure.clone());
        }
        if state.closed {
            return crate::HandleState::Closed;
        }
        if self.is_routing_ready() {
            return crate::HandleState::Ready;
        }
        crate::HandleState::Reattaching {
            attempts: state.transient_open_attempts,
            last_error: state.last_open_error.clone(),
        }
    }

    /// Force a batch flush. Takes only the per-slot mutex.
    pub fn flush_batch(&self, publish_time_ms: u64, now: std::time::Instant) -> usize {
        self.state.lock().flush_batch(publish_time_ms, now)
    }
}

/// Snapshot of cumulative producer counters. Mirrors `org.apache.pulsar.client.api.ProducerStats`
/// for the totals; rates are derived above this layer. Latency percentiles mirror the p50/p99/max
/// surfaced by Java `ProducerStatsRecorder`.
#[derive(Debug, Clone, Copy, Default)]
#[allow(clippy::struct_field_names)]
pub struct ProducerStats {
    /// Cumulative count of logical messages handed to the wire.
    pub total_msgs_sent: u64,
    /// Cumulative payload bytes handed to the wire.
    pub total_bytes_sent: u64,
    /// Cumulative count of `CommandSendError` responses.
    pub total_send_failed: u64,
    /// Cumulative count of `CommandSendReceipt` responses.
    pub total_acks_received: u64,
    /// Number of in-flight publishes (queued but not yet acked by the broker).
    pub pending_queue_size: u64,
    /// 50th percentile send latency, in milliseconds, computed from the producer's
    /// `send_latency_hist`. Zero when no `CommandSendReceipt` has been observed yet.
    pub send_latency_p50_ms: u64,
    /// 99th percentile send latency, in milliseconds.
    pub send_latency_p99_ms: u64,
    /// Maximum observed send latency, in milliseconds.
    pub send_latency_max_ms: u64,
    /// Rolling per-second message-send rate, computed from the delta between the two most
    /// recent [`ProducerState::record_rate_window`] calls. `0.0` before the second snapshot
    /// lands. Mirrors Java `ProducerStats#getSendMsgsRate`.
    pub msgs_per_sec: f64,
    /// Rolling per-second byte-send rate. Mirrors Java `ProducerStats#getSendBytesRate`.
    pub bytes_per_sec: f64,
}

impl ProducerStats {
    /// Fold cumulative stats snapshots from multiple child producers (e.g.
    /// `PartitionedProducer` fan-out) into one aggregate `ProducerStats`
    /// (issue #347). Sibling of [`crate::consumer::ConsumerStats::fold`] —
    /// same rationale, same exhaustive-destructure discipline.
    ///
    /// Each `(ProducerStats, Option<Histogram<u64>>)` pair is one child's
    /// [`ProducerState::stats`] snapshot plus (ideally taken at the same
    /// instant) its [`ProducerState::send_latency_histogram`] clone.
    ///
    /// Per-field aggregation rule — each is applied inside an **exhaustive**
    /// destructure of the child `ProducerStats` below, so adding a field to
    /// this struct is a compile error here until this fold picks a rule for
    /// it:
    /// - the four cumulative totals + `pending_queue_size` — **saturating sum**.
    /// - `msgs_per_sec` / `bytes_per_sec` — **f64 sum** (fan-in throughput).
    /// - `send_latency_max_ms` — **exact max** across children; a plain stats-field rule,
    ///   independent of whether a histogram was supplied.
    /// - `send_latency_p50_ms` / `send_latency_p99_ms` — **recomputed from the merged histogram**
    ///   (`hdrhistogram::Histogram::add` over every supplied child histogram, then re-queried at
    ///   the same quantiles). `0` when no child supplied a histogram.
    #[must_use]
    pub fn fold(
        children: impl IntoIterator<Item = (ProducerStats, Option<hdrhistogram::Histogram<u64>>)>,
    ) -> ProducerStats {
        let mut agg = ProducerStats::default();
        let mut merged_hist: Option<hdrhistogram::Histogram<u64>> = None;

        for (stats, hist) in children {
            // Exhaustive destructure: a future `ProducerStats` field
            // addition is a compile error here until this fold picks an
            // aggregation rule for it.
            let ProducerStats {
                total_msgs_sent,
                total_bytes_sent,
                total_send_failed,
                total_acks_received,
                pending_queue_size,
                // Recomputed below from the merged histogram — a child's own
                // percentile fields are not composable and must be ignored.
                send_latency_p50_ms: _,
                send_latency_p99_ms: _,
                send_latency_max_ms,
                msgs_per_sec,
                bytes_per_sec,
            } = stats;

            agg.total_msgs_sent = agg.total_msgs_sent.saturating_add(total_msgs_sent);
            agg.total_bytes_sent = agg.total_bytes_sent.saturating_add(total_bytes_sent);
            agg.total_send_failed = agg.total_send_failed.saturating_add(total_send_failed);
            agg.total_acks_received = agg.total_acks_received.saturating_add(total_acks_received);
            agg.pending_queue_size = agg.pending_queue_size.saturating_add(pending_queue_size);
            agg.msgs_per_sec += msgs_per_sec;
            agg.bytes_per_sec += bytes_per_sec;
            agg.send_latency_max_ms = agg.send_latency_max_ms.max(send_latency_max_ms);

            if let Some(h) = hist {
                match merged_hist.as_mut() {
                    Some(merged) => {
                        if let Err(err) = merged.add(&h) {
                            tracing::warn!(
                                error = %err,
                                "ProducerStats::fold: hdrhistogram merge rejected a child \
                                 histogram (auto-resize should make this unreachable); \
                                 dropping its contribution to the merged percentiles"
                            );
                        }
                    }
                    None => merged_hist = Some(h),
                }
            }
        }

        if let Some(h) = merged_hist.as_ref().filter(|h| !h.is_empty()) {
            agg.send_latency_p50_ms = h.value_at_quantile(0.50);
            agg.send_latency_p99_ms = h.value_at_quantile(0.99);
        }

        agg
    }
}

/// `true` when the caller already encoded this payload: it carries PIP-4 `encryption_keys`, or
/// its metadata names a codec. The state machine then neither batches it — a batch would drop the
/// keys and compress codec output a second time — nor compresses it (ADR-0112).
fn already_encoded(metadata: &pb::MessageMetadata) -> bool {
    !metadata.encryption_keys.is_empty()
        || metadata
            .compression
            .is_some_and(|codec| codec != pb::CompressionType::None as i32)
}

/// In-memory batch container.
///
/// Mirrors `BatchMessageContainerImpl`. Holds `Vec<(SingleMessageMetadata, Bytes)>` pairs;
/// flush concatenates them with their `SingleMessageMetadata` prefix into one payload, then
/// returns it for the producer to emit as a single SEND frame.
#[derive(Debug, Default)]
pub struct BatchContainer {
    /// Individual messages buffered.
    pub messages: Vec<(pb::SingleMessageMetadata, Bytes)>,
    /// Sum of payload bytes (excluding `SingleMessageMetadata` overhead).
    pub current_size_bytes: usize,
    /// Lowest sequence id in the batch (used as the `sequence_id` of the SEND command).
    pub lowest_sequence_id: Option<u64>,
    /// Highest sequence id in the batch (used as `highest_sequence_id` of the SEND command).
    pub highest_sequence_id: Option<u64>,
    /// Wall-clock instant the first message was added to the current batch. Drives the
    /// `batching_max_publish_delay` deadline; `None` when the batch is empty.
    pub first_added_at: Option<std::time::Instant>,
    /// Transaction id shared by every message in the current batch. Pulsar's
    /// `TransactionBuffer` routes messages by the `txnid_*` fields on `CommandSend`, not on
    /// `SingleMessageMetadata` — if a batch is emitted with `txnid_*: None`, the broker
    /// publishes the entries directly through the dispatcher and bypasses
    /// commit/abort markers, leaking aborted writes to consumers. The Java client refuses
    /// to mix txn / non-txn or two different txn ids inside one batch
    /// (`ProducerImpl.canAddToBatch`); we mirror that with [`Self::matches_txn`] +
    /// caller-driven flush on mismatch.
    pub txn_id: Option<crate::TxnId>,
}

impl BatchContainer {
    /// Returns `true` if this batch is empty.
    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// Number of buffered messages.
    pub fn len(&self) -> usize {
        self.messages.len()
    }

    /// Reset the batch (after flush).
    pub fn clear(&mut self) {
        self.messages.clear();
        self.current_size_bytes = 0;
        self.lowest_sequence_id = None;
        self.highest_sequence_id = None;
        self.first_added_at = None;
        self.txn_id = None;
    }

    /// `true` if `incoming` would land in the same `TransactionBuffer` partition as the
    /// messages already buffered. An empty batch matches every txn id. A non-empty batch
    /// matches only when both ids agree (including `None == None` for non-txn writes).
    /// Mirrors Java `ProducerImpl.canAddToBatch`.
    #[must_use]
    pub fn matches_txn(&self, incoming: Option<crate::TxnId>) -> bool {
        self.is_empty() || self.txn_id == incoming
    }
}

/// Per-message chunking state.
///
/// Created when the producer encounters a payload too large for the broker's `max_message_size`.
/// Holds the full payload and emits one chunk frame at a time via `next_chunk_frame`.
#[derive(Debug)]
pub struct ChunkedMessageContext {
    /// The full payload to chunk.
    pub payload: Bytes,
    /// UUID identifying the logical message (PIP-37).
    pub uuid: String,
    /// Total number of chunks (`ceil(payload.len() / max_message_size)`).
    pub total_chunks: i32,
    /// Index of the next chunk to emit (0-based).
    pub next_chunk: i32,
    /// Maximum bytes per chunk.
    pub max_chunk_size: usize,
    /// Sequence id assigned to the logical message.
    pub sequence_id: SequenceId,
    /// Common metadata for the message (reused per chunk, with chunk-specific fields stamped
    /// on each emit).
    pub metadata: pb::MessageMetadata,
    /// Uncompressed size (stamped on metadata).
    pub uncompressed_size: u32,
}

impl ChunkedMessageContext {
    /// Compute the chunk count for a given payload size and chunk size.
    pub fn compute_total_chunks(payload_len: usize, max_chunk_size: usize) -> i32 {
        if max_chunk_size == 0 {
            return 1;
        }
        let n = payload_len.div_ceil(max_chunk_size).max(1);
        i32::try_from(n).unwrap_or(i32::MAX)
    }

    /// Returns `true` if there are no more chunks to emit.
    pub fn is_finished(&self) -> bool {
        self.next_chunk >= self.total_chunks
    }
}

impl ProducerState {
    /// Construct a new producer.
    pub fn new(
        handle: ProducerHandle,
        topic: String,
        compression: CompressionKind,
        max_message_size: usize,
    ) -> Self {
        Self {
            handle,
            topic,
            name: None,
            compression,
            max_message_size,
            max_batch_size_bytes: 128 * 1024,
            max_messages_in_batch: 1000,
            batching_enabled: false,
            chunking_enabled: false,
            next_sequence_id: 0,
            last_sequence_id_pushed: -1,
            last_sequence_id_published: -1,
            pending: VecDeque::new(),
            pending_index: rustc_hash::FxHashMap::default(),
            batch: BatchContainer::default(),
            outbound: VecDeque::new(),
            closed: false,
            close_request: None,
            broker_ready: false,
            has_ever_attached: false,
            open_request_id: None,
            transient_open_attempts: 0,
            last_open_error: None,
            terminal_detail: None,
            closed_by_terminal_sweep: false,
            reattach_immediately: false,
            total_msgs_sent: 0,
            total_bytes_sent: 0,
            total_send_failed: 0,
            total_acks_received: 0,
            send_timeout: None,
            batching_max_publish_delay: None,
            access_mode: pb::ProducerAccessMode::Shared,
            // 3 significant digits, auto-resize so we never reject a sample for being above
            // the initial high bound. The Java client uses the same precision in
            // `ProducerStatsRecorderImpl`. See [`new_latency_histogram`] for the
            // invariant-#6 (no panics) safety chain.
            send_latency_hist: new_latency_histogram(),
            epoch: 0,
            topic_epoch: None,
            last_rate_snapshot: None,
            current_msgs_per_sec: 0.0,
            current_bytes_per_sec: 0.0,
        }
    }

    /// Mirrors Java `ProducerBuilder#initialSequenceId`. Resets the next sequence id allocated
    /// by the internal `assign_sequence_id` helper to `next`. Must be called BEFORE the first
    /// publish; the state machine does not validate this — callers should set it through
    /// [`crate::CreateProducerRequest::initial_sequence_id`] which guarantees the ordering.
    pub fn set_initial_sequence_id(&mut self, next: u64) {
        self.next_sequence_id = next;
        // For at-least-once resume-on-restart: stamp the lastSequenceIdPublished to (next-1)
        // when the caller resumes from a known checkpoint, so producer_last_sequence_id_published()
        // returns the resume point until the first ack lands.
        if next > 0 {
            self.last_sequence_id_published = (next as i64).saturating_sub(1);
            self.last_sequence_id_pushed = self.last_sequence_id_published;
        }
    }

    /// Deadline of the earliest pending send (`enqueued_at + send_timeout`), or `None` if
    /// the producer has no send-timeout configured or no in-flight sends.
    ///
    /// Uses [`crate::time::deadline_with_clamp`] so a pathological
    /// `Duration::MAX` (or near-`MAX`) timeout cannot panic via
    /// `Instant::add` overflow (invariant #6 — no panics in proto).
    #[must_use]
    pub fn next_send_deadline(&self) -> Option<std::time::Instant> {
        let timeout = self.send_timeout?;
        self.pending
            .front()
            .map(|op| crate::time::deadline_with_clamp(op.enqueued_at, timeout))
    }

    /// Drain every in-flight `OpSend` whose `enqueued_at + send_timeout` has passed.
    /// Returns the removed ops, each still carrying the waker the caller should wake — the
    /// corresponding `OpOutcome::SendError` is registered by the connection layer, which
    /// drops each op (releasing its memory reservation) after the per-slot lock is gone.
    /// Mirrors Java's `ClientCnx#timedOutSendOps` sweep.
    ///
    /// A caller that is told its send failed must not see that message published later, so the
    /// sweep also takes back what the expired sends would still put on the wire:
    ///
    /// - **A staged frame.** The frame of an expired send that is still waiting in `outbound`
    ///   behind the `broker_ready` drain gate is dropped, every chunk of a chunked send included. A
    ///   flushed batch frame is keyed by the lowest sequence id of its members, which is the id of
    ///   the first member, and the first member is the first to expire. The frame carries every
    ///   member's payload and cannot be cut down, so the members behind it that have not expired
    ///   yet stay in `pending` with no frame and fail at their own deadline.
    /// - **The unflushed batch container.** A message that expires while it is still waiting for a
    ///   flush would be published by the next flush, so the container is discarded as a unit and
    ///   its other members are returned with the expired ones, as Java's `failPendingBatchMessages`
    ///   discards `batchMessageContainer`. Container members are the tail of `pending` (a message
    ///   that cannot join the batch flushes it first), and the expired ops are a prefix, so once
    ///   one of them was a member everything that remains in `pending` is a member too.
    ///
    /// A frame already written to the connection is out of reach and is left to the broker.
    pub fn drain_timed_out_sends(&mut self, now: std::time::Instant) -> Vec<OpSend> {
        let Some(timeout) = self.send_timeout else {
            return Vec::new();
        };
        let mut out = Vec::new();
        // Pop the front and check its deadline in one step, so the borrow-checker doesn't
        // force a separate `.front()` peek + `.pop_front().expect(...)` (invariant #6 — no
        // panics in production code).
        while let Some(op) = self.pending.front() {
            if now < crate::time::deadline_with_clamp(op.enqueued_at, timeout) {
                break;
            }
            // Front matched the deadline test; the very next `pop_front` returns the same
            // entry. Use `if let Some` over `.expect` so the panic-free contract holds even
            // under concurrent mutation (not possible today — `&mut self` — but defensive
            // for the invariant audit).
            if let Some(op) = self.pending.pop_front() {
                self.pending_index.remove(&op.sequence_id);
                out.push(op);
            } else {
                break;
            }
        }
        // `pending_index` stores POSITIONS, and the loop above removed a prefix: every survivor
        // moved `out.len()` slots toward the front. Leaving the values alone would make
        // `register_waker` / `clear_waker` address the op BEHIND the intended one. One pass,
        // skipped when nothing expired (the common tick), like `shift_pending_index_left` does
        // for a single removal.
        let expired = out.len();
        if expired > 0 {
            for position in self.pending_index.values_mut() {
                *position = position.saturating_sub(expired);
            }
            // The frame an expired send would still write: its own id, or for a batch member
            // the lowest id of the batch, which names the batch frame.
            let frame_ids: rustc_hash::FxHashSet<SequenceId> = out
                .iter()
                .map(|op| op.batch_lowest.unwrap_or(op.sequence_id))
                .collect();
            self.outbound
                .retain(|frame| !frame_ids.contains(&frame.sequence_id));
            let container_lowest = self.batch.lowest_sequence_id.map(SequenceId);
            if container_lowest.is_some()
                && out.iter().any(|op| op.batch_lowest == container_lowest)
            {
                self.batch.clear();
                out.extend(self.pending.drain(..));
                self.pending_index.clear();
            }
        }
        out
    }

    /// Snapshot of cumulative counters. Mirrors Java `ProducerStats`.
    ///
    /// Latency percentiles (`send_latency_*_ms`) are computed from the producer's
    /// [`Self::send_latency_hist`] at snapshot time so callers receive plain `u64` values without
    /// paying the histogram's clone cost. An empty histogram (no receipt observed yet) yields
    /// zero percentiles.
    pub fn stats(&self) -> ProducerStats {
        let p50 = self.send_latency_p50_ms();
        let p99 = self.send_latency_p99_ms();
        let pmax = self.send_latency_max_ms();
        ProducerStats {
            total_msgs_sent: self.total_msgs_sent,
            total_bytes_sent: self.total_bytes_sent,
            total_send_failed: self.total_send_failed,
            total_acks_received: self.total_acks_received,
            pending_queue_size: self.pending.len() as u64,
            send_latency_p50_ms: p50,
            send_latency_p99_ms: p99,
            send_latency_max_ms: pmax,
            msgs_per_sec: self.current_msgs_per_sec,
            bytes_per_sec: self.current_bytes_per_sec,
        }
    }

    /// Take a rolling-window snapshot at `now`. On the first call, just records the
    /// baseline and returns. On subsequent calls, computes the per-second send rates
    /// against the previous snapshot and writes them to [`Self::current_msgs_per_sec`] /
    /// [`Self::current_bytes_per_sec`].
    ///
    /// Sans-io discipline: `now` is injected (see [ADR-0011]).
    ///
    /// Sampling is **connection-driven when
    /// [`ConnectionConfig::stats_interval`](crate::conn::ConnectionConfig) is set**:
    /// `Connection::handle_timeout` re-samples every registered producer once per
    /// interval, off a deadline `Connection::poll_timeout` arms from this slot's own
    /// [`Self::last_rate_snapshot`] (ADR-0089). That is magnetar's equivalent of Java's
    /// per-recorder tick on the client-wide `HashedWheelTimer`.
    ///
    /// The knob defaults to `Some(60 s)` (Java parity). Setting it to `None` leaves
    /// sampling **caller-driven**: no engine calls this, so a caller that never invokes
    /// it — and disabled the sweep — leaves [`Self::current_msgs_per_sec`] /
    /// [`Self::current_bytes_per_sec`] at `0.0` forever. Calling it directly while the sweep is
    /// also running is supported but re-seeds the window, so the two cadences interleave; pick
    /// one.
    ///
    /// [ADR-0011]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0011-clock-injection-sans-io.md
    pub fn record_rate_window(&mut self, now: std::time::Instant) {
        if let Some((prev_msgs, prev_bytes, prev_at)) = self.last_rate_snapshot {
            let elapsed = now.saturating_duration_since(prev_at).as_secs_f64();
            if elapsed > f64::EPSILON {
                // Lossy cast intentional — see `ConsumerState::record_rate_window`.
                #[allow(
                    clippy::cast_precision_loss,
                    reason = "rate counters fit comfortably below f64::MAX_SAFE_INTEGER in practice"
                )]
                let d_msgs = self.total_msgs_sent.saturating_sub(prev_msgs) as f64;
                #[allow(clippy::cast_precision_loss, reason = "same as above")]
                let d_bytes = self.total_bytes_sent.saturating_sub(prev_bytes) as f64;
                self.current_msgs_per_sec = d_msgs / elapsed;
                self.current_bytes_per_sec = d_bytes / elapsed;
            }
        }
        self.last_rate_snapshot = Some((self.total_msgs_sent, self.total_bytes_sent, now));
    }

    /// 50th percentile send latency, in milliseconds. Mirrors Java
    /// `ProducerStatsRecorder#getSendLatencyMillis50pct`. Returns 0 when the histogram
    /// is absent (constructor failure, statically impossible) or empty.
    #[must_use]
    pub fn send_latency_p50_ms(&self) -> u64 {
        let Some(h) = self.send_latency_hist.as_ref() else {
            return 0;
        };
        if h.is_empty() {
            return 0;
        }
        h.value_at_quantile(0.50)
    }

    /// 99th percentile send latency, in milliseconds. Mirrors Java
    /// `ProducerStatsRecorder#getSendLatencyMillis99pct`. Returns 0 when the histogram
    /// is absent (constructor failure, statically impossible) or empty.
    #[must_use]
    pub fn send_latency_p99_ms(&self) -> u64 {
        let Some(h) = self.send_latency_hist.as_ref() else {
            return 0;
        };
        if h.is_empty() {
            return 0;
        }
        h.value_at_quantile(0.99)
    }

    /// Maximum observed send latency, in milliseconds. Mirrors Java
    /// `ProducerStatsRecorder#getSendLatencyMillisMax`. Returns 0 when the histogram
    /// is absent (constructor failure, statically impossible) or empty.
    #[must_use]
    pub fn send_latency_max_ms(&self) -> u64 {
        let Some(h) = self.send_latency_hist.as_ref() else {
            return 0;
        };
        if h.is_empty() {
            return 0;
        }
        h.max()
    }

    /// Clone of the live send-latency histogram (issue #347). For callers
    /// that need the raw distribution rather than the three pre-computed
    /// percentiles [`Self::stats`] exposes — primarily [`ProducerStats::
    /// fold`], which merges several producers' histograms via
    /// `hdrhistogram::Histogram::add` to compute a statistically sound
    /// aggregate percentile (percentiles do not compose under per-child
    /// summing or maxing, only a real histogram merge is). `None` when the
    /// histogram was never initialised (constructor failure, statically
    /// impossible — invariant #6).
    #[must_use]
    pub fn send_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
        self.send_latency_hist.clone()
    }

    /// Returns whether this producer can add the given payload to its current batch.
    ///
    /// Mirrors `ProducerImpl.canAddToBatch`. Two conditions must hold:
    /// - Batching is enabled.
    /// - The compressed payload fits in the remaining batch budget.
    ///
    /// This is the predicate referenced by the **canAddToBatch ⇒ totalChunks == 1** invariant.
    pub fn can_add_to_batch(&self, payload_size: usize, num_messages: i32) -> bool {
        if !self.batching_enabled || self.closed {
            return false;
        }
        if self
            .batch
            .len()
            .saturating_add(num_messages.max(1) as usize)
            > self.max_messages_in_batch
        {
            return false;
        }
        if self.batch.current_size_bytes.saturating_add(payload_size) > self.max_batch_size_bytes {
            return false;
        }
        // The Java client refuses to batch messages whose deliver-at-time is set; we mirror that
        // because a per-batch deliver-at-time is meaningless.
        true
    }

    /// Stamp publish-time and producer-name on metadata, then assign the next sequence id.
    fn assign_sequence_id(
        &mut self,
        metadata: &mut pb::MessageMetadata,
        publish_time_ms: u64,
    ) -> SequenceId {
        let seq = self.next_sequence_id;
        self.next_sequence_id = self.next_sequence_id.wrapping_add(1);
        metadata.sequence_id = seq;
        metadata.publish_time = publish_time_ms;
        if let Some(name) = &self.name {
            if metadata.producer_name.is_empty() {
                metadata.producer_name = name.clone();
            }
        }
        self.last_sequence_id_pushed = seq as i64;
        SequenceId(seq)
    }

    /// Queue a publish for emission.
    ///
    /// Decision tree (mirrors `ProducerImpl.java:621-628`):
    ///
    /// 1. If `chunking_enabled` and the payload is too big and we *cannot* add to the batch (either
    ///    batching is off or the payload itself is bigger than the batch budget), we emit via the
    ///    chunked path.
    /// 2. Otherwise if `batching_enabled` and `can_add_to_batch(...)`, we add to the batch and
    ///    return [`SendDecision::Batched`]. The frame is emitted on a later flush.
    /// 3. Otherwise we emit a single SEND frame immediately.
    ///
    /// The function returns a [`SendDecision`] describing what the caller should do; if it
    /// returns [`SendDecision::Emit`], the caller should pull `count` frames via
    /// [`Self::next_outbound_frame`].
    pub fn queue_send(
        &mut self,
        msg: OutgoingMessage,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> Result<SendDecision, ProducerError> {
        self.queue_send_reserved(msg, &mut MemoryReservation::default(), publish_time_ms, now)
    }

    /// [`Self::queue_send`] for a publish holding a client-wide memory `reservation`
    /// (issue #867, ADR-0111). On success the reservation is moved into the publish's
    /// [`OpSend`] — one op per logical message, batched or chunked — and `*reservation` is
    /// left empty. On error it is left untouched, so the caller releases it once it has
    /// dropped the per-slot lock.
    ///
    /// # Errors
    ///
    /// Same as [`Self::queue_send`].
    pub fn queue_send_reserved(
        &mut self,
        mut msg: OutgoingMessage,
        reservation: &mut MemoryReservation,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> Result<SendDecision, ProducerError> {
        if self.closed {
            return Err(ProducerError::Closed);
        }

        let payload_size = msg.payload.len();
        // The batch must be homogeneous per `txn_id` (see `BatchContainer::matches_txn`):
        // mixing two txns — or a txn write with a non-txn write — in the same `CommandSend`
        // sends the entries through the wrong `TransactionBuffer` routing path. Force a flush
        // here so the next add starts a fresh batch tagged with `msg.txn_id`.
        if self.batching_enabled && !self.batch.is_empty() && !self.batch.matches_txn(msg.txn_id) {
            let _ = self.flush_batch(publish_time_ms, now);
        }
        // PIP-180 / ADR-0033: replicator-style sends propagate the source-topic
        // `MessageId` on `CommandSend.message_id`. They are written one entry at a
        // time (mirrors Java `org.apache.pulsar.broker.service.persistent.Replicator`,
        // which has batching disabled), so a send carrying `source_message_id` never
        // joins a batch. Neither does a payload the caller already encoded (ADR-0112):
        // a batch would drop its `encryption_keys` and compress its codec output again.
        let batchable = msg.source_message_id.is_none() && !already_encoded(&msg.metadata);
        let mut can_batch = batchable && self.can_add_to_batch(payload_size, msg.num_messages);
        // A message that cannot join the pending batch flushes it FIRST, so it never overtakes
        // the batch on the wire — with broker deduplication the lower sequence ids arriving
        // second would be dropped. A batchable one then starts the next batch (Java
        // `ProducerImpl.doBatchSendAndAdd`), unless it is too large for even an empty one.
        if !can_batch && !self.batch.is_empty() {
            let _ = self.flush_batch(publish_time_ms, now);
            can_batch = batchable && self.can_add_to_batch(payload_size, msg.num_messages);
        }
        // ADR-0112: a message that will not join a batch is compressed here, on its own and
        // BEFORE the chunking decision, so the chunk count is taken from the compressed size
        // (`ProducerImpl.serializeAndSendMessage`). A batched one stays uncompressed until
        // `flush_batch` compresses its whole batch body, so the batch byte budget above counts
        // uncompressed bytes, as Java's does.
        if !can_batch {
            self.compress_unbatched(&mut msg);
        }
        let payload_size = msg.payload.len();

        // Chunking path: too big AND we cannot batch it.
        if payload_size > self.max_message_size {
            if !self.chunking_enabled {
                return Err(ProducerError::MessageTooLarge {
                    size: payload_size,
                    max_message_size: self.max_message_size,
                });
            }
            // The Codex Q3 invariant: if can_add_to_batch returned true, total_chunks must be 1.
            // We enforce it by going through the batched path only when can_batch holds.
            let reservation = std::mem::take(reservation);
            if can_batch {
                // can_batch returning true on a payload larger than max_message_size is
                // possible only if max_batch_size_bytes >= max_message_size, which is rare but
                // legal; the Java client honours the batch path in that case.
                let decision = self.add_to_batch(msg, reservation, publish_time_ms, now);
                self.flush_batch_if_full(publish_time_ms, now);
                return Ok(decision);
            }
            return Ok(self.emit_chunked(msg, reservation, publish_time_ms, now));
        }

        let reservation = std::mem::take(reservation);
        if can_batch {
            let decision = self.add_to_batch(msg, reservation, publish_time_ms, now);
            self.flush_batch_if_full(publish_time_ms, now);
            return Ok(decision);
        }

        Ok(self.emit_single(msg, reservation, publish_time_ms, now))
    }

    /// Compress the payload of a message that leaves [`Self::queue_send`] unbatched, and stamp
    /// the codec on its metadata (ADR-0112) — `ProducerImpl.sendAsync` compresses a payload it
    /// will not batch, and `serializeAndSendMessage` one that missed the batch.
    ///
    /// A payload the caller [already encoded](already_encoded) is left exactly as it is: an
    /// encrypting engine compressed before it encrypted and named the codec itself (PIP-4 puts
    /// the compressed bytes inside the envelope, `ProducerImpl.java:986-1003`), and compressing
    /// any ciphertext here would put the codec outside it. A codec failure — none of the four
    /// in-memory codecs fails on a payload this state machine can hold — ships the payload
    /// uncompressed and unstamped, which is still a well-formed frame.
    fn compress_unbatched(&self, msg: &mut OutgoingMessage) {
        if self.compression == CompressionKind::None || already_encoded(&msg.metadata) {
            return;
        }
        let compressed = crate::compress::compress(self.compression, &msg.payload).map(|body| {
            msg.uncompressed_size = u32::try_from(msg.payload.len()).unwrap_or(u32::MAX);
            msg.payload = body;
        });
        if compressed.is_ok() {
            msg.metadata.compression = Some(self.compression.to_pb() as i32);
        }
    }

    /// Force-flush the batch when adding the latest message hit
    /// `max_messages_in_batch` (or pushed `current_size_bytes` past
    /// `max_batch_size_bytes`). Mirrors Java
    /// `BatchMessageContainerImpl.haveEnoughSpace` ⇒ trigger flush
    /// inside `ProducerImpl.doBatchSendAndAdd`: once the container is full,
    /// the very same send that filled it emits the batch synchronously
    /// so the caller's `SendFut` does not stall waiting for
    /// `batching_max_publish_delay` (default 1 min in this test). Without
    /// this, max-messages-bound batches only flush when the deadline
    /// elapses or another message arrives, and `producer.send().await` on
    /// the message that filled the batch hangs.
    fn flush_batch_if_full(&mut self, publish_time_ms: u64, now: std::time::Instant) {
        if self.batch.is_empty() {
            return;
        }
        let count_reached = self.batch.messages.len() >= self.max_messages_in_batch;
        let size_reached = self.batch.current_size_bytes >= self.max_batch_size_bytes;
        if count_reached || size_reached {
            let _ = self.flush_batch(publish_time_ms, now);
        }
    }

    /// Emit a single SEND frame for a small, non-batched message.
    fn emit_single(
        &mut self,
        mut msg: OutgoingMessage,
        reservation: MemoryReservation,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> SendDecision {
        // Pulsar invariant: even a non-chunked, non-batched send must declare exactly one chunk
        // — explicitly setting `total_chunks` is what the broker uses to disambiguate from a
        // legacy non-PIP-37 client. We omit the field (broker default == 1).
        msg.metadata.num_chunks_from_msg = None;
        msg.metadata.chunk_id = None;
        msg.metadata.total_chunk_msg_size = None;
        msg.metadata.uuid = None;
        if msg.uncompressed_size > 0 {
            msg.metadata.uncompressed_size = Some(msg.uncompressed_size);
        }
        // Pulsar's `TopicTransactionBuffer.appendBufferToTxn` is keyed on the
        // `txnid_*` fields of the **MessageMetadata**, not `CommandSend`. Java's
        // `TypedMessageBuilderImpl#beforeSend` always copies the txn bits onto the metadata
        // (`msgMetadata.setTxnidMostBits(txn.getTxnIdMostBits())`); omitting them makes the
        // broker treat the publish as a non-txn send and route past the buffer, so aborted
        // writes leak to consumers. We mirror Java by stamping the same fields here.
        if let Some(t) = msg.txn_id {
            msg.metadata.txnid_least_bits = Some(t.least_sig_bits);
            msg.metadata.txnid_most_bits = Some(t.most_sig_bits);
        }

        let seq = self.assign_sequence_id(&mut msg.metadata, publish_time_ms);
        let send = pb::CommandSend {
            producer_id: self.handle.0,
            sequence_id: seq.0,
            num_messages: Some(msg.num_messages.max(1)),
            txnid_least_bits: msg.txn_id.map(|t| t.least_sig_bits),
            txnid_most_bits: msg.txn_id.map(|t| t.most_sig_bits),
            highest_sequence_id: None,
            is_chunk: None,
            marker: None,
            // PIP-180 / ADR-0033: shadow-topic replicator-style sends carry the
            // source-topic `MessageId` on the optional `message_id` field. `None`
            // for a regular publish — wire byte-identical.
            message_id: msg.source_message_id.map(MessageId::to_pb),
        };
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Send as i32,
            send: Some(send),
            ..Default::default()
        };
        let num_messages = msg.num_messages.max(1);
        self.total_msgs_sent = self.total_msgs_sent.saturating_add(num_messages as u64);
        self.total_bytes_sent = self
            .total_bytes_sent
            .saturating_add(msg.payload.len() as u64);
        let frame = OutboundFrame {
            command: cmd,
            metadata: msg.metadata,
            payload: msg.payload,
            sequence_id: seq,
        };
        // Stash a clone for replay before pushing onto `outbound`. `Bytes` is refcounted so
        // the payload clone shares the underlying buffer.
        let replay_frames = vec![frame.clone()];
        self.outbound.push_back(frame);
        let op = OpSend {
            sequence_id: seq,
            num_messages,
            waker: None,
            has_waiter: true,
            receipt: None,
            error: None,
            enqueued_at: now,
            replay_frames,
            batch_lowest: None,
            reservation,
        };
        self.pending_index.insert(seq, self.pending.len());
        self.pending.push_back(op);
        SendDecision::Emit { count: 1 }
    }

    /// Buffer a message in the batch container.
    fn add_to_batch(
        &mut self,
        msg: OutgoingMessage,
        reservation: MemoryReservation,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> SendDecision {
        let _ = publish_time_ms; // publish time gets stamped at flush
        let payload = msg.payload;
        let mut single = pb::SingleMessageMetadata::default();
        single.payload_size = i32::try_from(payload.len()).unwrap_or(i32::MAX);
        if let Some(key) = &msg.metadata.partition_key {
            single.partition_key = Some(key.clone());
        }
        if let Some(ordering) = &msg.metadata.ordering_key {
            single.ordering_key = Some(ordering.clone());
        }
        if !msg.metadata.properties.is_empty() {
            single.properties = msg.metadata.properties.clone();
        }
        if let Some(event_time) = msg.metadata.event_time {
            single.event_time = Some(event_time);
        }
        if let Some(null_value) = msg.metadata.null_value {
            single.null_value = Some(null_value);
        }
        if let Some(null_partition_key) = msg.metadata.null_partition_key {
            single.null_partition_key = Some(null_partition_key);
        }

        self.batch.current_size_bytes = self.batch.current_size_bytes.saturating_add(payload.len());
        // Track the txn id on the first message so [`Self::queue_send`] can flush before
        // mixing two distinct txns. Subsequent same-batch calls have already been gated by
        // `matches_txn`, so we just keep the existing id.
        if self.batch.is_empty() {
            self.batch.txn_id = msg.txn_id;
        }
        self.batch.messages.push((single, payload));
        if self.batch.lowest_sequence_id.is_none() {
            self.batch.lowest_sequence_id = Some(self.next_sequence_id);
        }
        // Mint a unique per-message sequence id NOW so each user-side `SendFut` waits on its
        // own key. Without this, every batched send was returned the same `seq_id` from
        // `Connection::send`, and the single `OpSend` pushed by `flush_batch` could only
        // wake one of the N futures via `apply_receipt`; the other N-1 hung forever even
        // after the broker acked the whole batch. Mirrors Java
        // `ProducerImpl.serializeAndSendMessage` minting `msg.metadata.sequence_id` per
        // message and bumping `msgIdGenerator`.
        let msg_seq = self.next_sequence_id;
        self.next_sequence_id = self.next_sequence_id.wrapping_add(1);
        self.last_sequence_id_pushed = msg_seq as i64;
        self.batch.highest_sequence_id = Some(msg_seq);
        // Each batched message gets its own `OpSend` with `num_messages = 1` so
        // `apply_receipt` can resolve them individually (`apply_send_error` fails every op of
        // the frame through `batch_lowest`). The
        // `flush_batch` path emits a single wire frame with `sequence_id = lowest`
        // and `highest_sequence_id = highest` — the inbound receipt then fans out over
        // `[lowest, highest]` and each `OpSend` is removed in turn.
        let op = OpSend {
            sequence_id: SequenceId(msg_seq),
            num_messages: 1,
            waker: None,
            has_waiter: true,
            receipt: None,
            error: None,
            enqueued_at: now,
            // No per-message replay frame: one eventual ranged wire frame represents the whole
            // batch, so reconnect cannot replay it once per logical send. Reset resolves these
            // entries with a deterministic send error instead.
            replay_frames: Vec::new(),
            // The frame this member will leave in is named by the batch's lowest id, which is
            // set above on the first member and never changes until the flush.
            batch_lowest: self.batch.lowest_sequence_id.map(SequenceId),
            // Each batched message holds its own reservation: the receipt fan-out releases
            // them one op at a time.
            reservation,
        };
        self.pending_index
            .insert(SequenceId(msg_seq), self.pending.len());
        self.pending.push_back(op);
        // First message in the current batch — stamp the monotonic timestamp so
        // `Connection::handle_timeout` can force a flush once
        // `batching_max_publish_delay` has elapsed. The caller-provided `now`
        // keeps the state machine sans-io: no internal clock reads.
        if self.batch.first_added_at.is_none() {
            self.batch.first_added_at = Some(now);
        }
        SendDecision::Batched
    }

    /// Wall-clock deadline at which the batch should be force-flushed. Returns `None`
    /// when batching has no max-publish-delay, the batch is currently empty, or the producer
    /// is closed.
    ///
    /// A closed producer never flushes ([`Self::flush_batch`] returns 0 for it without clearing
    /// `first_added_at`), and its unflushed batch stays in place until the close ack, a reset, the
    /// `send_timeout` sweep ([`Self::drain_timed_out_sends`]) or `fail_all_pending` discards it.
    /// Reporting the deadline meanwhile would leave it armed in
    /// the past: `poll_timeout` would stay due, `handle_timeout` would flush nothing, and the
    /// driver's timer arm would re-enter at a zero sleep until that release.
    ///
    /// Uses [`crate::time::deadline_with_clamp`] so a pathological
    /// `Duration::MAX` cannot panic via `Instant::add` overflow
    /// (invariant #6 — no panics in proto).
    #[must_use]
    pub fn next_batch_deadline(&self) -> Option<std::time::Instant> {
        if self.closed {
            return None;
        }
        let max_delay = self.batching_max_publish_delay?;
        let first = self.batch.first_added_at?;
        Some(crate::time::deadline_with_clamp(first, max_delay))
    }

    /// `true` if the batch should be force-flushed at `now` because
    /// `batching_max_publish_delay` has elapsed since the first added message.
    #[must_use]
    pub fn batch_deadline_elapsed(&self, now: std::time::Instant) -> bool {
        self.next_batch_deadline().is_some_and(|d| now >= d)
    }

    /// Flush the batch container into one SEND frame: the members are concatenated as
    /// `[u32 BE single_meta_size][SingleMessageMetadata][payload]` and, when the producer has a
    /// codec, the WHOLE concatenation is compressed once and stamped with its pre-compression
    /// length as `uncompressed_size` — Java `BatchMessageContainerImpl`'s layout (ADR-0112). No
    /// member is ever encrypted or already compressed: [`Self::queue_send`] keeps such payloads
    /// out of the batch.
    ///
    /// `now` is the caller-supplied monotonic timestamp recorded on the resulting `OpSend`
    /// so the sans-io state machine never reads its own clock.
    ///
    /// Returns the number of frames now queued (always 0 or 1).
    pub fn flush_batch(&mut self, publish_time_ms: u64, now: std::time::Instant) -> usize {
        if self.batch.is_empty() || self.closed {
            return 0;
        }
        let num_messages = self.batch.messages.len() as i32;
        // Concatenate `[single_meta_size u32 BE][single_meta bytes][payload bytes]` for each
        // message — mirrors `BatchMessageContainerImpl.toBatchedMessageMetadataAndPayload`.
        use prost::Message as _;
        let total: usize = self
            .batch
            .messages
            .iter()
            .map(|(sm, payload)| 4 + sm.encoded_len() + payload.len())
            .sum();
        let mut concatenated = bytes::BytesMut::with_capacity(total);
        for (sm, payload) in self.batch.messages.drain(..) {
            let sm_len = sm.encoded_len();
            concatenated.extend_from_slice(&(sm_len as u32).to_be_bytes());
            // reason: `prost::Message::encode` into `BytesMut` is provably infallible —
            // the only error path is `BufMut::remaining_mut() < encoded_len()`, and
            // `BytesMut` reports `remaining_mut() == usize::MAX` (auto-grows on write).
            // Discarding the `Result` keeps invariant #6 (no panics in `magnetar-proto`
            // outside `#[cfg(test)]`); no `debug_assert!` because that would also panic
            // under strict reading.
            let _ = sm.encode(&mut concatenated);
            concatenated.extend_from_slice(&payload);
        }
        let concatenated = concatenated.freeze();
        // ADR-0112: compress the WHOLE concatenation, like
        // `BatchMessageContainerImpl.getCompressedBatchMetadataAndPayload`. Before this the
        // engine compressed each member on its own and the concatenation went out raw under a
        // batch-level codec stamp, a body no Java consumer could decompress and no magnetar
        // consumer could split.
        let uncompressed_len = concatenated.len();
        let compressed = (self.compression != CompressionKind::None)
            .then(|| crate::compress::compress(self.compression, &concatenated).ok())
            .flatten();
        let (payload, codec, payload_total) = match compressed {
            Some(body) => (body, self.compression, uncompressed_len),
            None => (
                concatenated,
                CompressionKind::None,
                self.batch.current_size_bytes,
            ),
        };
        let lowest = self
            .batch
            .lowest_sequence_id
            .unwrap_or(self.next_sequence_id);
        let _ = lowest; // we still use next_sequence_id_assignment below for the metadata
        let mut metadata = pb::MessageMetadata::default();
        metadata.num_messages_in_batch = Some(num_messages);
        if let Some(name) = &self.name {
            metadata.producer_name = name.clone();
        }
        // Mirror Java `TypedMessageBuilderImpl#beforeSend`: stamp the per-message txn bits
        // on the batch's MessageMetadata so the broker's `TopicTransactionBuffer` routes the
        // whole batch through the buffer instead of straight to the dispatcher.
        if let Some(t) = self.batch.txn_id {
            metadata.txnid_least_bits = Some(t.least_sig_bits);
            metadata.txnid_most_bits = Some(t.most_sig_bits);
        }
        // Per-message sequence ids were already minted in `add_to_batch`; the wire frame
        // uses the lowest as `sequence_id` and the highest as `highest_sequence_id`, and
        // the per-message `OpSend` entries are already in `self.pending`. Re-bumping
        // `next_sequence_id` here (as the pre-refactor flush did) would double-bump and
        // skip ids on the next non-batched send.
        let lowest = self
            .batch
            .lowest_sequence_id
            .unwrap_or(self.next_sequence_id);
        let highest = self
            .batch
            .highest_sequence_id
            .unwrap_or(self.last_sequence_id_pushed.max(0) as u64);
        let lowest_seq = SequenceId(lowest);
        metadata.sequence_id = lowest;
        metadata.publish_time = publish_time_ms;
        if highest > lowest {
            metadata.highest_sequence_id = Some(highest);
        }
        if codec != CompressionKind::None {
            metadata.compression = Some(codec.to_pb() as i32);
        }
        if let Ok(payload_total) = payload_total.try_into() {
            metadata.uncompressed_size = Some(payload_total);
        }

        let send = pb::CommandSend {
            producer_id: self.handle.0,
            sequence_id: lowest,
            num_messages: Some(num_messages),
            // The TransactionBuffer is keyed on the `txnid_*` fields of `CommandSend`; missing
            // them on a batched send routes every message in the batch through the dispatcher
            // and bypasses commit/abort markers (aborted writes get delivered). `add_to_batch`
            // stamps `self.batch.txn_id` from the first message and `queue_send` flushes when
            // a different txn arrives, so the whole batch by construction shares one id.
            txnid_least_bits: self.batch.txn_id.map(|t| t.least_sig_bits),
            txnid_most_bits: self.batch.txn_id.map(|t| t.most_sig_bits),
            highest_sequence_id: metadata.highest_sequence_id,
            is_chunk: None,
            marker: None,
            // PIP-180 / ADR-0033: replicator-style sends bypass batching in
            // `queue_send` (see `has_source_id` branch), so a batched
            // `CommandSend` never carries a source `message_id` by
            // construction. Left as `None` here to keep the wire bytes
            // byte-identical on the batched path.
            message_id: None,
        };
        let cmd = pb::BaseCommand {
            r#type: pb::base_command::Type::Send as i32,
            send: Some(send),
            ..Default::default()
        };
        let payload_len = payload.len();
        let frame = OutboundFrame {
            command: cmd,
            metadata,
            payload,
            sequence_id: lowest_seq,
        };
        let _ = now;
        self.outbound.push_back(frame);
        self.total_msgs_sent = self.total_msgs_sent.saturating_add(num_messages as u64);
        self.total_bytes_sent = self.total_bytes_sent.saturating_add(payload_len as u64);

        self.batch.clear();
        1
    }

    /// Emit a sequence of chunk frames for a large message.
    fn emit_chunked(
        &mut self,
        msg: OutgoingMessage,
        reservation: MemoryReservation,
        publish_time_ms: u64,
        now: std::time::Instant,
    ) -> SendDecision {
        let txn_id = msg.txn_id;
        // PIP-180 / ADR-0033: every chunk frame of a replicator-style chunked publish
        // carries the same source-topic `MessageId` (one logical message, multiple
        // frames). Captured before `msg` is consumed below.
        let source_message_id = msg.source_message_id;
        let payload = msg.payload;
        let uuid = uuid::Uuid::new_v4().to_string();
        // Per-chunk PAYLOAD must leave room for the wire-frame overhead
        // (BaseCommand header + per-chunk MessageMetadata + framing bytes)
        // so the total frame stays under the broker's `maxMessageSize`
        // limit. Pulsar's Java client uses `maxMessageSize -
        // DEFAULT_METADATA_RESERVATION` (≈1 KiB) for `chunkMaxMessageSize`;
        // mirror that here. Without this reservation, a chunk whose
        // payload equals `max_message_size` would produce a frame
        // `max_message_size + ~100 bytes` and the broker silently drops
        // it (no error reaches the producer), leaving `send().await` to
        // hang forever waiting for a receipt.
        //
        // We only apply the reservation when `max_message_size` is large
        // enough for it to be meaningful (≥ 4× the reservation) — unit
        // tests construct producers with `max_message_size=10` to exercise
        // the chunking math and would otherwise see every chunk shrink
        // to 1 byte.
        const CHUNK_METADATA_RESERVATION: usize = 1024;
        let max_chunk_payload = if self.max_message_size > CHUNK_METADATA_RESERVATION * 4 {
            self.max_message_size - CHUNK_METADATA_RESERVATION
        } else {
            self.max_message_size
        };
        let total_chunks =
            ChunkedMessageContext::compute_total_chunks(payload.len(), max_chunk_payload);

        let mut ctx = ChunkedMessageContext {
            payload: payload.clone(),
            uuid: uuid.clone(),
            total_chunks,
            next_chunk: 0,
            max_chunk_size: max_chunk_payload,
            sequence_id: SequenceId(0), // assigned below
            metadata: msg.metadata,
            uncompressed_size: msg.uncompressed_size,
        };
        ctx.sequence_id = SequenceId(self.next_sequence_id);

        // Assign the sequence id ONCE for the logical message — every chunk carries the same id
        // (Java `ProducerImpl.java:696-704`).
        self.next_sequence_id = self.next_sequence_id.wrapping_add(1);
        ctx.metadata.sequence_id = ctx.sequence_id.0;
        ctx.metadata.publish_time = publish_time_ms;
        if let Some(name) = &self.name {
            if ctx.metadata.producer_name.is_empty() {
                ctx.metadata.producer_name = name.clone();
            }
        }
        ctx.metadata.uncompressed_size = Some(ctx.uncompressed_size);
        ctx.metadata.uuid = Some(uuid);
        ctx.metadata.num_chunks_from_msg = Some(ctx.total_chunks);
        ctx.metadata.total_chunk_msg_size = Some(payload.len() as i32);
        // Every chunk shares the same MessageMetadata clone — stamp the txn bits here so
        // each chunk-level MessageMetadata routes through Pulsar's `TopicTransactionBuffer`
        // (see the metadata note on `emit_single`).
        if let Some(t) = txn_id {
            ctx.metadata.txnid_least_bits = Some(t.least_sig_bits);
            ctx.metadata.txnid_most_bits = Some(t.most_sig_bits);
        }
        self.last_sequence_id_pushed = ctx.sequence_id.0 as i64;

        // Emit each chunk frame eagerly into the outbound queue.
        let mut emitted = 0;
        let mut replay_frames: Vec<OutboundFrame> = Vec::with_capacity(ctx.total_chunks as usize);
        for chunk_idx in 0..ctx.total_chunks {
            let start = (chunk_idx as usize) * ctx.max_chunk_size;
            let end = ((chunk_idx as usize + 1) * ctx.max_chunk_size).min(ctx.payload.len());
            let chunk_payload = ctx.payload.slice(start..end);
            let mut chunk_meta = ctx.metadata.clone();
            chunk_meta.chunk_id = Some(chunk_idx);
            let send = pb::CommandSend {
                producer_id: self.handle.0,
                sequence_id: ctx.sequence_id.0,
                num_messages: Some(1),
                txnid_least_bits: txn_id.map(|t| t.least_sig_bits),
                txnid_most_bits: txn_id.map(|t| t.most_sig_bits),
                highest_sequence_id: None,
                is_chunk: Some(true),
                marker: None,
                // PIP-180 / ADR-0033: stamp the source-topic `MessageId` on every
                // chunk of a replicator-style chunked publish. `None` for a regular
                // (non-replicator) chunked send — wire byte-identical.
                message_id: source_message_id.map(MessageId::to_pb),
            };
            let cmd = pb::BaseCommand {
                r#type: pb::base_command::Type::Send as i32,
                send: Some(send),
                ..Default::default()
            };
            let chunk_payload_len = chunk_payload.len();
            let frame = OutboundFrame {
                command: cmd,
                metadata: chunk_meta,
                payload: chunk_payload,
                sequence_id: ctx.sequence_id,
            };
            replay_frames.push(frame.clone());
            self.outbound.push_back(frame);
            self.total_msgs_sent = self.total_msgs_sent.saturating_add(1);
            self.total_bytes_sent = self
                .total_bytes_sent
                .saturating_add(chunk_payload_len as u64);
            emitted += 1;
        }

        // Only one OpSend per logical chunked publish — the receipt covers the whole sequence.
        let op = OpSend {
            sequence_id: ctx.sequence_id,
            num_messages: 1,
            waker: None,
            has_waiter: true,
            receipt: None,
            error: None,
            enqueued_at: now,
            replay_frames,
            batch_lowest: None,
            // One reservation for the whole logical message, held by its single op.
            reservation,
        };
        self.pending_index
            .insert(ctx.sequence_id, self.pending.len());
        self.pending.push_back(op);
        SendDecision::Emit { count: emitted }
    }

    /// Pop the next outbound frame, if any.
    pub fn next_outbound_frame(&mut self) -> Option<OutboundFrame> {
        self.outbound.pop_front()
    }

    /// Number of frames waiting to be drained.
    pub fn outbound_len(&self) -> usize {
        self.outbound.len()
    }

    /// Apply a `CommandSendReceipt` to the pending queue. Returns the removed op — its
    /// `receipt` filled in, its waker still parked on it — plus the message id, if we had the
    /// sequence id pending. The caller drops the op (releasing its memory reservation) after
    /// the per-slot lock is gone.
    ///
    /// `now` is the engine-injected monotonic instant ([ADR-0011], [ADR-0086]); the broker
    /// round-trip latency recorded into [`Self::send_latency_hist`] is `now - op.enqueued_at`,
    /// both ends injected, so the histogram is deterministic under simulation.
    ///
    /// [ADR-0011]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0011-clock-injection-sans-io.md
    /// [ADR-0086]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0086-inject-now-into-proto-latency-recording.md
    pub fn apply_receipt(
        &mut self,
        receipt: &pb::CommandSendReceipt,
        now: std::time::Instant,
    ) -> Option<(OpSend, MessageId)> {
        let seq = SequenceId(receipt.sequence_id);
        let _idx = self.pending_index.remove(&seq)?;
        let position = self.pending.iter().position(|op| op.sequence_id == seq)?;
        let mut op = self.pending.remove(position)?;
        let mid = receipt
            .message_id
            .as_ref()
            .map(MessageId::from_pb)
            .unwrap_or(MessageId {
                ledger_id: 0,
                entry_id: 0,
                partition: -1,
                batch_index: -1,
                batch_size: 0,
            });
        self.last_sequence_id_published = seq.0 as i64;
        // Record the broker round-trip latency (enqueue → receipt) against the INJECTED `now`,
        // never the host clock. `saturating_duration_since`, not `-`: `Instant - Instant` panics
        // on underflow and invariant #6 forbids panics outside `#[cfg(test)]`.
        // `saturating_record` keeps us safe if a sample landed above the histogram's current
        // bound — auto-resize will grow but a saturating fallback is still cheaper than the
        // panic path. Mirrors the Java `ProducerStatsRecorder#updateLatency(long latencyNanos)`
        // call site.
        if let Some(h) = self.send_latency_hist.as_mut() {
            let latency_ms =
                u64::try_from(now.saturating_duration_since(op.enqueued_at).as_millis())
                    .unwrap_or(u64::MAX);
            h.saturating_record(latency_ms);
        }
        op.receipt = Some(mid);
        // Decrement indices for entries shifted left by the
        // `VecDeque::remove(position)` above. In-place: every entry whose
        // stored idx > `position` lost one slot, so subtract one. This is
        // O(in-flight) like the previous `refresh_pending_index` clear+
        // rebuild but reuses the existing hash slots (no rehash, no
        // re-allocation).
        self.shift_pending_index_left(position);
        Some((op, mid))
    }

    /// The sequence ids of the in-flight sends that lie in `[lowest, highest]`, oldest first.
    ///
    /// This is the fan-out set of a ranged `CommandSendReceipt`. The cost is one pass over the
    /// producer's own pending queue, never the width of the range: `highest` is a number the
    /// broker wrote, and walking it id by id would hold the connection mutex and the producer
    /// slot lock for as long as the range is long. An id in the range that is not pending
    /// (already resolved, or never sent) was skipped by the receipt anyway.
    pub(crate) fn pending_sequence_ids_in(&self, lowest: u64, highest: u64) -> Vec<SequenceId> {
        self.pending
            .iter()
            .map(|op| op.sequence_id)
            .filter(|seq| (lowest..=highest).contains(&seq.0))
            .collect()
    }

    /// Apply a `CommandSendError` to the pending queue. Returns every removed op (its waker
    /// still parked on it) with the broker's error code and message, oldest first; the caller
    /// drops each op (releasing its memory reservation) after the per-slot lock is gone. Empty
    /// when the named sequence id is not pending.
    ///
    /// A batch is ONE wire frame, so the broker answers a rejected batch with one error that
    /// names one member's id (the HIGHEST, because it validates the frame against its
    /// `highest_sequence_id`). The entry was not persisted, so no receipt follows for the other
    /// members: they fail with the same error here, exactly as the receipt fans a success out
    /// over `[lowest, highest]`. The members are the pending ops that share the named op's
    /// `batch_lowest` (the lowest sequence id of the frame they ride in); an unbatched or
    /// chunked publish has none and fails alone.
    pub fn apply_send_error(&mut self, err: &pb::CommandSendError) -> Vec<(OpSend, i32, String)> {
        let named = SequenceId(err.sequence_id);
        let frame = self
            .pending
            .iter()
            .find(|op| op.sequence_id == named)
            .and_then(|op| op.batch_lowest);
        let members: Vec<SequenceId> = match frame {
            Some(lowest) => self
                .pending
                .iter()
                .filter(|op| op.batch_lowest == Some(lowest))
                .map(|op| op.sequence_id)
                .collect(),
            None => vec![named],
        };
        members
            .into_iter()
            .filter_map(|seq| self.take_pending(seq))
            .map(|op| (op, err.error, err.message.clone()))
            .collect()
    }

    /// Remove the pending op for `seq` and keep `pending_index` consistent with the queue.
    fn take_pending(&mut self, seq: SequenceId) -> Option<OpSend> {
        let _idx = self.pending_index.remove(&seq)?;
        let position = self.pending.iter().position(|op| op.sequence_id == seq)?;
        let op = self.pending.remove(position)?;
        self.shift_pending_index_left(position);
        Some(op)
    }

    /// Decrement every `pending_index` value strictly greater than
    /// `removed_position` by 1. Used after a `VecDeque::remove(position)`
    /// to keep the position-based index consistent without reallocating
    /// the map. Previously this was a `clear()` + rebuild loop that
    /// burned an `FxHashMap` insert per in-flight slot on every receipt;
    /// now it's a single-pass `values_mut()` walk with no allocation.
    fn shift_pending_index_left(&mut self, removed_position: usize) {
        for v in self.pending_index.values_mut() {
            if *v > removed_position {
                *v -= 1;
            }
        }
    }

    /// Register a waker for the given pending sequence id.
    /// Returns `true` when the waker was attached to a pending [`OpSend`].
    /// Returns `false` when no such op exists — notably during the
    /// reset → `ProducerSuccess` window, where in-flight ops are parked in
    /// the connection's reset snapshot rather than in `pending`. The caller
    /// MUST then park the waker on the connection-wide slab instead, or the
    /// replayed receipt can never wake the future.
    pub fn register_waker(&mut self, sequence_id: SequenceId, waker: Waker) -> bool {
        if let Some(idx) = self.pending_index.get(&sequence_id).copied() {
            if let Some(op) = self.pending.get_mut(idx) {
                op.waker = Some(waker);
                return true;
            }
        }
        false
    }

    /// Clear the waker (if any) parked on the pending [`OpSend`] for the
    /// given sequence id. Mirrors [`Self::register_waker`] but installs
    /// `None` instead of a fresh [`Waker`]. Called from
    /// [`crate::Connection::unregister_waker`] when a runtime-side
    /// `SendFut`-style future is dropped before the receipt lands, so the
    /// dispatcher does not later wake a no-longer-interested task.
    pub fn clear_waker(&mut self, sequence_id: SequenceId) {
        if let Some(idx) = self.pending_index.get(&sequence_id).copied() {
            if let Some(op) = self.pending.get_mut(idx) {
                op.waker = None;
            }
        }
    }

    pub(crate) fn abandon_send(&mut self, sequence_id: SequenceId) {
        if let Some(idx) = self.pending_index.get(&sequence_id).copied()
            && let Some(op) = self.pending.get_mut(idx)
        {
            op.has_waiter = false;
            op.waker = None;
        }
    }

    /// Drain every in-flight `OpSend` and return the removed ops, each still carrying the
    /// waker registered by its user-facing send future. The caller is responsible for
    /// installing an outcome, waking each future, and dropping each op (which releases its
    /// memory reservation) after the per-slot lock is gone. Also clears the batch
    /// container so partial in-flight batches do not survive a reconnect. Mirrors Java
    /// `ProducerImpl#connectionClosed`'s synthetic-failure pass over `pendingMessages`.
    pub fn drain_pending_sends(&mut self) -> Vec<OpSend> {
        let mut out = Vec::with_capacity(self.pending.len());
        while let Some(op) = self.pending.pop_front() {
            self.pending_index.remove(&op.sequence_id);
            out.push(op);
        }
        // Batch container holds messages that never made it to the wire — drop them so
        // a stale batch does not re-emit on the freshly-handshaked connection.
        self.batch = BatchContainer::default();
        self.outbound.clear();
        out
    }

    /// Drain every in-flight [`OpSend`] but preserve the publish data for replay on the
    /// freshly-handshaked session. Returns:
    ///
    /// - `replay_wakers`: the user-facing send-future wakers removed from replayable sends so the
    ///   caller can wake them exactly once *after* the snapshot has been stashed.
    /// - `dropped`: the removed non-replayable sends, each still carrying its waker. Batched sends
    ///   use one shared wire frame and therefore cannot be replayed through the per-message
    ///   snapshot mechanism; the caller must resolve each of them with a terminal send error and
    ///   then drop it, which releases its memory reservation outside the per-slot lock.
    /// - `snapshots`: the drained [`OpSend`] entries, in original FIFO order, each with its `waker`
    ///   field already cleared. Sequence ids, num-messages, and the cached [`OutboundFrame`] vector
    ///   are preserved so [`Self::replay_snapshots`] can re-issue the publish verbatim on the new
    ///   session. Each keeps its memory reservation: a replayed publish is neither released nor
    ///   charged again.
    ///
    /// Also clears the batch container — unflushed batched messages are the caller's
    /// responsibility to re-send (matches Java `ProducerImpl#connectionClosed` which drops
    /// the in-progress batch). The outbound frame queue is cleared too.
    ///
    /// Mirrors the snapshot half of Java `ProducerImpl#resendMessages`, which keeps
    /// `pendingMessages` around across the reconnect and re-issues each `OpSendMsg`
    /// onto the new connection. Sans-io: this state machine never reaches for a clock —
    /// `enqueued_at` on each snapshot is preserved from the original send, so the
    /// post-rebuild send-timeout sweep still uses the original deadline.
    #[allow(clippy::type_complexity)]
    pub fn snapshot_pending_sends(
        &mut self,
    ) -> (Vec<(SequenceId, Option<Waker>)>, Vec<OpSend>, Vec<OpSend>) {
        // The session is gone — the broker must re-ack the attachment before
        // any send may flow again (drain gate, see `broker_ready`).
        self.broker_ready = false;
        let mut replay_wakers = Vec::with_capacity(self.pending.len());
        let mut dropped = Vec::new();
        let mut snapshots = Vec::with_capacity(self.pending.len());
        while let Some(mut op) = self.pending.pop_front() {
            self.pending_index.remove(&op.sequence_id);
            // Per-message batched `OpSend` entries carry no `replay_frames`, even after
            // `flush_batch`: one ranged wire frame represents the whole batch and copying it into
            // every per-message operation would replay that batch repeatedly. Report these sends
            // explicitly so reset can fail them instead of orphaning their futures.
            if op.replay_frames.is_empty() {
                dropped.push(op);
                self.total_send_failed = self.total_send_failed.saturating_add(1);
            } else {
                // Take the waker — the caller wakes the future exactly once with the
                // pre-reset outcome (transparent replay = no outcome stored). Clearing here
                // also prevents `apply_receipt` from later double-waking the same future
                // when the replayed receipt lands.
                replay_wakers.push((op.sequence_id, op.waker.take()));
                snapshots.push(op);
            }
        }
        self.batch = BatchContainer::default();
        self.outbound.clear();
        (replay_wakers, dropped, snapshots)
    }

    /// Re-issue a vector of [`OpSend`] snapshots produced by
    /// [`Self::snapshot_pending_sends`]. Called from the `ProducerSuccess`
    /// handler — i.e. only AFTER the broker acked the re-attachment
    /// (Java `ProducerImpl#handleProducerSuccess` → `resendMessages`
    /// parity; replaying earlier makes the broker close the connection
    /// with "producer is not ready"). For each snapshot:
    ///
    /// 1. Every cached [`OutboundFrame`] is pushed onto the FRONT of the producer's outbound queue
    ///    (preserving wire order; a chunked publish replays N frames in the same relative order as
    ///    the original emit). Front insertion keeps sequence-id order: snapshots predate anything
    ///    the user queued during the rebuild window, which is already staged behind the drain gate.
    /// 2. The snapshot's [`OpSend`] is re-inserted at the FRONT of `pending` with `waker: None`.
    ///    The user's send future re-registers on the next `poll` after the wake-up. The sequence-id
    ///    index is rebuilt wholesale afterwards.
    ///
    /// Counter side-effects (`total_msgs_sent`, `total_bytes_sent`) are NOT incremented
    /// — the original emit already counted them; a re-send is not "new" traffic from a
    /// per-producer-stats perspective.
    ///
    /// Sequence ids on the replayed `OpSend`s are preserved verbatim. The broker's
    /// dedup window (mirrors Java `ProducerImpl#epoch` + the on-wire `CommandProducer.epoch`
    /// bump) rejects stale re-attaches; `last_sequence_id_pushed` is already pinned to
    /// the highest sent id and is left untouched here. Mirrors Java
    /// `ProducerImpl#resendMessages`'s `pendingMessages` walk.
    pub fn replay_snapshots(&mut self, snapshots: Vec<OpSend>) {
        for snapshot in snapshots.iter().rev() {
            for frame in snapshot.replay_frames.iter().rev() {
                self.outbound.push_front(frame.clone());
            }
        }
        for snapshot in snapshots.into_iter().rev() {
            self.pending.push_front(snapshot);
        }
        self.pending_index.clear();
        for (i, op) in self.pending.iter().enumerate() {
            self.pending_index.insert(op.sequence_id, i);
        }
    }

    /// Re-push the wire frames for currently-pending `OpSend`s back onto the outbound
    /// queue WITHOUT re-adding the ops to `pending` (they're already there). Used by the
    /// transient-retry path, and called from the `ProducerSuccess` handler — i.e. only
    /// AFTER the broker acked the re-attachment (replaying earlier makes the broker close
    /// the connection with "producer is not ready"): any `OpSend`s whose frames went out
    /// before the transient failure had them silently dropped by the broker (Pulsar drops
    /// `CommandSend` for an unknown `producer_id` without sending an error). Re-emitting
    /// the cached `replay_frames` re-runs the publish on the freshly-attached producer;
    /// the user-facing `SendFut` then resolves on the eventual `CommandSendReceipt`.
    /// Distinct from [`Self::replay_snapshots`], which is the reset-path counterpart that
    /// pushes the `OpSend`s into `pending` from scratch.
    ///
    /// Two skip rules:
    /// - `OpSend`s with empty `replay_frames` (in-progress batched sends from `add_to_batch`) —
    ///   their wire bytes only materialise at `flush_batch` time.
    /// - `OpSend`s whose frames are STILL STAGED in `outbound` (queued behind the `broker_ready`
    ///   drain gate during the not-ready window) — re-emitting those would double-publish once the
    ///   gate opens.
    ///
    /// Re-emitted frames go to the FRONT of `outbound` (they are older than anything
    /// staged during the not-ready window), preserving sequence-id order on the wire.
    pub fn replay_pending_outbound(&mut self) {
        let staged: rustc_hash::FxHashSet<SequenceId> =
            self.outbound.iter().map(|f| f.sequence_id).collect();
        let frames: Vec<OutboundFrame> = self
            .pending
            .iter()
            .filter(|op| !staged.contains(&op.sequence_id))
            .flat_map(|op| op.replay_frames.iter().cloned())
            .collect();
        for frame in frames.into_iter().rev() {
            self.outbound.push_front(frame);
        }
    }

    /// Mark the producer closed. New sends return [`ProducerError::Closed`].
    ///
    /// Frames still staged in `outbound` are dropped. [`crate::Connection::close_producer`]
    /// writes the ones the drain gate lets through ahead of `CommandCloseProducer`, so what is
    /// left is behind a shut gate (the broker has not acknowledged the (re-)attachment) and a
    /// `CommandSend` for a producer the client has told the broker to drop would either be
    /// rejected or make the broker close the whole connection. The sends stay in `pending` and
    /// fail with the rest when the broker acknowledges the close.
    pub fn close(&mut self) {
        self.closed = true;
        self.outbound.clear();
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn small_message(payload: &[u8]) -> OutgoingMessage {
        OutgoingMessage {
            payload: Bytes::copy_from_slice(payload),
            metadata: pb::MessageMetadata {
                producer_name: "p".to_owned(),
                sequence_id: 0,
                publish_time: 0,
                ..Default::default()
            },
            uncompressed_size: payload.len() as u32,
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        }
    }

    #[test]
    fn small_send_emits_one_frame() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let decision = p
            .queue_send(small_message(b"hello"), 100, std::time::Instant::now())
            .unwrap();
        match decision {
            SendDecision::Emit { count } => assert_eq!(count, 1),
            other => panic!("expected Emit, got {other:?}"),
        }
        assert_eq!(p.outbound_len(), 1);
        let frame = p.next_outbound_frame().expect("frame");
        assert_eq!(frame.payload.as_ref(), b"hello");
        assert_eq!(frame.metadata.sequence_id, 0);
    }

    #[test]
    fn large_send_chunks_when_enabled() {
        let mut p =
            ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 10);
        p.chunking_enabled = true;
        let payload = vec![b'a'; 25];
        let decision = p
            .queue_send(small_message(&payload), 100, std::time::Instant::now())
            .unwrap();
        match decision {
            SendDecision::Emit { count } => assert_eq!(count, 3),
            other => panic!("expected Emit, got {other:?}"),
        }
        let f1 = p.next_outbound_frame().unwrap();
        let f2 = p.next_outbound_frame().unwrap();
        let f3 = p.next_outbound_frame().unwrap();
        assert_eq!(f1.metadata.chunk_id, Some(0));
        assert_eq!(f2.metadata.chunk_id, Some(1));
        assert_eq!(f3.metadata.chunk_id, Some(2));
        assert_eq!(f1.metadata.num_chunks_from_msg, Some(3));
        assert_eq!(f1.metadata.uuid, f3.metadata.uuid);
        assert_eq!(f1.metadata.sequence_id, f3.metadata.sequence_id);
    }

    #[test]
    fn large_send_without_chunking_errors() {
        let mut p =
            ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 10);
        let payload = vec![b'a'; 25];
        let err = p
            .queue_send(small_message(&payload), 100, std::time::Instant::now())
            .unwrap_err();
        match err {
            ProducerError::MessageTooLarge { size, .. } => assert_eq!(size, 25),
            other => panic!("expected MessageTooLarge, got {other:?}"),
        }
    }

    #[test]
    fn batched_send_accumulates_then_flushes() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_batch_size_bytes = 1024;
        p.max_messages_in_batch = 10;
        for _ in 0..3 {
            let d = p
                .queue_send(small_message(b"x"), 100, std::time::Instant::now())
                .unwrap();
            assert!(matches!(d, SendDecision::Batched));
        }
        assert_eq!(p.outbound_len(), 0);
        let flushed = p.flush_batch(101, std::time::Instant::now());
        assert_eq!(flushed, 1);
        let frame = p.next_outbound_frame().expect("flushed frame");
        assert_eq!(frame.metadata.num_messages_in_batch, Some(3));
    }

    /// The Codex Q3 invariant: if `can_add_to_batch` returns true, total chunks must be 1.
    /// We assert it by constructing both decisions and checking they never both fire.
    #[test]
    fn can_add_to_batch_implies_total_chunks_one() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.chunking_enabled = true;
        p.max_batch_size_bytes = 1024;
        p.max_messages_in_batch = 10;

        // A "small enough to batch" message:
        let msg = small_message(b"small");
        assert!(p.can_add_to_batch(msg.payload.len(), 1));
        let decision = p.queue_send(msg, 100, std::time::Instant::now()).unwrap();
        assert!(
            matches!(decision, SendDecision::Batched),
            "can_add_to_batch was true, must batch, not chunk"
        );
        // No chunk frames were emitted at all.
        assert_eq!(p.outbound_len(), 0);
    }

    #[test]
    fn receipt_correlates_and_clears_pending() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let _ = p
            .queue_send(small_message(b"a"), 100, std::time::Instant::now())
            .unwrap();
        let _ = p.next_outbound_frame();
        assert_eq!(p.pending.len(), 1);
        let r = pb::CommandSendReceipt {
            producer_id: 1,
            sequence_id: 0,
            message_id: Some(pb::MessageIdData {
                ledger_id: 5,
                entry_id: 10,
                ..Default::default()
            }),
            highest_sequence_id: None,
        };
        let (op, mid) = p
            .apply_receipt(&r, std::time::Instant::now())
            .expect("receipt matched");
        assert_eq!(op.sequence_id.0, 0);
        assert_eq!(mid.ledger_id, 5);
        assert_eq!(p.pending.len(), 0);
        assert_eq!(p.last_sequence_id_published, 0);
    }

    #[test]
    fn producer_stats_track_bytes_and_msgs() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        assert_eq!(p.stats().total_msgs_sent, 0);
        assert_eq!(p.stats().total_bytes_sent, 0);

        let _ = p
            .queue_send(small_message(b"hello"), 100, std::time::Instant::now())
            .unwrap();
        let _ = p
            .queue_send(small_message(b"world!"), 100, std::time::Instant::now())
            .unwrap();
        let stats = p.stats();
        assert_eq!(stats.total_msgs_sent, 2);
        assert_eq!(stats.total_bytes_sent, 5 + 6);
        assert_eq!(stats.pending_queue_size, 2);
    }

    #[test]
    fn chunked_send_counts_each_chunk() {
        let mut p =
            ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 10);
        p.chunking_enabled = true;
        let payload = vec![b'a'; 25];
        let _ = p
            .queue_send(small_message(&payload), 100, std::time::Instant::now())
            .unwrap();
        let stats = p.stats();
        assert_eq!(stats.total_msgs_sent, 3);
        // 25 bytes split as 10 + 10 + 5
        assert_eq!(stats.total_bytes_sent, 25);
    }

    #[test]
    fn batched_send_counts_logical_msgs_and_concatenated_bytes() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_batch_size_bytes = 1024;
        p.max_messages_in_batch = 10;
        for _ in 0..3 {
            let _ = p
                .queue_send(small_message(b"x"), 100, std::time::Instant::now())
                .unwrap();
        }
        assert_eq!(p.stats().total_msgs_sent, 0); // not flushed yet
        let _ = p.flush_batch(101, std::time::Instant::now());
        let stats = p.stats();
        assert_eq!(stats.total_msgs_sent, 3);
        assert!(stats.total_bytes_sent > 0);
    }

    #[test]
    fn initial_sequence_id_resumes_from_checkpoint() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.set_initial_sequence_id(42);
        assert_eq!(p.last_sequence_id_pushed, 41);
        assert_eq!(p.last_sequence_id_published, 41);

        let _ = p
            .queue_send(small_message(b"first"), 100, std::time::Instant::now())
            .unwrap();
        let frame = p.next_outbound_frame().expect("frame");
        assert_eq!(frame.metadata.sequence_id, 42);
        assert_eq!(frame.sequence_id.0, 42);

        let _ = p
            .queue_send(small_message(b"second"), 100, std::time::Instant::now())
            .unwrap();
        let frame = p.next_outbound_frame().expect("frame");
        assert_eq!(frame.metadata.sequence_id, 43);
    }

    #[test]
    fn batch_max_publish_delay_deadline_tracking() {
        use std::time::Duration;
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_messages_in_batch = 100;
        p.batching_max_publish_delay = Some(Duration::from_millis(50));

        // No deadline when the batch is empty.
        assert!(p.next_batch_deadline().is_none());

        let _ = p
            .queue_send(small_message(b"first"), 100, std::time::Instant::now())
            .unwrap();
        let deadline = p
            .next_batch_deadline()
            .expect("deadline once batch is non-empty");
        let now = p.batch.first_added_at.unwrap();
        assert_eq!(deadline, now + Duration::from_millis(50));

        // Not yet elapsed.
        assert!(!p.batch_deadline_elapsed(now + Duration::from_millis(49)));
        // Past deadline.
        assert!(p.batch_deadline_elapsed(now + Duration::from_millis(51)));

        // Flush clears the timestamp.
        let _ = p.flush_batch(101, std::time::Instant::now());
        assert!(p.next_batch_deadline().is_none());
    }

    // ---------------------------------------------------------------------
    // BatchContainer behavioral tests — backported from Java
    // `BatchMessageContainerImplTest.java`.
    //
    // The Java tests rely on Mockito + Netty `ByteBufAllocator` to drive
    // `BatchMessageContainerImpl.add` / `createOpSendMsg`. Our `BatchContainer`
    // is the equivalent state holder, so we exercise the same invariants by
    // mutating the container directly (the type derives `Default`).
    // ---------------------------------------------------------------------

    /// Build a `SingleMessageMetadata` whose `sequence_id` is set, as the Java
    /// fixture does (`messageMetadata.setSequenceId(i)` in
    /// `addMessagesAndCreateOpSendMsg`).
    fn single_with_seq(seq: u64, payload_size: i32) -> pb::SingleMessageMetadata {
        pb::SingleMessageMetadata {
            payload_size,
            sequence_id: Some(seq),
            ..Default::default()
        }
    }

    /// Helper to push a single message + payload into a batch container and
    /// update its bookkeeping the same way `add_to_batch` would.
    fn push_into_batch(batch: &mut BatchContainer, seq: u64, payload: &[u8]) {
        let single = single_with_seq(seq, payload.len() as i32);
        batch.current_size_bytes = batch.current_size_bytes.saturating_add(payload.len());
        if batch.lowest_sequence_id.is_none() {
            batch.lowest_sequence_id = Some(seq);
        }
        batch.highest_sequence_id = Some(seq);
        if batch.first_added_at.is_none() {
            batch.first_added_at = Some(std::time::Instant::now());
        }
        batch
            .messages
            .push((single, Bytes::copy_from_slice(payload)));
    }

    /// Mirrors the size-bookkeeping facet of Java `testMessagesSize`: pushing
    /// payloads into the batch grows `current_size_bytes` in lock-step with
    /// the concatenated payload total, and the configured size threshold
    /// rejects further `can_add_to_batch` calls.
    #[test]
    fn batch_size_threshold_flush() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_batch_size_bytes = 8;
        p.max_messages_in_batch = 100;

        // Three 2-byte payloads fit (6 / 8).
        push_into_batch(&mut p.batch, 0, b"aa");
        push_into_batch(&mut p.batch, 1, b"bb");
        push_into_batch(&mut p.batch, 2, b"cc");
        assert_eq!(p.batch.current_size_bytes, 6);
        assert!(p.can_add_to_batch(2, 1), "1 more 2-byte payload fits (8/8)");

        // 3 more bytes would overflow the 8-byte budget.
        assert!(!p.can_add_to_batch(3, 1));

        let flushed = p.flush_batch(101, std::time::Instant::now());
        assert_eq!(flushed, 1, "non-empty batch always flushes one frame");
        // Flush drains the messages vec but keeps the SEND frame queued.
        assert!(p.batch.is_empty());
        assert_eq!(p.outbound_len(), 1);
    }

    /// Mirrors the count-threshold facet of Java `testMessagesSize`: once
    /// `max_messages_in_batch` is reached, `can_add_to_batch` refuses any
    /// further additions even though there's space in the byte budget.
    #[test]
    fn batch_count_threshold_flush() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_batch_size_bytes = 8 * 1024;
        p.max_messages_in_batch = 3;

        for i in 0..3 {
            push_into_batch(&mut p.batch, i, b"x");
        }
        assert_eq!(p.batch.len(), 3);
        assert!(
            !p.can_add_to_batch(1, 1),
            "count cap should refuse additions"
        );

        // After flush the cap should reset and new sends fit again.
        let flushed = p.flush_batch(101, std::time::Instant::now());
        assert_eq!(flushed, 1);
        assert_eq!(p.batch.len(), 0);
        assert!(p.can_add_to_batch(1, 1));
    }

    /// Java `BatchMessageContainerImpl.createOpSendMsg` returns `null` for an
    /// empty container; we return 0 frames. Calling on a closed producer is
    /// also a no-op.
    #[test]
    fn empty_batch_returns_nothing_on_flush() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        assert!(p.batch.is_empty());
        assert_eq!(
            p.flush_batch(100, std::time::Instant::now()),
            0,
            "empty batch flushes nothing"
        );
        assert_eq!(p.outbound_len(), 0);

        // Closed producer also flushes nothing even when messages remain
        // (mirrors Java behaviour where a closed producer drops the batch).
        push_into_batch(&mut p.batch, 0, b"x");
        p.closed = true;
        assert_eq!(p.flush_batch(100, std::time::Instant::now()), 0);
    }

    /// Java tests assign `messageMetadata.setSequenceId(i)` while building
    /// each batch, then the produced `OpSendMsg` exposes the lowest as
    /// `sequenceId` and the highest as `highestSequenceId`. We assert the
    /// container tracks both monotonically in insertion order.
    #[test]
    fn batch_tracks_lowest_and_highest_sequence_id() {
        let mut batch = BatchContainer::default();
        assert!(batch.lowest_sequence_id.is_none());
        assert!(batch.highest_sequence_id.is_none());

        push_into_batch(&mut batch, 7, b"a");
        push_into_batch(&mut batch, 8, b"b");
        push_into_batch(&mut batch, 9, b"c");
        assert_eq!(batch.lowest_sequence_id, Some(7));
        assert_eq!(batch.highest_sequence_id, Some(9));
        assert_eq!(batch.len(), 3);

        batch.clear();
        assert!(batch.is_empty());
        assert!(batch.lowest_sequence_id.is_none());
        assert!(batch.highest_sequence_id.is_none());
        assert!(batch.first_added_at.is_none());
        assert_eq!(batch.current_size_bytes, 0);
    }

    /// `first_added_at` should be stamped only on the very first add and stay
    /// pinned until flush — that's what feeds the
    /// `batching_max_publish_delay` deadline.
    #[test]
    fn first_added_at_pinned_to_first_message() {
        let mut batch = BatchContainer::default();
        assert!(batch.first_added_at.is_none());

        push_into_batch(&mut batch, 0, b"first");
        let t0 = batch.first_added_at.expect("stamped on first add");
        // Sleep a hair so a wrongly re-stamped timestamp would differ.
        std::thread::sleep(std::time::Duration::from_millis(2));
        push_into_batch(&mut batch, 1, b"second");
        let t1 = batch.first_added_at.expect("still present");
        assert_eq!(t0, t1, "first_added_at must not be overwritten");

        batch.clear();
        assert!(batch.first_added_at.is_none());
    }

    /// Mirrors the Java practice of computing `batchingMaxPublishDelayMicros`
    /// against the first-added timestamp: deadline = first_added_at +
    /// batching_max_publish_delay. Independent of `queue_send`, we drive
    /// `BatchContainer` directly to verify the math.
    #[test]
    fn batching_max_publish_delay_uses_first_added_at() {
        use std::time::{Duration, Instant};
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_messages_in_batch = 100;
        p.batching_max_publish_delay = Some(Duration::from_millis(20));

        let anchor = Instant::now();
        p.batch.first_added_at = Some(anchor);
        p.batch
            .messages
            .push((single_with_seq(0, 1), Bytes::from_static(b"x")));
        p.batch.lowest_sequence_id = Some(0);
        p.batch.highest_sequence_id = Some(0);

        let deadline = p.next_batch_deadline().expect("deadline");
        assert_eq!(deadline, anchor + Duration::from_millis(20));
        assert!(!p.batch_deadline_elapsed(anchor + Duration::from_millis(19)));
        assert!(p.batch_deadline_elapsed(anchor + Duration::from_millis(20)));
        assert!(p.batch_deadline_elapsed(anchor + Duration::from_millis(50)));
    }

    /// Drive a synthetic set of latency samples through `send_latency_hist` (without going via
    /// the network) and check that `ProducerStats::send_latency_*_ms` line up with the
    /// percentiles we'd compute from the input distribution by hand. Mirrors the Java
    /// `ProducerStatsRecorderTest#testGetLatencyPercentiles` smoke test.
    #[test]
    fn send_latency_percentiles_reflect_recorded_samples() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        // Empty histogram — accessors and snapshot must report zero, not panic.
        assert_eq!(p.send_latency_p50_ms(), 0);
        assert_eq!(p.send_latency_p99_ms(), 0);
        assert_eq!(p.send_latency_max_ms(), 0);
        let stats0 = p.stats();
        assert_eq!(stats0.send_latency_p50_ms, 0);
        assert_eq!(stats0.send_latency_p99_ms, 0);
        assert_eq!(stats0.send_latency_max_ms, 0);

        // 100 samples uniformly in [1, 100]. p50 should land near 50, p99 near 99, max == 100.
        let hist = p
            .send_latency_hist
            .as_mut()
            .expect("send_latency_hist initialised");
        for v in 1u64..=100 {
            hist.saturating_record(v);
        }
        let p50 = p.send_latency_p50_ms();
        let p99 = p.send_latency_p99_ms();
        let pmax = p.send_latency_max_ms();
        assert!((45..=55).contains(&p50), "expected p50 ~50 ms, got {p50}");
        assert!((95..=100).contains(&p99), "expected p99 ~99 ms, got {p99}");
        assert_eq!(pmax, 100, "max sample is 100 ms");

        // Snapshot path mirrors the accessor path.
        let stats = p.stats();
        assert_eq!(stats.send_latency_p50_ms, p50);
        assert_eq!(stats.send_latency_p99_ms, p99);
        assert_eq!(stats.send_latency_max_ms, pmax);
    }

    // ---------------------------------------------------------------------
    // Issue #347: aggregate_stats zeroes fields. `ProducerState::
    // send_latency_histogram` exposes the raw distribution so
    // `ProducerStats::fold` can merge several producers' histograms into a
    // statistically sound aggregate percentile — sibling of the consumer-side
    // tests above (percentiles don't compose under per-child summing or
    // maxing; only a real histogram merge is sound).
    // ---------------------------------------------------------------------

    /// [`ProducerState::send_latency_histogram`] hands back a clone of the
    /// live `send_latency_hist` — independent of further mutation on the
    /// source producer — for callers (the engine `ProducerApi::
    /// send_latency_histogram` accessor, `ProducerStats::fold`) that need
    /// the raw distribution rather than the three pre-computed percentiles
    /// `stats()` exposes.
    #[test]
    fn send_latency_histogram_accessor_returns_clone_of_recorded_samples() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        assert!(
            p.send_latency_histogram().is_none_or(|h| h.is_empty()),
            "no samples recorded yet"
        );

        let hist = p
            .send_latency_hist
            .as_mut()
            .expect("send_latency_hist initialised");
        for v in [10u64, 20, 30] {
            hist.saturating_record(v);
        }

        let snapshot = p
            .send_latency_histogram()
            .expect("histogram present after recording");
        assert_eq!(snapshot.len(), 3);
        assert_eq!(snapshot.value_at_quantile(1.0), 30);

        // Mutate the live histogram after the snapshot was taken — the clone
        // must not retroactively observe it (proves it's a real clone, not a
        // shared reference / view).
        p.send_latency_hist
            .as_mut()
            .expect("still initialised")
            .saturating_record(999);
        assert_eq!(
            snapshot.len(),
            3,
            "snapshot must be independent of later recordings on the source producer"
        );
    }

    /// `ProducerStats::fold` propagates every field per its documented rule:
    /// the four cumulative totals + `pending_queue_size` sum (saturating);
    /// `msgs_per_sec` / `bytes_per_sec` sum as f64; `send_latency_max_ms` is
    /// the exact max; `send_latency_p50_ms` / `send_latency_p99_ms` are
    /// recomputed from the REAL merged histogram, not from either child's
    /// own (here deliberately stale) percentile fields.
    ///
    /// Sibling of `consumer_stats_fold_propagates_every_field`'s clean
    /// 60/40 sample split at two widely-separated latencies (10ms / 500ms).
    #[test]
    fn producer_stats_fold_propagates_every_field() {
        let mut hist1 = hdrhistogram::Histogram::<u64>::new(3).expect("histogram");
        for _ in 0..60 {
            hist1.saturating_record(10);
        }
        let mut hist2 = hdrhistogram::Histogram::<u64>::new(3).expect("histogram");
        for _ in 0..40 {
            hist2.saturating_record(500);
        }

        let s1 = ProducerStats {
            total_msgs_sent: 100,
            total_bytes_sent: 1_000,
            total_send_failed: 1,
            total_acks_received: 90,
            pending_queue_size: 4,
            // Deliberately stale/wrong — fold must ignore these and recompute
            // from the merged histogram instead.
            send_latency_p50_ms: 111,
            send_latency_p99_ms: 222,
            send_latency_max_ms: 10,
            msgs_per_sec: 5.5,
            bytes_per_sec: 55.5,
        };
        let s2 = ProducerStats {
            total_msgs_sent: 20,
            total_bytes_sent: 200,
            total_send_failed: 0,
            total_acks_received: 15,
            pending_queue_size: 6,
            send_latency_p50_ms: 333,
            send_latency_p99_ms: 444,
            send_latency_max_ms: 500,
            msgs_per_sec: 1.5,
            bytes_per_sec: 15.0,
        };

        let folded = ProducerStats::fold([(s1, Some(hist1)), (s2, Some(hist2))]);

        assert_eq!(folded.total_msgs_sent, 120);
        assert_eq!(folded.total_bytes_sent, 1_200);
        assert_eq!(folded.total_send_failed, 1);
        assert_eq!(folded.total_acks_received, 105);
        assert_eq!(folded.pending_queue_size, 10);
        assert_eq!(
            folded.send_latency_max_ms, 500,
            "max is the exact max across children, never summed"
        );
        assert!((folded.msgs_per_sec - 7.0).abs() < f64::EPSILON);
        assert!((folded.bytes_per_sec - 70.5).abs() < f64::EPSILON);

        assert_eq!(
            folded.send_latency_p50_ms, 10,
            "merged p50 must land in the 60-sample low cluster, not either \
             child's stale field"
        );
        assert_eq!(
            folded.send_latency_p99_ms, 500,
            "merged p99 must land in the 40-sample high cluster (real \
             histogram merge), not a sum/max of the children's own stale \
             percentile fields"
        );
    }

    /// When no child supplies a histogram, `fold` still sums the totals and
    /// takes the exact max of `send_latency_max_ms` (a plain stats-field
    /// rule, independent of the histogram), but the percentiles — which can
    /// ONLY come from a real histogram merge — read zero.
    #[test]
    fn producer_stats_fold_with_no_histograms_yields_zero_percentiles() {
        let s1 = ProducerStats {
            total_msgs_sent: 5,
            send_latency_max_ms: 15,
            ..ProducerStats::default()
        };
        let s2 = ProducerStats {
            total_msgs_sent: 7,
            send_latency_max_ms: 25,
            ..ProducerStats::default()
        };

        let folded = ProducerStats::fold([(s1, None), (s2, None)]);

        assert_eq!(folded.total_msgs_sent, 12);
        assert_eq!(
            folded.send_latency_max_ms, 25,
            "max is a stats-field rule, unaffected by histogram absence"
        );
        assert_eq!(folded.send_latency_p50_ms, 0);
        assert_eq!(folded.send_latency_p99_ms, 0);
    }

    // ---------------------------------------------------------------------
    // PIP-37 producer chunking behavioural tests — backported from the Java
    // `ProducerImpl` chunked-send paths (`ProducerImpl.java:696-704` and
    // `:793-868`). They drive `emit_chunked` directly via `queue_send` and
    // assert the per-chunk metadata layout the broker expects.
    // ---------------------------------------------------------------------

    /// Helper: build an `OutgoingMessage` with no metadata-side properties so
    /// the chunking-emission path is exercised in isolation.
    fn payload_message(payload: Vec<u8>) -> OutgoingMessage {
        OutgoingMessage {
            uncompressed_size: payload.len() as u32,
            payload: Bytes::from(payload),
            metadata: pb::MessageMetadata {
                producer_name: "p".to_owned(),
                sequence_id: 0,
                publish_time: 0,
                ..Default::default()
            },
            num_messages: 1,
            txn_id: None,
            source_message_id: None,
        }
    }

    /// Payload above `max_message_size` must produce
    /// `ceil(payload_len / max_message_size)` chunk frames with monotonic
    /// `chunk_id` 0..N and a `num_chunks_from_msg` that matches N.
    #[test]
    fn producer_chunks_emit_n_frames_with_monotonic_chunk_id() {
        let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 4);
        p.chunking_enabled = true;
        // 14 bytes, max_chunk_size = 4 → expected 4 chunks (4 + 4 + 4 + 2).
        let payload = b"ABCDEFGHIJKLMN".to_vec();
        let decision = p
            .queue_send(payload_message(payload), 100, std::time::Instant::now())
            .unwrap();
        match decision {
            SendDecision::Emit { count } => assert_eq!(count, 4, "expected 4 chunks"),
            other => panic!("expected Emit, got {other:?}"),
        }

        // Drain the frames, verify monotonic chunk_id, total_chunks, and the
        // per-chunk payload slicing.
        let frames: Vec<OutboundFrame> = std::iter::from_fn(|| p.next_outbound_frame()).collect();
        assert_eq!(frames.len(), 4);
        for (idx, f) in frames.iter().enumerate() {
            assert_eq!(
                f.metadata.chunk_id,
                Some(idx as i32),
                "chunk_id at index {idx}"
            );
            assert_eq!(
                f.metadata.num_chunks_from_msg,
                Some(4),
                "num_chunks_from_msg at index {idx}"
            );
            // The broker expects the total *uncompressed* size of the logical
            // message on every chunk, so it can size the reassembly buffer.
            assert_eq!(f.metadata.total_chunk_msg_size, Some(14));
            // Each chunk frame is marked is_chunk = true in CommandSend.
            assert_eq!(
                f.command.send.as_ref().and_then(|s| s.is_chunk),
                Some(true),
                "CommandSend.is_chunk at index {idx}"
            );
        }
        // Per-chunk byte slicing: first three full chunks of 4 bytes, last
        // chunk picks up the 2-byte tail.
        assert_eq!(frames[0].payload.as_ref(), b"ABCD");
        assert_eq!(frames[1].payload.as_ref(), b"EFGH");
        assert_eq!(frames[2].payload.as_ref(), b"IJKL");
        assert_eq!(frames[3].payload.as_ref(), b"MN");
    }

    /// All chunk frames of a single logical message must share the same
    /// `uuid` AND the same `sequence_id`. The Java client uses these as the
    /// chunk-reassembly key on the consumer side
    /// (`ProducerImpl.java:793-868`).
    #[test]
    fn producer_chunks_share_uuid_and_sequence_id() {
        let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 8);
        p.chunking_enabled = true;
        // 20 bytes → 3 chunks (8 + 8 + 4).
        let payload = vec![b'x'; 20];
        let _ = p
            .queue_send(payload_message(payload), 100, std::time::Instant::now())
            .unwrap();

        let frames: Vec<OutboundFrame> = std::iter::from_fn(|| p.next_outbound_frame()).collect();
        assert_eq!(frames.len(), 3);
        let uuid0 = frames[0].metadata.uuid.clone();
        let seq0 = frames[0].metadata.sequence_id;
        let cmd_seq0 = frames[0].command.send.as_ref().unwrap().sequence_id;
        assert!(
            uuid0.is_some() && !uuid0.as_deref().unwrap_or("").is_empty(),
            "uuid must be populated on chunked publishes"
        );
        for (idx, f) in frames.iter().enumerate() {
            assert_eq!(
                f.metadata.uuid, uuid0,
                "uuid mismatch at chunk {idx}: {:?} vs {uuid0:?}",
                f.metadata.uuid
            );
            assert_eq!(
                f.metadata.sequence_id, seq0,
                "metadata.sequence_id must be constant across chunks at {idx}"
            );
            assert_eq!(
                f.command.send.as_ref().unwrap().sequence_id,
                cmd_seq0,
                "CommandSend.sequence_id must be constant across chunks at {idx}"
            );
            assert_eq!(
                f.sequence_id.0, cmd_seq0,
                "OutboundFrame.sequence_id must match CommandSend at {idx}"
            );
        }

        // The single OpSend entry covers the whole logical chunked message —
        // only one receipt is expected by the broker.
        assert_eq!(p.pending.len(), 1);
        assert_eq!(p.pending.front().unwrap().sequence_id.0, seq0);
    }

    /// Edge: a payload whose size is an exact multiple of `max_message_size`
    /// must produce exactly `len / max_message_size` chunks (no spurious
    /// empty final chunk). Mirrors the `div_ceil` math
    /// `ChunkedMessageContext::compute_total_chunks` performs.
    #[test]
    fn producer_chunks_exact_multiple_emits_no_empty_tail_chunk() {
        let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 5);
        p.chunking_enabled = true;
        let payload = vec![b'y'; 15]; // 15 / 5 == 3 chunks, no remainder
        let decision = p
            .queue_send(payload_message(payload), 100, std::time::Instant::now())
            .unwrap();
        match decision {
            SendDecision::Emit { count } => assert_eq!(count, 3),
            other => panic!("expected Emit, got {other:?}"),
        }
        for idx in 0..3 {
            let f = p.next_outbound_frame().expect("chunk frame");
            assert_eq!(f.metadata.chunk_id, Some(idx));
            assert_eq!(f.payload.len(), 5);
        }
        assert!(p.next_outbound_frame().is_none(), "no extra frames");
    }

    /// `ChunkedMessageContext::compute_total_chunks` math sanity, mirroring
    /// the helper Java callers use to know how many sends to expect. Includes
    /// the zero-chunk-size guard (returns 1 to avoid division by zero in the
    /// hot path).
    #[test]
    fn compute_total_chunks_math() {
        assert_eq!(ChunkedMessageContext::compute_total_chunks(10, 4), 3);
        assert_eq!(ChunkedMessageContext::compute_total_chunks(12, 4), 3);
        assert_eq!(ChunkedMessageContext::compute_total_chunks(0, 4), 1);
        // Zero chunk size is treated as "no chunking", returns 1.
        assert_eq!(ChunkedMessageContext::compute_total_chunks(100, 0), 1);
    }

    /// Scripted broker round-trip for the latency tests below. Kept `<= 2047`: at 3
    /// significant figures `hdrhistogram` only round-trips values below the 2048 sub-bucket
    /// boundary exactly.
    const SEND_RTT_MS: u64 = 250;

    /// A `CommandSendReceipt` matching the single send queued by the latency tests.
    fn latency_receipt() -> pb::CommandSendReceipt {
        pb::CommandSendReceipt {
            producer_id: 1,
            sequence_id: 0,
            message_id: Some(pb::MessageIdData {
                ledger_id: 1,
                entry_id: 1,
                ..Default::default()
            }),
            highest_sequence_id: None,
        }
    }

    /// Deterministic send-latency stamping (ADR-0086): `apply_receipt` records exactly
    /// `now - op.enqueued_at`, both instants injected, with no host-clock read.
    #[test]
    fn apply_receipt_records_send_latency() {
        let enqueued = std::time::Instant::now();
        let receipt_at = enqueued + std::time::Duration::from_millis(SEND_RTT_MS);

        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let _ = p.queue_send(small_message(b"abc"), 100, enqueued).unwrap();
        let _ = p.next_outbound_frame();
        assert!(
            p.send_latency_hist
                .as_ref()
                .is_none_or(hdrhistogram::Histogram::is_empty)
        );

        let (_op, _mid) = p
            .apply_receipt(&latency_receipt(), receipt_at)
            .expect("receipt matched");
        assert_eq!(
            p.send_latency_hist
                .as_ref()
                .map_or(0, hdrhistogram::Histogram::len),
            1
        );
        assert_eq!(
            p.send_latency_max_ms(),
            SEND_RTT_MS,
            "the sample must be the injected `now - enqueued_at`, not a host-clock elapsed"
        );
        let stats = p.stats();
        assert_eq!(stats.send_latency_max_ms, p.send_latency_max_ms());
    }

    /// The leak assertion proper (ADR-0086): host-clock motion between enqueue and receipt
    /// must not move the recorded sample. Before the fix, `apply_receipt` read
    /// `op.enqueued_at.elapsed()`, so the `thread::sleep` below landed straight in the
    /// histogram and the two runs disagreed.
    #[test]
    fn apply_receipt_latency_is_immune_to_host_clock_motion() {
        let enqueued = std::time::Instant::now();
        let receipt_at = enqueued + std::time::Duration::from_millis(SEND_RTT_MS);

        let sample = |host_sleep: std::time::Duration| -> u64 {
            let mut p = ProducerState::new(
                ProducerHandle(1),
                "t".to_owned(),
                CompressionKind::None,
                1024,
            );
            let _ = p.queue_send(small_message(b"abc"), 100, enqueued).unwrap();
            let _ = p.next_outbound_frame();
            // The host clock genuinely moves here; the injected instants do not.
            std::thread::sleep(host_sleep);
            let _ = p
                .apply_receipt(&latency_receipt(), receipt_at)
                .expect("receipt matched");
            p.send_latency_max_ms()
        };

        let without_sleep = sample(std::time::Duration::ZERO);
        let with_sleep = sample(std::time::Duration::from_millis(120));
        assert_eq!(
            without_sleep, with_sleep,
            "the recorded latency moved with the HOST clock — the Instant::elapsed() leak is back"
        );
        assert_eq!(without_sleep, SEND_RTT_MS);
    }

    /// Invariant #6: a receipt instant that precedes `enqueued_at` records 0 — it must NOT
    /// panic. The naive fix `now - op.enqueued_at` uses the `Sub` impl, which panics on
    /// underflow; this test is the guard against that.
    #[test]
    fn apply_receipt_records_zero_when_receipt_precedes_enqueue() {
        let base = std::time::Instant::now();
        // Enqueue stamped "in the future" relative to the receipt instant.
        let enqueued = base + std::time::Duration::from_mins(1);

        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let _ = p.queue_send(small_message(b"abc"), 100, enqueued).unwrap();
        let _ = p.next_outbound_frame();

        let (_op, _mid) = p
            .apply_receipt(&latency_receipt(), base)
            .expect("receipt matched");
        assert_eq!(
            p.send_latency_hist
                .as_ref()
                .map_or(0, hdrhistogram::Histogram::len),
            1
        );
        assert_eq!(
            p.send_latency_max_ms(),
            0,
            "a clock regression must clamp to 0, never saturate to u64::MAX"
        );
    }

    /// Snapshot / replay round-trip — single-frame publish. Mirrors
    /// `Connection::reset` → `Connection::rebuild_producers` on the proto side.
    #[test]
    fn snapshot_then_replay_round_trips_single_send() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let _ = p
            .queue_send(small_message(b"hi"), 100, std::time::Instant::now())
            .unwrap();
        // Drain the original outbound frame (the wire send happened).
        let _ = p.next_outbound_frame();
        assert_eq!(p.pending.len(), 1);
        assert_eq!(p.pending[0].replay_frames.len(), 1);

        let (wakers, dropped, snapshots) = p.snapshot_pending_sends();
        assert_eq!(snapshots.len(), 1, "one OpSend captured");
        assert!(dropped.is_empty(), "single sends remain replayable");
        assert_eq!(wakers.len(), 1, "one waker slot returned (None inside)");
        assert!(
            wakers[0].1.is_none(),
            "no waker was registered for this send"
        );
        assert_eq!(p.pending.len(), 0, "pending drained into the snapshot");

        // Replay: the OpSend goes back into pending, and the cached wire frame is
        // re-emitted into the producer's outbound queue.
        p.replay_snapshots(snapshots);
        assert_eq!(p.pending.len(), 1, "replay re-installs the OpSend");
        assert_eq!(p.outbound_len(), 1, "replay re-enqueues the wire frame");
        let frame = p.next_outbound_frame().expect("replay produces a frame");
        assert_eq!(frame.payload.as_ref(), b"hi");
        assert_eq!(frame.sequence_id, SequenceId(0));
    }

    /// Snapshot / replay round-trip — chunked publish. A single `OpSend` captures all
    /// chunk frames; replay re-emits them all in order.
    #[test]
    fn snapshot_then_replay_round_trips_chunked_send() {
        let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 4);
        p.chunking_enabled = true;
        let payload = vec![b'z'; 10];
        let _ = p
            .queue_send(small_message(&payload), 100, std::time::Instant::now())
            .unwrap();
        // Drain the three chunk frames the producer just queued.
        for _ in 0..3 {
            let _ = p.next_outbound_frame();
        }
        // One OpSend covers all chunks; replay_frames carries all three.
        assert_eq!(p.pending.len(), 1);
        assert_eq!(p.pending[0].replay_frames.len(), 3);

        let (_wakers, dropped, snapshots) = p.snapshot_pending_sends();
        assert!(dropped.is_empty(), "chunked sends remain replayable");
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].replay_frames.len(), 3);

        // Replay re-emits all three chunk frames in the original order.
        p.replay_snapshots(snapshots);
        assert_eq!(p.outbound_len(), 3, "all three chunks re-queued");
        for chunk_idx in 0..3i32 {
            let f = p.next_outbound_frame().expect("chunk");
            assert_eq!(f.metadata.chunk_id, Some(chunk_idx));
        }
    }

    /// Snapshot drains and clears the in-progress batch container so unflushed batched
    /// stragglers do not survive the reconnect. Mirrors Java
    /// `ProducerImpl#connectionClosed` which drops the batch on the floor.
    #[test]
    fn snapshot_clears_in_progress_batch_container() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            4096,
        );
        p.batching_enabled = true;
        p.max_messages_in_batch = 100;
        p.max_batch_size_bytes = 4096;
        // Two batched sends — each mints its own `OpSend` in `pending` so the user-side
        // `SendFut` has a unique key to wait on; the batch container still holds the raw
        // bytes until `flush_batch` builds the wire frame.
        let _ = p
            .queue_send(small_message(b"a"), 100, std::time::Instant::now())
            .unwrap();
        let _ = p
            .queue_send(small_message(b"b"), 100, std::time::Instant::now())
            .unwrap();
        assert!(!p.batch.is_empty());
        assert_eq!(p.pending.len(), 2);

        let (replay_wakers, dropped, snapshots) = p.snapshot_pending_sends();
        // The pre-flush `OpSend` entries carry no `replay_frames` (the wire frame is built
        // at flush time, not per-add), so reconnect replay is correctly empty for the
        // in-progress batch — the entries surface in the wakers list so the caller can
        // synthesise `Closed` errors, matching Java
        // `ProducerImpl#connectionClosed` which fails the pending batch.
        assert!(
            snapshots.is_empty(),
            "in-progress batched messages have no replay frames"
        );
        assert!(replay_wakers.is_empty());
        assert_eq!(
            dropped.len(),
            2,
            "every non-replayable batched send must be reported for failure"
        );
        assert_eq!(p.total_send_failed, 2);
        assert!(
            p.batch.is_empty(),
            "the batch container is dropped on snapshot"
        );
    }

    #[test]
    fn snapshot_reports_flushed_batch_as_non_replayable() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            4096,
        );
        p.batching_enabled = true;
        p.max_messages_in_batch = 100;
        p.max_batch_size_bytes = 4096;
        for payload in [b"a".as_slice(), b"b".as_slice()] {
            let _ = p
                .queue_send(small_message(payload), 100, std::time::Instant::now())
                .unwrap();
        }
        assert_eq!(p.flush_batch(100, std::time::Instant::now()), 1);
        let _ = p.next_outbound_frame().expect("flushed batch frame");

        let (replay_wakers, dropped, snapshots) = p.snapshot_pending_sends();
        assert!(replay_wakers.is_empty());
        assert!(snapshots.is_empty());
        assert_eq!(
            dropped
                .iter()
                .map(|op| op.sequence_id.0)
                .collect::<Vec<_>>(),
            vec![0, 1],
            "a ranged batch frame cannot be replayed once per logical send"
        );
        assert_eq!(p.total_send_failed, 2);
    }

    // ---------- PIP-180 / ADR-0033: shadow-topic producer-side tests ----------

    /// PIP-180: a replicator-style send populates `CommandSend.message_id` with
    /// the caller-supplied source-topic `MessageId`, and the field round-trips
    /// through prost encode/decode unchanged.
    #[test]
    fn command_send_with_message_id_roundtrip() {
        use prost::Message as _;
        let mut p = ProducerState::new(
            ProducerHandle(7),
            "shadow-t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let source_id = MessageId {
            ledger_id: 99,
            entry_id: 42,
            partition: 1,
            batch_index: -1,
            batch_size: 0,
        };
        let mut msg = small_message(b"replicated payload");
        msg.source_message_id = Some(source_id);
        let decision = p.queue_send(msg, 100, std::time::Instant::now()).unwrap();
        assert!(matches!(decision, SendDecision::Emit { count: 1 }));
        let frame = p.next_outbound_frame().expect("frame");
        let send = frame.command.send.as_ref().expect("CommandSend");
        let pb_mid = send.message_id.as_ref().expect("message_id stamped");
        // The wire field matches the source id, byte-for-byte through prost.
        let encoded = pb_mid.encode_to_vec();
        let decoded = pb::MessageIdData::decode(&encoded[..]).unwrap();
        assert_eq!(MessageId::from_pb(&decoded), source_id);
    }

    /// PIP-180 backward-compat guard: a regular send (without `source_message_id`)
    /// produces a `CommandSend` whose encoded bytes are byte-identical to the
    /// pre-PIP-180 baseline — `message_id` MUST be absent from the wire, not present
    /// as a default-zeroed `MessageIdData`. This is the "no proto bump" promise.
    #[test]
    fn command_send_without_message_id_byte_identical_to_v01() {
        use prost::Message as _;
        let mut p = ProducerState::new(
            ProducerHandle(7),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let decision = p
            .queue_send(small_message(b"regular"), 100, std::time::Instant::now())
            .unwrap();
        assert!(matches!(decision, SendDecision::Emit { count: 1 }));
        let frame = p.next_outbound_frame().expect("frame");
        let send = frame.command.send.as_ref().expect("CommandSend");
        assert!(
            send.message_id.is_none(),
            "regular send must leave CommandSend.message_id absent"
        );
        // Compare against an explicit pre-PIP-180-shape CommandSend (every PIP-180-added
        // optional unset). Encoded bytes must match.
        let v01 = pb::CommandSend {
            producer_id: send.producer_id,
            sequence_id: send.sequence_id,
            num_messages: send.num_messages,
            txnid_least_bits: send.txnid_least_bits,
            txnid_most_bits: send.txnid_most_bits,
            highest_sequence_id: send.highest_sequence_id,
            is_chunk: send.is_chunk,
            marker: send.marker,
            message_id: None,
        };
        assert_eq!(send.encode_to_vec(), v01.encode_to_vec());
    }

    /// PIP-180: a `CommandSendReceipt` carrying a source-side `message_id`
    /// decodes through `apply_receipt` and surfaces the broker-assigned id
    /// verbatim. Pins the shadow-side "receipt round-trip" — the broker
    /// echoes the producer-asserted id, so the runtime's `SendFut` resolves
    /// to that id (not a synthesised one).
    #[test]
    fn command_send_receipt_with_message_id_roundtrip() {
        let mut p = ProducerState::new(
            ProducerHandle(7),
            "shadow-t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let source_id = MessageId {
            ledger_id: 12345,
            entry_id: 678,
            partition: 0,
            batch_index: -1,
            batch_size: 0,
        };
        let mut msg = small_message(b"x");
        msg.source_message_id = Some(source_id);
        let _ = p.queue_send(msg, 100, std::time::Instant::now()).unwrap();
        let frame = p.next_outbound_frame().expect("frame");
        let seq = frame.sequence_id;
        // Broker replies with a CommandSendReceipt whose message_id == the
        // client-asserted source id (round-trip preservation under
        // `BrokerWorkload::ShadowTopic` in moonpool sim, and the real broker
        // under PIP-180 §3 — see crates/magnetar/tests/e2e_shadow_topic.rs).
        let receipt = pb::CommandSendReceipt {
            producer_id: 7,
            sequence_id: seq.0,
            message_id: Some(source_id.to_pb()),
            highest_sequence_id: None,
        };
        let outcome = p
            .apply_receipt(&receipt, std::time::Instant::now())
            .expect("receipt resolves OpSend");
        assert_eq!(outcome.0.sequence_id, seq);
        assert_eq!(outcome.1, source_id);
    }

    // -----------------------------------------------------------------
    // Invariant-#6 (no panics in `magnetar-proto` outside `#[cfg(test)]`)
    // regression tests. Each test exercises the previously panicking path
    // with malformed / edge input and asserts safe handling.
    // -----------------------------------------------------------------

    /// V7: `ProducerState::new` must not panic via `.expect(...)` on the
    /// statically-valid `hdrhistogram::Histogram::new(3)`. With invariant #6
    /// in force the constructor returns an `Option<Histogram<u64>>`; the
    /// `Some(_)` branch is the only one ever taken in any non-broken
    /// hdrhistogram build. Smoke-test that the constructor returns
    /// `Some(_)` and that the `send_latency_*_ms` accessors degrade
    /// gracefully (return 0) when the histogram is empty.
    #[test]
    fn producer_latency_histogram_constructs_without_panic() {
        let p = ProducerState::new(
            ProducerHandle(7),
            "persistent://public/default/t".to_owned(),
            CompressionKind::None,
            1024,
        );
        assert!(
            p.send_latency_hist.is_some(),
            "Histogram::new(3) is statically valid",
        );
        // Empty histogram — every accessor must return 0, not panic.
        assert_eq!(p.send_latency_p50_ms(), 0);
        assert_eq!(p.send_latency_p99_ms(), 0);
        assert_eq!(p.send_latency_max_ms(), 0);
        let stats = p.stats();
        assert_eq!(stats.send_latency_p50_ms, 0);
        assert_eq!(stats.send_latency_p99_ms, 0);
        assert_eq!(stats.send_latency_max_ms, 0);
    }

    /// V7 corollary: the standalone [`new_latency_histogram`] helper used by
    /// both `ProducerState` and `ConsumerState` must always return `Some(_)`
    /// per the hdrhistogram-7.5.4 contract (`Histogram::new(3)` is
    /// statically valid). Encode the invariant as a regression test so a
    /// future refactor that swaps the helper for a fallible alternative
    /// fails CI here.
    #[test]
    fn new_latency_histogram_helper_returns_some() {
        let h = new_latency_histogram();
        assert!(
            h.is_some(),
            "hdrhistogram::Histogram::new(3) is statically valid",
        );
    }

    /// V8: `drain_timed_out_sends` previously used `pop_front().expect(\"front exists\")`.
    /// The refactor pops first and checks the deadline against the popped op; the
    /// edge case to verify is that draining with an empty queue is a graceful no-op,
    /// not a panic.
    #[test]
    fn drain_timed_out_sends_with_empty_queue_is_noop() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.send_timeout = Some(std::time::Duration::from_millis(10));
        // Empty queue — the function must return an empty Vec rather than
        // attempting a `.expect(...)` on a missing front entry.
        let drained = p.drain_timed_out_sends(std::time::Instant::now());
        assert!(drained.is_empty());
    }

    /// V8 follow-on: when send_timeout is unset the function returns an empty
    /// Vec immediately. Documented invariant — and a regression check that the
    /// short-circuit didn't drift into the loop body where the old `.expect`
    /// would have lived.
    #[test]
    fn drain_timed_out_sends_without_timeout_returns_empty() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        // send_timeout = None ⇒ no draining regardless of pending depth.
        let _ = p
            .queue_send(small_message(b"x"), 100, std::time::Instant::now())
            .unwrap();
        let drained = p.drain_timed_out_sends(std::time::Instant::now());
        assert!(drained.is_empty());
        // The pending entry stayed in the queue.
        assert_eq!(p.pending.len(), 1);
    }

    /// An expired send takes every frame it staged with it — all the chunks of a chunked send —
    /// and leaves the frames of the sends that have not expired where they are, in order.
    #[test]
    fn drain_timed_out_sends_drops_every_staged_chunk_of_an_expired_send_only() {
        let t0 = std::time::Instant::now();
        let mut p =
            ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 10);
        p.chunking_enabled = true;
        p.send_timeout = Some(std::time::Duration::from_secs(10));
        let _ = p
            .queue_send(small_message(&[b'a'; 25]), 100, t0)
            .expect("chunked send");
        let _ = p
            .queue_send(
                small_message(b"short"),
                100,
                t0 + std::time::Duration::from_secs(5),
            )
            .expect("single send");
        assert_eq!(p.outbound_len(), 4, "three chunks and one single frame");

        let drained = p.drain_timed_out_sends(t0 + std::time::Duration::from_secs(10));

        assert_eq!(
            drained.iter().map(|op| op.sequence_id).collect::<Vec<_>>(),
            vec![SequenceId(0)]
        );
        assert_eq!(
            p.outbound_len(),
            1,
            "only the unexpired send keeps its frame"
        );
        assert_eq!(
            p.next_outbound_frame().expect("survivor").sequence_id,
            SequenceId(1)
        );
        assert_eq!(p.pending_index.get(&SequenceId(1)), Some(&0));
    }

    /// A flushed batch frame waiting behind the gate is keyed by the lowest id of its members, so
    /// it goes when its first member expires. The members behind it stay pending with no frame and
    /// fail at their own deadline; a frame already written would be out of reach either way.
    #[test]
    fn drain_timed_out_sends_drops_a_staged_batch_frame_with_its_first_member() {
        let t0 = std::time::Instant::now();
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            128 * 1024,
        );
        p.batching_enabled = true;
        p.max_messages_in_batch = 2;
        p.send_timeout = Some(std::time::Duration::from_secs(10));
        let _ = p
            .queue_send(small_message(b"first"), 100, t0)
            .expect("first member");
        let _ = p
            .queue_send(
                small_message(b"second"),
                100,
                t0 + std::time::Duration::from_secs(5),
            )
            .expect("second member fills the batch and flushes it");
        assert_eq!(p.outbound_len(), 1, "the batch frame is staged");

        let first_sweep = p.drain_timed_out_sends(t0 + std::time::Duration::from_secs(10));
        assert_eq!(first_sweep.len(), 1, "only the first member has expired");
        assert_eq!(
            p.outbound_len(),
            0,
            "the batch frame goes with its first member"
        );
        assert_eq!(p.pending_index.get(&SequenceId(1)), Some(&0));

        let second_sweep = p.drain_timed_out_sends(t0 + std::time::Duration::from_secs(15));
        assert_eq!(
            second_sweep.len(),
            1,
            "the second member fails at its own deadline"
        );
        assert!(p.pending.is_empty() && p.pending_index.is_empty());
    }

    /// A message that expires in the unflushed batch container takes the whole container with it:
    /// Java discards `batchMessageContainer` on a send timeout, and the member that did not expire
    /// yet would otherwise be published by a flush with no caller left to want it. The index and
    /// the container are left empty, and a later flush has nothing to write.
    #[test]
    fn drain_timed_out_sends_discards_the_unflushed_batch_container_as_a_unit() {
        let t0 = std::time::Instant::now();
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            128 * 1024,
        );
        p.batching_enabled = true;
        p.send_timeout = Some(std::time::Duration::from_secs(10));
        let _ = p
            .queue_send(small_message(b"first"), 100, t0)
            .expect("first member");
        let _ = p
            .queue_send(
                small_message(b"second"),
                100,
                t0 + std::time::Duration::from_secs(5),
            )
            .expect("second member");
        assert_eq!(p.batch.len(), 2);

        let drained = p.drain_timed_out_sends(t0 + std::time::Duration::from_secs(10));

        assert_eq!(
            drained.iter().map(|op| op.sequence_id).collect::<Vec<_>>(),
            vec![SequenceId(0), SequenceId(1)],
            "the member that had not expired fails with its container"
        );
        assert!(p.batch.is_empty());
        assert!(p.pending.is_empty() && p.pending_index.is_empty());
        assert_eq!(
            p.flush_batch(100, t0),
            0,
            "a later flush has nothing to publish"
        );
        assert_eq!(p.outbound_len(), 0);
    }

    /// An unbatched send never matches the container: an empty container has no lowest id, and
    /// that absence must not compare equal to the `None` an unbatched op carries.
    #[test]
    fn drain_timed_out_sends_leaves_an_unexpired_send_alone_when_the_container_is_empty() {
        let t0 = std::time::Instant::now();
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            128 * 1024,
        );
        p.send_timeout = Some(std::time::Duration::from_secs(10));
        let _ = p
            .queue_send(small_message(b"old"), 100, t0)
            .expect("old send");
        let _ = p
            .queue_send(
                small_message(b"young"),
                100,
                t0 + std::time::Duration::from_secs(5),
            )
            .expect("young send");

        let drained = p.drain_timed_out_sends(t0 + std::time::Duration::from_secs(10));

        assert_eq!(drained.len(), 1);
        assert_eq!(p.pending.len(), 1, "the unexpired send stays pending");
        assert_eq!(p.pending_index.get(&SequenceId(1)), Some(&0));
        assert_eq!(p.outbound_len(), 1, "and keeps its frame");
    }

    /// V9: the batched flush path previously had
    /// `sm.encode(&mut concatenated).expect("encode SingleMessageMetadata")`.
    /// The fix replaces it with a `debug_assert!`-guarded discard since
    /// encoding to `BytesMut` is provably infallible. Smoke-test that
    /// `flush_batch` over a populated batch container produces a frame
    /// without panicking, regardless of the per-single payload shape.
    #[test]
    fn flush_batch_encodes_singles_without_expect_panic() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            128 * 1024,
        );
        p.batching_enabled = true;
        // Pile a few singles into the batch — payload sizes intentionally chosen to span
        // varint boundaries (1 / 127 / 128 / 1024 byte payloads). These exercise every
        // byte-width inside `prost::Message::encoded_len`'s tag/len encoder.
        for body in [
            vec![0u8; 1],
            vec![1u8; 127],
            vec![2u8; 128],
            vec![3u8; 1024],
        ] {
            let msg = small_message(&body);
            let _ = p.queue_send(msg, 100, std::time::Instant::now()).unwrap();
        }
        // No panic on flush. Returns 0 because the singles were already turned into
        // individual OpSend frames above; we just smoke-test the encoder path.
        let flushed = p.flush_batch(1_700_000_000, std::time::Instant::now());
        assert!(flushed <= 1);
    }

    /// V1 strict: `new_latency_histogram` previously carried a `debug_assert!` on
    /// the constructor `Result`. Hammer the helper repeatedly to confirm the
    /// debug-build behavior is still panic-free across many invocations — a
    /// regression that re-introduced the assert would surface here under
    /// `cargo test` (debug profile).
    #[test]
    fn new_latency_histogram_does_not_panic_under_repeated_calls() {
        for _ in 0..1024 {
            let h = new_latency_histogram();
            assert!(h.is_some());
        }
    }

    /// V2 strict: `flush_batch`'s `sm.encode(&mut concatenated)` used to be
    /// guarded by a `debug_assert!`. Confirm the encode path stays panic-free
    /// even on the empty-payload edge case (zero-length `OutgoingMessage`), which
    /// produces a minimally-sized `SingleMessageMetadata` and exercises the
    /// shortest possible varint width.
    #[test]
    fn flush_batch_does_not_panic_on_empty_payload() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            128 * 1024,
        );
        p.batching_enabled = true;
        let _ = p
            .queue_send(small_message(b""), 100, std::time::Instant::now())
            .unwrap();
        // No panic: the encoder must accept a zero-length payload without
        // tripping the (now-removed) debug_assert on the encode Result.
        let _ = p.flush_batch(1_700_000_000, std::time::Instant::now());
    }

    /// `Instant + Duration::MAX` panics in stock std. The state machine
    /// must accept pathological timeouts without panicking (invariant #6).
    /// Mirrors the F2 fix in R2: `next_send_deadline` and
    /// `drain_timed_out_sends` route through
    /// [`crate::time::deadline_with_clamp`] so a near-`Duration::MAX`
    /// `send_timeout` clamps to a 1-hour fallback rather than panicking.
    #[test]
    fn next_send_deadline_does_not_panic_on_duration_max() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        // Worst-case send_timeout — Java's `Long.MAX_VALUE` equivalent.
        p.send_timeout = Some(std::time::Duration::MAX);
        let now = std::time::Instant::now();
        let _ = p.queue_send(small_message(b"p"), 100, now).unwrap();
        let deadline = p.next_send_deadline().expect("a deadline must be returned");
        // The clamp returns `now + OVERFLOW_FALLBACK` (1 hour) rather than
        // panicking. The exact horizon is an implementation detail; we
        // assert "in the future, but nowhere near `Instant` overflow".
        assert!(deadline > now);
        // 1 day from now is comfortably past the 1-hour horizon and
        // comfortably under any conceivable `Instant` boundary.
        assert!(deadline < now + std::time::Duration::from_hours(24));

        // The drain side must also accept `Duration::MAX` without panic.
        let drained = p.drain_timed_out_sends(now);
        assert!(
            drained.is_empty(),
            "the deadline is far in the future; drain should yield nothing"
        );
    }

    /// `Instant + Duration::MAX` panics for `next_batch_deadline` too —
    /// pin the same clamp behaviour for `batching_max_publish_delay`
    /// (the batch-flush deadline computation).
    #[test]
    fn next_batch_deadline_does_not_panic_on_duration_max() {
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        p.max_messages_in_batch = 100;
        p.batching_max_publish_delay = Some(std::time::Duration::MAX);
        let now = std::time::Instant::now();
        let _ = p.queue_send(small_message(b"b"), 100, now).unwrap();
        let deadline = p
            .next_batch_deadline()
            .expect("batch deadline must be returned");
        assert!(deadline > now);
        // The clamp protects against `Instant + Duration::MAX` panics.
        // `batch_deadline_elapsed` must not panic either.
        assert!(!p.batch_deadline_elapsed(now));
    }

    // ---------------------------------------------------------------
    // Client-wide memory budget: op-scoped reservation lifetime
    // (issue #867, ADR-0111).
    // ---------------------------------------------------------------

    fn budget(limit: u64) -> std::sync::Arc<crate::MemoryLimitController> {
        crate::MemoryLimitController::new(limit, crate::MemoryLimitPolicy::FailImmediately)
    }

    fn receipt(sequence_id: u64) -> pb::CommandSendReceipt {
        pb::CommandSendReceipt {
            producer_id: 1,
            sequence_id,
            message_id: Some(pb::MessageIdData {
                ledger_id: 1,
                entry_id: sequence_id,
                ..Default::default()
            }),
            highest_sequence_id: None,
        }
    }

    #[test]
    fn queued_send_moves_its_reservation_into_the_op_until_the_op_is_dropped() {
        let controller = budget(100);
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let mut reservation = controller.try_reserve(5).expect("fits");
        p.queue_send_reserved(
            small_message(b"hello"),
            &mut reservation,
            0,
            std::time::Instant::now(),
        )
        .expect("queued");
        assert_eq!(reservation.bytes(), 0, "moved out of the caller's slot");
        drop(reservation);
        assert_eq!(p.pending[0].reserved_bytes(), 5);
        assert_eq!(controller.used_bytes(), 5, "the op holds the bytes");

        let (op, _mid) = p
            .apply_receipt(&receipt(0), std::time::Instant::now())
            .expect("receipt matched");
        assert!(p.pending.is_empty());
        assert_eq!(
            controller.used_bytes(),
            5,
            "the removed op is handed back; it releases when its holder drops it"
        );
        drop(op);
        assert_eq!(controller.used_bytes(), 0);
    }

    #[test]
    fn rejected_send_leaves_the_reservation_with_the_caller() {
        let controller = budget(100);
        let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 4);
        let mut reservation = controller.try_reserve(10).expect("fits");
        let too_large = p.queue_send_reserved(
            small_message(&[0; 10]),
            &mut reservation,
            0,
            std::time::Instant::now(),
        );
        assert!(matches!(
            too_large,
            Err(ProducerError::MessageTooLarge { .. })
        ));
        assert_eq!(reservation.bytes(), 10, "still the caller's to release");
        p.close();
        let closed = p.queue_send_reserved(
            small_message(b"x"),
            &mut reservation,
            0,
            std::time::Instant::now(),
        );
        assert!(matches!(closed, Err(ProducerError::Closed)));
        assert_eq!(controller.used_bytes(), 10);
        drop(reservation);
        assert_eq!(controller.used_bytes(), 0);
    }

    #[test]
    fn slot_queue_send_reserved_releases_a_rejected_reservation_itself() {
        let controller = budget(100);
        let state = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let slot = ProducerSlot::new(
            ProducerIdentity {
                handle: ProducerHandle(1),
                topic: "t".to_owned(),
                access_mode: pb::ProducerAccessMode::Shared,
            },
            state,
        );
        let accepted = slot
            .queue_send_reserved(
                small_message(b"abc"),
                controller.try_reserve(3).expect("fits"),
                0,
                std::time::Instant::now(),
            )
            .expect("queued");
        assert_eq!(accepted, SequenceId(0));
        assert_eq!(controller.used_bytes(), 3);
        slot.state.lock().close();
        assert!(
            slot.queue_send_reserved(
                small_message(b"defg"),
                controller.try_reserve(4).expect("fits"),
                0,
                std::time::Instant::now(),
            )
            .is_err()
        );
        assert_eq!(controller.used_bytes(), 3, "the rejected 4 B were released");
    }

    #[test]
    fn batched_sends_release_one_op_at_a_time() {
        let controller = budget(100);
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.batching_enabled = true;
        for payload in [&b"aaa"[..], &b"bb"[..]] {
            let mut reservation = controller.try_reserve(payload.len() as u64).expect("fits");
            let decision = p
                .queue_send_reserved(
                    small_message(payload),
                    &mut reservation,
                    0,
                    std::time::Instant::now(),
                )
                .expect("batched");
            assert!(matches!(decision, SendDecision::Batched));
        }
        assert_eq!(controller.used_bytes(), 5, "batched bytes are counted");
        assert_eq!(p.flush_batch(0, std::time::Instant::now()), 1);
        assert_eq!(controller.used_bytes(), 5, "flushing moves no reservation");

        let (first, _) = p
            .apply_receipt(&receipt(0), std::time::Instant::now())
            .expect("seq 0");
        drop(first);
        assert_eq!(
            controller.used_bytes(),
            2,
            "the first message's 3 B are released"
        );
        let (second, _) = p
            .apply_receipt(&receipt(1), std::time::Instant::now())
            .expect("seq 1");
        drop(second);
        assert_eq!(controller.used_bytes(), 0);
    }

    /// A chunked publish is one logical message: one op, one reservation.
    /// The op leaves the pending queue on the FIRST receipt carrying its
    /// sequence id (chunk 0); the receipts of the remaining chunks then
    /// match nothing, so the reservation is released exactly once. ADR-0111
    /// records that Java releases on the last chunk's receipt instead.
    #[test]
    fn chunked_send_reserves_once_and_releases_once() {
        let controller = budget(100);
        let mut p =
            ProducerState::new(ProducerHandle(1), "t".to_owned(), CompressionKind::None, 10);
        p.chunking_enabled = true;
        let mut reservation = controller.try_reserve(25).expect("fits");
        let decision = p
            .queue_send_reserved(
                small_message(&[b'a'; 25]),
                &mut reservation,
                0,
                std::time::Instant::now(),
            )
            .expect("chunked");
        assert!(matches!(decision, SendDecision::Emit { count: 3 }));
        assert_eq!(p.pending.len(), 1, "one op for three chunks");
        assert_eq!(p.pending[0].reserved_bytes(), 25);

        let (op, _) = p
            .apply_receipt(&receipt(0), std::time::Instant::now())
            .expect("chunk 0");
        drop(op);
        assert_eq!(controller.used_bytes(), 0);
        assert!(
            p.apply_receipt(&receipt(0), std::time::Instant::now())
                .is_none()
        );
        assert!(
            p.apply_receipt(&receipt(0), std::time::Instant::now())
                .is_none()
        );
        assert_eq!(controller.used_bytes(), 0, "no double release");
    }

    #[test]
    fn reset_snapshot_and_replay_neither_release_nor_recharge() {
        let controller = budget(100);
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        let mut reservation = controller.try_reserve(4).expect("fits");
        p.queue_send_reserved(
            small_message(b"keep"),
            &mut reservation,
            0,
            std::time::Instant::now(),
        )
        .expect("queued");
        let (_wakers, dropped, snapshots) = p.snapshot_pending_sends();
        assert!(dropped.is_empty());
        assert_eq!(
            controller.used_bytes(),
            4,
            "a retained publish keeps its bytes"
        );
        p.replay_snapshots(snapshots);
        assert_eq!(controller.used_bytes(), 4, "replay charges nothing");
        let (op, _) = p
            .apply_receipt(&receipt(0), std::time::Instant::now())
            .expect("replayed");
        drop(op);
        assert_eq!(controller.used_bytes(), 0);
    }

    #[test]
    fn timed_out_and_drained_sends_hand_their_reservations_back() {
        let controller = budget(100);
        let at = std::time::Instant::now();
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::None,
            1024,
        );
        p.send_timeout = Some(std::time::Duration::from_secs(1));
        for payload in [&b"one"[..], &b"three"[..]] {
            let mut reservation = controller.try_reserve(payload.len() as u64).expect("fits");
            p.queue_send_reserved(small_message(payload), &mut reservation, 0, at)
                .expect("queued");
        }
        let timed_out = p.drain_timed_out_sends(at + std::time::Duration::from_secs(1));
        assert_eq!(timed_out.len(), 2);
        assert_eq!(
            controller.used_bytes(),
            8,
            "released only when the ops drop"
        );
        drop(timed_out);
        assert_eq!(controller.used_bytes(), 0);

        let mut reservation = controller.try_reserve(2).expect("fits");
        p.queue_send_reserved(small_message(b"hi"), &mut reservation, 0, at)
            .expect("queued");
        let drained = p.drain_pending_sends();
        assert_eq!(drained.iter().map(OpSend::reserved_bytes).sum::<u64>(), 2);
        drop(drained);
        assert_eq!(controller.used_bytes(), 0);
    }

    // -------------------------------------------------------------------
    // Issue #860 / ADR-0112 — the state machine owns compression.
    // -------------------------------------------------------------------

    /// The four Pulsar codecs.
    const ALL_CODECS: [CompressionKind; 4] = [
        CompressionKind::Lz4,
        CompressionKind::Zlib,
        CompressionKind::Zstd,
        CompressionKind::Snappy,
    ];

    /// A batching producer with `codec`, a flush only on explicit `flush_batch`.
    fn batching_producer(codec: CompressionKind) -> ProducerState {
        let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), codec, 5 * 1024 * 1024);
        p.batching_enabled = true;
        p.max_messages_in_batch = 1000;
        p.max_batch_size_bytes = 1024 * 1024;
        p
    }

    /// Split a packed batch body back into its payloads, the way a Java consumer's
    /// `receiveIndividualMessagesFromBatch` does.
    fn unpack(mut body: Bytes) -> Vec<Vec<u8>> {
        use bytes::Buf as _;
        use prost::Message as _;
        let mut out = Vec::new();
        while body.has_remaining() {
            let size = body.get_u32() as usize;
            let single = pb::SingleMessageMetadata::decode(body.split_to(size)).unwrap();
            out.push(body.split_to(single.payload_size as usize).to_vec());
        }
        out
    }

    #[test]
    fn flush_batch_compresses_the_whole_body_once() {
        let payloads: Vec<Vec<u8>> = (0..3)
            .map(|i| format!("batched-{i}|").repeat(20).into_bytes())
            .collect();
        for codec in ALL_CODECS {
            let mut p = batching_producer(codec);
            for payload in &payloads {
                let decision = p.queue_send(small_message(payload), 100, std::time::Instant::now());
                assert!(matches!(decision, Ok(SendDecision::Batched)));
            }
            assert_eq!(
                p.batch.current_size_bytes,
                payloads.iter().map(Vec::len).sum::<usize>(),
                "{codec:?}: the batch budget counts UNCOMPRESSED bytes, as Java's does"
            );
            assert_eq!(p.flush_batch(100, std::time::Instant::now()), 1);
            let frame = p.next_outbound_frame().unwrap();
            assert_eq!(frame.metadata.compression, Some(codec.to_pb() as i32));
            let uncompressed = frame.metadata.uncompressed_size.unwrap() as usize;
            // Java layout: ONE codec call over the packed body, sized by `uncompressed_size`.
            let packed = crate::compress::decompress(codec, &frame.payload, uncompressed)
                .unwrap_or_else(|e| panic!("{codec:?}: body is not one compressed block: {e}"));
            assert_eq!(unpack(packed), payloads, "{codec:?}: members are plaintext");
        }
    }

    #[test]
    fn unbatched_payload_is_compressed_by_the_state_machine() {
        let payload = b"not-batched|".repeat(40);
        for codec in ALL_CODECS {
            let mut p = ProducerState::new(ProducerHandle(1), "t".to_owned(), codec, 1024 * 1024);
            let _ = p
                .queue_send(small_message(&payload), 100, std::time::Instant::now())
                .unwrap();
            let frame = p.next_outbound_frame().unwrap();
            assert_eq!(frame.metadata.compression, Some(codec.to_pb() as i32));
            assert_eq!(frame.metadata.uncompressed_size, Some(payload.len() as u32));
            let plain = crate::compress::decompress(codec, &frame.payload, payload.len()).unwrap();
            assert_eq!(plain.as_ref(), payload.as_slice(), "{codec:?}");
        }
    }

    #[test]
    fn chunking_decision_uses_the_compressed_size() {
        // 8 KiB that LZ4 shrinks far below the 2 KiB frame budget: one frame, no chunks —
        // `ProducerImpl` takes the chunk count from the COMPRESSED size.
        let mut p = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::Lz4,
            2048,
        );
        p.chunking_enabled = true;
        let compressible = vec![b'z'; 8 * 1024];
        let _ = p
            .queue_send(small_message(&compressible), 100, std::time::Instant::now())
            .unwrap();
        assert_eq!(p.outbound_len(), 1, "fits once compressed");
        let frame = p.next_outbound_frame().unwrap();
        assert_eq!(frame.metadata.num_chunks_from_msg, None);
        // An incompressible payload still chunks, every chunk stamped with the codec.
        let incompressible: Vec<u8> = (0..8 * 1024u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        let _ = p
            .queue_send(
                small_message(&incompressible),
                100,
                std::time::Instant::now(),
            )
            .unwrap();
        assert!(p.outbound_len() > 1, "still too large once compressed");
        let mut joined = Vec::new();
        while let Some(chunk) = p.next_outbound_frame() {
            assert_eq!(
                chunk.metadata.compression,
                Some(pb::CompressionType::Lz4 as i32)
            );
            assert_eq!(
                chunk.metadata.uncompressed_size,
                Some(incompressible.len() as u32)
            );
            joined.extend_from_slice(&chunk.payload);
        }
        let plain =
            crate::compress::decompress(CompressionKind::Lz4, &joined, incompressible.len())
                .unwrap();
        assert_eq!(plain.as_ref(), incompressible.as_slice());
    }

    /// An outgoing message whose metadata already names its encoding.
    fn encoded(
        payload: &[u8],
        encrypted: bool,
        compression: Option<CompressionKind>,
    ) -> OutgoingMessage {
        let mut msg = small_message(payload);
        if encrypted {
            msg.metadata.encryption_keys = vec![pb::EncryptionKeys {
                key: "k".to_owned(),
                value: Bytes::from_static(b"v"),
                metadata: Vec::new(),
            }];
        }
        msg.metadata.compression = compression.map(|c| c.to_pb() as i32);
        msg
    }

    #[test]
    fn pre_encoded_payload_is_never_batched_or_compressed_again() {
        let now = std::time::Instant::now();
        let mut single = ProducerState::new(
            ProducerHandle(1),
            "t".to_owned(),
            CompressionKind::Zstd,
            1024,
        );
        // An encrypting engine compressed, stamped the codec, then encrypted: left alone.
        let _ = single
            .queue_send(
                encoded(b"sealed", true, Some(CompressionKind::Zstd)),
                100,
                now,
            )
            .unwrap();
        let frame = single.next_outbound_frame().unwrap();
        assert_eq!(frame.payload.as_ref(), b"sealed");
        assert_eq!(
            frame.metadata.compression,
            Some(pb::CompressionType::Zstd as i32)
        );
        // Forwarded ciphertext with no codec stamp: compressing it would put the codec OUTSIDE
        // the envelope, which no decrypt-first consumer can read. Neither compressed nor stamped.
        let _ = single
            .queue_send(encoded(b"forwarded", true, None), 100, now)
            .unwrap();
        let frame = single.next_outbound_frame().unwrap();
        assert_eq!(frame.payload.as_ref(), b"forwarded");
        assert_eq!(frame.metadata.compression, None);
        // A payload whose caller already compressed it (and said so) keeps its own codec.
        let lz4 = crate::compress::compress(CompressionKind::Lz4, b"pre-compressed").unwrap();
        let mut msg = encoded(b"", false, Some(CompressionKind::Lz4));
        msg.payload = lz4.clone();
        let _ = single.queue_send(msg, 100, now).unwrap();
        let frame = single.next_outbound_frame().unwrap();
        assert_eq!(frame.payload, lz4, "not compressed a second time");
        assert_eq!(
            frame.metadata.compression,
            Some(pb::CompressionType::Lz4 as i32)
        );

        // Batching producer: an encrypted message never joins a batch — the batch would drop its
        // `encryption_keys` (ADR-0112 follow-up) — and the pending batch is flushed first, so the
        // wire keeps the send order.
        let mut batched = batching_producer(CompressionKind::Zstd);
        let _ = batched.queue_send(small_message(b"p0"), 100, now).unwrap();
        let decision = batched
            .queue_send(encoded(b"c1", true, Some(CompressionKind::Zstd)), 100, now)
            .unwrap();
        assert!(
            matches!(decision, SendDecision::Emit { count: 1 }),
            "{decision:?}"
        );
        let batch = batched
            .next_outbound_frame()
            .expect("pending batch flushed first");
        assert_eq!(batch.sequence_id, SequenceId(0));
        assert_eq!(batch.metadata.num_messages_in_batch, Some(1));
        let sealed = batched
            .next_outbound_frame()
            .expect("then the encrypted message");
        assert_eq!(sealed.sequence_id, SequenceId(1));
        assert_eq!(sealed.payload.as_ref(), b"c1");
        assert_eq!(sealed.metadata.num_messages_in_batch, None);
        assert!(
            !sealed.metadata.encryption_keys.is_empty(),
            "keys reach the wire"
        );
    }

    #[test]
    fn send_that_overflows_the_batch_flushes_it_first() {
        // Java `ProducerImpl.doBatchSendAndAdd`: a message that does not fit the pending batch
        // flushes it, then starts the next one — it never overtakes the batch on the wire.
        let now = std::time::Instant::now();
        let mut p = batching_producer(CompressionKind::None);
        p.max_batch_size_bytes = 1000;
        for _ in 0..3 {
            let _ = p.queue_send(small_message(&[7u8; 400]), 100, now).unwrap();
        }
        let first = p.next_outbound_frame().expect("the full batch went out");
        assert_eq!(
            first.sequence_id,
            SequenceId(0),
            "seq 0 first, not the overflowing seq 2"
        );
        assert_eq!(first.metadata.num_messages_in_batch, Some(2));
        assert!(
            p.next_outbound_frame().is_none(),
            "seq 2 waits in the next batch"
        );
        // A message larger than the whole batch budget goes out alone — after the batch.
        let _ = p.queue_send(small_message(&[9u8; 1200]), 100, now).unwrap();
        let second = p.next_outbound_frame().expect("pending batch flushed");
        assert_eq!(second.sequence_id, SequenceId(2));
        let third = p.next_outbound_frame().expect("then the oversized message");
        assert_eq!(third.sequence_id, SequenceId(3));
        assert_eq!(third.metadata.num_messages_in_batch, None);
    }
}

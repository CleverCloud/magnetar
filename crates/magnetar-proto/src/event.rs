// SPDX-License-Identifier: Apache-2.0

//! Events emitted by the [`Connection`](crate::Connection) state machine.
//!
//! The state machine never performs I/O; it produces frames into an outbound queue and surfaces
//! semantic events to the driver via [`Connection::poll_event`](crate::Connection::poll_event).
//! Driver code (`magnetar-runtime-tokio`, `magnetar-runtime-moonpool`) translates these events
//! into user-facing futures by waking the registered `Waker`s.
//!
//! Why this enum and not `tokio::sync::*`: per [GUIDELINES.md#no-channels-rule], the sans-io core
//! must not depend on a runtime. Driver-to-future dispatch happens via `Waker` slabs keyed by
//! ids embedded in these events.

use bytes::Bytes;

use crate::markers::ReplicatedSubscriptionMarker;
use crate::pb;
use crate::txn::{TxnError, TxnId, TxnState};
use crate::types::{ConsumerHandle, MessageId, ProducerHandle, RequestId, SequenceId};

/// Outcome of a `CommandGetSchema` round-trip (PIP-87 broker-side schema lookup).
///
/// `Ok((schema, version))` on success — the broker-resolved [`pb::Schema`] and the optional
/// schema version assigned by the registry. `Err((code, message))` carries the wire-protocol
/// `ServerError` code and broker-supplied message on failure (e.g. `TopicNotFound`).
pub type GetSchemaResult = Result<(pb::Schema, Option<Bytes>), (i32, String)>;

/// Generation context for retry work owned by a runtime driver.
///
/// This is an internal seam between `magnetar-proto` and the built-in runtime
/// crates. Applications should consume [`ConnectionEvent`] instead.
#[doc(hidden)]
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum DriverRetry {
    /// Retry an established producer attachment.
    Producer {
        /// Producer whose attachment failed.
        handle: ProducerHandle,
        /// Exact failed wire generation.
        failed_request_id: RequestId,
        /// Pulsar wire-protocol `ServerError` code.
        code: i32,
        /// Broker-provided diagnostic.
        message: String,
        /// Consecutive failed re-attach attempts, this one included (issue #935).
        attempts: u32,
        /// Whether the driver should log this failure at WARN rather than DEBUG: the first
        /// failure, every power-of-two attempt, and every change of broker code.
        log_escalate: bool,
    },
    /// Retry an established consumer attachment.
    Consumer {
        /// Consumer whose attachment failed.
        handle: ConsumerHandle,
        /// Exact failed wire generation.
        failed_request_id: RequestId,
        /// Pulsar wire-protocol `ServerError` code.
        code: i32,
        /// Broker-provided diagnostic.
        message: String,
        /// Consecutive failed re-attach attempts, this one included (issue #935).
        attempts: u32,
        /// Whether the driver should log this failure at WARN rather than DEBUG: the first
        /// failure, every power-of-two attempt, and every change of broker code.
        log_escalate: bool,
    },
}

/// Result variants of one round-trip against the Transaction Coordinator.
///
/// Mirrors PIP-31's response set. The `Result` shape carries either the
/// expected payload (e.g. a fresh [`TxnId`]) or the broker's [`TxnError`].
#[derive(Debug, Clone)]
pub enum TxnRoundTrip {
    /// `CommandNewTxnResponse` — broker minted a new transaction.
    NewTxn(Result<TxnId, TxnError>),
    /// `CommandAddPartitionToTxnResponse` — partition registered with the txn.
    AddPartition(Result<(), TxnError>),
    /// `CommandAddSubscriptionToTxnResponse` — subscription registered with the txn.
    AddSubscription(Result<(), TxnError>),
    /// `CommandEndTxnResponse` — txn committed or aborted; carries the final state.
    EndTxn(Result<TxnState, TxnError>),
}

/// A semantic event surfaced by the state machine.
#[derive(Debug, Clone)]
pub enum ConnectionEvent {
    /// Handshake completed. The driver should now allow producer/consumer opens.
    Connected {
        /// Protocol version negotiated with the broker.
        protocol_version: i32,
        /// Maximum message size declared by the broker (0 if unset).
        max_message_size: u32,
        /// Capabilities negotiated with the broker.
        feature_flags: pb::FeatureFlags,
    },

    /// The broker sent a `CommandAuthChallenge` mid-connection.
    ///
    /// The auth layer (above `magnetar-proto`) is expected to compute the response and feed
    /// it back via [`Connection::submit_auth_response`](crate::Connection::submit_auth_response).
    AuthChallenge {
        /// Auth method requested by the broker, if it differs from the original.
        method: Option<String>,
        /// Server-supplied challenge data (opaque to the protocol layer).
        challenge: Option<Bytes>,
    },

    /// A producer that was queued via `create_producer` is now ready to send.
    ProducerReady {
        /// The producer handle this event refers to.
        handle: ProducerHandle,
        /// Producer name assigned by the broker (server-side if user did not specify one).
        producer_name: String,
        /// Last sequence id seen by the broker for this producer (`-1` if none).
        last_sequence_id: i64,
        /// Schema version assigned by the broker (empty if none).
        schema_version: Bytes,
    },

    /// The broker rejected a `CommandProducer` open with `CommandError`.
    ///
    /// Emitted from the `CommandError` handler when the failing request id correlates with a
    /// pending producer-open. The corresponding producer state has already been dropped from
    /// the connection — the user-facing handle is dead. Pair with
    /// [`ConnectionEvent::ProducerReady`] as the success/failure split for an `open_producer`
    /// round-trip.
    ProducerOpenFailed {
        /// The producer that failed to open.
        handle: ProducerHandle,
        /// Pulsar wire-protocol `ServerError` code (`pb::ServerError`).
        code: i32,
        /// Human-readable error from the broker.
        message: String,
    },

    /// An established producer's reattachment was rejected with a retryable
    /// ADR-0080 code.
    ///
    /// This event is emitted only after the producer has attached successfully
    /// at least once. The state is retained and the runtime driver must back
    /// off, re-run lookup, and call
    /// [`crate::Connection::retry_producer_open`]. A provisional first-open
    /// rejection instead emits [`Self::ProducerOpenFailed`] and is retried by
    /// the routing-aware client.
    ProducerOpenFailedTransient {
        /// The producer that failed to open.
        handle: ProducerHandle,
        /// Pulsar wire-protocol `ServerError` code (`pb::ServerError`).
        code: i32,
        /// Human-readable error from the broker.
        message: String,
    },

    /// A subscribe request was acknowledged by the broker.
    SubscribeAcked {
        /// The consumer handle this event refers to.
        handle: ConsumerHandle,
    },

    /// The broker rejected a `CommandSubscribe` with `CommandError`.
    ///
    /// Emitted from the `CommandError` handler when the failing request id correlates with a
    /// pending subscribe. The corresponding consumer state has already been dropped from the
    /// connection. Pair with [`ConnectionEvent::SubscribeAcked`] as the success/failure split
    /// for a `subscribe` round-trip.
    SubscribeFailed {
        /// The consumer that failed to subscribe.
        handle: ConsumerHandle,
        /// Pulsar wire-protocol `ServerError` code (`pb::ServerError`).
        code: i32,
        /// Human-readable error from the broker.
        message: String,
    },

    /// Established-consumer companion to
    /// [`Self::ProducerOpenFailedTransient`].
    ///
    /// The consumer has attached successfully at least once, so its state is
    /// retained for driver-owned reattachment through
    /// [`crate::Connection::retry_consumer_subscribe`]. A provisional
    /// subscribe rejection emits [`Self::SubscribeFailed`] and is retried by
    /// the routing-aware client.
    SubscribeFailedTransient {
        /// The consumer that failed to subscribe.
        handle: ConsumerHandle,
        /// Pulsar wire-protocol `ServerError` code (`pb::ServerError`).
        code: i32,
        /// Human-readable error from the broker.
        message: String,
    },

    /// An incoming message was delivered by the broker.
    ///
    /// Observational: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set, default off
    /// ([ADR-0159](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0159-emit-observational-events-only-on-opt-in.md)).
    /// The message itself is taken with
    /// [`Connection::pop_message`](crate::Connection::pop_message) either way.
    Message {
        /// The consumer that received it.
        handle: ConsumerHandle,
        /// The decoded message.
        message: IncomingMessage,
    },

    /// PIP-180 / ADR-0033: an incoming message was delivered by the broker on a
    /// shadow topic, originating from a source topic. Emitted in place of
    /// [`Self::Message`] when the consumer was subscribed to a shadow topic
    /// (resolved at subscribe time via the admin REST `getShadowTopics(source)`
    /// hint, see [`crate::consumer::ConsumerState::set_shadow_metadata`]) AND
    /// the inbound entry's [`pb::MessageMetadata::replicated_from`] is set.
    ///
    /// `source_message_id` and `message.message_id` compare equal under the
    /// PIP-180 structural-equality contract documented on
    /// [`crate::types::MessageId`] — the broker presents shadow-side entries
    /// with the source-topic `(ledger_id, entry_id, batch_index, partition)`,
    /// so cross-side deduplication needs no out-of-band correlation key.
    ///
    /// Callers that don't care about the shadow context can collapse this
    /// variant onto [`Self::Message`] by inspecting `message`. The variant
    /// is non-breaking by convention (`ConnectionEvent` is treated as
    /// `#[non_exhaustive]` per ADR-0033's "new sum-variant is additive" risk
    /// note).
    ///
    /// Observational, like [`Self::Message`]: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set (ADR-0159).
    MessageReceivedFromShadow {
        /// The consumer that received it.
        handle: ConsumerHandle,
        /// Source-topic name (resolved via admin REST `getShadowTopics(source)`
        /// at subscribe time, cached on
        /// [`crate::consumer::ConsumerState::shadow_metadata`]).
        source_topic: String,
        /// Source-topic `MessageId`. Equal to `message.message_id` under
        /// [`crate::types::MessageId`]'s structural-equality contract.
        source_message_id: MessageId,
        /// Shadow-side `MessageId` — same fields as `source_message_id`, but
        /// surfaced separately so callers don't have to derive it from
        /// `message`.
        shadow_message_id: MessageId,
        /// The decoded message — same payload + metadata the consumer would
        /// have surfaced via [`Self::Message`] on a non-shadow topic.
        message: IncomingMessage,
    },

    /// PIP-33: the broker emitted a `REPLICATED_SUBSCRIPTION_*` marker on this
    /// consumer's topic. Surfaced for observability only — the marker is filtered
    /// off the user-visible message stream (never appears as [`Self::Message`])
    /// because it carries broker-side snapshot/update payload, not application
    /// data. Magnetar never originates these markers; the broker generates them
    /// when the namespace has `replicated_subscription_status=true` and a peer
    /// cluster's snapshot/update cycle fires. See
    /// [`crate::markers`] for the payload typing and
    /// [ADR-0034](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0034-pip-33-replicated-subscriptions-scope.md)
    /// for scope.
    ReplicatedSubscriptionMarkerObserved {
        /// The consumer that received the marker.
        handle: ConsumerHandle,
        /// Decoded marker payload (kind + details).
        marker: ReplicatedSubscriptionMarker,
    },

    /// A `CommandSendReceipt` correlated with one of our pending publishes.
    ///
    /// Observational: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set (ADR-0159); the outcome is settled through
    /// [`Connection::take_outcome`](crate::Connection::take_outcome) either way.
    SendReceipt {
        /// The producer that owns the publish.
        handle: ProducerHandle,
        /// Publisher-side sequence id of the receipt.
        sequence_id: SequenceId,
        /// Broker-assigned message id.
        message_id: MessageId,
    },

    /// A `CommandSendError` correlated with one of our pending publishes.
    ///
    /// Observational: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set (ADR-0159); the outcome is settled through
    /// [`Connection::take_outcome`](crate::Connection::take_outcome) either way.
    SendError {
        /// The producer that owns the publish.
        handle: ProducerHandle,
        /// Publisher-side sequence id of the failed publish.
        sequence_id: SequenceId,
        /// Pulsar wire-protocol `ServerError` code.
        code: i32,
        /// Human-readable error from the broker.
        message: String,
    },

    /// Response to a `CommandAck` request.
    ///
    /// Observational: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set (ADR-0159); the outcome is settled through
    /// [`Connection::take_outcome`](crate::Connection::take_outcome) either way.
    AckResponse {
        /// Request id of the originating `CommandAck` (when set; the broker may omit it).
        request_id: Option<RequestId>,
        /// `Ok(())` on success, `Err(error)` with the broker message on failure.
        result: Result<(), String>,
    },

    /// Response to a `CommandLookupTopic` request.
    ///
    /// A `Connect` or `Failed` result is observational: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set (ADR-0159). A `Redirected` result is driver-facing and always
    /// queued.
    LookupResponse {
        /// Request id of the originating `CommandLookupTopic`.
        request_id: RequestId,
        /// Resolved broker URL on success, `None` on failure or redirect.
        result: LookupOutcome,
    },

    /// Response to a `CommandPartitionedTopicMetadata` request.
    ///
    /// Observational: queued only when
    /// [`ConnectionConfig::emit_observational_events`](crate::ConnectionConfig::emit_observational_events)
    /// is set (ADR-0159); the outcome is settled through
    /// [`Connection::take_outcome`](crate::Connection::take_outcome) either way.
    PartitionedMetadataResponse {
        /// Request id of the originating `CommandPartitionedTopicMetadata`.
        request_id: RequestId,
        /// Number of partitions (0 = non-partitioned topic).
        partitions: u32,
        /// Pulsar wire-protocol `ServerError` if the request failed.
        error: Option<(i32, String)>,
    },

    /// Topic list watcher initial snapshot.
    TopicListSnapshot {
        /// Request id of the originating `CommandWatchTopicList`.
        request_id: RequestId,
        /// Initial list of topics matching the pattern.
        topics: Vec<String>,
    },

    /// Topic list watcher delta (PIP-145).
    TopicListChanged {
        /// Watcher the broker addressed the delta to: the id this connection allocated in
        /// [`Connection::watch_topic_list`](crate::conn::Connection::watch_topic_list). Several
        /// watchers can share one connection, so a consumer of deltas applies only those that
        /// carry its own id.
        watcher_id: u64,
        /// Topics that newly match the pattern.
        added: Vec<String>,
        /// Topics that no longer match the pattern.
        removed: Vec<String>,
    },

    /// The broker signalled end-of-topic on a non-durable subscription.
    ReachedEndOfTopic {
        /// The consumer that reached end-of-topic.
        handle: ConsumerHandle,
    },

    /// A consumer's active/passive state changed (failover).
    ActiveConsumerChanged {
        /// The consumer whose active state changed.
        handle: ConsumerHandle,
        /// `true` if the consumer became active, `false` if it became passive.
        active: bool,
    },

    /// A consumer has held client-accounted unspent permits over an empty receive queue, in a
    /// dispatch-eligible state, for
    /// [`ConnectionConfig::consumer_stall_timeout`](crate::conn::ConnectionConfig)
    /// without a single dispatch unit arriving (issue #414).
    ///
    /// Emitted at most **once per stall episode**: the next dispatch unit re-arms the
    /// watchdog, so a consumer that recovers and wedges again reports twice. None of
    /// the checked local gates explains the silence — not `pause`, not an in-flight seek,
    /// not end-of-topic, not a re-attach in progress; all of those suppress the watchdog.
    ///
    /// `CommandFlow` carries non-negative grants, but dispatch, detach and client timing
    /// also affect broker counters. This event reports observed delivery silence; it
    /// does not attribute issue #414's negative ghost-consumer counter to either side.
    /// The connection is otherwise healthy — ADR-0058's keepalive keeps passing, which is
    /// precisely why it cannot detect this.
    ///
    /// Purely diagnostic. Recovery is the caller's explicit choice:
    /// [`Connection::resubscribe_consumer_in_place`](crate::Connection::resubscribe_consumer_in_place)
    /// repairs this client's own dispatcher slot; a dispatcher-wide broker corruption
    /// needs an operator-side `pulsar-admin topics unload`.
    ConsumerStalled {
        /// The consumer whose dispatch went silent.
        handle: ConsumerHandle,
        /// Permits the broker still had un-spent at the moment the stall was reported —
        /// the client-side mirror of the broker's `availablePermits` for this consumer.
        permit_balance: u32,
        /// How long the silence had lasted when the watchdog fired. At least
        /// `consumer_stall_timeout`; longer when the tick that noticed it ran late.
        stalled_for: std::time::Duration,
    },

    /// Broker requested the producer or consumer to migrate to a different broker URL.
    TopicMigrated {
        /// Producer handle if the resource type was `Producer`.
        producer: Option<ProducerHandle>,
        /// Consumer handle if the resource type was `Consumer`.
        consumer: Option<ConsumerHandle>,
        /// New plaintext broker service URL.
        broker_service_url: Option<String>,
        /// New TLS broker service URL.
        broker_service_url_tls: Option<String>,
    },

    /// The broker advertised a redirect URL (PIP-188 `TopicMigrated`,
    /// `CommandLookupTopicResponse` proxy URL, `CommandCloseProducer` /
    /// `CommandCloseConsumer` reassignment URL, ...) that the configured
    /// [`RedirectUrlAllowList`](crate::conn::RedirectUrlAllowList) rejected.
    ///
    /// The runtime engines surface this event **instead of** honouring the
    /// URL — no `CommandConnect` is sent to the rejected host under the
    /// original [`AuthProvider`](crate::auth::AuthProvider). Defence in
    /// depth: a compromised broker (or a MITM downstream of TLS
    /// termination) cannot harvest the reused credentials by advertising
    /// an attacker-controlled URL.
    ///
    /// `urls` carries the rejected URL list (plain + TLS variants, in
    /// that order, both `Option<String>`) so operators can audit the
    /// trigger. The runtime keeps using its original URL.
    RedirectUrlRejected {
        /// Where the rejected URL came from on the wire (e.g.
        /// `"CommandTopicMigrated"`,
        /// `"CommandLookupTopicResponse"`).
        source: &'static str,
        /// The rejected plaintext URL (if the broker advertised one).
        broker_service_url: Option<String>,
        /// The rejected TLS URL (if the broker advertised one).
        broker_service_url_tls: Option<String>,
    },

    /// The broker asked us to close a producer (e.g. fenced).
    ///
    /// Surfaced ONLY while that producer's open is still in flight (issue #451,
    /// [ADR-0106](../../specs/adr/0106-reattach-broker-closed-producer-in-place.md)):
    /// the parked open waiter — `EventWaitFut` on tokio, `ProducerReadyFut` on
    /// moonpool — is the one reader in the tree, and it owns that open's outcome.
    /// An ESTABLISHED producer is re-attached in place on the same socket
    /// instead, transparently to the runtime, and a closed or unknown handle
    /// pushes nothing at all.
    ProducerClosedByBroker {
        /// The producer that was closed.
        handle: ProducerHandle,
        /// Optional re-target URL hinted by the broker.
        assigned_broker_service_url: Option<String>,
    },

    /// The broker asked us to close a consumer.
    ConsumerClosedByBroker {
        /// The consumer that was closed.
        handle: ConsumerHandle,
        /// Optional re-target URL hinted by the broker.
        assigned_broker_service_url: Option<String>,
    },

    /// A CRC32C checksum mismatch was detected on an inbound payload frame.
    ///
    /// Per [GUIDELINES.md] §"Protocol-correctness invariants", the frame is dropped (never
    /// delivered) and the event is surfaced for diagnostics.
    ChecksumMismatch {
        /// Computed CRC32C.
        computed: u32,
        /// Expected CRC32C from the wire.
        expected: u32,
    },

    /// The connection is closing (locally initiated or peer-triggered).
    Closed {
        /// Optional close reason for diagnostics.
        reason: Option<String>,
    },

    /// A Transaction Coordinator round-trip completed.
    ///
    /// Carries the outcome for one of: `new_txn`, `add_partition_to_txn`,
    /// `add_subscription_to_txn`, `end_txn`.
    TxnResponse {
        /// Request id correlating the response to the originating request.
        request_id: RequestId,
        /// The transactional outcome.
        outcome: TxnRoundTrip,
    },

    /// Response to a `CommandGetSchema` request (PIP-87 broker-side schema lookup).
    ///
    /// Emitted after the runtime calls
    /// [`Connection::get_schema`](crate::Connection::get_schema) and the broker replies. The
    /// payload is a [`GetSchemaResult`] — `Ok` carries the registry-resolved [`pb::Schema`] and
    /// schema version, `Err` carries the broker's `ServerError` code and message.
    GetSchemaResponse {
        /// Request id correlating the response to the originating `CommandGetSchema`.
        request_id: RequestId,
        /// The schema-registry round-trip outcome.
        result: GetSchemaResult,
    },

    /// The connection-level anti-thrash detector (ADR-0028) has engaged. The
    /// supervisor must sleep until `until` before its next
    /// `Transport::connect`, even if its per-handle backoff would have
    /// retried sooner. Emitted exactly once on each `Normal → Cooldown`
    /// transition by
    /// [`Connection::record_reattach_outcome`](crate::Connection::record_reattach_outcome).
    AntiThrashCooldown {
        /// Absolute `Instant` the cooldown expires. Compare to the engine's
        /// `Instant::now()` to compute the remaining sleep.
        until: std::time::Instant,
    },

    /// The connection-level anti-thrash cooldown (ADR-0028) has lifted —
    /// either because the supervisor slept past `until` and explicitly
    /// cleared it via
    /// [`Connection::anti_thrash_state_mut`](crate::Connection::anti_thrash_state_mut),
    /// or because the broker stabilised and the driver called
    /// [`Connection::record_first_op_success`](crate::Connection::record_first_op_success).
    AntiThrashCleared,

    /// **Experimental** (PIP-460, ADR-0093). A `CommandScalableTopicLookup`
    /// resolved: the session's first `CommandScalableTopicUpdate` landed,
    /// carrying the topic's initial segment layout.
    ///
    /// Upstream folds lookup and watch-subscribe into one command, so the same
    /// session keeps delivering [`Self::SegmentDagUpdated`] afterwards — the
    /// runtime does not open a second session against the controller.
    #[cfg(feature = "scalable-topics")]
    ScalableTopicLookupResolved {
        /// Client-allocated session id of the originating lookup.
        session_id: u64,
        /// Canonical `topic://...` identity the broker resolved the request to.
        resolved_topic_name: Option<String>,
        /// Controller broker serving this topic's layout, when advertised.
        controller_broker_url: Option<String>,
        /// TLS controller broker serving this topic's layout, when advertised.
        controller_broker_url_tls: Option<String>,
        /// Complete validated initial DAG snapshot.
        snapshot: crate::dag_watch::DagSnapshot,
    },

    /// **Experimental** (PIP-460, ADR-0093). An open session applied a
    /// subsequent `CommandScalableTopicUpdate`. Carries the [`crate::DagDelta`]
    /// so the runtime can reconcile its per-segment consumers.
    #[cfg(feature = "scalable-topics")]
    SegmentDagUpdated {
        /// Session id the update belongs to.
        session_id: u64,
        /// The applied delta (epoch, added / removed, derived split / merge).
        delta: crate::dag_watch::DagDelta,
        /// Complete validated replacement DAG snapshot.
        snapshot: crate::dag_watch::DagSnapshot,
    },

    /// **Experimental** (PIP-460, ADR-0093). The segment DAG changed
    /// (split / merge / removal) while a `StreamConsumer` was actively
    /// consuming. This is the "drop-on-change" guarantee — the
    /// runtime closes all per-segment v4 consumers and the caller must
    /// re-resolve + re-subscribe. No transparent failover.
    #[cfg(feature = "scalable-topics")]
    DagChangedDuringConsume {
        /// Session id whose DAG changed.
        session_id: u64,
        /// Why the DAG changed (split / merge / removal).
        reason: crate::dag_watch::DagChangeReason,
    },

    /// **Experimental** (PIP-460, ADR-0093). A scalable consumer's registration
    /// with the controller leader resolved, carrying its initial share of the
    /// topic's segments.
    #[cfg(feature = "scalable-topics")]
    ScalableConsumerAssigned {
        /// Consumer id that registered.
        consumer_id: u64,
        /// Local controller-connection incarnation carrying the baseline.
        incarnation: crate::scalable_consumer::ControllerIncarnation,
        /// The `segment://` topics this consumer owns.
        assignment: crate::scalable_consumer::ConsumerAssignment,
    },

    /// **Experimental** (PIP-460, ADR-0093). The controller leader rebalanced a
    /// registered consumer's share. The consumer attaches to
    /// [`delta.gained`](crate::scalable_consumer::AssignmentDelta::gained) and
    /// detaches from
    /// [`delta.lost`](crate::scalable_consumer::AssignmentDelta::lost).
    #[cfg(feature = "scalable-topics")]
    ScalableAssignmentChanged {
        /// Consumer id whose share changed.
        consumer_id: u64,
        /// Local controller-connection incarnation carrying the update.
        incarnation: crate::scalable_consumer::ControllerIncarnation,
        /// Complete authoritative assignment after applying the update.
        assignment: crate::scalable_consumer::ConsumerAssignment,
        /// What to attach to and detach from.
        delta: crate::scalable_consumer::AssignmentDelta,
    },

    /// **Experimental** (PIP-460, ADR-0093). A scalable consumer's registration
    /// was rejected by the broker; the session is dropped.
    #[cfg(feature = "scalable-topics")]
    ScalableConsumerRejected {
        /// Consumer id whose registration failed.
        consumer_id: u64,
        /// Local controller-connection incarnation carrying the rejection.
        incarnation: crate::scalable_consumer::ControllerIncarnation,
        /// Why the broker rejected it.
        reason: String,
    },

    /// **Experimental** (PIP-460, ADR-0093). A namespace-level scalable-topics
    /// watch delivered a snapshot or an incremental membership change.
    #[cfg(feature = "scalable-topics")]
    ScalableTopicsChanged {
        /// Watch id the update belongs to.
        watch_id: u64,
        /// The snapshot or diff the broker sent.
        change: crate::scalable_consumer::TopicsChange,
    },

    /// **Experimental** (PIP-460, ADR-0093). A namespace-level scalable-topics
    /// watch ended — closed by the client, or dropped on a broker rejection.
    #[cfg(feature = "scalable-topics")]
    ScalableTopicsWatchClosed {
        /// Watch id that closed.
        watch_id: u64,
        /// Optional close reason.
        reason: Option<String>,
    },

    /// **Experimental** (PIP-460 / PIP-473, ADR-0093). The metadata-driven
    /// transaction-coordinator assignment set changed.
    #[cfg(feature = "scalable-topics")]
    TcAssignmentsChanged {
        /// Watch id the update belongs to.
        watch_id: u64,
        /// Number of transaction-coordinator partitions in the cluster.
        parallelism: u32,
        /// Which broker serves each coordinator.
        assignments: Vec<crate::TcAssignment>,
    },

    /// **Experimental** (PIP-460 / PIP-473, ADR-0093). A transaction-coordinator
    /// discovery watch ended.
    #[cfg(feature = "scalable-topics")]
    TcAssignmentsWatchClosed {
        /// Watch id that closed.
        watch_id: u64,
        /// Optional close reason.
        reason: Option<String>,
    },

    /// **Experimental** (PIP-460, ADR-0093). A scalable-topic session ended —
    /// closed by the client, or dropped because the broker rejected an update.
    /// This surfaces it for the caller to decide (no automatic re-lookup —
    /// controller-election awareness is future work per ADR-0093).
    #[cfg(feature = "scalable-topics")]
    DagWatchClosed {
        /// Session id that closed.
        session_id: u64,
        /// Optional close reason for diagnostics.
        reason: Option<String>,
    },
}

/// Outcome of a `CommandLookupTopic` round-trip.
#[derive(Debug, Clone)]
pub enum LookupOutcome {
    /// Topic resolved to the given broker URL.
    Connect {
        /// Plaintext broker service URL.
        broker_service_url: Option<String>,
        /// TLS broker service URL.
        broker_service_url_tls: Option<String>,
        /// Whether to honour `proxy_through_service_url`.
        proxy_through_service_url: bool,
    },
    /// Broker redirected the lookup to a different broker. This is a
    /// **driveable** terminal outcome: the sans-io core does **not** chase
    /// the redirect itself (that would require dialing a socket, forbidden in
    /// `magnetar-proto` per ADR-0004). Instead it surfaces the redirect
    /// target and the remaining hop budget to the engine, which dials the
    /// target broker (reusing its per-broker connection pool) and re-issues
    /// the lookup **there** via
    /// [`crate::Connection::lookup_redirect`](crate::Connection::lookup_redirect).
    /// This mirrors Java `BinaryProtoLookupService#findBroker`, which
    /// recurses on `client.getCnxPool().getConnection(redirectAddress)`
    /// (`BinaryProtoLookupService.java:182`, `:207`).
    ///
    /// `hops_remaining` is the budget left **after** this hop is accounted
    /// for; the engine threads it back into
    /// [`crate::Connection::lookup_redirect`] so the
    /// [`crate::lookup::MAX_LOOKUP_REDIRECTS`] cap is enforced end-to-end.
    /// The proto layer applies a floor check on re-entry
    /// ([`crate::Connection::lookup_redirect`] clamps to the cap and the
    /// translate layer short-circuits to [`Self::Failed`] at zero), so a
    /// buggy engine cannot re-open the redirect-loop DoS.
    Redirected {
        /// Plaintext broker URL to dial and re-issue the lookup against.
        broker_service_url: Option<String>,
        /// TLS broker URL to dial and re-issue the lookup against.
        broker_service_url_tls: Option<String>,
        /// Whether the re-issued lookup on the redirect target must be
        /// marked `authoritative` (Java parity — a redirect defaults the
        /// next round-trip to authoritative to bound the chain).
        authoritative: bool,
        /// Redirect hops left **after** this one. Threaded back into
        /// [`crate::Connection::lookup_redirect`] on the redirect target so
        /// the [`crate::lookup::MAX_LOOKUP_REDIRECTS`] cap holds across the
        /// engine-driven dial loop. `0` means the next redirect must fail
        /// the chain.
        hops_remaining: u8,
    },
    /// Lookup failed.
    Failed {
        /// Pulsar wire-protocol `ServerError`.
        code: i32,
        /// Broker-supplied error string.
        message: String,
    },
}

/// A message delivered to a consumer (after batch explosion and chunk reassembly).
#[derive(Debug, Clone)]
pub struct IncomingMessage {
    /// Broker-assigned message id (with `batch_index` filled for batched messages).
    pub message_id: MessageId,
    /// Decoded metadata for the *batch* (the producer's metadata, not the
    /// single's). Wrapped in [`std::sync::Arc`] so the batched-delivery loop in
    /// `ConsumerState::deliver` can hand every sub-message a refcount of
    /// the same parsed metadata instead of `clone()`-ing it N times per
    /// batch (a 100-message batch was 100 metadata deep-clones; with the
    /// `Arc` it is 100 refcount bumps).
    ///
    /// A member of a compressed batch carries `compression = None` (ADR-0112):
    /// `deliver` decoded the batch before splitting it, so the member's payload
    /// is already plaintext and no engine decompresses it again. The
    /// producer's `uncompressed_size` stamp is left as it arrived.
    pub metadata: std::sync::Arc<pb::MessageMetadata>,
    /// Optional single-message metadata if the message was part of a batch.
    pub single_metadata: Option<pb::SingleMessageMetadata>,
    /// The payload bytes. A batch member is surfaced already decompressed — the state machine
    /// decodes a compressed batched entry before it splits it (ADR-0112). An unbatched message
    /// is surfaced as it arrived, and the engine decrypts and then decompresses it after the
    /// pop (PIP-4 puts the compressed bytes inside the encryption envelope).
    pub payload: Bytes,
    /// Broker-supplied redelivery count.
    pub redelivery_count: u32,
    /// Optional broker-entry metadata (PIP-90). Refcounted for the same
    /// batched-delivery-loop reason as `metadata`.
    pub broker_entry_metadata: Option<std::sync::Arc<pb::BrokerEntryMetadata>>,
    /// Engine-injected instant at which the consumer state machine first saw this message —
    /// the `now` handed to `ConsumerState::deliver` when it queued the message, never a
    /// host-clock read (ADR-0011). The consumer feeds `receive_latency_hist` with
    /// `pop_message`-time `now - arrived_at`, both ends injected (ADR-0086), mirroring Java
    /// `ConsumerStatsRecorder` p50/p99/max. Under the moonpool engine both instants come from
    /// the virtual clock, so the resulting sample reproduces bit-for-bit for a given seed.
    pub arrived_at: std::time::Instant,
}

/// One broker entry deferred to the scalable aggregate before payload
/// transformation, chunk reassembly, or batch expansion.
///
/// This sidecar deliberately keeps the complete ordinary protobuf id without
/// adding scalable-only fields to [`IncomingMessage`].
#[cfg(feature = "scalable-topics")]
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct DeferredIncomingMessage {
    /// Raw broker entry represented with the existing message container.
    pub message: IncomingMessage,
    /// Complete broker-authored ordinary id, including chunk and ack fields.
    pub message_id_data: pb::MessageIdData,
    /// Broker-authored partial-batch delivery mask from `CommandMessage`.
    /// This field is distinct from `MessageIdData.ack_set` on the wire.
    pub ack_set: Vec<i64>,
    /// Broker dispatch permits consumed by this entry. Batches consume one
    /// permit per delivered logical member even though they share one frame.
    pub dispatch_permits: u32,
}

impl IncomingMessage {
    /// The member's own partition key when this message is a batch member, else the envelope's.
    ///
    /// A batch member without a key has none (Java `MessageImpl.init` clears it): the
    /// envelope's key is the batch's FIRST member's (`Commands.initBatchMessageMetadata`), so it
    /// must not leak into a keyless member.
    #[must_use]
    pub fn effective_partition_key(&self) -> Option<&str> {
        match self.single_metadata.as_ref() {
            Some(single) => single.partition_key.as_deref(),
            None => self.metadata.partition_key.as_deref(),
        }
    }

    /// The member's own properties when this message is a batch member, else the envelope's.
    /// The envelope's properties belong to the batch, not to the member.
    #[must_use]
    pub fn effective_properties(&self) -> &[pb::KeyValue] {
        match self.single_metadata.as_ref() {
            Some(single) => &single.properties,
            None => &self.metadata.properties,
        }
    }

    /// The batch envelope [`Self::metadata`] with a batch member's own values laid over it, so
    /// every accessor reading it sees the member (Java `MessageImpl` semantics).
    ///
    /// For a batch member, [`Self::single_metadata`] holds the member's own values while
    /// [`Self::metadata`] is the envelope shared by every member. The member's `properties`, key
    /// and ordering key replace the envelope's outright: a Java envelope carries the batch's
    /// FIRST member's key and ordering key (`Commands.initBatchMessageMetadata`), and Java's
    /// `MessageImpl.init` clears both on a member that has none. Only the event time falls back to
    /// the envelope. An unbatched message returns the envelope unchanged.
    #[must_use]
    pub fn effective_metadata(&self) -> pb::MessageMetadata {
        let mut out = self.metadata.as_ref().clone();
        if let Some(single) = self.single_metadata.as_ref() {
            out.partition_key.clone_from(&single.partition_key);
            out.partition_key_b64_encoded = single
                .partition_key
                .as_ref()
                .and(single.partition_key_b64_encoded);
            out.ordering_key.clone_from(&single.ordering_key);
            if single.event_time.is_some() {
                out.event_time = single.event_time;
            }
            out.properties.clone_from(&single.properties);
        }
        out
    }

    /// The producer-side metadata a republish of this message (dead-letter or retry-letter
    /// topic) should start from: partition key, ordering key, event time and properties, as in
    /// [`Self::effective_metadata`]. Nothing else of the envelope (producer name, sequence id,
    /// batch size, ...) is carried over.
    #[must_use]
    pub fn republish_metadata(&self) -> pb::MessageMetadata {
        let effective = self.effective_metadata();
        pb::MessageMetadata {
            partition_key: effective.partition_key,
            partition_key_b64_encoded: effective.partition_key_b64_encoded,
            ordering_key: effective.ordering_key,
            event_time: effective.event_time,
            properties: effective.properties,
            ..pb::MessageMetadata::default()
        }
    }

    /// Conservative retained-byte charge for aggregate receive accounting.
    /// Dynamic protobuf content is charged by canonical encoded length and
    /// fixed Rust handles are covered by the enclosing struct size.
    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        core::mem::size_of::<Self>()
            .saturating_add(self.payload.len())
            .saturating_add(prost::Message::encoded_len(self.metadata.as_ref()))
            .saturating_add(
                self.single_metadata
                    .as_ref()
                    .map_or(0, prost::Message::encoded_len),
            )
            .saturating_add(
                self.broker_entry_metadata
                    .as_deref()
                    .map_or(0, prost::Message::encoded_len),
            )
    }
}

#[cfg(test)]
mod republish_metadata_tests {
    use super::*;

    fn kv(key: &str, value: &str) -> pb::KeyValue {
        pb::KeyValue {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    fn message(
        envelope: pb::MessageMetadata,
        single: Option<pb::SingleMessageMetadata>,
    ) -> IncomingMessage {
        IncomingMessage {
            message_id: MessageId {
                ledger_id: 1,
                entry_id: 2,
                partition: -1,
                batch_index: -1,
                batch_size: -1,
            },
            metadata: std::sync::Arc::new(envelope),
            single_metadata: single,
            payload: Bytes::new(),
            redelivery_count: 0,
            broker_entry_metadata: None,
            arrived_at: std::time::Instant::now(),
        }
    }

    fn envelope() -> pb::MessageMetadata {
        pb::MessageMetadata {
            partition_key: Some("envelope-key".to_owned()),
            ordering_key: Some(Bytes::from_static(b"envelope-order")),
            event_time: Some(10),
            properties: vec![kv("custom", "envelope")],
            ..Default::default()
        }
    }

    #[test]
    fn unbatched_message_keeps_envelope_metadata() {
        let out = message(envelope(), None).republish_metadata();
        assert_eq!(out.partition_key.as_deref(), Some("envelope-key"));
        assert_eq!(out.ordering_key.as_deref(), Some(&b"envelope-order"[..]));
        assert_eq!(out.event_time, Some(10));
        assert_eq!(out.properties, vec![kv("custom", "envelope")]);
    }

    #[test]
    fn batch_member_metadata_wins_over_the_envelope() {
        let single = pb::SingleMessageMetadata {
            partition_key: Some("member-key".to_owned()),
            partition_key_b64_encoded: Some(true),
            ordering_key: Some(Bytes::from_static(b"member-order")),
            event_time: Some(20),
            properties: vec![kv("traceparent", "member")],
            ..Default::default()
        };
        let out = message(envelope(), Some(single)).republish_metadata();
        assert_eq!(out.partition_key.as_deref(), Some("member-key"));
        assert_eq!(out.partition_key_b64_encoded, Some(true));
        assert_eq!(out.ordering_key.as_deref(), Some(&b"member-order"[..]));
        assert_eq!(out.event_time, Some(20));
        assert_eq!(out.properties, vec![kv("traceparent", "member")]);
    }

    #[test]
    fn batch_member_without_own_keys_has_none_but_inherits_the_event_time() {
        let single = pb::SingleMessageMetadata::default();
        let out = message(envelope(), Some(single)).republish_metadata();
        assert_eq!(
            out.partition_key, None,
            "the envelope key is the first member's"
        );
        assert_eq!(
            out.ordering_key, None,
            "the envelope ordering key is the first member's"
        );
        assert_eq!(out.partition_key_b64_encoded, None);
        assert_eq!(out.event_time, Some(10));
        assert!(
            out.properties.is_empty(),
            "envelope properties are not the member's"
        );
    }

    #[test]
    fn effective_accessors_see_the_member_not_the_envelope() {
        let keyed = pb::SingleMessageMetadata {
            partition_key: Some("member-key".to_owned()),
            properties: vec![kv("traceparent", "member")],
            ..Default::default()
        };
        let keyed = message(envelope(), Some(keyed));
        assert_eq!(keyed.effective_partition_key(), Some("member-key"));
        assert_eq!(keyed.effective_properties(), &[kv("traceparent", "member")]);

        let keyless = message(envelope(), Some(pb::SingleMessageMetadata::default()));
        assert_eq!(keyless.effective_partition_key(), None);
        assert_eq!(keyless.effective_properties(), &[]);

        let unbatched = message(envelope(), None);
        assert_eq!(unbatched.effective_partition_key(), Some("envelope-key"));
        assert_eq!(
            unbatched.effective_properties(),
            &[kv("custom", "envelope")]
        );
    }

    #[test]
    fn effective_metadata_overlays_the_member_and_keeps_the_rest_of_the_envelope() {
        let mut env = envelope();
        env.producer_name = "producer".to_owned();
        env.num_messages_in_batch = Some(2);
        let single = pb::SingleMessageMetadata {
            partition_key: Some("member-key".to_owned()),
            event_time: Some(20),
            properties: vec![kv("traceparent", "member")],
            ..Default::default()
        };
        let out = message(env, Some(single)).effective_metadata();
        assert_eq!(out.partition_key.as_deref(), Some("member-key"));
        assert_eq!(out.ordering_key, None, "the member has no ordering key");
        assert_eq!(out.event_time, Some(20));
        assert_eq!(out.properties, vec![kv("traceparent", "member")]);
        assert_eq!(out.producer_name, "producer");
        assert_eq!(out.num_messages_in_batch, Some(2));
    }
}

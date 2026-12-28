// SPDX-License-Identifier: Apache-2.0

//! Sans-io Apache Pulsar wire protocol — Rust implementation.
//!
//! `magnetar-proto` is the protocol heart of the magnetar workspace. It contains the wire codec
//! (framing + CRC32C + protobuf), the connection state machine, per-producer / per-consumer state
//! machines, lookup, topic-list watcher, acknowledgement trackers, and backoff. The crate has
//! **zero I/O dependencies** and **zero channels** — see [`GUIDELINES.md`] for the rationale and
//! the `Arc<Mutex<…>> + Notify + Waker-slab` pattern that engines (`magnetar-runtime-tokio`,
//! `magnetar-runtime-moonpool`) use to drive it. The architectural choice is recorded as
//! [ADR-0003] (no channels) + [ADR-0004] (sans-io split) + [ADR-0011] (clock injection).
//!
//! # API shape
//!
//! [`Connection`] follows the `quinn-proto` sans-io shape: feed bytes in via
//! [`Connection::handle_bytes`], pull bytes out via [`Connection::poll_transmit`], observe events
//! via [`Connection::poll_event`], drive timers via [`Connection::poll_timeout`] and
//! [`Connection::handle_timeout`]. A typed-handle façade ([`Connection::create_producer`],
//! [`Connection::subscribe`], [`Connection::send`], [`Connection::ack`], …) lets callers operate
//! the protocol without touching raw [`pb::BaseCommand`] frames.
//!
//! [`GUIDELINES.md`]: https://github.com/CleverCloud/magnetar/blob/main/GUIDELINES.md
//! [ADR-0003]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0003-no-channels-rule.md
//! [ADR-0004]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0004-sans-io-protocol-core.md
//! [ADR-0011]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0011-clock-injection-sans-io.md

#![warn(unreachable_pub)]
#![forbid(unsafe_code)]
// Connection / producer / consumer dispatch loops are long by nature; the cosmetic lints below
// are silenced so real bugs surface instead. `dead_code` is intentionally NOT allowed
// crate-wide — scope any unavoidable dead surface to the offending item with
// `#[allow(dead_code)] // reason:` so future drift gets caught by the workspace lint.
#![allow(
    clippy::too_many_lines,
    clippy::match_same_arms,
    clippy::large_enum_variant,
    clippy::should_implement_trait,
    clippy::redundant_closure,
    clippy::needless_pass_by_value,
    clippy::manual_let_else,
    clippy::needless_continue,
    clippy::similar_names,
    clippy::if_same_then_else,
    clippy::items_after_statements,
    clippy::redundant_pattern_matching,
    clippy::single_match_else,
    clippy::implicit_hasher,
    clippy::needless_collect,
    clippy::unnecessary_wraps,
    clippy::option_if_let_else,
    clippy::unused_self,
    clippy::map_unwrap_or,
    clippy::clone_on_copy,
    clippy::doc_markdown,
    clippy::needless_borrow,
    clippy::cast_lossless,
    clippy::default_trait_access,
    clippy::derive_partial_eq_without_eq,
    clippy::missing_const_for_fn,
    clippy::field_reassign_with_default,
    clippy::assigning_clones,
    clippy::match_wildcard_for_single_variants
)]

/// Pulsar wire-protocol version this driver advertises in
/// `CommandConnect.protocol_version`. Currently `21` — the level
/// negotiated by Pulsar 4.x brokers; covers PIP-188 `TOPIC_MIGRATED`,
/// PIP-145 `CommandWatchTopicList`, the PIP-31 transactional family,
/// and the rest of the baseline parity surface.
///
/// Exposed so the CLI banner (`magnetarctl --version`) and any external
/// tooling read the same number the wire driver sends, removing the
/// drift risk of two parallel literals.
pub const SUPPORTED_PROTOCOL_VERSION: i32 = 21;

pub mod anti_thrash;
pub mod auth;
pub mod backoff;
pub mod buggify;
pub mod cluster_failover;
pub mod compress;
pub mod conn;
pub(crate) mod conn_types;
pub mod consumer;
pub mod crypto;
/// PIP-460 segment-DAG-watch session state machine (experimental, ADR-0093).
#[cfg(feature = "scalable-topics")]
pub mod dag_watch;
pub mod error;
pub mod event;
pub mod frame;
pub mod handle_ids;
pub mod handle_state;
pub mod health_probe;
pub(crate) mod log_fields;
pub mod lookup;
pub mod markers;
pub mod memory_limit;
pub mod operation_retry;
pub mod producer;
pub mod receiver_queue;
pub(crate) mod resume;
/// PIP-460 scalable-consumer registration + namespace-watch state machines
/// (experimental, ADR-0093).
#[cfg(feature = "scalable-topics")]
pub mod scalable_consumer;
pub mod schema;
pub mod service_url;
/// Pure aggregate PIP-460 child lifecycle, budget, transaction, and delivery
/// authority model.
#[cfg(feature = "scalable-topics")]
pub mod stream_consumer;
/// Canonical Magnetar-owned scalable stream position values (`MSTR` v1).
#[cfg(feature = "scalable-topics")]
pub mod stream_position;
pub mod supervisor;
pub mod time;
pub mod topic_watcher;
pub mod trackers;
pub mod transmit;
pub mod txn;
pub mod types;

/// Protobuf-generated Pulsar wire types.
///
/// Regenerate via `cargo run -p xtask -- codegen`. The contents of this module are committed to
/// the repository so consumers do not need `protoc` available at build time.
#[allow(
    clippy::all,
    clippy::pedantic,
    unreachable_pub,
    missing_debug_implementations
)]
pub mod pb {
    include!("pb/pulsar.proto.rs");
}

pub use crate::anti_thrash::{
    AntiThrashDisposition, AntiThrashState, AntiThrashThreshold, AttachOutcome, ReAttachHandle,
    ReAttachOutcomeKind,
};
pub use crate::auth::{
    AuthChallengeState, AuthError, AuthProvider, TlsAuth, TokenAuth, TokenSupplier,
};
pub use crate::backoff::Backoff;
pub use crate::buggify::Buggify;
#[cfg(feature = "buggify")]
pub use crate::buggify::{BuggifyFilter, BuggifyRng};
pub use crate::cluster_failover::ControlledClusterFailover;
pub use crate::conn::{
    AckRequest, Connection, ConnectionConfig, ConsumerTransfer, CreateProducerRequest,
    CryptoFailureAction, HandshakeState, KeySharedConfig, MAX_TRANSIENT_OPEN_RETRIES,
    MemoryLimitPolicy, OpOutcome, PendingOpKey, ProducerTransfer, ReattachDecision,
    ReattachFailureSource, ReattachTarget, RedirectUrlAllowList, SeekTarget, SubscribeRequest,
};
pub use crate::consumer::{ConsumerIdentity, ConsumerSlot, ConsumerStats, ShadowTopicMetadata};
pub use crate::crypto::{EncryptError, MessageDecryptor, MessageEncryptor};
#[cfg(feature = "scalable-topics")]
pub use crate::dag_watch::{
    AttachmentError, DagChangeReason, DagDelta, DagError, DagLimits, DagSnapshot,
    DagValidationError, DagWatchSession, MergeEvent, OrderingEligibility, OrderingError,
    OrderingMode, ScalableTopicError, SplitEvent,
};
pub use crate::error::{
    ConsumerError, ProducerError, ProtocolError, TerminalFailure, TerminalFailureKind,
};
#[cfg(feature = "scalable-topics")]
#[doc(hidden)]
pub use crate::event::DeferredIncomingMessage;
pub use crate::event::{
    ConnectionEvent, DriverRetry, GetSchemaResult, IncomingMessage, LookupOutcome,
};
pub use crate::frame::{
    DECOMPRESSION_VALIDATION_SLACK, Frame, FrameError, MAGIC_BROKER_ENTRY_METADATA, MAGIC_CRC32C,
    MAX_FRAME_SIZE, Payload, ZSTD_MIN_WINDOW_SIZE, decode_one, encode_command, encode_payload,
};
pub use crate::handle_ids::HandleIdAllocator;
pub use crate::handle_state::HandleState;
pub use crate::health_probe::{
    BrokerEndpointScheme, HealthProbe, broker_authority, broker_endpoint_scheme, probe_authority,
};
pub use crate::markers::{
    ClusterMessageId, MarkerDecodeError, MarkersMessageIdData, ReplicatedSubscriptionMarker,
    ReplicatedSubscriptionMarkerDetails, ReplicatedSubscriptionMarkerKind,
    decode_replicated_subscription_marker,
};
pub use crate::memory_limit::{
    MemoryLimitController, MemoryLimitExceeded, MemoryReservation, MemoryWaiterId,
};
pub use crate::operation_retry::{
    OperationKind, OperationRetryConfig, established_reattach_is_terminal,
    is_retryable_broker_error, is_segment_topic,
};
pub use crate::producer::{ProducerIdentity, ProducerSlot, ProducerStats};
pub use crate::receiver_queue::{
    Auto, DEFAULT_RECEIVER_QUEUE_SIZE, Fixed, FlowStats, ReceiverQueuePolicy, default_policy, fixed,
};
#[cfg(feature = "scalable-topics")]
pub use crate::scalable_consumer::{
    AssignedSegment, AssignmentDelta, AssignmentError, AssignmentReplay, ConsumerAssignment,
    ControllerIncarnation, MAX_BUFFERED_ASSIGNMENT_UPDATES, ScalableConsumerSession,
    ScalableConsumerType, ScalableTopicsWatch, SegmentSource, SegmentTopicError, TopicsChange,
    TopicsWatchError, canonical_segment_topic,
};
pub use crate::service_url::{
    ServiceUrlProvider, StaticServiceUrlProvider, static_service_url_provider,
};
#[cfg(feature = "scalable-topics")]
pub use crate::stream_consumer::{
    AcknowledgementAuthority, AcknowledgementComponent, AcknowledgementTransition,
    AggregateGeneration, AggregatePhase, AggregateTransaction, AggregateTransactionError,
    AggregateTransactionState, ArrivalFailureDisposition, ArrivalTransition,
    BatchArrivalTransition, BudgetError, BudgetReservationId, BudgetReservationOwner, BudgetUse,
    CONTROL_PLANE_CLEANUP_RESERVE, ChildGeneration, ChunkAssemblyTransition, ConsumerInstanceId,
    DEFAULT_IDLE_PERMIT_RECLAIM, DELIVERY_AUTHORITY_OVERHEAD, DeliveryEpoch, DeliveryToken,
    DequeueSequence, FlowBlock, FlowPurpose, MAX_PENDING_CHUNK_CHAINS, MIN_IDLE_PERMIT_RECLAIM,
    MIN_RETAINED_MESSAGE_RESERVATION, POSITION_COMPONENT_NODE_OVERHEAD, ReceiverBudget,
    ReceiverBudgetState, SegmentPhase, StreamCompleteEntry, StreamConsumerAction,
    StreamConsumerModel, StreamConsumerModelError, StreamConsumerStatusSnapshot,
    StreamEntryAcceptance, StreamEntryTransition, StreamQueuedMessage, StreamReceiveState,
    TransactionAcknowledgementAuthority, TransactionAcknowledgementOutcome,
    TransactionAcknowledgementTransition, TransactionDecision, TransactionOperationId,
};
#[cfg(feature = "scalable-topics")]
pub use crate::stream_position::{
    MAX_ORDINARY_MESSAGE_ID_SIZE, MAX_POSITION_COMPONENTS, MAX_POSITION_TOPIC_SIZE,
    MAX_STREAM_POSITION_SIZE, PositionVector, StreamMessageId, StreamPositionError,
};
pub use crate::supervisor::SupervisorConfig;
pub use crate::transmit::{Transmit, TransmitOwned};
pub use crate::txn::{TransactionMetadata, TxnAction, TxnClient, TxnError, TxnId, TxnState};
pub use crate::types::{ConsumerHandle, MessageId, ProducerHandle, RequestId, SequenceId};
#[cfg(feature = "scalable-topics")]
pub use crate::types::{
    KeyRange, KeyRangeError, MAX_HASH, MIN_HASH, SegmentDescriptor, SegmentDescriptorError,
    SegmentId, SegmentState, TcAssignment,
};

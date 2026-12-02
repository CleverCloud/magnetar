// SPDX-License-Identifier: Apache-2.0

//! Sans-io error types.
//!
//! Every state-machine API returns a `Result` whose error is one of these variants. The error
//! types are deliberately public so callers (the runtime engines and the high-level `magnetar`
//! façade) can match on them when surfacing diagnostics to the user.
//!
//! The naming and granularity mirrors `org.apache.pulsar.client.api.PulsarClientException` so
//! library users coming from the Java client can map errors 1-for-1.

use crate::frame::FrameError;

/// Errors that the [`Connection`](crate::Connection) state machine can surface.
#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    /// Frame decoding failed.
    #[error("frame error: {0}")]
    Frame(#[from] FrameError),

    /// The remote sent a `BaseCommand` whose `type` did not match any populated oneof field.
    #[error("unsupported command type: {0}")]
    UnsupportedCommand(i32),

    /// The remote sent a command that violates the local state machine invariants
    /// (e.g. a `SendReceipt` referencing an unknown producer).
    #[error("protocol invariant violated: {0}")]
    InvariantViolation(&'static str),

    /// The handshake was attempted while the connection was not in a state that supports it.
    #[error("handshake error: {0}")]
    Handshake(&'static str),

    /// The peer signalled a fatal error via `CommandError` or `CommandSendError`.
    #[error("server error {code}: {message}")]
    Server {
        /// Pulsar wire-protocol `ServerError` code (raw i32 — translate via
        /// `pb::ServerError::try_from`).
        code: i32,
        /// Human-readable broker message.
        message: String,
    },
}

/// Errors specific to producer-side operations.
#[derive(Debug, thiserror::Error)]
pub enum ProducerError {
    /// Message is too large for the configured max-message-size and chunking is disabled.
    #[error("message is too large ({size} bytes > {max_message_size}) and chunking is disabled")]
    MessageTooLarge {
        /// Payload size that exceeded the limit.
        size: usize,
        /// Configured `maxMessageSize` from `CommandConnected`.
        max_message_size: usize,
    },

    /// The producer is closing or closed; subsequent sends are rejected.
    #[error("producer is closed")]
    Closed,

    /// The publish was rejected by the broker via `CommandSendError`.
    #[error("send rejected by broker: {0}")]
    SendRejected(String),
}

/// Errors specific to consumer-side operations.
#[derive(Debug, thiserror::Error)]
pub enum ConsumerError {
    /// The consumer is closing or closed; subsequent operations are rejected.
    #[error("consumer is closed")]
    Closed,

    /// A `CommandMessage` arrived for an unknown consumer id.
    #[error("unknown consumer id: {0}")]
    UnknownConsumer(u64),
}

/// Why an established producer or consumer was terminally failed by the broker (issue #935,
/// ADR-0157).
///
/// An established handle (one that completed at least one broker attachment) keeps
/// re-attaching until the user closes it, mirroring the Java client's `ConnectionHandler`.
/// It only gives up on the outcomes listed here.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalFailureKind {
    /// The broker reported `TopicNotFound`: the topic was deleted.
    TopicNotFound,
    /// The broker reported `TopicTerminatedError` on a producer re-attach.
    TopicTerminated,
    /// The broker reported `ProducerFenced` on a producer re-attach.
    ProducerFenced,
    /// The opt-in `established_reattach_limit` was exhausted or, for a scalable `segment://`
    /// child, its bounded `OperationRetryConfig::max_retries` budget was. The code and message
    /// carry the last broker error.
    ReattachLimitExceeded,
    /// Any other terminal rejection: a non-retryable code on a bounded (scalable segment)
    /// handle, or a direct proto-level terminalization.
    Rejected,
}

impl TerminalFailureKind {
    /// Classify a broker `ServerError` code for the given operation.
    ///
    /// `TopicNotFound` maps to [`Self::TopicNotFound`] for every operation;
    /// `TopicTerminatedError` and `ProducerFenced` map to their own kind for a producer open.
    /// Every other code maps to [`Self::Rejected`].
    #[must_use]
    pub fn from_code(operation: crate::OperationKind, code: i32) -> Self {
        match (operation, crate::pb::ServerError::try_from(code)) {
            (_, Ok(crate::pb::ServerError::TopicNotFound)) => Self::TopicNotFound,
            (
                crate::OperationKind::ProducerOpen,
                Ok(crate::pb::ServerError::TopicTerminatedError),
            ) => Self::TopicTerminated,
            (crate::OperationKind::ProducerOpen, Ok(crate::pb::ServerError::ProducerFenced)) => {
                Self::ProducerFenced
            }
            _ => Self::Rejected,
        }
    }
}

/// Typed terminal failure of one producer or consumer handle (issue #935, ADR-0157).
///
/// Carries the broker's exact code and message so callers can tell a deleted topic from a
/// terminated one or a fenced producer.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{kind:?} (code {code}): {message}")]
pub struct TerminalFailure {
    /// Classified reason.
    pub kind: TerminalFailureKind,
    /// Pulsar wire-protocol `ServerError` code (or `-1` for a synthetic open timeout).
    pub code: i32,
    /// Broker-provided diagnostic.
    pub message: String,
}

impl TerminalFailure {
    /// Build a terminal failure.
    #[must_use]
    pub fn new(kind: TerminalFailureKind, code: i32, message: impl Into<String>) -> Self {
        Self {
            kind,
            code,
            message: message.into(),
        }
    }

    /// `true` when the topic was terminated.
    #[must_use]
    pub fn is_topic_terminated(&self) -> bool {
        self.kind == TerminalFailureKind::TopicTerminated
    }

    /// `true` when the producer was fenced.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        self.kind == TerminalFailureKind::ProducerFenced
    }

    /// `true` when the topic no longer exists.
    #[must_use]
    pub fn is_topic_not_found(&self) -> bool {
        self.kind == TerminalFailureKind::TopicNotFound
    }
}

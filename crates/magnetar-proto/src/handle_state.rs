// SPDX-License-Identifier: Apache-2.0

//! Per-handle lifecycle state of a producer or consumer (issue #935, ADR-0157).

use crate::error::TerminalFailure;

/// Lifecycle state of one producer or consumer handle.
///
/// Mirrors the Java client's `HandlerState` as far as a caller can observe it: an
/// established handle moves between [`Self::Ready`] and [`Self::Reattaching`] across broker
/// unloads and reconnects, and leaves that cycle only by a user close ([`Self::Closed`]) or a
/// broker-terminal outcome ([`Self::Terminated`]).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleState {
    /// Attached to a broker and able to send or receive.
    Ready,
    /// Detached and re-attaching.
    Reattaching {
        /// Consecutive failed re-attach attempts since the last success.
        attempts: u32,
        /// Last broker error observed while re-attaching, as `(code, message)`.
        last_error: Option<(i32, String)>,
    },
    /// Terminally failed by the broker.
    Terminated(TerminalFailure),
    /// Closed by the user.
    Closed,
}

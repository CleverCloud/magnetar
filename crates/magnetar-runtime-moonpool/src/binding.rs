// SPDX-License-Identifier: Apache-2.0

//! Which connection an established producer or consumer currently lives on (issue #935,
//! [ADR-0157](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md)).
//!
//! A [`HandleBinding`] is shared by a [`crate::Producer`] or [`crate::Consumer`], every clone of
//! it and every per-handle future it hands out. When the topic's bundle moves to another
//! broker, the driver's retry leg re-homes the handle: it moves the handle's state from the
//! old connection to the new owner's while it holds both connection mutexes, and swaps the
//! binding inside that same critical section ([`HandleBinding::retarget`]).
//!
//! Per-handle work goes through [`HandleBinding::with_locked`] (or the
//! [`HandleBinding::snapshot`] / [`HandleBinding::moved_since`] pair it is built from): it
//! snapshots the current connection, locks it, and re-checks the generation. A future that
//! locks the old connection after the swap therefore sees the generation change and retries
//! on the new one, and one that locked it before the move ran entirely before it. Nothing can
//! act on a connection the handle has already left.
//!
//! # Lock-ordering (ADR-0038, amended by ADR-0157)
//!
//! The binding's mutex is a leaf: nothing is acquired while it is held. It may be taken under
//! a connection mutex (the move swaps it under both), never the reverse.
//!
//! 1:1 mirror of the tokio engine's `binding` module (ADR-0024).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::ConnectionShared;

/// The kind of handle a [`HandleBinding`] is registered under. Producer and consumer ids are
/// separate client-wide sequences, so the registry keys on both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HandleKind {
    /// A producer, keyed by its `producer_id`.
    Producer,
    /// A consumer, keyed by its `consumer_id`.
    Consumer,
}

/// The connection an established handle currently rides, and how many times it moved.
#[derive(Debug)]
pub(crate) struct HandleBinding {
    /// Leaf lock over the current connection.
    current: Mutex<Arc<ConnectionShared>>,
    /// Bumped (`Release`) by every [`Self::retarget`], inside the leaf lock and while the move
    /// holds both connection mutexes.
    generation: AtomicU64,
    /// Test seam: runs once right after a snapshot, before its caller locks the connection, so
    /// a test can land a move in exactly that window.
    #[cfg(test)]
    pub(crate) after_snapshot: SnapshotHook,
}

/// A one-shot callback [`HandleBinding::snapshot`] fires after reading the binding.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct SnapshotHook(Mutex<Option<Box<dyn FnOnce() + Send>>>);

#[cfg(test)]
impl SnapshotHook {
    /// Arm the hook for the next snapshot.
    pub(crate) fn arm(&self, hook: impl FnOnce() + Send + 'static) {
        *self.0.lock() = Some(Box::new(hook));
    }

    fn fire(&self) {
        let hook = self.0.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(test)]
impl std::fmt::Debug for SnapshotHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotHook")
    }
}

impl HandleBinding {
    /// A binding to the connection a handle was opened on.
    pub(crate) fn new(shared: Arc<ConnectionShared>) -> Arc<Self> {
        Arc::new(Self {
            current: Mutex::new(shared),
            generation: AtomicU64::new(0),
            #[cfg(test)]
            after_snapshot: SnapshotHook::default(),
        })
    }

    /// The connection the handle rides right now. Use it for connection-wide reads and for
    /// wake-ups; per-handle state goes through [`Self::with_locked`].
    pub(crate) fn current(&self) -> Arc<ConnectionShared> {
        self.current.lock().clone()
    }

    /// The current connection and the generation it belongs to, read together under the leaf
    /// lock. Lock the connection, then confirm with [`Self::moved_since`].
    pub(crate) fn snapshot(&self) -> (Arc<ConnectionShared>, u64) {
        let snapshot = {
            let current = self.current.lock();
            (current.clone(), self.generation.load(Ordering::Acquire))
        };
        #[cfg(test)]
        self.after_snapshot.fire();
        snapshot
    }

    /// How many times the handle moved. Diagnostic only.
    #[cfg(test)]
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// `true` when the handle moved after `generation` was read. Called with the snapshot's
    /// connection mutex held: a `false` then guarantees the handle is on that connection for
    /// as long as the guard lives, because a move needs that mutex.
    pub(crate) fn moved_since(&self, generation: u64) -> bool {
        self.generation.load(Ordering::Acquire) != generation
    }

    /// Run `f` under the mutex of the connection the handle currently rides, retrying on the
    /// new connection when a move slipped in between the snapshot and the lock.
    pub(crate) fn with_locked<R>(
        &self,
        f: impl FnOnce(&Arc<ConnectionShared>, &mut magnetar_proto::Connection) -> R,
    ) -> R {
        self.with_locked_at(|shared, _, conn| f(shared, conn))
    }

    /// [`Self::with_locked`], also handing `f` the generation the connection belongs to, so a
    /// wait that stays on that connection can tell later, through [`Self::moved_since`], that
    /// the handle left it.
    pub(crate) fn with_locked_at<R>(
        &self,
        f: impl FnOnce(&Arc<ConnectionShared>, u64, &mut magnetar_proto::Connection) -> R,
    ) -> R {
        loop {
            let (shared, generation) = self.snapshot();
            let mut conn = shared.inner.lock();
            if self.moved_since(generation) {
                continue;
            }
            return f(&shared, generation, &mut conn);
        }
    }

    /// [`Self::with_locked`], then wake that connection's driver once its mutex is released:
    /// the shape of every per-handle operation that stages a frame.
    pub(crate) fn with_locked_then_wake<R>(
        &self,
        f: impl FnOnce(&mut magnetar_proto::Connection) -> R,
    ) -> R {
        let (shared, result) = self.with_locked(|shared, conn| (shared.clone(), f(conn)));
        shared.driver_waker.notify_one();
        result
    }

    /// Point the handle at `to`. Only the relocation leg calls this, while it holds the mutex
    /// of the old and of the new connection, so no per-handle operation can run in between.
    pub(crate) fn retarget(&self, to: Arc<ConnectionShared>) {
        let mut current = self.current.lock();
        *current = to;
        self.generation.fetch_add(1, Ordering::Release);
    }
}

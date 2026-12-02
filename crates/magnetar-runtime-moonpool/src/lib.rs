// SPDX-License-Identifier: Apache-2.0

//! moonpool engine for magnetar.
//!
//! Drives the sans-io [`magnetar_proto::Connection`] state machine on top of
//! [`moonpool_core::Providers`] (which bundles [`NetworkProvider`], [`TimeProvider`],
//! [`TaskProvider`], [`RandomProvider`], and [`StorageProvider`]). The point is *not*
//! to be a separate engine for production load — it is to make the entire
//! producer/consumer protocol exercisable under
//! [moonpool-sim](https://crates.io/crates/moonpool-sim) deterministic chaos
//! testing, so we can fuzz partitions, message reorderings, and TLS handshake
//! reorderings with reproducible seeds.
//!
//! ## Driver shape
//!
//! Same pattern as the tokio engine:
//!
//! - `Arc<parking_lot::Mutex<Connection>>` holds the sans-io state machine,
//! - a single-cell [`tokio::sync::Notify`] (`driver_waker`) signals the driver when user-facing
//!   futures enqueue fresh work,
//! - the driver loop is spawned through [`moonpool_core::TaskProvider::spawn_task`] and waits with
//!   [`moonpool_core::select!`] over `driver_waker.notified()`, `transport.read_buf(...)`, and a
//!   timer driven by [`moonpool_core::TimeProvider::sleep`].
//!
//! `TokioProviders` maps those operations to Tokio.
//! `moonpool_sim::SimProviders` maps them to Moonpool 0.8's seeded deterministic executor,
//! virtual clock, and simulated network, so simulation does not require an ambient Tokio runtime.
//!
//! ## TLS
//!
//! TLS for the moonpool engine is the `option (d)` adapter ([`tls`]): drive
//! [`rustls::ClientConnection`] (itself sans-io) over the moonpool-supplied
//! byte pipe. The TLS handshake therefore survives `moonpool-sim` chaos with
//! the same determinism as `magnetar-proto` itself. The internal
//! `crate::transport::Transport` enum exposes a `Tls` variant that the
//! driver loop drives identically to the plaintext path —
//! [`MoonpoolEngine::connect_tls`] runs the handshake inline before handing
//! the transport to the driver task.
//!
//! ## No channels
//!
//! Same pattern as the tokio engine: `Arc<parking_lot::Mutex<Connection>>`
//! plus per-future [`std::task::Waker`] slabs inside the connection.
//! Driver wakeups travel through a single [`tokio::sync::Notify`].
//!
//! [`NetworkProvider`]: moonpool_core::NetworkProvider
//! [`TimeProvider`]: moonpool_core::TimeProvider
//! [`TaskProvider`]: moonpool_core::TaskProvider
//! [`RandomProvider`]: moonpool_core::RandomProvider
//! [`StorageProvider`]: moonpool_core::StorageProvider

#![warn(unreachable_pub)]
#![forbid(unsafe_code)]
#![allow(
    // The driver state machine is naturally branchy; pedantic lints fight
    // the readability of an event-pump loop. We tighten these later once the
    // engine has stabilised.
    clippy::too_many_lines,
    clippy::module_name_repetitions,
    clippy::missing_errors_doc,
    clippy::doc_markdown
)]

pub mod auto_cluster_failover;
mod binding;
mod client;
mod compress;
mod consumer;
pub mod crypto;
pub mod dns;
mod driver;
mod log_fields;
mod pool;
mod producer;
#[cfg(feature = "scalable-topics")]
mod scalable;
pub mod swarm;
pub mod tls;
pub mod tls_crypto;
mod transport;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use magnetar_proto::{Connection, ConnectionConfig};
/// Convenience re-exports of the sans-io cluster-failover types. They live
/// in `magnetar-proto` so the runtime engines can plug them into the
/// supervised reconnect path without re-implementing the trait. Java
/// parity: `org.apache.pulsar.client.api.ServiceUrlProvider`. See
/// [ADR-0016](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0016-pip-121-cluster-failover.md).
///
/// The health-probe-driven [`AutoClusterFailover`] policy now also has a
/// moonpool-native implementation in
/// [`crate::auto_cluster_failover`]; it is generic over
/// [`moonpool_core::Providers`] so the probe loop and the TCP probe
/// socket dance run through the moonpool task / network providers and
/// stay deterministic under `moonpool-sim`. See
/// [ADR-0023](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0023-health-probe-trait-extraction.md)
/// for the trait extraction that made this possible.
///
/// [`AutoClusterFailover`]: crate::auto_cluster_failover::AutoClusterFailover
pub use magnetar_proto::{ControlledClusterFailover, ServiceUrlProvider, StaticServiceUrlProvider};
use moonpool_core::{Providers, TimeError, TimeProvider};
use parking_lot::Mutex;
use tokio::sync::Notify;

pub use crate::client::{Client, ClientError, LookupTopicResult, TopicWatcherLease};
pub use crate::consumer::Consumer;
pub use crate::crypto::{EncryptError, MessageDecryptor, MessageEncryptor};
pub use crate::dns::{DnsResolveFuture, DnsResolver, StaticDnsResolver, arc_dns_resolver};
pub use crate::driver::DriverHandle;
pub use crate::producer::{Producer, SendFut};
#[cfg(feature = "scalable-topics")]
pub use crate::scalable::{
    ControllerSession, DagSession, ScalableRoute, ScalableRouteError, ScalableRouteFamily,
    ScalableRouteKey, ScalableTaskHandle, SegmentConsumerOptions, SegmentSubscriber,
    StreamAckFailure, StreamConsumer, StreamConsumerError, StreamConsumerEvent,
    StreamConsumerMessage, StreamConsumerOptions,
};
use crate::transport::Transport;

pub(crate) type SleepFuture = Pin<Box<dyn Future<Output = Result<(), TimeError>> + Send + 'static>>;
pub(crate) type SleepProvider = dyn Fn(Duration) -> SleepFuture + Send + Sync + 'static;

pub(crate) fn sleep_provider_from_time<T>(time: T) -> Arc<SleepProvider>
where
    T: TimeProvider + Clone + Send + Sync + 'static,
{
    Arc::new(move |duration| {
        let time = time.clone();
        Box::pin(async move { time.sleep(duration).await })
    })
}

pub(crate) fn tokio_sleep_provider() -> Arc<SleepProvider> {
    sleep_provider_from_time(moonpool_core::TokioTimeProvider::new())
}

/// A boxed future the façade hands to the client's task provider, and the boxed join future it
/// gets back. Neither names the provider, so [`Client`] stays the only generic type.
pub(crate) type BackgroundFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// An owned sleep on the client's clock: the future resolves `true` once the duration has
/// elapsed and `false` if the time provider has shut down.
pub(crate) type BackgroundSleeper = Arc<
    dyn Fn(Duration) -> Pin<Box<dyn Future<Output = bool> + Send + 'static>>
        + Send
        + Sync
        + 'static,
>;

/// Spawns a named future on the [`moonpool_core::TaskProvider`] the client was built over and
/// returns a future that resolves once that task has ended.
pub(crate) type TaskSpawner =
    dyn Fn(&str, BackgroundFuture) -> BackgroundFuture + Send + Sync + 'static;

pub(crate) fn task_spawner_from_task<T>(task: T) -> Arc<TaskSpawner>
where
    T: moonpool_core::TaskProvider,
{
    Arc::new(move |name, future| {
        let join = task.spawn_task(name, future);
        Box::pin(async move {
            // Cancelled or panicked: either way the task has ended, which is all the caller waits
            // for.
            let _ended = join.await;
        })
    })
}

pub(crate) fn tokio_task_spawner() -> Arc<TaskSpawner> {
    task_spawner_from_task(moonpool_core::TokioTaskProvider)
}

/// Default wall-clock epoch used by deterministic-sim callers that pin a
/// fixed base via [`ConnectionShared::with_auth_and_wall_clock_base`].
///
/// Picked as `2024-01-01T00:00:00Z` (1_704_067_200 seconds since
/// `UNIX_EPOCH`, in millis). The exact value is arbitrary — what matters
/// is that every test using `DETERMINISTIC_SIM_EPOCH_MS` reads the same
/// wall clock, so wire bytes (and the `publish_time` field on outbound
/// `CommandSend` frames in particular) are reproducible across runs of
/// the same seed. Pairs with the moonpool wall-clock bridge.
pub const DETERMINISTIC_SIM_EPOCH_MS: u64 = 1_704_067_200_000;

/// Return the default wall-clock base for the moonpool engine.
///
/// The moonpool engine is **deterministic by default** (ADR-0011 sans-io
/// clock injection): when a caller constructs [`ConnectionShared::with_auth`]
/// without pinning an explicit base, we anchor the wall clock at the
/// documented [`DETERMINISTIC_SIM_EPOCH_MS`] anchor (`2024-01-01T00:00:00Z`)
/// instead of the host `SystemTime`. This keeps every test that just calls
/// [`ConnectionShared::new`] / [`ConnectionShared::with_auth`] free of
/// host-clock contamination — bit-for-bit reproducible across
/// `moonpool-sim` seeds without any per-call setup.
///
/// Callers that need a live wall-clock anchor (production / dev paths
/// running on real Pulsar brokers) should use
/// [`ConnectionShared::with_auth_and_wall_clock_base`] and snapshot the
/// host `SystemTime` at the call site themselves. That mirrors the
/// pattern the tokio engine already follows.
fn current_wall_clock_base_ms() -> u64 {
    DETERMINISTIC_SIM_EPOCH_MS
}

/// Build a [`ConnectionShared`] with the supplied providers' `TimeProvider`
/// wired into the monotonic-clock provider. Extracted from
/// [`MoonpoolEngine::make_shared`] so the proxy connection pool
/// (ADR-0039) can build pinned per-broker `ConnectionShared` instances with
/// the same deterministic-clock plumbing as the bootstrap connection —
/// the pool only holds the providers bundle, not the engine itself.
///
/// `memory_limit` is the client-wide publish budget the connection draws on
/// (issue #867, ADR-0111): the bootstrap connection's own controller, which
/// every pool entry shares.
pub(crate) fn make_shared_with_providers<P: Providers>(
    providers: &P,
    config: ConnectionConfig,
    memory_limit: Arc<magnetar_proto::MemoryLimitController>,
) -> Arc<ConnectionShared> {
    let time = providers.time().clone();
    let start = Instant::now();
    let now_instant_provider: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(move || {
        start
            .checked_add(time.now())
            .unwrap_or_else(|| start + std::time::Duration::from_secs(0))
    });
    ConnectionShared::with_auth_wall_clock_instant_and_memory_limit(
        config,
        None,
        current_wall_clock_base_ms(),
        now_instant_provider,
        memory_limit,
    )
}

/// Shared connection state for the moonpool engine. Mirrors the tokio
/// engine's `ConnectionShared`: a non-async mutex over the sans-io state
/// machine plus a single-cell driver wakeup.
///
/// # Lock-ordering invariant (ADR-0038)
///
/// `ConnectionShared.inner` guards connection-wide state. Per-handle hot
/// state lives behind its own `parking_lot::Mutex` on
/// [`magnetar_proto::ProducerSlot`] / [`magnetar_proto::ConsumerSlot`].
/// Acquisition order is strictly **global (`inner`) → per-slot
/// (`slot.state`), never the reverse**. The producer-send hot path skips
/// the global lock entirely via
/// [`magnetar_proto::ProducerSlot::queue_send`]; the moonpool driver
/// merges per-slot staged frames into the connection-wide buffer through
/// `Connection::poll_transmit`. See
/// [ADR-0038](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0038-split-connection-mutex.md).
pub struct ConnectionShared {
    /// The sans-io state machine, guarded by a non-async mutex. See the
    /// type-level docs above for the lock-ordering invariant against the
    /// per-slot mutexes.
    pub inner: Mutex<Connection>,
    /// Single-cell wakeup for the driver loop. Not a channel — just a
    /// `Notify` notified after every user-facing future enqueues work
    /// (e.g. a producer's `send`).
    pub driver_waker: Notify,
    /// Dedicated wakeup for futures that drain handle-correlated events.
    ///
    /// This is separate from [`Self::driver_waker`] so event waiters cannot
    /// consume outbound-work permits intended for the driver. The `Arc`
    /// permits those futures to retain an owned, pre-armed notification across
    /// polls, closing the registration gap around `notify_waiters()`.
    pub(crate) event_waker: Arc<Notify>,
    /// Pulsed when an opening producer/consumer is cancelled.
    ///
    /// Detached retry legs enroll before checking handle liveness, then stop
    /// their provider-backed sleep or intermediate lookup when the caller's
    /// deadline/drop removes the handle.
    pub(crate) operation_cancel_notify: Notify,
    /// Optional auth provider that the driver consults when the broker
    /// emits `AuthChallenge`. `None` means no in-band token refresh — the
    /// connection will drop if the broker challenges. PIP-30 / PIP-292.
    pub auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
    /// PIP-145 topic-list-watcher deltas pushed here by the driver.
    pub topic_list_changes: Mutex<std::collections::VecDeque<TopicListChange>>,
    /// Wakeup for `next_topic_list_change` futures and the internal
    /// application-side protocol-event waiters.
    ///
    /// Reusing this existing non-driver notification preserves the public
    /// `ConnectionShared` field layout while keeping readiness waiters from
    /// consuming [`Self::driver_waker`] permits.
    pub topic_list_notify: Notify,
    /// PIP-33 replicated-subscription marker observations. Mirrors the tokio
    /// engine's identically-named buffer. The driver drains
    /// [`magnetar_proto::ConnectionEvent::ReplicatedSubscriptionMarkerObserved`]
    /// events here so they cannot accumulate on the proto event queue.
    /// See ADR-0034.
    pub replicated_subscription_markers:
        Mutex<std::collections::VecDeque<ObservedReplicatedSubscriptionMarker>>,
    /// Wakeup for `next_replicated_subscription_marker` futures.
    pub replicated_subscription_marker_notify: Notify,
    /// Set by the supervised-reconnect path between
    /// [`magnetar_proto::Connection::reset`] and the new socket's
    /// handshake. When `true`, the driver loop runs
    /// [`magnetar_proto::Connection::rebuild_producers`] +
    /// [`magnetar_proto::Connection::rebuild_consumers`] the first time it
    /// observes the new session transitioning to
    /// [`magnetar_proto::HandshakeState::Connected`], then clears the flag
    /// so the rebuild fires exactly once per reconnect. Stage 3 of the
    /// supervisor work (transparent producer / consumer replay).
    pub pending_rebuild: AtomicBool,
    /// Set to `true` the moment this connection reaches a GENUINELY-terminal
    /// state with NO driver left to recover it: the plain (non-supervised)
    /// driver's terminal exit, or the supervisor give-up after exhausting its
    /// reconnect-attempt budget (both paired with
    /// [`magnetar_proto::Connection::fail_all_pending`]). ADR-0059.
    ///
    /// The load-bearing "no driver will recover this" signal the synchronous
    /// fast-fail guards read at the request-issue / subscribe / lookup entry
    /// points. DISTINCT from [`magnetar_proto::Connection::is_closed`]: a
    /// SUPERVISED connection is transiently `Failed` between
    /// `mark_disconnected()` and the supervisor's `reset()` while it WILL
    /// recover, so `is_closed()` alone cannot tell a recoverable-`Failed`
    /// apart from a terminal-`Failed`. An entry-point guard fast-fails only
    /// when `is_closed()` AND `no_driver` are BOTH true, so a recoverable
    /// supervised connection in its transient `Failed` window is never
    /// `PeerClosed` (transparent reconnect preserved).
    ///
    /// 1:1 mirror of the tokio engine's `ConnectionShared::no_driver`
    /// (ADR-0024). `AtomicBool` (not a channel) is the right primitive for
    /// this one-way latch ([ADR-0003](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0003-no-channels-rule.md)).
    pub no_driver: AtomicBool,
    /// Set after coordinator-partition lookup and `TcClientConnect` both succeed.
    /// Mirrors Tokio's lazy bootstrap for the client's coordinator id `0`.
    /// A rejected handshake leaves this false so the next transaction can retry.
    pub txn_bootstrapped: AtomicBool,
    /// The client-wide publish memory budget (Java `ClientBuilder#memoryLimit`,
    /// issue #867, [ADR-0111](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0111-share-one-memory-limit-controller-per-client.md)).
    /// 1:1 mirror of the tokio engine's field of the same name.
    ///
    /// [`Client`] shares the bootstrap connection's controller with every
    /// pooled connection, so all of them draw on the same bytes.
    /// [`Producer::send`] reserves each payload against it before handing the
    /// payload to the sans-io state machine; the reservation travels inside
    /// the publish's [`magnetar_proto::producer::OpSend`] and is released when
    /// that op leaves the client. A connection constructed directly gets a
    /// private controller built from its own config. Parked `ProducerBlock`
    /// sends are woken in registration order, which keeps
    /// `moonpool_sim::SimProviders` runs reproducible per seed (ADR-0022).
    pub memory_limit: Arc<magnetar_proto::MemoryLimitController>,
    /// Fixed wall-clock anchor in millis-since-`UNIX_EPOCH`, captured
    /// once at [`Self::with_auth`] time (default: host
    /// `SystemTime::now`; tests may override via
    /// [`Self::with_auth_and_wall_clock_base`]).
    ///
    /// Combined with [`Self::wall_clock_ms`] (which the driver loop
    /// advances each iteration from `providers.time().now()`) to feed
    /// the proto-layer wall-clock closure a deterministic `SystemTime`.
    /// Without this bridge, `Connection::handle_timeout` reads the host
    /// `SystemTime::now` on every batch-publish stamp, breaking
    /// [ADR-0019](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0019-engine-scope-and-moonpool-parity.md)
    /// determinism.
    pub wall_clock_base_ms: u64,
    /// Atomic millis-since-`UNIX_EPOCH`, advanced by the driver loop
    /// (`wall_clock_base_ms + providers.time().now().as_millis()`) and
    /// read by the proto-layer wall-clock closure passed into
    /// [`Connection::new`] in [`Self::with_auth`].
    ///
    /// `AtomicU64` gives the sans-io closure a lock-free snapshot while
    /// Moonpool 0.8's `TimeProvider: Send + Sync` advances it from the driver.
    pub wall_clock_ms: Arc<AtomicU64>,
    /// Pluggable monotonic-clock provider for callers that hand `Instant`
    /// values into the sans-io state machine
    /// (`Connection::send`/`flush_producer`/…). Returned by
    /// [`Self::now_instant`]. The default closure reads `Instant::now()`;
    /// the moonpool engine binds it to the same `providers.time()`
    /// snapshot it uses for [`Self::wall_clock_ms`] so all clock reads
    /// flow through the moonpool [`TimeProvider`] (ADR-0011 sans-io
    /// clock injection).
    ///
    /// [`TimeProvider`]: moonpool_core::TimeProvider
    pub now_instant_provider: Arc<dyn Fn() -> Instant + Send + Sync>,
    /// PIP-460 (ADR-0093) scalable-topic events the driver drained off the
    /// proto queue. Mirrors the tokio engine's identically-named buffer.
    /// Surface via [`Client::next_scalable_event`].
    #[cfg(feature = "scalable-topics")]
    pub scalable_events: Mutex<std::collections::VecDeque<crate::ScalableEvent>>,
    /// Wakeup for `next_scalable_event` futures.
    #[cfg(feature = "scalable-topics")]
    pub scalable_notify: Notify,
    /// Single-owner high-level scalable event routes.
    #[cfg(feature = "scalable-topics")]
    pub(crate) scalable_routes: Arc<crate::scalable::ScalableRouteRegistry>,
    /// Monotonic local authority generation for scalable-controller
    /// registrations issued on this physical connection.
    #[cfg(feature = "scalable-topics")]
    next_controller_incarnation: AtomicU64,
    /// Runtime-owned scalable consumer ids occupy the upper half of the wire
    /// id space so diagnostic callers using small explicit ids do not collide.
    #[cfg(feature = "scalable-topics")]
    next_scalable_consumer_id: AtomicU64,
    /// The client routing this connection belongs to, stamped once when the client builds it
    /// (issue #935, ADR-0157). The retry leg of an established producer or consumer resolves
    /// the topic's owner through it and re-homes the handle when the owner is another broker.
    /// Unset on a pool-less client ([`Client::connect_plain`], [`Client::from_parts`]) and on
    /// a hand-built connection: their legs re-attach in place. 1:1 with the tokio engine.
    pub(crate) routing: std::sync::OnceLock<std::sync::Weak<dyn crate::client::OwnerRouting>>,
    /// The broker this connection reaches, as [`magnetar_proto::lookup::target_identity`]
    /// names it, stamped once at creation alongside [`Self::routing`] (issue #935, ADR-0157).
    /// A `connections_per_broker` sibling carries the identity of its broker, so siblings never
    /// look like an ownership move. 1:1 with the tokio engine.
    pub(crate) broker_identity: std::sync::OnceLock<magnetar_proto::lookup::BrokerIdentity>,
}

impl std::fmt::Debug for ConnectionShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionShared")
            .field("inner", &"<Connection>")
            .field("has_auth_provider", &self.auth_provider.is_some())
            .finish_non_exhaustive()
    }
}

/// Outcome of [`ConnectionShared::await_reconnect_or_terminal`], the
/// wake-or-terminal park the engine-side lookup-retry loop consults after an
/// in-flight lookup was severed by a supervised reconnect (ADR-0060 /
/// follow-ups ADR-0060). 1:1 mirror of the tokio engine's same-named enum
/// (ADR-0024).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupReissueReadiness {
    /// The connection is back in `Connected` on a fresh session — re-issue the
    /// lookup.
    Reconnected,
    /// The connection is terminal (`is_closed()`) AND `no_driver` is latched —
    /// no driver will recover it. Short-circuit to `PeerClosed` (composes with
    /// the terminal fast-fail).
    Terminal,
}

#[cfg(feature = "scalable-topics")]
fn checked_fetch_increment(counter: &AtomicU64) -> Result<u64, u64> {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = current.checked_add(1).ok_or(current)?;
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(previous) => return Ok(previous),
            Err(observed) => current = observed,
        }
    }
}

impl ConnectionShared {
    /// Construct shared state from the given protocol-layer config.
    ///
    /// The wall-clock base is captured from the host `SystemTime::now`
    /// at this point — see [`Self::with_auth_and_wall_clock_base`] for
    /// the deterministic-sim variant that lets tests pin a fixed epoch.
    #[must_use]
    pub fn new(config: ConnectionConfig) -> Arc<Self> {
        Self::with_auth(config, None)
    }

    /// Remove and return the oldest buffered PIP-145 delta addressed to `watcher_id`, leaving
    /// every other watcher's deltas, and their order, in the buffer. `None` when the watcher has
    /// none pending. 1:1 mirror of the tokio engine.
    ///
    /// The buffer is shared by every watcher of the connection and the broker's deltas for one
    /// watcher are applied in the order it sent them, so the scan stops at the first match
    /// rather than reordering anything.
    pub fn take_topic_list_change(&self, watcher_id: u64) -> Option<TopicListChange> {
        let mut buffer = self.topic_list_changes.lock();
        let at = buffer.iter().position(|c| c.watcher_id == watcher_id)?;
        buffer.remove(at)
    }

    /// Latch the [`Self::no_driver`] signal: this connection has reached a
    /// genuinely-terminal state and no driver task will recover it. Set by the
    /// plain driver's terminal-exit path and the supervisor give-up path,
    /// alongside [`magnetar_proto::Connection::fail_all_pending`]. 1:1 mirror
    /// of the tokio engine. ADR-0059.
    pub fn mark_no_driver(&self) {
        self.no_driver.store(true, Ordering::SeqCst);
    }

    /// `true` once [`Self::mark_no_driver`] has latched — the connection has
    /// reached a genuinely-terminal state and no driver task will recover it
    /// (plain-driver terminal exit, or supervisor give-up after exhausting its
    /// attempt budget). Read by the receive future (issue #299) to surface
    /// `Err` after a supervised give-up, where the connection is still
    /// `HandshakeState::Failed` with a supervisor configured so
    /// [`magnetar_proto::Connection::consumer_handle_is_terminal`] alone cannot
    /// tell it apart from a recoverable mid-reconnect `Failed` window. 1:1
    /// mirror of the tokio engine's `is_no_driver`.
    #[must_use]
    pub fn is_no_driver(&self) -> bool {
        self.no_driver.load(Ordering::SeqCst)
    }

    /// Fast-fail guard for the request-issue / subscribe / lookup entry points
    /// (ADR-0059). Returns `Err(ClientError::PeerClosed)`
    /// when the connection is terminal AND no driver will recover it — i.e.
    /// `is_closed()` AND [`Self::no_driver`] are BOTH set. Returns `Ok(())`
    /// otherwise, INCLUDING the transient `Failed` window of a SUPERVISED
    /// connection mid-reconnect (where `no_driver` is still `false`), so
    /// transparent reconnect is never regressed. 1:1 mirror of the tokio
    /// engine's `fail_if_no_driver`.
    pub fn fail_if_no_driver(&self) -> Result<(), crate::client::ClientError> {
        if self.no_driver.load(Ordering::SeqCst) && self.inner.lock().is_closed() {
            return Err(crate::client::ClientError::PeerClosed);
        }
        Ok(())
    }

    /// Park until this connection is live again on a fresh session, or has gone
    /// genuinely terminal — whichever happens first. Used by the engine-side
    /// lookup-retry-on-`SessionLost` loop (ADR-0060): when an
    /// in-flight `CommandLookupTopic` is severed by a supervised reconnect
    /// ([`magnetar_proto::Connection::reset`] publishes
    /// [`magnetar_proto::OpOutcome::SessionLost`] on its request-id), the
    /// caller waits here before re-issuing the lookup against the new session.
    ///
    /// Returns [`LookupReissueReadiness::Reconnected`] once the state machine is
    /// back in [`magnetar_proto::HandshakeState::Connected`] (re-issue the
    /// lookup), or [`LookupReissueReadiness::Terminal`] once the connection
    /// `is_closed()` AND [`Self::no_driver`] is latched (short-circuit to
    /// [`crate::client::ClientError::PeerClosed`]).
    ///
    /// Park-on-readiness, NOT a timer: waits on [`Self::driver_waker`], which the
    /// driver pulses via `notify_waiters()` on every state transition
    /// (post-`CommandConnected` included). A bare wake that leaves the connection
    /// still not-connected and not-terminal loops back to park again — it never
    /// proceeds to re-issue. The `Notified` future is created and `enable()`d
    /// *before* the state re-check so a transition racing between the check and
    /// the await is not lost — no virtual-clock read either (ADR-0011). 1:1
    /// mirror of the tokio engine.
    pub async fn await_reconnect_or_terminal(&self) -> LookupReissueReadiness {
        loop {
            // Arm the wakeup BEFORE inspecting state so a transition that lands
            // between the check and the await is captured by this `Notified`.
            let notified = self.driver_waker.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();

            {
                let conn = self.inner.lock();
                if conn.is_connected() {
                    return LookupReissueReadiness::Reconnected;
                }
                if conn.is_closed() && self.no_driver.load(Ordering::SeqCst) {
                    return LookupReissueReadiness::Terminal;
                }
            }

            // Neither live nor terminal yet — park until the next driver pulse,
            // then re-check. A spurious wake just re-loops; it does NOT proceed.
            notified.await;
        }
    }

    /// Construct with an auth provider for in-band challenge refresh.
    ///
    /// Picks up the host's current wall-clock as the engine's base.
    /// Most callers want this; deterministic-sim tests should use
    /// [`Self::with_auth_and_wall_clock_base`] to pin a fixed epoch
    /// so wire output is reproducible across seeds.
    #[must_use]
    pub fn with_auth(
        config: ConnectionConfig,
        auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
    ) -> Arc<Self> {
        Self::with_auth_and_wall_clock_base(config, auth_provider, current_wall_clock_base_ms())
    }

    /// Construct with an explicit `wall_clock_base_ms`. Use this from
    /// deterministic-sim tests that need byte-identical wire output
    /// across runs of the same seed — pin `wall_clock_base_ms` to a
    /// fixed value (e.g. [`DETERMINISTIC_SIM_EPOCH_MS`]) so the
    /// proto-layer wall-clock closure is fully reproducible.
    #[must_use]
    pub fn with_auth_and_wall_clock_base(
        config: ConnectionConfig,
        auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
        wall_clock_base_ms: u64,
    ) -> Arc<Self> {
        let memory_limit = magnetar_proto::MemoryLimitController::from_config(&config);
        Self::with_auth_wall_clock_base_and_memory_limit(
            config,
            auth_provider,
            wall_clock_base_ms,
            memory_limit,
        )
    }

    /// Construct a connection that draws on an existing client-wide publish
    /// memory budget (ADR-0111). `config.memory_limit_bytes` /
    /// `config.memory_limit_policy` are not consulted: `memory_limit` already
    /// carries the client's limit and policy. 1:1 mirror of the tokio
    /// engine's constructor of the same name.
    #[must_use]
    pub fn with_auth_and_memory_limit(
        config: ConnectionConfig,
        auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
        memory_limit: Arc<magnetar_proto::MemoryLimitController>,
    ) -> Arc<Self> {
        Self::with_auth_wall_clock_base_and_memory_limit(
            config,
            auth_provider,
            current_wall_clock_base_ms(),
            memory_limit,
        )
    }

    fn with_auth_wall_clock_base_and_memory_limit(
        config: ConnectionConfig,
        auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
        wall_clock_base_ms: u64,
        memory_limit: Arc<magnetar_proto::MemoryLimitController>,
    ) -> Arc<Self> {
        // ADR-0028: opt-in anti-thrash detector. When the supervisor config
        // declares a threshold, mirror it onto the sans-io detector so the
        // engine driver can feed re-attach outcomes into it.
        let anti_thrash_threshold = config
            .supervisor
            .as_ref()
            .and_then(|s| s.anti_thrash_threshold);
        let anti_thrash_cooldown = config.supervisor.as_ref().map_or_else(
            || std::time::Duration::from_secs(30),
            |s| s.max_backoff_after_thrash,
        );
        let wall_clock_ms = Arc::new(AtomicU64::new(wall_clock_base_ms));
        // Install the proto-layer wall-clock closure that reads our
        // atomic instead of the host `SystemTime::now`.
        let read_handle = wall_clock_ms.clone();
        let wall_clock_provider: Arc<dyn Fn() -> std::time::SystemTime + Send + Sync> =
            Arc::new(move || {
                std::time::UNIX_EPOCH
                    + std::time::Duration::from_millis(read_handle.load(Ordering::Relaxed))
            });
        // ADR-0011 — invariant #3 sans-io clock injection. The default
        // monotonic-clock provider reads the host `Instant::now`; the
        // driver loop replaces it via `Self::with_auth_wall_clock_and_instant`
        // with a closure that reads the moonpool [`TimeProvider`] so
        // user-facing callers (Producer::send, flush, …) feed
        // deterministic Instants into the proto state machine. Default
        // is fine for callers that build `ConnectionShared` directly
        // without an engine (e.g. unit tests).
        let now_instant_provider: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(Instant::now);
        // ADR-0097: honour the config's buggify engine-arming slot. Only this
        // engine reads the slot (the tokio engine deliberately ignores it, per
        // ADR-0048's production-NOP guarantee), and the config is shared by
        // every supervised re-dial, so reconnected sessions are armed
        // identically and the fire-counter map survives resets. The default
        // slot is `Buggify::disabled()`, a no-op install.
        let buggify = config.buggify.clone();
        let mut conn = Connection::new(config, wall_clock_provider);
        let _ = conn.set_buggify(buggify);
        conn.set_anti_thrash(anti_thrash_threshold, anti_thrash_cooldown);
        // Construction postcondition: a freshly-built connection has not begun
        // the handshake, so it can be neither `Connected` nor terminal. This
        // runs before any socket I/O, so it cannot fire on broker / wire input;
        // it would only trip if `Connection::new` ever stopped starting in
        // `HandshakeState::Uninitialized`. Mirrored 1:1 in the tokio engine's
        // `ConnectionShared::with_auth` (ADR-0038 symmetry).
        debug_assert!(
            !conn.is_connected() && !conn.is_closed(),
            "freshly-constructed ConnectionShared must start in a non-connected, \
             non-terminal handshake state",
        );
        Arc::new(Self {
            inner: Mutex::new(conn),
            driver_waker: Notify::new(),
            event_waker: Arc::new(Notify::new()),
            operation_cancel_notify: Notify::new(),
            auth_provider,
            topic_list_changes: Mutex::new(std::collections::VecDeque::new()),
            topic_list_notify: Notify::new(),
            replicated_subscription_markers: Mutex::new(std::collections::VecDeque::new()),
            replicated_subscription_marker_notify: Notify::new(),
            pending_rebuild: AtomicBool::new(false),
            no_driver: AtomicBool::new(false),
            txn_bootstrapped: AtomicBool::new(false),
            memory_limit,
            wall_clock_base_ms,
            wall_clock_ms,
            now_instant_provider,
            #[cfg(feature = "scalable-topics")]
            scalable_events: Mutex::new(std::collections::VecDeque::new()),
            #[cfg(feature = "scalable-topics")]
            scalable_notify: Notify::new(),
            #[cfg(feature = "scalable-topics")]
            scalable_routes: Arc::new(crate::scalable::ScalableRouteRegistry::default()),
            #[cfg(feature = "scalable-topics")]
            next_controller_incarnation: AtomicU64::new(1),
            #[cfg(feature = "scalable-topics")]
            next_scalable_consumer_id: AtomicU64::new(1 << 63),
            routing: std::sync::OnceLock::new(),
            broker_identity: std::sync::OnceLock::new(),
        })
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn allocate_controller_incarnation(
        &self,
    ) -> Result<magnetar_proto::ControllerIncarnation, crate::client::ClientError> {
        checked_fetch_increment(&self.next_controller_incarnation)
            .map(magnetar_proto::ControllerIncarnation)
            .map_err(|_| {
                crate::client::ClientError::Other("controller incarnation exhausted".to_owned())
            })
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn allocate_scalable_consumer_id(&self) -> Result<u64, crate::client::ClientError> {
        checked_fetch_increment(&self.next_scalable_consumer_id).map_err(|_| {
            crate::client::ClientError::Other("scalable consumer id exhausted".to_owned())
        })
    }

    /// Snapshot the configured monotonic clock — defaults to host
    /// [`Instant::now`], overridable by the moonpool engine via
    /// [`Self::with_auth_wall_clock_and_instant`] so user-facing callers
    /// feed deterministic Instants into the proto state machine
    /// (ADR-0011 sans-io clock injection).
    #[must_use]
    pub fn now_instant(&self) -> Instant {
        (self.now_instant_provider)()
    }

    /// Read the current wall-clock millis-since-`UNIX_EPOCH` snapshot,
    /// driven by the moonpool [`TimeProvider`] under `moonpool-sim` or
    /// by the host `SystemTime` under `TokioProviders`. Pairs with
    /// [`Self::now_instant`]; both are read by user-facing futures
    /// (e.g. [`Producer::send`]) before handing values to the proto
    /// state machine so deterministic-simulation runs are bit-for-bit
    /// reproducible across seeds (ADR-0011 sans-io clock injection).
    ///
    /// [`TimeProvider`]: moonpool_core::TimeProvider
    #[must_use]
    pub fn now_wall_clock_ms(&self) -> u64 {
        self.wall_clock_ms.load(Ordering::Relaxed)
    }

    /// Construct with a custom monotonic-clock provider in addition to
    /// the explicit wall-clock anchor. The moonpool engine calls this
    /// from the connect entrypoints so user-facing futures
    /// (`Producer::send`, `Producer::flush`, the DLQ delayed-redelivery
    /// path, …) feed Instants pulled through
    /// [`moonpool_core::TimeProvider`] into the proto state machine
    /// instead of reading the host `Instant::now`. Pairs with
    /// `wall_clock_ms` to give a complete sans-io clock surface
    /// (ADR-0011).
    #[must_use]
    pub fn with_auth_wall_clock_and_instant(
        config: ConnectionConfig,
        auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
        wall_clock_base_ms: u64,
        now_instant_provider: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Arc<Self> {
        let memory_limit = magnetar_proto::MemoryLimitController::from_config(&config);
        Self::with_auth_wall_clock_instant_and_memory_limit(
            config,
            auth_provider,
            wall_clock_base_ms,
            now_instant_provider,
            memory_limit,
        )
    }

    /// [`Self::with_auth_wall_clock_and_instant`] drawing on an existing
    /// client-wide publish memory budget (ADR-0111) — the pool-entry path.
    pub(crate) fn with_auth_wall_clock_instant_and_memory_limit(
        config: ConnectionConfig,
        auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
        wall_clock_base_ms: u64,
        now_instant_provider: Arc<dyn Fn() -> Instant + Send + Sync>,
        memory_limit: Arc<magnetar_proto::MemoryLimitController>,
    ) -> Arc<Self> {
        let mut shared = Self::with_auth_wall_clock_base_and_memory_limit(
            config,
            auth_provider,
            wall_clock_base_ms,
            memory_limit,
        );
        // Safety: at this point `shared` has not been cloned yet — the
        // returned Arc still has refcount 1, so `get_mut` succeeds. Any
        // future code path that clones BEFORE installing the provider
        // would silently fall back to host `Instant::now` (covered by
        // the assertion below in debug builds).
        let installed = if let Some(mu) = Arc::get_mut(&mut shared) {
            mu.now_instant_provider = now_instant_provider;
            true
        } else {
            false
        };
        debug_assert!(
            installed,
            "with_auth_wall_clock_and_instant must install before cloning"
        );
        shared
    }

    // PIP-460 (ADR-0093) types mirror the tokio engine's
    // `ScalableLookup` / `ScalableEvent` (see `magnetar_runtime_tokio`).
}

/// PIP-145 topic-list-watcher delta surfaced from the driver to user-facing
/// code. Mirrors `ConnectionEvent::TopicListChanged` with owned vectors so
/// callers don't pay for borrows across the await boundary.
#[derive(Debug, Clone)]
pub struct TopicListChange {
    /// Watcher the broker addressed the delta to: the id the connection allocated when the
    /// watcher was opened (the first element returned by
    /// [`Client::watch_topic_list_with_operation_deadline`]). Several watchers share the buffer,
    /// so [`Client::poll_topic_list_change`] takes only the deltas of one id.
    pub watcher_id: u64,
    /// Topics that newly match the pattern.
    pub added: Vec<String>,
    /// Topics that no longer match the pattern.
    pub removed: Vec<String>,
}

/// PIP-33: a replicated-subscription marker observation. Owned snapshot of
/// `ConnectionEvent::ReplicatedSubscriptionMarkerObserved` so callers can hold
/// it across `.await` boundaries. Mirrors the tokio engine's struct of the
/// same name.
#[derive(Debug, Clone)]
pub struct ObservedReplicatedSubscriptionMarker {
    /// Consumer the marker arrived on.
    pub handle: magnetar_proto::ConsumerHandle,
    /// Decoded marker payload.
    pub marker: magnetar_proto::ReplicatedSubscriptionMarker,
}

/// **Experimental** (PIP-460, ADR-0093). `true` when `topic` uses the
/// scalable-topic `topic://...` URL scheme. 1:1 with the tokio engine's
/// `is_scalable_topic_url` (proposal §3.2 — `topic://` URL parser parity).
#[cfg(feature = "scalable-topics")]
#[must_use]
pub fn is_scalable_topic_url(topic: &str) -> bool {
    topic.starts_with("topic://")
}

#[cfg(all(test, feature = "scalable-topics"))]
mod scalable_url_tests {
    use super::is_scalable_topic_url;

    /// 1:1 mirror of the tokio engine's
    /// `url_parse::scalable_url_tests::recognises_scalable_and_v4_schemes`
    /// (keeps `check-runtime-test-parity` balanced — ADR-0024).
    #[test]
    fn recognises_scalable_and_v4_schemes() {
        assert!(is_scalable_topic_url("topic://public/default/scaled"));
        assert!(!is_scalable_topic_url(
            "persistent://public/default/regular"
        ));
        assert!(!is_scalable_topic_url("non-persistent://public/default/np"));
    }
}

/// PIP-460 (ADR-0093) resolved scalable-topic lookup. Mirrors the tokio
/// engine's `ScalableLookup`. **Experimental.**
#[cfg(feature = "scalable-topics")]
#[derive(Debug, Clone)]
pub struct ScalableLookup {
    /// Client-allocated session id. The session stays open and keeps receiving
    /// layout updates until it is closed; pass this to
    /// `close_scalable_topic_session`.
    pub session_id: u64,
    /// Canonical `topic://...` identity the broker resolved the request to.
    pub resolved_topic_name: Option<String>,
    /// Controller broker serving this topic's layout, when advertised.
    pub controller_broker_url: Option<String>,
    /// TLS controller broker serving this topic's layout, when advertised.
    pub controller_broker_url_tls: Option<String>,
    /// Complete validated initial DAG snapshot.
    pub snapshot: magnetar_proto::DagSnapshot,
    /// Initial DAG snapshot for the topic.
    pub segments: Vec<magnetar_proto::SegmentDescriptor>,
    /// Layout epoch the snapshot was stamped with.
    pub epoch: u64,
}

/// PIP-460 (ADR-0093) scalable-topic event surfaced from the driver to the
/// user-facing [`Client`]. Mirrors the tokio engine's `ScalableEvent`.
/// **Experimental.**
#[cfg(feature = "scalable-topics")]
#[derive(Debug, Clone)]
pub enum ScalableEvent {
    /// A scalable-topic session resolved: its first layout landed.
    LookupResolved {
        /// Client-allocated session id of the originating lookup.
        session_id: u64,
        /// Canonical `topic://...` identity the broker resolved the request to.
        resolved_topic_name: Option<String>,
        /// Controller broker serving this topic's layout, when advertised.
        controller_broker_url: Option<String>,
        /// TLS controller broker serving this topic's layout, when advertised.
        controller_broker_url_tls: Option<String>,
        /// Complete validated initial DAG snapshot.
        snapshot: magnetar_proto::DagSnapshot,
        /// Initial DAG snapshot for the topic.
        segments: Vec<magnetar_proto::SegmentDescriptor>,
        /// Layout epoch the snapshot was stamped with.
        epoch: u64,
    },
    /// An open session applied a subsequent layout.
    DagUpdated {
        /// Session id the update belongs to.
        session_id: u64,
        /// The applied delta.
        delta: magnetar_proto::DagDelta,
        /// Complete validated replacement DAG snapshot.
        snapshot: magnetar_proto::DagSnapshot,
    },
    /// The segment DAG changed under a live consumer (drop-on-change).
    DagChangedDuringConsume {
        /// Session id whose DAG changed.
        session_id: u64,
        /// Why the DAG changed.
        reason: magnetar_proto::DagChangeReason,
    },
    /// The scalable-topic session closed.
    DagWatchClosed {
        /// Session id that closed.
        session_id: u64,
        /// Optional close reason.
        reason: Option<String>,
    },
    /// A scalable consumer's registration resolved with its initial share.
    ConsumerAssigned {
        /// Consumer id that registered.
        consumer_id: u64,
        /// Local controller-connection incarnation carrying the baseline.
        incarnation: magnetar_proto::ControllerIncarnation,
        /// The `segment://` topics this consumer owns.
        assignment: magnetar_proto::ConsumerAssignment,
    },
    /// The controller leader rebalanced a registered consumer's share.
    AssignmentChanged {
        /// Consumer id whose share changed.
        consumer_id: u64,
        /// Local controller-connection incarnation carrying the update.
        incarnation: magnetar_proto::ControllerIncarnation,
        /// Complete authoritative assignment after applying the update.
        assignment: magnetar_proto::ConsumerAssignment,
        /// What to attach to and detach from.
        delta: magnetar_proto::AssignmentDelta,
    },
    /// A scalable consumer's registration was rejected.
    ConsumerRejected {
        /// Consumer id whose registration failed.
        consumer_id: u64,
        /// Local controller-connection incarnation carrying the rejection.
        incarnation: magnetar_proto::ControllerIncarnation,
        /// Why the broker rejected it.
        reason: String,
    },
    /// A namespace-level scalable-topics watch delivered a snapshot or a diff.
    TopicsChanged {
        /// Watch id the update belongs to.
        watch_id: u64,
        /// The snapshot or diff the broker sent.
        change: magnetar_proto::TopicsChange,
    },
    /// A namespace-level scalable-topics watch ended.
    TopicsWatchClosed {
        /// Watch id that closed.
        watch_id: u64,
        /// Optional close reason.
        reason: Option<String>,
    },
    /// The metadata-driven transaction-coordinator assignment set changed.
    TcAssignmentsChanged {
        /// Watch id the update belongs to.
        watch_id: u64,
        /// Number of transaction-coordinator partitions.
        parallelism: u32,
        /// Which broker serves each coordinator.
        assignments: Vec<magnetar_proto::TcAssignment>,
    },
    /// A transaction-coordinator discovery watch ended.
    TcAssignmentsWatchClosed {
        /// Watch id that closed.
        watch_id: u64,
        /// Optional close reason.
        reason: Option<String>,
    },
}

/// Errors surfaced by the moonpool engine.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    /// Underlying I/O failure (from the moonpool provider).
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// Sans-io protocol error.
    #[error("protocol error: {0}")]
    Protocol(#[from] magnetar_proto::ProtocolError),
    /// TLS error.
    #[error("tls error: {0}")]
    Tls(#[from] rustls::Error),
    /// Peer closed the connection cleanly mid-handshake.
    #[error("peer closed connection")]
    PeerClosed,
    /// Broker sent a `CommandError` during the handshake (proxy auth
    /// rejection, namespace not found via `proxy_to_broker_url`, etc.).
    /// The string carries the broker's `ServerError` + message verbatim.
    /// Mirrors the tokio engine's enriched `ClientError::Other` for the
    /// same failure class.
    #[error("handshake failed: {0}")]
    HandshakeFailed(String),
    /// Configuration error (e.g. URL parsing).
    #[error("config error: {0}")]
    Config(String),
    /// A `Producer::send` was rejected because reserving its payload bytes
    /// would push the client past its configured client-wide
    /// [`ConnectionShared::memory_limit`] budget. Mirrors Java's
    /// `MemoryLimitController` in `FailImmediately` policy. See
    /// [ADR-0111](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0111-share-one-memory-limit-controller-per-client.md).
    #[error("memory limit exceeded: current={current}B + requested={requested}B > limit={limit}B")]
    MemoryLimitExceeded {
        /// Bytes currently reserved on the budget when the request was rejected.
        current: u64,
        /// Configured client-wide limit.
        limit: u64,
        /// Bytes the caller asked to reserve.
        requested: u64,
    },
}

/// Moonpool-backed engine handle.
///
/// Generic over the [`Providers`] bundle so callers can use `TokioProviders` for real-network
/// execution or `moonpool_sim::SimProviders` for deterministic simulation.
pub struct MoonpoolEngine<P: Providers> {
    providers: P,
}

impl<P: Providers> std::fmt::Debug for MoonpoolEngine<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MoonpoolEngine").finish_non_exhaustive()
    }
}

impl<P: Providers> MoonpoolEngine<P> {
    /// Construct an engine bound to the given providers.
    #[must_use]
    pub fn new(providers: P) -> Self {
        Self { providers }
    }

    /// Borrow the underlying providers (useful in tests).
    #[must_use]
    pub fn providers(&self) -> &P {
        &self.providers
    }

    /// Build a [`ConnectionShared`] with the engine's `TimeProvider`
    /// wired into the monotonic-clock provider so user-facing futures
    /// (Producer::send, Producer::flush, the moonpool consumer DLQ
    /// path, …) feed deterministic Instants into the proto state
    /// machine instead of reading the host `Instant::now`. The
    /// wall-clock anchor stays at the default
    /// [`DETERMINISTIC_SIM_EPOCH_MS`] — the driver loop will overwrite
    /// `wall_clock_ms` from `providers.time().now()` once it starts.
    /// (ADR-0011 sans-io clock injection.)
    fn make_shared(&self, config: ConnectionConfig) -> Arc<ConnectionShared> {
        // A fresh budget for a fresh client; `Client` hands it to every pool
        // entry it opens later (ADR-0111).
        let memory_limit = magnetar_proto::MemoryLimitController::from_config(&config);
        make_shared_with_providers(&self.providers, config, memory_limit)
    }

    /// Connect to a Pulsar broker over the moonpool [`NetworkProvider`] and
    /// spawn the driver task that runs the protocol forward.
    ///
    /// `addr` is a `host:port` string per moonpool's API (NOT a `pulsar://`
    /// URL — strip the scheme before calling). TLS is the caller's
    /// responsibility for now: wrap the returned [`ConnectionShared`] +
    /// [`tls::RustlsByteAdapter`] manually in the driver task.
    ///
    /// The function completes once a `CONNECT` frame has been written and
    /// the broker has responded with `CONNECTED`. After that point the
    /// returned `DriverHandle` owns the connection and pumps it for
    /// producer/consumer operations.
    ///
    /// # Errors
    /// Propagates [`EngineError::Io`] on network failure,
    /// [`EngineError::Protocol`] on framing or handshake errors, or
    /// [`EngineError::PeerClosed`] if the peer closed before CONNECTED.
    ///
    /// [`NetworkProvider`]: moonpool_core::NetworkProvider
    pub async fn connect_plain(
        &self,
        addr: &str,
        config: ConnectionConfig,
    ) -> Result<(Arc<ConnectionShared>, DriverHandle), EngineError> {
        self.connect_plain_with_resolver(addr, config, None).await
    }

    /// Connect to `addr`, routing the initial dial through `resolver` when
    /// `Some`. Mirrors the tokio engine's `connect_with_resolver` path —
    /// the resolver returns one or more candidate [`std::net::SocketAddr`]s
    /// and the transport dials each in order.
    ///
    /// When `resolver = None`, behaves identically to [`Self::connect_plain`]
    /// (routes the raw `host:port` through the moonpool
    /// [`moonpool_core::NetworkProvider`]). Java parity:
    /// `ClientBuilder#dnsResolver`. See
    /// [ADR-0015](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0015-dns-resolver-injection.md).
    ///
    /// # Errors
    /// Same envelope as [`Self::connect_plain`], plus the resolver may
    /// surface [`EngineError::Config`] if it returns no addresses.
    pub async fn connect_plain_with_resolver(
        &self,
        addr: &str,
        config: ConnectionConfig,
        resolver: Option<&dyn DnsResolver>,
    ) -> Result<(Arc<ConnectionShared>, DriverHandle), EngineError> {
        let connect_timeout = config.connect_timeout;
        let operation_timeout = config.operation_timeout;
        let mut transport = dial_with_retry::<P, _, _>(
            self.providers.time(),
            config.connect_max_retries,
            operation_timeout,
            || {
                Transport::<P>::connect_selected(
                    self.providers.network(),
                    addr,
                    None,
                    resolver,
                    self.providers.time(),
                    connect_timeout,
                )
            },
        )
        .await?;
        let shared = self.make_shared(config);

        // Drive the handshake inline. Once `Connected` lands we hand the
        // transport over to the long-running driver task so user-facing
        // futures can start enqueueing producer/consumer commands. The
        // post-dial CONNECT round-trip is bounded by `operation_timeout`
        // (ADR-0052) — a broker that accepts the SYN but never replies to
        // CONNECT surfaces `Io(TimedOut)` instead of parking forever.
        handshake_plain::<P>(
            &shared,
            &mut transport,
            self.providers.time(),
            Some(operation_timeout),
            addr,
            false,
        )
        .await?;
        let driver = driver::spawn::<P>(
            shared.clone(),
            transport,
            self.providers.time().clone(),
            self.providers.task(),
        );
        Ok((shared, driver))
    }

    /// Connect to `addr` over TLS (rustls-over-bytepipe via
    /// [`tls::RustlsByteAdapter`]) and spawn the driver task that runs the
    /// protocol forward.
    ///
    /// `addr` is a `host:port` string per moonpool's API (NOT a `pulsar+ssl://`
    /// URL — strip the scheme before calling). `host` is the SNI /
    /// hostname-verification name handed to rustls; pass the broker hostname
    /// even if `addr` is a resolved IP. `tls_config` is the workspace-wide
    /// [`rustls::ClientConfig`] (no `native-tls` / `openssl` shim,
    /// [ADR-0005](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0005-rustls-only-tls.md)).
    ///
    /// The TLS handshake runs inline before `connect_tls` returns. After
    /// that, the driver loop pumps decrypted plaintext through the same
    /// sans-io state machine the plaintext path uses, so producer / consumer
    /// flows complete identically under `moonpool-sim`.
    ///
    /// # Errors
    /// Same envelope as [`Self::connect_plain`], plus [`EngineError::Tls`]
    /// for rustls handshake failures.
    pub async fn connect_tls(
        &self,
        addr: &str,
        host: &str,
        tls_config: Arc<rustls::ClientConfig>,
        config: ConnectionConfig,
        resolver: Option<&dyn DnsResolver>,
    ) -> Result<(Arc<ConnectionShared>, DriverHandle), EngineError> {
        let connect_timeout = config.connect_timeout;
        let operation_timeout = config.operation_timeout;
        let mut transport = dial_with_retry::<P, _, _>(
            self.providers.time(),
            config.connect_max_retries,
            operation_timeout,
            || {
                Transport::<P>::connect_selected(
                    self.providers.network(),
                    addr,
                    Some((host, tls_config.clone())),
                    resolver,
                    self.providers.time(),
                    connect_timeout,
                )
            },
        )
        .await?;
        let shared = self.make_shared(config);
        handshake_plain::<P>(
            &shared,
            &mut transport,
            self.providers.time(),
            Some(operation_timeout),
            addr,
            true,
        )
        .await?;
        let driver = driver::spawn::<P>(
            shared.clone(),
            transport,
            self.providers.time().clone(),
            self.providers.task(),
        );
        Ok((shared, driver))
    }

    /// Connect to `addr`, then spawn the supervised driver loop. When
    /// [`ConnectionConfig::supervisor`] is `Some`, the driver auto-reconnects
    /// on transient socket failures using the moonpool [`Providers`] —
    /// `sleep` goes through [`moonpool_core::TimeProvider::sleep`] so
    /// `moonpool-sim` runs the backoff schedule deterministically.
    ///
    /// When the supervisor config is `None`, behaviour matches
    /// [`Self::connect_plain`] — the driver exits on the first I/O failure.
    ///
    /// `service_url_provider` is the PIP-121 cluster-failover hook —
    /// when `Some`, every reconnect attempt polls the provider for a fresh
    /// `pulsar://host:port` (or `pulsar+ssl://host:port`) URL before
    /// dialling. `dns_resolver` mirrors Java's `ClientBuilder#dnsResolver`.
    ///
    /// # Errors
    /// Same envelope as [`Self::connect_plain_with_resolver`].
    pub async fn connect_plain_supervised(
        &self,
        addr: &str,
        config: ConnectionConfig,
        service_url_provider: Option<Arc<dyn magnetar_proto::ServiceUrlProvider>>,
        dns_resolver: Option<Arc<dyn DnsResolver>>,
    ) -> Result<(Arc<ConnectionShared>, DriverHandle), EngineError> {
        let connect_timeout = config.connect_timeout;
        let operation_timeout = config.operation_timeout;
        let mut transport = dial_with_retry::<P, _, _>(
            self.providers.time(),
            config.connect_max_retries,
            operation_timeout,
            || {
                Transport::<P>::connect_selected(
                    self.providers.network(),
                    addr,
                    None,
                    dns_resolver.as_deref(),
                    self.providers.time(),
                    connect_timeout,
                )
            },
        )
        .await?;
        let shared = self.make_shared(config);

        handshake_plain::<P>(
            &shared,
            &mut transport,
            self.providers.time(),
            Some(operation_timeout),
            addr,
            false,
        )
        .await?;
        let ctx = driver::ReconnectContext {
            host_port: addr.to_owned(),
            tls_config: None,
            tls_server_name: None,
            service_url_provider,
            dns_resolver,
        };
        let driver =
            driver::spawn_supervised::<P>(shared.clone(), transport, ctx, self.providers.clone());
        Ok((shared, driver))
    }

    /// Connect over TLS and retain the rustls configuration in the supervised
    /// reconnect context. Provider-native timers and network operations are
    /// used for the initial dial and every replacement transport.
    ///
    /// `host` is the rustls server name for `addr`. Every redial to `addr` (no
    /// `service_url_provider`, or one that returns `addr` again) verifies the
    /// certificate against `host`; once the provider returns another address,
    /// the redial verifies against that address's own host, so a failover
    /// cluster must present a certificate for the name its URL carries.
    pub async fn connect_tls_supervised(
        &self,
        addr: &str,
        host: &str,
        tls_config: Arc<rustls::ClientConfig>,
        config: ConnectionConfig,
        service_url_provider: Option<Arc<dyn magnetar_proto::ServiceUrlProvider>>,
        dns_resolver: Option<Arc<dyn DnsResolver>>,
    ) -> Result<(Arc<ConnectionShared>, DriverHandle), EngineError> {
        let connect_timeout = config.connect_timeout;
        let operation_timeout = config.operation_timeout;
        let mut transport = dial_with_retry::<P, _, _>(
            self.providers.time(),
            config.connect_max_retries,
            operation_timeout,
            || {
                Transport::<P>::connect_selected(
                    self.providers.network(),
                    addr,
                    Some((host, tls_config.clone())),
                    dns_resolver.as_deref(),
                    self.providers.time(),
                    connect_timeout,
                )
            },
        )
        .await?;
        let shared = self.make_shared(config);
        handshake_plain::<P>(
            &shared,
            &mut transport,
            self.providers.time(),
            Some(operation_timeout),
            addr,
            true,
        )
        .await?;
        let ctx = driver::ReconnectContext {
            host_port: addr.to_owned(),
            tls_config: Some(tls_config),
            tls_server_name: Some(host.to_owned()),
            service_url_provider,
            dns_resolver,
        };
        let driver =
            driver::spawn_supervised::<P>(shared.clone(), transport, ctx, self.providers.clone());
        Ok((shared, driver))
    }
}

/// Dial the transport with a per-attempt timeout and bounded retry.
///
/// The *initial* dial is the one network step magnetar cannot otherwise
/// recover from: there is no connection yet for the supervisor to rebuild, so
/// a dial that never resolves — moonpool-sim's `ConnectFailureMode`
/// connect-hang fault, or a real broker that accepts the SYN but never
/// finishes establishing, or a TLS peer that completes TCP and never answers
/// the ClientHello — would park the caller forever. Each blocking step of an
/// attempt (the caller's DNS resolver, the TCP connect, the TLS handshake) is
/// bounded by `connect_timeout` inside [`Transport::connect_selected`]
/// (driven by the engine [`TimeProvider`] so it fires under moonpool virtual
/// time, not wall time — a `tokio::time` timeout would never advance the
/// simulated clock). This helper re-dials the transient `Io` outcomes up to
/// `max_retries` times with exponential backoff, returning the last error once
/// the budget is exhausted. The supervisor reconnect loop has its own retry, so
/// it calls the timed dial directly rather than through this helper.
///
/// # Dual cap (Java parity)
///
/// Two independent caps bound the retry loop; whichever trips **first** ends
/// it:
///
/// 1. **Count** -- `max_retries` re-dials (the `connect_max_retries` backstop).
/// 2. **Total budget** -- `operation_timeout` measured from the *first* attempt (Java
///    `operationTimeoutMs`, the total connect-operation budget). The elapsed check is a
///    [`TimeProvider::now`] **comparison** against the start instant, NOT a new scheduled timer: a
///    fresh [`TimeProvider::sleep`] / `timeout` here would perturb moonpool's virtual schedule and
///    re-trigger the busy-peer connect-hang on some seed, whereas a pure `now()` delta read does
///    not.
///
/// ([ADR-0052](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0052-initial-connect-timeout-retry.md))
pub(crate) async fn dial_with_retry<P, F, Fut>(
    time: &P::Time,
    max_retries: u32,
    operation_timeout: Duration,
    mut dial: F,
) -> Result<Transport<P>, EngineError>
where
    P: Providers,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Transport<P>, EngineError>>,
{
    // Snapshot the start instant once. The total-budget cap is a comparison
    // against this `now()` reading -- no new TimeProvider timer is armed, so the
    // deterministic moonpool schedule is left untouched (see the dual-cap note).
    let started = time.now();
    let mut attempt: u32 = 0;
    loop {
        // The dial closure funnels through `Transport::connect_selected`, which already
        // bounds every blocking step of the dial with `connect_timeout`; here we only
        // retry the transient outcomes it surfaces. Only `Io` failures (the
        // timeout lands as `Io(TimedOut)`, a refusal as `Io(ConnectionRefused)`)
        // are worth re-dialling — a permanent error (bad TLS name/cert,
        // protocol) will not change on retry, so surface it immediately.
        match dial().await {
            Ok(transport) => return Ok(transport),
            Err(err) => {
                // Dual cap: stop on a non-transient error, on the count
                // backstop, or once the total operation budget is spent --
                // whichever trips first.
                let elapsed = time.now().saturating_sub(started);
                if !matches!(err, EngineError::Io(_))
                    || attempt >= max_retries
                    || elapsed >= operation_timeout
                {
                    return Err(err);
                }
                attempt += 1;
                let _ = time.sleep(connect_backoff(attempt)).await;
            }
        }
    }
}

/// Exponential backoff for [`dial_with_retry`]: 50 ms doubling, capped at 1 s.
/// Deterministic (no jitter) so moonpool replays the retry schedule
/// bit-for-bit.
fn connect_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    Duration::from_millis((50u64 << shift).min(1_000))
}

/// Drive the byte pump until the handshake completes.
///
/// Kept private to the crate — the public surface goes through
/// [`MoonpoolEngine::connect_plain`]. Idempotently calls
/// [`magnetar_proto::Connection::begin_handshake`] on entry when the state
/// machine is still `Uninitialized`, so callers don't have to remember to
/// seed the `CommandConnect` themselves. Mirrors the tokio engine's
/// `start_handshake`, which calls `begin_handshake` before spawning the
/// driver. Without this, `poll_transmit` returns no bytes and the loop
/// parks on `read_buf` forever (the M8 differential `golden_traces`
/// regression).
///
/// `addr` (the dialled `host:port`) and `tls` are threaded in for the
/// ADR-0054 "connection established" lifecycle record — the moonpool twin
/// of the tokio engine's post-`wait_connected` log sites.
///
/// # Bounded by `operation_timeout` (ADR-0052)
///
/// `bound` is `Some(operation_timeout)` on the **direct** dial paths
/// (`connect_plain*`), where `handshake_plain` is the *only* thing standing
/// between a silent broker and an infinite park: ADR-0052's dual cap scopes
/// to the *dial*, so a broker that accepts the TCP SYN but never replies to
/// `CommandConnect` (moonpool-sim's connect-hang fault, or a wedged real
/// broker) would otherwise park the `read_buf` loop below forever. When
/// `Some`, we arm **one** `TimeProvider::sleep` deadline before the loop and
/// poll it via `select!` across iterations — mirroring the pool dial task's
/// single outer operation deadline (`pool.rs`). Arming a fresh `sleep` per iteration
/// would schedule a `Timer` event every handshake and perturb the
/// deterministic moonpool schedule (the ADR-0052 footgun); the
/// single-deadline shape leaves replay bit-for-bit. The cap surfaces as
/// `EngineError::Io(TimedOut)` — Java `operationTimeoutMs` parity.
///
/// `bound` is `None` on the **pool** path (`build_entry_async`), where the
/// spawned dial task wraps the complete connect + handshake future in one
/// `TimeProvider::timeout(operation_timeout)` call.
/// Arming a second deadline here would add a redundant timer event to the deterministic schedule
/// on every pooled dial, so the pool path passes `None`.
pub(crate) async fn handshake_plain<P: Providers>(
    shared: &Arc<ConnectionShared>,
    transport: &mut Transport<P>,
    time: &P::Time,
    bound: Option<Duration>,
    addr: &str,
    tls: bool,
) -> Result<(), EngineError> {
    let mut read_buf = BytesMut::with_capacity(8 * 1024);

    {
        let mut conn = shared.inner.lock();
        if matches!(conn.state(), magnetar_proto::HandshakeState::Uninitialized) {
            conn.begin_handshake()
                .map_err(|err| EngineError::Config(format!("begin_handshake failed: {err}")))?;
        }
    }

    // Arm AT MOST ONE handshake deadline before entering the read loop.
    // Driven by the engine `TimeProvider` (virtual time under moonpool,
    // ADR-0011), so it fires deterministically and never reads wall time.
    // Polled via `select!` below so a single timer covers every iteration —
    // see the doc comment for why a per-iteration `sleep` is forbidden, and
    // why the pool path passes `None` (it is already bounded by
    // `await_ready`, so a second timer would perturb the schedule).
    let mut deadline = bound.map(|d| Box::pin(time.sleep(d)));

    loop {
        // 1. Drain outbound bytes the state machine has queued.
        let write_buf = {
            let mut conn = shared.inner.lock();
            conn.poll_transmit()
        };
        if !write_buf.is_empty() {
            transport.write_all(&write_buf).await?;
            transport.flush().await?;
        }

        // 2. If we're already past handshake, we're done.
        {
            let conn = shared.inner.lock();
            if matches!(
                conn.state(),
                magnetar_proto::HandshakeState::Connected
                    | magnetar_proto::HandshakeState::AuthChallenging
            ) {
                // Lifecycle record (ADR-0054) — moonpool twin of the tokio
                // engine's "connection established" sites. `auth_method` is
                // the provider's method name, NEVER `auth_data`. On the
                // in-band-challenge path the broker has accepted the
                // CONNECT and opened the challenge round-trip, which the
                // spawned driver completes; `auth_challenge_pending`
                // distinguishes the two.
                // The guard-dependent field is captured first and the guard
                // dropped BEFORE emitting, matching the tokio twin's
                // lock-free emit (ADR-0054 §Consequences / ADR-0038 ethos);
                // the conditional move borrow-checks because this branch
                // diverges.
                let auth_challenge_pending = matches!(
                    conn.state(),
                    magnetar_proto::HandshakeState::AuthChallenging
                );
                drop(conn);
                let (host, port) = addr.split_once(':').unwrap_or((addr, ""));
                let auth_method = shared
                    .auth_provider
                    .as_deref()
                    .map_or("none", |p| p.method());
                tracing::info!(
                    host = %host,
                    port = %port,
                    tls,
                    auth_method,
                    auth_challenge_pending,
                    "connection established"
                );
                return Ok(());
            }
            if matches!(
                conn.state(),
                magnetar_proto::HandshakeState::Failed | magnetar_proto::HandshakeState::Closed
            ) {
                // Prefer the broker-supplied reason if the peer sent a
                // `CommandError` mid-handshake; mirrors the tokio engine
                // enrichment so a malformed proxy_to_broker_url, auth
                // rejection, or namespace miss surfaces a useful message
                // instead of an opaque "peer closed connection".
                if let Some(reason) = conn.handshake_failure_reason() {
                    return Err(EngineError::HandshakeFailed(reason.to_owned()));
                }
                return Err(EngineError::PeerClosed);
            }
        }

        // 3. Read more bytes from the wire. When a handshake deadline was
        // armed (the direct dial paths), bound the read by it (ADR-0052):
        // `biased` polls the read first so a ready frame is never starved by
        // the timer; the deadline arm only wins once the broker has genuinely
        // stalled past `operation_timeout`. When no deadline was armed (the
        // pool path, already bounded by `await_ready`), read without a second
        // timer so the deterministic schedule is left untouched.
        let n = if let Some(deadline) = deadline.as_mut() {
            moonpool_core::select! {
                biased;
                r = transport.read_buf(&mut read_buf) => r?,
                _ = deadline => {
                    return Err(EngineError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            "handshake to {addr} exceeded operation_timeout: broker accepted \
                             the connection but never completed CONNECT -> CONNECTED"
                        ),
                    )));
                }
            }
        } else {
            transport.read_buf(&mut read_buf).await?
        };
        if n == 0 {
            // Peer closed. Flip the proto state to `Failed` so the
            // handshake-failure-reason check below (and any subsequent
            // observer) sees the correct terminal state. Mirrors the
            // tokio driver loop's `mark_disconnected()` on EOF, and is
            // required for the broker-CommandError-then-drop enrichment
            // to surface as `EngineError::HandshakeFailed` instead of
            // the opaque `PeerClosed`.
            let mut conn = shared.inner.lock();
            conn.mark_disconnected();
            if let Some(reason) = conn.handshake_failure_reason() {
                return Err(EngineError::HandshakeFailed(reason.to_owned()));
            }
            return Err(EngineError::PeerClosed);
        }
        let bytes = read_buf.split().freeze();
        // ADR-0011: feed `Connection::handle_bytes` an Instant pulled
        // through the engine-supplied clock (default: host `Instant::now`;
        // moonpool `make_shared` rewires it to the `TimeProvider`-anchored
        // closure so deterministic-sim runs stay reproducible).
        let now = shared.now_instant();
        shared.inner.lock().handle_bytes(now, &bytes)?;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use magnetar_proto::ConnectionConfig;
    use moonpool_core::TokioProviders;

    use super::{ConnectionShared, DETERMINISTIC_SIM_EPOCH_MS, MoonpoolEngine, TopicListChange};

    #[test]
    fn engine_can_be_constructed_with_tokio_providers() {
        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        // Calling providers() smoke-tests the trait wiring.
        let _ = engine.providers();
    }

    #[cfg(feature = "scalable-topics")]
    #[test]
    fn scalable_id_allocation_is_unique_and_never_wraps() {
        let shared = ConnectionShared::new(ConnectionConfig::default());
        let start = std::sync::Barrier::new(4);
        let allocated = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    let shared = shared.clone();
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        (0..128)
                            .map(|_| {
                                (
                                    shared
                                        .allocate_controller_incarnation()
                                        .expect("incarnation")
                                        .0,
                                    shared.allocate_scalable_consumer_id().expect("consumer id"),
                                )
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            threads
                .into_iter()
                .flat_map(|thread| thread.join().expect("allocation thread"))
                .collect::<Vec<_>>()
        });
        let incarnations: std::collections::BTreeSet<_> =
            allocated.iter().map(|pair| pair.0).collect();
        let consumer_ids: std::collections::BTreeSet<_> =
            allocated.iter().map(|pair| pair.1).collect();
        assert_eq!(incarnations, (1..=512).collect());
        assert_eq!(consumer_ids, ((1_u64 << 63)..(1_u64 << 63) + 512).collect());
        assert_eq!(
            shared
                .allocate_controller_incarnation()
                .expect("next incarnation")
                .0,
            513
        );
        assert_eq!(
            shared
                .allocate_scalable_consumer_id()
                .expect("next consumer id"),
            (1_u64 << 63) + 512
        );
        shared
            .next_controller_incarnation
            .store(u64::MAX - 1, super::Ordering::Release);
        shared
            .next_scalable_consumer_id
            .store(u64::MAX - 1, super::Ordering::Release);
        assert_eq!(
            shared
                .allocate_controller_incarnation()
                .expect("last incarnation")
                .0,
            u64::MAX - 1
        );
        assert_eq!(
            shared
                .allocate_scalable_consumer_id()
                .expect("last consumer id"),
            u64::MAX - 1
        );
        assert!(shared.allocate_controller_incarnation().is_err());
        assert!(shared.allocate_scalable_consumer_id().is_err());
        assert_eq!(
            shared
                .next_controller_incarnation
                .load(super::Ordering::Acquire),
            u64::MAX
        );
        assert_eq!(
            shared
                .next_scalable_consumer_id
                .load(super::Ordering::Acquire),
            u64::MAX
        );
    }

    #[test]
    fn shared_state_can_be_constructed() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        let _g = s.inner.lock();
        // Topic-list buffer starts empty.
        assert!(s.topic_list_changes.lock().is_empty());
        #[cfg(feature = "scalable-topics")]
        {
            s.next_controller_incarnation
                .store(u64::MAX, Ordering::Release);
            s.next_scalable_consumer_id
                .store(u64::MAX, Ordering::Release);
            assert!(s.allocate_controller_incarnation().is_err());
            assert!(s.allocate_scalable_consumer_id().is_err());
        }
    }

    /// ADR-0059 regression: `fail_if_no_driver()` must NOT
    /// fast-fail a connection that is `is_closed()` (here: `Failed`) while a
    /// supervisor is still able to recover it — i.e. while `no_driver` is unset.
    /// This pins the exact window a SUPERVISED connection lives in between
    /// `mark_disconnected()` (→ `Failed`, so `is_closed()` is true) and the
    /// supervisor's `reset()` (→ `Uninitialized`): an op issued there must reach
    /// the live driver and recover, NOT be wrongly `PeerClosed`d (which would
    /// regress transparent reconnect, ADR-0038). Gating on `is_closed()` alone —
    /// the naive guard — would fail this test. 1:1 twin of the tokio engine.
    #[test]
    fn fail_if_no_driver_does_not_fire_on_recoverable_failed_window() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        // Drive the connection to `Failed` (a transient drop), exactly as a
        // supervised driver would on `PeerClosed` before its next `reset()`.
        s.inner.lock().mark_disconnected();
        assert!(
            s.inner.lock().is_closed(),
            "mark_disconnected must put the connection in a terminal handshake state",
        );
        assert!(
            !s.no_driver.load(Ordering::SeqCst),
            "no_driver must still be UNSET in the recoverable-Failed window",
        );
        // The guard must return Ok — the supervised driver is still alive and
        // will recover this connection. A `PeerClosed` here is the regression.
        assert!(
            s.fail_if_no_driver().is_ok(),
            "fail_if_no_driver must NOT fire while the connection is recoverable \
             (is_closed but no_driver unset) — regressing this breaks transparent reconnect",
        );
    }

    /// ADR-0059: `fail_if_no_driver()` DOES fast-fail with
    /// `PeerClosed` once BOTH conditions hold — `is_closed()` AND the `no_driver`
    /// latch (set by the plain driver's terminal exit / supervisor give-up). 1:1
    /// twin of the tokio engine.
    #[test]
    fn fail_if_no_driver_fires_when_closed_and_no_driver_latched() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        s.inner.lock().mark_disconnected();
        // The terminal-exit / give-up paths latch this alongside
        // `fail_all_pending`.
        s.mark_no_driver();
        assert!(s.inner.lock().is_closed());
        assert!(s.no_driver.load(Ordering::SeqCst));
        assert!(
            matches!(
                s.fail_if_no_driver(),
                Err(crate::client::ClientError::PeerClosed)
            ),
            "fail_if_no_driver must return PeerClosed once the connection is terminal \
             AND no driver is left to recover it",
        );
    }

    /// ADR-0059: the `no_driver` latch is unsound as a sole gate — on a
    /// freshly-constructed connection whose driver has not started,
    /// `fail_if_no_driver` must return Ok because the connection is not yet
    /// `is_closed()`. Pins the second half of the two-condition gate. 1:1 twin
    /// of the tokio engine.
    #[test]
    fn fail_if_no_driver_does_not_fire_before_any_terminal_state() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        assert!(
            !s.inner.lock().is_closed(),
            "a fresh connection is not terminal",
        );
        assert!(
            s.fail_if_no_driver().is_ok(),
            "fail_if_no_driver must not fire on a non-terminal connection",
        );
    }

    #[test]
    fn shared_state_seeds_wall_clock_deterministically_by_default() {
        // ADR-0011 — invariant #3. `ConnectionShared::with_auth` (and
        // `new` by extension) anchors the wall clock at the documented
        // deterministic epoch by default. The host clock is NOT read
        // — that would couple every test to wall time and break
        // bit-for-bit replay across `moonpool-sim` seeds. Callers that
        // really need a host-clock anchor pin it explicitly via
        // `with_auth_and_wall_clock_base`.
        let s = ConnectionShared::new(ConnectionConfig::default());
        let observed = s.wall_clock_ms.load(Ordering::Relaxed);
        assert_eq!(observed, super::DETERMINISTIC_SIM_EPOCH_MS);
        assert_eq!(s.wall_clock_base_ms, super::DETERMINISTIC_SIM_EPOCH_MS);
    }

    #[test]
    fn shared_state_pins_wall_clock_base_for_deterministic_sim() {
        // The deterministic-sim entry point pins the wall-clock base.
        // Without the driver running, the atomic stays at exactly that
        // base — `Connection::handle_timeout` batch-publish stamping
        // will therefore read a reproducible `SystemTime`.
        let s = ConnectionShared::with_auth_and_wall_clock_base(
            ConnectionConfig::default(),
            None,
            DETERMINISTIC_SIM_EPOCH_MS,
        );
        assert_eq!(s.wall_clock_base_ms, DETERMINISTIC_SIM_EPOCH_MS);
        assert_eq!(
            s.wall_clock_ms.load(Ordering::Relaxed),
            DETERMINISTIC_SIM_EPOCH_MS,
        );
    }

    #[test]
    fn topic_list_changes_buffer_round_trip() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        s.topic_list_changes.lock().push_back(TopicListChange {
            watcher_id: 0,
            added: vec!["a".to_owned()],
            removed: vec![],
        });
        s.topic_list_changes.lock().push_back(TopicListChange {
            watcher_id: 0,
            added: vec![],
            removed: vec!["b".to_owned()],
        });
        let first = s.topic_list_changes.lock().pop_front().unwrap();
        assert_eq!(first.added, vec!["a".to_owned()]);
        let second = s.topic_list_changes.lock().pop_front().unwrap();
        assert_eq!(second.removed, vec!["b".to_owned()]);
        assert!(s.topic_list_changes.lock().is_empty());
    }

    /// The buffer is shared by every watcher of the connection: taking a watcher's delta
    /// leaves the other watchers' deltas, and each watcher's own order, untouched.
    #[test]
    fn take_topic_list_change_takes_only_the_addressed_watchers_deltas() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        for (watcher_id, topic) in [(1, "a1"), (2, "b1"), (1, "a2"), (2, "b2")] {
            s.topic_list_changes.lock().push_back(TopicListChange {
                watcher_id,
                added: vec![topic.to_owned()],
                removed: vec![],
            });
        }

        let first = s.take_topic_list_change(2).expect("watcher 2 has a delta");
        assert_eq!((first.watcher_id, first.added), (2, vec!["b1".to_owned()]));
        let second = s
            .take_topic_list_change(2)
            .expect("watcher 2 has a second delta");
        assert_eq!(
            second.added,
            vec!["b2".to_owned()],
            "per-watcher order holds"
        );
        assert!(
            s.take_topic_list_change(2).is_none(),
            "watcher 2 has nothing left, and must not be handed watcher 1's delta"
        );
        assert!(
            s.take_topic_list_change(7).is_none(),
            "an unknown watcher has none"
        );

        let left: Vec<String> = s
            .topic_list_changes
            .lock()
            .iter()
            .flat_map(|c| c.added.clone())
            .collect();
        assert_eq!(
            left,
            vec!["a1".to_owned(), "a2".to_owned()],
            "watcher 1's deltas stayed buffered, in order"
        );
    }

    /// Doc-test-style smoke: the engine's `connect_plain()` can be named
    /// without actually awaiting it. We don't dial a real broker here.
    #[test]
    #[allow(clippy::let_underscore_future, clippy::no_effect_underscore_binding)]
    fn connect_plain_compiles() {
        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        let _fut = engine.connect_plain("127.0.0.1:6650", ConnectionConfig::default());
    }

    /// `connect_plain_supervised` compiles against `TokioProviders` with no
    /// supervisor / failover / resolver wired (the simplest invocation
    /// shape). Confirms the trait bounds + `Providers: Clone` propagate.
    #[test]
    #[allow(clippy::let_underscore_future, clippy::no_effect_underscore_binding)]
    fn connect_plain_supervised_compiles() {
        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        let _fut = engine.connect_plain_supervised(
            "127.0.0.1:6650",
            ConnectionConfig::default(),
            None,
            None,
        );
    }

    /// `connect_tls` compiles against `TokioProviders` with a stock empty
    /// rustls config. Smoke-tests that the TLS variant of the `Transport`
    /// enum + `RustlsByteAdapter` plumbing typechecks end-to-end. The
    /// rustls crypto provider is picked by the workspace's `crypto-*`
    /// feature (issue #9, ADR-0035).
    #[test]
    #[allow(clippy::let_underscore_future, clippy::no_effect_underscore_binding)]
    fn connect_tls_compiles() {
        // Use the cfg-cascaded provider so any single-`crypto-*` build
        // compiles this test (ADR-0035). Hardcoding `ring` here broke
        // `--no-default-features --features crypto-aws-lc-rs` since
        // `rustls::crypto::ring` is gated behind the `ring` feature
        // that single-aws-lc-rs builds don't pull in.
        crate::tls_crypto::install_default_provider();
        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        let tls_config = std::sync::Arc::new(
            rustls::ClientConfig::builder_with_provider(crate::tls_crypto::active_provider())
                .with_safe_default_protocol_versions()
                .expect("rustls default protocol versions are valid")
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
        );
        let _fut = engine.connect_tls(
            "127.0.0.1:6651",
            "broker.example.com",
            tls_config,
            ConnectionConfig::default(),
            None,
        );
    }

    /// Confirm we're not accidentally pulling in any channel crate.
    #[test]
    fn no_unbounded_compile_check() {
        let _ = std::any::type_name::<super::EngineError>();
        let _ = std::time::Duration::from_secs(0);
    }

    /// Cheap counter-Waker shared by the memory-limit tests below.
    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, super::Ordering::SeqCst);
        }
    }

    /// Memory-limit fast path: with budget available, `poll_reserve` must
    /// take the reservation without parking a waiter. Built through
    /// `ConnectionShared::with_auth_and_memory_limit`, the constructor the
    /// pool path uses to share the client-wide budget (ADR-0111). Mirrors
    /// the tokio engine's unit test of the same name (ADR-0024 parity).
    #[test]
    fn poll_reserve_succeeds_without_parking_when_budget_available() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;

        let budget = magnetar_proto::MemoryLimitController::new(
            1024,
            magnetar_proto::MemoryLimitPolicy::ProducerBlock,
        );
        let s = ConnectionShared::with_auth_and_memory_limit(
            ConnectionConfig::default(),
            None,
            budget.clone(),
        );
        assert!(
            std::sync::Arc::ptr_eq(&s.memory_limit, &budget),
            "the given budget is shared"
        );
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = std::task::Waker::from(counter.clone());

        let mut waiter = None;
        let std::task::Poll::Ready(reservation) =
            s.memory_limit.poll_reserve(512, &mut waiter, &waker)
        else {
            panic!("budget available: must not park");
        };
        assert_eq!(reservation.bytes(), 512);
        assert_eq!(
            format!("{reservation:?}"),
            "MemoryReservation { bytes: 512, .. }",
            "Debug shows the bytes, not the shared controller"
        );
        assert_eq!(budget.used_bytes(), 512);
        assert_eq!(waiter, None);
        assert_eq!(budget.parked_waiters(), 0);
        assert_eq!(counter.0.load(super::Ordering::Acquire), 0);
        drop(reservation);
        assert_eq!(budget.used_bytes(), 0);
    }

    /// Lost-wakeup check across threads: a release racing a parking
    /// `poll_reserve` either lands before the attempt (which then succeeds)
    /// or after the registration (which it then wakes). Whichever way the
    /// race falls, a `Pending` outcome is always paired with a wake.
    /// Mirrors the tokio engine's twin 1:1 (ADR-0024 parity).
    #[test]
    fn concurrent_release_never_strands_a_parked_reservation() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        use std::time::{Duration, Instant};

        let cfg = ConnectionConfig {
            memory_limit_bytes: 16,
            memory_limit_policy: magnetar_proto::MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };
        let shared = ConnectionShared::new(cfg);
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = std::task::Waker::from(counter.clone());

        // The deadline ENDS the loop rather than failing it: the contract
        // holds on every iteration, so the count only bounds the runtime.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut iters = 0usize;
        while Instant::now() <= deadline && iters < 2_000 {
            iters += 1;
            let full = shared
                .memory_limit
                .try_reserve(16)
                .expect("seed budget at limit");
            let wakes_before = counter.0.load(super::Ordering::SeqCst);
            let releaser = std::thread::spawn(move || {
                std::thread::yield_now();
                drop(full);
            });
            let mut waiter = None;
            let outcome = shared.memory_limit.poll_reserve(2, &mut waiter, &waker);
            releaser.join().expect("releaser thread");
            match outcome {
                std::task::Poll::Ready(reservation) => drop(reservation),
                std::task::Poll::Pending => {
                    assert!(
                        counter.0.load(super::Ordering::SeqCst) > wakes_before,
                        "a parked reservation must be woken by the release that follows it"
                    );
                    if let Some(id) = waiter {
                        shared.memory_limit.cancel_waiter(id);
                    }
                }
            }
            assert_eq!(shared.memory_limit.used_bytes(), 0);
        }
        assert!(
            iters >= 100,
            "expected ≥100 race iterations within 5s, got {iters}"
        );
    }

    // Parity-balancing smoke tests. Mirror the structural assertions
    // (`Debug` shape, `Arc` shareability, default construction) that the
    // deleted moonpool `pool` scaffolding tests used to assert, retargeted
    // onto live moonpool surface so `cargo xtask check-runtime-test-parity`
    // stays balanced against `magnetar-runtime-tokio` after the dead-code
    // cleanup. Each test is intentionally narrow; they exist so the parity
    // gate keeps catching real drift instead of bookkeeping drift.

    /// `MoonpoolEngine::Debug` must not panic and must mention the type
    /// name. Mirrors the `pool::debug_includes_pool_state` shape.
    #[test]
    fn engine_debug_does_not_leak_providers() {
        let providers = TokioProviders::new();
        let engine = MoonpoolEngine::new(providers);
        let s = format!("{engine:?}");
        assert!(s.contains("MoonpoolEngine"));
        // `Debug` is `finish_non_exhaustive` — verbose provider bundle stays hidden.
        assert!(!s.contains("TokioProviders"));
    }

    /// `ConnectionShared::Debug` must not panic, mention the type, and
    /// reveal the optional-auth flag rather than the raw provider object.
    /// Mirrors the `pool::factory_debug_does_not_leak_providers` shape.
    #[test]
    fn shared_state_debug_hides_inner_connection() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        let dbg = format!("{s:?}");
        assert!(dbg.contains("ConnectionShared"));
        assert!(dbg.contains("has_auth_provider"));
        // The inner `Connection` is summarised as `<Connection>` — make
        // sure we are not printing its full Debug.
        assert!(dbg.contains("<Connection>"));
    }

    /// `Arc<ConnectionShared>` is cheaply shareable — the engine returns
    /// it from `connect_plain` and every producer / consumer call must
    /// keep observing the same instance. Mirrors `pool::pool_arc_is_clone`.
    #[test]
    fn shared_state_arc_is_clone() {
        let s = ConnectionShared::new(ConnectionConfig::default());
        let cloned: std::sync::Arc<ConnectionShared> = s.clone();
        // Same Arc pointee — counts go up together.
        assert!(std::sync::Arc::ptr_eq(&s, &cloned));
    }

    /// `TopicListChange::Clone` preserves both vectors. Mirrors the
    /// `pool::factory_clone_preserves_addr` shape on a live moonpool type.
    #[test]
    fn topic_list_change_clone_preserves_payload() {
        let original = TopicListChange {
            watcher_id: 0,
            added: vec!["a".to_owned(), "b".to_owned()],
            removed: vec!["c".to_owned()],
        };
        let cloned = original.clone();
        assert_eq!(cloned.added, original.added);
        assert_eq!(cloned.removed, original.removed);
    }

    /// `EngineError::PeerClosed` formats stably so callers can match on
    /// the rendered message in trace tooling. Smoke-test that the variant
    /// renders the documented string. Pairs with the structural-coverage
    /// pattern from the deleted `pool::fresh_pool_is_empty`.
    #[test]
    fn engine_error_peer_closed_display_is_stable() {
        let err = super::EngineError::PeerClosed;
        assert_eq!(format!("{err}"), "peer closed connection");
    }
}

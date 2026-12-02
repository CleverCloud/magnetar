// SPDX-License-Identifier: Apache-2.0

//! Per-broker connection pool for the Apache Pulsar Proxy and for
//! multi-broker DIRECT routing (ADR-0039 — base proxy entry +
//! 2026-06-01 amendment).
//!
//! Two routing shapes share this pool, keyed on
//! `(logical_broker_url, physical_dial_address)`:
//!
//! 1. **Proxy-routed** (`proxy_through_service_url = true` on the lookup): every pool entry dials
//!    the same `physical` (the proxy on `service_url`); `CommandConnect.proxy_to_broker_url` is set
//!    to `logical` so the proxy forwards every frame on that connection to the resolved broker.
//!    (The original ADR-0039 case.)
//! 2. **Direct multi-broker** (`proxy_through_service_url = false` plus a `broker_service_url` that
//!    names a broker *other than* the bootstrap): the pool dials the resolved broker directly
//!    (`logical == physical`), `CommandConnect.proxy_to_broker_url` is **`None`** (we are talking
//!    directly to the broker, no proxy in the middle). The 2026-06-01 amendment to ADR-0039 wires
//!    this path so the second producer / consumer on a multi-broker cluster lands on the broker the
//!    lookup actually resolved to, instead of bouncing on the bootstrap with
//!    `ServerError::NotConnected "not served by this instance"`.
//!
//! Both shapes mirror the upstream Java client's
//! [`ConnectionPool`](https://github.com/apache/pulsar/blob/master/pulsar-client/src/main/java/org/apache/pulsar/client/impl/ConnectionPool.java)
//! key `(logical_address, physical_address)`. Each entry owns its own
//! supervised driver loop (ADR-0028 anti-thrash + ADR-0024 per-handle backoff
//! still apply unchanged) and stays in the pool until the `Client` closes — or until
//! its driver exits for good (a client without a supervisor, or a supervisor that gave up after
//! `max_attempts`), in which case the next open for that key replaces it with a fresh dial
//! instead of handing out the dead connection (ADR-0039, 2026-11-19 amendment).
//!
//! The pool is opt-in by topology: when every lookup answer reports
//! `proxy_through_service_url = false` and either omits the broker URL or
//! names the bootstrap broker, the pool stays empty and behaviour is
//! byte-identical to the pre-ADR-0039 single-connection client.
//!
//! See [ADR-0039](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0039-pulsar-proxy-multi-broker-connection-model.md)
//! for the design and [issue #15](https://github.com/CleverCloud/magnetar/issues/15)
//! for the motivating incident.

use std::collections::HashMap;
use std::sync::Arc;

use magnetar_proto::ConnectionConfig;
use magnetar_proto::lookup::{BrokerIdentity, RouteTarget};
use parking_lot::Mutex;

use crate::ConnectionShared;
use crate::dns::DnsResolver;
use crate::driver::{DriverHandle, ReconnectContext, spawn_supervised as spawn_supervised_driver};
use crate::error::ClientError;
use crate::transport::Transport;
use crate::url_parse::{ParsedUrl, Scheme};

/// Building blocks the pool re-uses when it has to lazily dial a new
/// `ConnectionShared`. Captures the same surface
/// [`crate::Client::connect_with_resolver_and_provider`] passes through, minus
/// the per-entry `proxy_to_broker_url` (which the pool sets itself when it
/// opens an entry).
#[derive(Clone)]
pub(crate) struct ConnectionFactory {
    /// The proxy / broker URL the bootstrap connection dialled. Every pool
    /// entry dials the **same** physical address — only the per-entry
    /// `CommandConnect.proxy_to_broker_url` differs. Mirrors the Java
    /// pool's `physicalAddress`.
    pub(crate) url: ParsedUrl,
    /// rustls config (shared `Arc`). `None` for plain `pulsar://` URLs.
    pub(crate) tls_config: Option<Arc<rustls::ClientConfig>>,
    /// Template `ConnectionConfig` cloned per entry. The pool overrides
    /// `proxy_to_broker_url` on the clone; everything else (auth, supervisor,
    /// memory limit, etc.) carries over.
    pub(crate) bootstrap_config: ConnectionConfig,
    /// Operation retry is runtime-owned rather than a public
    /// `ConnectionConfig` field, preserving source compatibility for
    /// downstream exhaustive config literals.
    pub(crate) operation_retry: Arc<Mutex<magnetar_proto::OperationRetryConfig>>,
    /// Opt-in bound on established re-attach attempts (issue #935, ADR-0157). Rides the
    /// factory like `operation_retry`, so every pool entry inherits the client's setting.
    pub(crate) established_reattach_limit: Arc<Mutex<Option<u32>>>,
    /// The client-wide publish memory budget (issue #867, ADR-0111). Every
    /// pool entry — proxy entry, `connections_per_broker` sibling or
    /// replacement — draws on this one controller, the one the bootstrap
    /// connection uses, so the configured bytes bound the whole client.
    /// Like `operation_retry` it rides the factory rather than a new
    /// `ConnectionConfig` field.
    pub(crate) memory_limit: Arc<magnetar_proto::MemoryLimitController>,
    /// The client-wide producer / consumer id source (issue #935, ADR-0157), the one the
    /// bootstrap connection numbers its handles from: every pool entry draws on it too, so
    /// an id is unique across the whole client and a handle can move between connections.
    pub(crate) handle_ids: Arc<magnetar_proto::HandleIdAllocator>,
    /// Optional in-band auth provider for `CommandAuthChallenge`. Each pool
    /// entry shares the same provider, so a refreshed token propagates
    /// naturally across every pinned broker connection.
    pub(crate) auth_provider: Option<Arc<dyn magnetar_proto::AuthProvider>>,
    /// PIP-121 `ServiceUrlProvider` — when set, the supervisor of every pool entry that dials the
    /// service address (a proxy entry or a bootstrap sibling) re-resolves the service URL via the
    /// provider on every reconnect attempt. An entry pinned to another broker (multi-broker
    /// DIRECT) never consults it and re-dials its own broker (ADR-0039).
    pub(crate) service_url_provider: Option<Arc<dyn magnetar_proto::ServiceUrlProvider>>,
    /// Pluggable DNS resolver (Java `ClientBuilder#dnsResolver`).
    pub(crate) dns_resolver: Option<Arc<dyn DnsResolver>>,
    /// The owning client's routing, stamped on every connection the pool opens so the retry
    /// leg of an established handle on it can re-home the handle (issue #935, ADR-0157). Set
    /// once by [`ProxyConnectionPool::set_routing`].
    pub(crate) routing: std::sync::OnceLock<std::sync::Weak<crate::client::Routing>>,
}

impl std::fmt::Debug for ConnectionFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `bootstrap_config` is omitted — `ConnectionConfig` is a verbose
        // bundle and the surface is meant for diagnostics, not full
        // round-tripping. `finish_non_exhaustive` silences
        // `clippy::missing_fields_in_debug`.
        f.debug_struct("ConnectionFactory")
            .field("url", &self.url)
            .field("tls", &self.tls_config.is_some())
            .field("has_auth_provider", &self.auth_provider.is_some())
            .field(
                "has_service_url_provider",
                &self.service_url_provider.is_some(),
            )
            .field("has_dns_resolver", &self.dns_resolver.is_some())
            .finish_non_exhaustive()
    }
}

/// Composite key — the Java client uses an `InetSocketAddress`-typed
/// `(logical, physical, randomKey)` triple
/// ([`ConnectionPool.Key`](https://github.com/apache/pulsar/blob/master/pulsar-client/src/main/java/org/apache/pulsar/client/impl/ConnectionPool.java#L99)).
/// magnetar mirrors it as `(logical, physical, connection_index)`. The
/// `connection_index ∈ [0, connections_per_broker)` is the
/// `connections_per_broker` fan-out (Java `ClientBuilder#connectionsPerBroker`,
/// issue #314, [ADR-0073]): [`crate::Client`] round-robins the index across
/// producers / consumers so a single logical producer fleet spreads its sends
/// over several independent broker connections instead of contending on one.
/// At the default `connections_per_broker = 1` the index is always `0`, so the
/// key collapses to the historical one-entry-per-`(logical, physical)` model
/// and behaviour is byte-identical to the pre-#314 client.
///
/// [ADR-0073]: https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0073-connections-per-broker.md
type PoolKey = (String, String, usize);

/// Tracking entry inside the pool. Owns the supervised driver handle so
/// `Client::close` can join every spawned task on shutdown.
struct Entry {
    shared: Arc<ConnectionShared>,
    /// `Some` while the driver is running; `None` after `Client::close` joined
    /// it. The handle is taken out under `entries_lock` + `driver` field's own
    /// `Mutex` discipline.
    driver: Mutex<Option<DriverHandle>>,
}

impl Entry {
    /// `true` once this entry's driver has exited for good (ADR-0059's `no_driver` latch: the plain
    /// driver's terminal exit, a user close, or the supervisor giving up after `max_attempts`).
    /// Nothing will ever serve the connection again, so the pool must not hand it out: any later
    /// open routed to it fails with `PeerClosed` for the rest of the client's life.
    ///
    /// Reads the latch alone, never `fail_if_no_driver`: that takes the connection mutex, and the
    /// pool consults this under its `entries` lock.
    fn is_dead(&self) -> bool {
        self.shared.is_no_driver()
    }
}

/// Own a just-spawned driver until its owner becomes reachable.
///
/// A [`DriverHandle`] dropped on its own detaches the Tokio task, which keeps the socket and
/// the connection state alive with nothing able to reach them. Cancelling `build_entry` (the
/// pool dial) or `Client::connect` / `Client::from_socket` (the bootstrap handshake) at any
/// await point after the spawn drops this guard and aborts that task. Once the owner — the pool
/// [`Entry`] or the [`crate::Client`] — is assembled, `take` transfers lifecycle ownership to it.
pub(crate) struct PendingDriverGuard(Option<DriverHandle>);

impl PendingDriverGuard {
    pub(crate) fn new(driver: DriverHandle) -> Self {
        Self(Some(driver))
    }

    pub(crate) fn take(&mut self) -> Option<DriverHandle> {
        self.0.take()
    }
}

impl Drop for PendingDriverGuard {
    fn drop(&mut self) {
        if let Some(driver) = self.0.as_ref() {
            driver.abort();
        }
    }
}

/// The drivers of the pool entries [`ProxyConnectionPool::begin_close`] has already told to
/// close. Joining them is the only step left, and the only one that can be cancelled.
pub(crate) struct ClosingEntries(Vec<DriverHandle>);

impl ClosingEntries {
    /// Wait for every closing entry's driver to exit. The join results are discarded: closing is
    /// best-effort.
    pub(crate) async fn join(self) {
        for handle in self.0 {
            let _ = handle.join().await;
        }
    }
}

/// Pool of `ConnectionShared` keyed by `(logical broker URL, physical dial
/// URL)`. See module docs.
pub(crate) struct ProxyConnectionPool {
    factory: ConnectionFactory,
    /// `parking_lot::Mutex` per ADR-0003 / repo convention. Critical sections
    /// are short (HashMap mutations + clones of `Arc<Entry>`).
    entries: Mutex<HashMap<PoolKey, Arc<Entry>>>,
}

impl std::fmt::Debug for ProxyConnectionPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let snapshot: Vec<_> = self.entries.lock().keys().cloned().collect();
        f.debug_struct("ProxyConnectionPool")
            .field("factory", &self.factory)
            .field("entries", &snapshot)
            .finish()
    }
}

impl ProxyConnectionPool {
    pub(crate) fn new(factory: ConnectionFactory) -> Arc<Self> {
        Arc::new(Self {
            factory,
            entries: Mutex::new(HashMap::new()),
        })
    }

    /// Hand the pool its client's routing, once, before any entry is opened.
    pub(crate) fn set_routing(&self, routing: std::sync::Weak<crate::client::Routing>) {
        let _ = self.factory.routing.set(routing);
    }

    pub(crate) fn set_operation_retry_config(&self, config: magnetar_proto::OperationRetryConfig) {
        *self.factory.operation_retry.lock() = config;
    }

    pub(crate) fn set_established_reattach_limit(&self, limit: Option<u32>) {
        *self.factory.established_reattach_limit.lock() = limit;
    }

    /// Snapshot of the currently-tracked `(logical, physical, index)` triples —
    /// used by tests and diagnostics.
    #[cfg(test)]
    pub(crate) fn keys(&self) -> Vec<(String, String, usize)> {
        self.entries.lock().keys().cloned().collect()
    }

    /// Get or lazily open the pool entry for `(logical, physical)`. The
    /// returned `Arc<ConnectionShared>` is **already handshaked** —
    /// `CommandConnected` has fired, so the caller can immediately queue
    /// `CommandProducer` / `CommandSubscribe` on it.
    ///
    /// `logical` is the broker URL the lookup resolved to (used as the
    /// `CommandConnect.proxy_to_broker_url` value on the proxy path).
    /// `physical` is the URL magnetar dials.
    ///
    /// `proxy_to_broker_url` controls the `CommandConnect.proxy_to_broker_url`
    /// field on the entry's CONNECT frame:
    ///
    /// * `Some(host_port)` — the proxy path (the value the Pulsar Proxy expects, `host:port` form,
    ///   no scheme). The pool entry rides on `physical` (= the proxy address) and the proxy
    ///   forwards each frame to the broker named in `proxy_to_broker_url`. Mirrors Java
    ///   `Commands.newConnect(..., targetBroker)`.
    /// * `None` — direct multi-broker routing. The pool entry dials `physical` (= the resolved
    ///   broker) directly, no proxy in the middle. ADR-0039 §"Multi-broker DIRECT routing
    ///   (2026-06-01)".
    ///
    /// `index` is the `connections_per_broker` fan-out slot (ADR-0073, issue #314): two callers
    /// asking for the same `(logical, physical)` but different `index` get distinct connections,
    /// so a logical producer fleet can spread its sends across several broker connections. The
    /// default `connections_per_broker = 1` always passes `index = 0`, collapsing back to one
    /// entry per `(logical, physical)`.
    ///
    /// Concurrency: if two callers race for the same key, only one connection
    /// is opened; the loser drops its half-built `Entry` and gets the
    /// winner's `Arc`.
    pub(crate) async fn get_or_open(
        &self,
        logical: &str,
        physical: &ParsedUrl,
        proxy_to_broker_url: Option<String>,
        index: usize,
    ) -> Result<Arc<ConnectionShared>, ClientError> {
        // Issue #935 (ADR-0157): the entry is named by the route that asked for it, exactly as
        // `magnetar_proto::lookup::target_identity` names a lookup answer — a proxied entry is
        // its backend broker even when it dials the bootstrap address with the bootstrap's own
        // `proxy_to_broker_url`.
        let route = match proxy_to_broker_url.as_deref() {
            Some(broker_url) => RouteTarget::Proxy(broker_url),
            None => RouteTarget::Direct(Some((&physical.host, physical.port))),
        };
        let identity = self.route_identity(route);
        self.get_or_open_as(logical, physical, proxy_to_broker_url, identity, index)
            .await
    }

    /// [`Self::get_or_open`] for an entry whose [`BrokerIdentity`] the caller already knows.
    async fn get_or_open_as(
        &self,
        logical: &str,
        physical: &ParsedUrl,
        proxy_to_broker_url: Option<String>,
        identity: Option<BrokerIdentity>,
        index: usize,
    ) -> Result<Arc<ConnectionShared>, ClientError> {
        let key: PoolKey = (
            logical.to_owned(),
            format!("{}:{}", physical.host, physical.port),
            index,
        );

        // Fast path — already open. An entry whose driver has exited is not "open": it falls
        // through to the slow path, which replaces it with a fresh dial.
        if let Some(entry) = self
            .entries
            .lock()
            .get(&key)
            .filter(|entry| !entry.is_dead())
        {
            return Ok(entry.shared.clone());
        }

        // Slow path — dial, handshake, register. `Transport::connect_with_resolver`
        // and the supervisor's handshake-wait both `.await`, so we MUST NOT
        // hold the entries-lock across them.
        let entry = self
            .build_entry(physical, proxy_to_broker_url, identity)
            .await?;

        // Race resolution: another caller may have populated the key while we
        // were dialling. A live winner stays; we drop ours. A dead entry (its driver
        // exited) is not a winner: ours replaces it.
        let replaced = {
            let mut entries = self.entries.lock();
            if let Some(existing) = entries.get(&key).filter(|existing| !existing.is_dead()) {
                let shared = existing.shared.clone();
                drop(entries);
                // Best-effort tear-down of the loser entry. The driver future
                // is still inside `entry.driver`; aborting it cleans up the
                // task.
                if let Some(handle) = entry.driver.lock().take() {
                    handle.abort();
                }
                {
                    let mut conn = entry.shared.inner.lock();
                    conn.close();
                }
                return Ok(shared);
            }
            // State-consistency: we reach this arm only when `key` is absent or holds a dead
            // entry, and the entries-lock has been held continuously since that `get`. Anything
            // else would mean a second registration races the same key (a pool-bookkeeping bug),
            // which would silently orphan a handshaked `ConnectionShared` + its supervised
            // driver. Cannot fire on legitimate broker/wire input — it is pure map bookkeeping
            // checked under the same lock.
            entries.insert(key, entry.clone())
        };
        // The replaced entry, if any, was dead: its driver already exited and failed every op
        // still pending on its `ConnectionShared`. There is nothing left to close or join, and
        // aborting the task could cut off the wake-ups it is still sending, so dropping the
        // handle is the whole teardown. It is dropped here, outside the entries-lock.
        debug_assert!(
            replaced.as_ref().is_none_or(|dead| dead.is_dead()),
            "pool entry insert clobbered a live entry — double registration for one key"
        );
        drop(replaced);
        Ok(entry.shared.clone())
    }

    /// Open (or reuse) an additional connection to the **bootstrap** broker for
    /// `connections_per_broker > 1` (ADR-0073, issue #314).
    ///
    /// `index` must be `≥ 1`: index `0` is the bootstrap connection itself,
    /// owned directly by [`crate::Client`] and never tracked in the pool. The
    /// sibling replicates the bootstrap CONNECT exactly — it dials the same
    /// physical address ([`ConnectionFactory::url`]) and carries the same
    /// `CommandConnect.proxy_to_broker_url` the bootstrap used (so a binary-proxy
    /// client opens additional proxy connections, a direct client additional
    /// direct ones). Entries are keyed `(bootstrap_authority, bootstrap_authority,
    /// index)`, disjoint from the proxy / multi-broker-direct entries (whose
    /// `logical` is the resolved broker URL).
    pub(crate) async fn get_or_open_bootstrap_sibling(
        &self,
        index: usize,
    ) -> Result<Arc<ConnectionShared>, ClientError> {
        let physical = self.factory.url.clone();
        let authority = format!("{}:{}", physical.host, physical.port);
        let proxy = self.factory.bootstrap_config.proxy_to_broker_url.clone();
        // A replica of the bootstrap connection reaches the bootstrap broker, whatever
        // `proxy_to_broker_url` the bootstrap carries (issue #935, ADR-0157).
        let identity =
            self.route_identity(RouteTarget::Direct(Some((&physical.host, physical.port))));
        self.get_or_open_as(&authority, &physical, proxy, identity, index)
            .await
    }

    /// The [`BrokerIdentity`] of the connection `route` names, through the one rule
    /// [`magnetar_proto::lookup::target_identity`] that owner resolution also applies.
    fn route_identity(&self, route: RouteTarget<'_>) -> Option<BrokerIdentity> {
        magnetar_proto::lookup::target_identity(route, self.factory.url.socket_addr(), None, true)
    }

    async fn build_entry(
        &self,
        physical: &ParsedUrl,
        proxy_to_broker_url: Option<String>,
        identity: Option<BrokerIdentity>,
    ) -> Result<Arc<Entry>, ClientError> {
        // Per-entry ConnectionConfig: clone the bootstrap, override
        // `proxy_to_broker_url` according to the routing shape:
        //   * `Some(host_port)` — proxy path, CONNECT carries the logical broker URL so the proxy
        //     can forward subsequent frames.
        //   * `None` — direct multi-broker path, CONNECT carries no `proxy_to_broker_url` (we are
        //     dialling the broker directly).
        // Everything else (auth, supervisor, memory limit, schema, etc.)
        // tracks the bootstrap config 1:1.
        let mut cfg = self.factory.bootstrap_config.clone();
        cfg.proxy_to_broker_url = proxy_to_broker_url;
        let connect_timeout = cfg.connect_timeout;
        let operation_timeout = cfg.operation_timeout;

        // Bound the initial pool dial with the `connect_timeout` chokepoint so a
        // hung dial surfaces as `Io(TimedOut)` instead of parking the pool entry
        // forever — mirrors the moonpool pool's `Transport::connect` chokepoint
        // (ADR-0052).
        let socket = Transport::connect_with_resolver(
            physical,
            self.factory.tls_config.clone(),
            self.factory.dns_resolver.as_deref(),
            connect_timeout,
        )
        .await?;

        let shared = ConnectionShared::with_auth_and_memory_limit(
            cfg,
            self.factory.auth_provider.clone(),
            self.factory.memory_limit.clone(),
        );
        shared
            .inner
            .lock()
            .set_operation_retry_config(self.factory.operation_retry.lock().clone());
        let limit = *self.factory.established_reattach_limit.lock();
        shared.inner.lock().set_established_reattach_limit(limit);
        shared
            .inner
            .lock()
            .set_handle_id_allocator(self.factory.handle_ids.clone());
        // Issue #935 (ADR-0157): the broker this entry reaches, and the routing its handles'
        // retry legs resolve owners through. Every entry a client dials has both, so each is
        // one expression, not an `if let` whose closing brace would carry the unreachable
        // `None` edge as an uncovered line (LLVM 23 line attribution).
        let _ = identity.map(|identity| shared.broker_identity.set(identity));
        let _ = self
            .factory
            .routing
            .get()
            .map(|routing| shared.routing.set(routing.clone()));

        // Kick off the CONNECT frame before the driver starts reading, so the
        // driver's first poll has something to flush.
        shared.inner.lock().begin_handshake()?;
        shared.driver_waker.notify_one();

        // A PIP-121 provider answers with the *service* URL, so only an entry that dials the
        // service address follows it: a proxy entry (it dials the proxy) and a bootstrap sibling
        // (a replica of the bootstrap connection, which follows the provider itself). An entry
        // pinned to another broker — the multi-broker DIRECT path, whose `physical` is what the
        // lookup resolved — re-dials that broker on a drop, so its supervisor must not consult
        // the provider: the redial would land on the service URL while the pool still files the
        // entry under its own broker (ADR-0039, DIRECT amendment). This is the complement of the
        // bootstrap-equality bypass of `Routing::resolve_direct_broker`, which sends a lookup that
        // resolves to the service address to the bootstrap instead of to a DIRECT entry.
        let dials_service_url =
            physical.host == self.factory.url.host && physical.port == self.factory.url.port;
        let ctx = ReconnectContext {
            url: physical.clone(),
            tls_config: self.factory.tls_config.clone(),
            service_url_provider: self
                .factory
                .service_url_provider
                .clone()
                .filter(|_| dials_service_url),
            dns_resolver: self.factory.dns_resolver.clone(),
        };
        let mut driver =
            PendingDriverGuard::new(spawn_supervised_driver(shared.clone(), socket, ctx));

        // Block until the new socket has finished its handshake — the caller
        // expects a ready-to-use connection — but bound the wait with
        // `operation_timeout`. A pool dial whose supervised connection storms on
        // a connect-hang (broker accepts the SYN but never CONNECTED) must
        // surface as a timeout ERROR so the operation terminates, instead of
        // parking forever. Java parity: `operationTimeoutMs` bounds the
        // operation, NOT the connection (a flaky connection keeps reconnecting).
        // Mirrors the moonpool pool's `get_or_open` `operation_timeout` deadline
        // (ADR-0052).
        let connected = tokio::time::timeout(
            operation_timeout,
            crate::client::wait_connected(shared.clone()),
        )
        .await;
        let connected = match connected {
            Ok(inner) => inner,
            Err(_elapsed) => {
                let (host, port) = physical.socket_addr();
                return Err(ClientError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "pool dial to {host}:{port} exceeded operation_timeout \
                         ({operation_timeout:?})"
                    ),
                )));
            }
        };
        connected?;

        // Lifecycle record (ADR-0054) — pool-entry flavour of the bootstrap
        // "connection established" in `client::start_supervised_handshake`.
        {
            let auth_method = shared
                .auth_provider
                .as_deref()
                .map_or("none", |p| p.method());
            tracing::info!(
                host = %physical.host,
                port = physical.port,
                tls = self.factory.tls_config.is_some(),
                auth_method,
                "connection established"
            );
        }

        Ok(Arc::new(Entry {
            shared,
            driver: Mutex::new(driver.take()),
        }))
    }

    /// First half of closing the pool, and the only half that must not be cancellable: drain the
    /// map, call `Connection::close` on **every** entry's shared state-machine and wake its
    /// supervisor, all before the first `.await`. Nothing here suspends, so a caller that is
    /// cancelled afterwards (`Client::close` under a `timeout` or `select!`) has already told
    /// every connection to shut down; the drivers exit by themselves, and only the joins are
    /// lost. Hands the drivers to [`ClosingEntries::join`] for the second half.
    ///
    /// Idempotent: a second call finds the map drained and returns nothing to join.
    pub(crate) fn begin_close(&self) -> ClosingEntries {
        let drained: Vec<Arc<Entry>> = self.entries.lock().drain().map(|(_, v)| v).collect();
        let mut drivers = Vec::with_capacity(drained.len());
        for entry in drained {
            {
                let mut conn = entry.shared.inner.lock();
                conn.close();
            }
            entry.shared.driver_waker.notify_one();
            if let Some(handle) = entry.driver.lock().take() {
                drivers.push(handle);
            }
        }
        ClosingEntries(drivers)
    }

    /// Number of currently-tracked entries. Exposed for diagnostics + tests.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.entries.lock().len()
    }

    /// Scheme of the bootstrap dial address — used by
    /// [`crate::client::Routing::lookup_topic_with_operation_deadline`] to pick between
    /// `broker_service_url` and `broker_service_url_tls` returned by the proxy.
    #[must_use]
    pub(crate) fn bootstrap_scheme(&self) -> Scheme {
        self.factory.url.scheme
    }

    /// Clone the bootstrap [`ParsedUrl`] — used by the [`crate::Client`]:
    /// * **proxy path** — fed verbatim into [`Self::get_or_open`] as the physical dial target
    ///   (every proxy pool entry dials the same proxy address).
    /// * **direct multi-broker path** — used by [`crate::client::Routing::resolve_direct_broker`]
    ///   to bypass the pool when the resolved broker URL matches the bootstrap `host:port`.
    #[must_use]
    pub(crate) fn bootstrap_url(&self) -> ParsedUrl {
        self.factory.url.clone()
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn scalable_url_allowed(&self, url: &str) -> bool {
        self.factory
            .bootstrap_config
            .redirect_url_allow_list
            .as_ref()
            .is_none_or(|allow_list| allow_list.is_allowed(url))
    }

    #[cfg(feature = "scalable-topics")]
    pub(crate) fn bootstrap_uses_proxy_target(&self) -> bool {
        self.factory.bootstrap_config.proxy_to_broker_url.is_some()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::url_parse::Scheme;

    fn dummy_factory() -> ConnectionFactory {
        ConnectionFactory {
            url: ParsedUrl {
                host: "broker.example.com".to_owned(),
                port: 6650,
                scheme: Scheme::Plain,
            },
            tls_config: None,
            bootstrap_config: ConnectionConfig {
                operation_timeout: Duration::from_secs(30),
                ..ConnectionConfig::default()
            },
            operation_retry: Arc::new(Mutex::new(magnetar_proto::OperationRetryConfig::default())),
            established_reattach_limit: Arc::new(Mutex::new(None)),
            handle_ids: Arc::new(magnetar_proto::HandleIdAllocator::new()),
            memory_limit: magnetar_proto::MemoryLimitController::from_config(
                &ConnectionConfig::default(),
            ),
            auth_provider: None,
            service_url_provider: None,
            dns_resolver: None,
            routing: std::sync::OnceLock::new(),
        }
    }

    #[test]
    fn fresh_pool_is_empty() {
        let pool = ProxyConnectionPool::new(dummy_factory());
        assert_eq!(pool.len(), 0);
        assert_eq!(
            pool.keys(),
            [] as [(std::string::String, std::string::String, usize); 0]
        );
    }

    #[test]
    fn debug_includes_keys_snapshot() {
        let pool = ProxyConnectionPool::new(dummy_factory());
        let s = format!("{pool:?}");
        // Debug shouldn't panic and should mention the type.
        assert!(s.contains("ProxyConnectionPool"));
        assert!(s.contains("entries"));
    }

    // End-to-end tests that actually dial a fake broker through the proxy
    // live in `tests/proxy_multi_conn.rs` — they need the runtime's full
    // dial path which can't be exercised from inside a unit test module
    // without re-implementing the driver wiring.
}

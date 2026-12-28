// SPDX-License-Identifier: Apache-2.0

//! Type definitions used by the [`Connection`](crate::Connection) sans-io
//! state machine. Extracted from `conn.rs` so the 5700-line state-machine
//! file stays focused on the impl side.
//!
//! All types in this module are re-exported from `crate::conn::*` so
//! downstream `use magnetar_proto::conn::{ConnectionConfig, OpOutcome};`
//! call sites stay unchanged.

use core::time::Duration;

use bytes::Bytes;

use crate::event::LookupOutcome;
use crate::pb;
use crate::txn::{TxnError, TxnId, TxnState};
use crate::types::{
    CompressionKind, ConsumerHandle, MessageId, ProducerHandle, RequestId, SequenceId,
};

/// Handshake state — modelled after `HandlerState`.
///
/// The state diagram is:
/// `Uninitialized → ConnectSent → Connected ⇄ AuthChallenging → Closing → Closed | Failed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeState {
    /// Constructed but no bytes sent yet.
    Uninitialized,
    /// Local sent `CommandConnect`, waiting for `CommandConnected`.
    ConnectSent,
    /// Handshake done; producers/consumers can be created.
    Connected,
    /// Mid-connection re-auth (PIP-30/292). Returns to `Connected` after `CommandAuthResponse`.
    AuthChallenging,
    /// Local-initiated close; waiting for the driver to flush.
    Closing,
    /// Closed cleanly.
    Closed,
    /// Failed (handshake error or peer-initiated abort).
    Failed,
}

/// Identifier for a pending operation. Used by
/// [`Connection::register_waker`](crate::conn::Connection::register_waker) /
/// [`Connection::take_outcome`](crate::conn::Connection::take_outcome).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PendingOpKey {
    /// A pending request keyed by request id (lookup, seek, ack-response, etc.).
    Request(RequestId),
    /// A pending publish keyed by `(producer_id, sequence_id)`.
    Send(ProducerHandle, SequenceId),
}

/// Allow-list policy for broker-advertised redirect URLs.
///
/// **Threat model.** The broker is the source of every URL that triggers a
/// client-side re-dial under the *same* auth provider:
///
/// - `CommandTopicMigrated.broker_service_url{,_tls}` (PIP-188).
/// - `CommandLookupTopicResponse.broker_service_url{,_tls}` (data-plane lookup; relevant in proxy
///   mode where the URL becomes `CommandConnect.proxy_to_broker_url` on the next handshake).
/// - `CommandCloseProducer.assigned_broker_service_url{,_tls}` /
///   `CommandCloseConsumer.assigned_broker_service_url{,_tls}`.
///
/// The runtime's
/// [`AuthProvider`](crate::auth::AuthProvider)::initial / `respond_to_challenge`
/// implementations replay credential bytes (OAuth2 bearer, SASL PLAIN,
/// Kerberos GSSAPI, Athenz N-token, ...) on every `CommandConnect`. A
/// compromised broker (or a MITM downstream of TLS termination) that
/// advertises an attacker-controlled URL would therefore harvest the
/// reused credentials on the next handshake.
///
/// The runtime engines (`magnetar-runtime-tokio`, `magnetar-runtime-moonpool`)
/// consult this allow-list **before** honouring any broker-advertised URL.
/// Rejection surfaces a
/// [`ConnectionEvent::RedirectUrlRejected`](crate::event::ConnectionEvent::RedirectUrlRejected) and
/// short-circuits the re-dial so the original auth provider is not handed to the unverified host.
///
/// # Defaults
///
/// [`ConnectionConfig::redirect_url_allow_list`] is `None` by default —
/// permissive, preserving the pre-allow-list behaviour. Operators opt in
/// when they have a known set of brokers / hostnames; defence-in-depth.
///
/// # Variants
///
/// - [`RedirectUrlAllowList::Hosts`] — accept URLs whose host literal is in the set
///   (case-insensitive). The most common shape: pin the redirect target to a known set of broker
///   hostnames.
/// - [`RedirectUrlAllowList::Exact`] — accept only URLs whose full URL string is in the set.
///   Strict; useful when the broker fleet has a small, stable URL surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedirectUrlAllowList {
    /// Accept URLs whose `host` component (lowercased) is a member of
    /// this set. The host is parsed by the in-crate ASCII scanner —
    /// [`magnetar-proto`](crate) keeps its zero-I/O dependency surface.
    /// URLs that fail to parse (missing authority, non-Pulsar scheme)
    /// are rejected; that's the safe default. Port is not constrained —
    /// pin it via [`RedirectUrlAllowList::Exact`] if the deployment
    /// surface justifies it.
    Hosts(Vec<String>),
    /// Accept URLs whose full URL string (verbatim) is in this set. Strict.
    Exact(Vec<String>),
}

impl RedirectUrlAllowList {
    /// `true` when `url` is admitted by this allow-list.
    ///
    /// - [`Self::Hosts`] extracts the host component of a `pulsar://` or `pulsar+ssl://` URL and
    ///   matches case-insensitively against the set. URLs with no extractable host (malformed,
    ///   unsupported scheme, missing authority) are rejected — the safe default.
    /// - [`Self::Exact`] matches the full URL literal byte-for-byte.
    ///
    /// The host extractor is deliberately ASCII-only (no IDNA / punycode
    /// fold). Pulsar broker URLs use ASCII hostnames or IP literals in
    /// practice; an IDNA-flavoured URL would simply miss the literal
    /// match in the allow-list and be rejected, which is the safe outcome
    /// for an unverified host.
    ///
    /// Sans-io: parses with a small hand-rolled scanner so
    /// [`magnetar-proto`](crate) keeps its zero-I/O dependency surface
    /// (no `url` crate).
    #[must_use]
    pub fn is_allowed(&self, url: &str) -> bool {
        match self {
            Self::Hosts(hosts) => match extract_pulsar_host(url) {
                Some(host) => hosts
                    .iter()
                    .any(|allowed| allowed.eq_ignore_ascii_case(host)),
                None => false,
            },
            Self::Exact(urls) => urls.iter().any(|allowed| allowed == url),
        }
    }
}

/// Pull the host literal out of a `pulsar://host[:port][/path...]` or
/// `pulsar+ssl://host[:port][/path...]` URL. Returns `None` for any other
/// scheme, missing authority, or malformed input (e.g. empty host between
/// `://` and `:`). Used by [`RedirectUrlAllowList::is_allowed`] and unit
/// tested below — see also the IPv6-bracket carve-out.
fn extract_pulsar_host(url: &str) -> Option<&str> {
    // Strip the scheme. Only the two Pulsar schemes are accepted; anything
    // else is rejected to keep the allow-list strict — a `http://` URL the
    // broker invented to confuse us must miss the gate.
    let rest = url
        .strip_prefix("pulsar://")
        .or_else(|| url.strip_prefix("pulsar+ssl://"))?;

    // IPv6 literal: `[::1]:6650`. Honour the bracket form so a future
    // dual-stack broker doesn't inadvertently fall into the "no host" path.
    if let Some(after_lbrack) = rest.strip_prefix('[') {
        let close = after_lbrack.find(']')?;
        // Tail (after `]`) must start with `:` or `/` or be empty.
        let tail = &after_lbrack[close + 1..];
        if !tail.is_empty() && !tail.starts_with(':') && !tail.starts_with('/') {
            return None;
        }
        let host = &after_lbrack[..close];
        if host.is_empty() {
            return None;
        }
        return Some(host);
    }

    let host_end = rest.find([':', '/']).unwrap_or(rest.len());
    let host = &rest[..host_end];
    if host.is_empty() { None } else { Some(host) }
}

/// Connection configuration.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Client version string advertised in `CommandConnect`.
    pub client_version: String,
    /// Authentication method name (e.g. `"none"`, `"token"`).
    pub auth_method_name: String,
    /// Initial auth data (when an auth provider already has a token).
    pub auth_data: Option<Bytes>,
    /// Protocol version to advertise; `21` covers Pulsar 4.x.
    pub protocol_version: i32,
    /// Capabilities to advertise on connect.
    pub feature_flags: pb::FeatureFlags,
    /// Keepalive (ping) interval. Default `30 s`.
    pub keepalive_interval: Duration,
    /// Total timeout for one connect or broker-facing setup operation.
    /// Default `30 s`.
    ///
    /// For producer/consumer setup, one provider-backed timer spans partition
    /// metadata, lookup and redirect dialing, operation-retry backoff, and
    /// producer-open or subscribe acknowledgement (ADR-0080).
    ///
    /// For connect, it also bounds the post-dial `CONNECT` → `CONNECTED` handshake: once the
    /// dial succeeds, the engines arm a single `operation_timeout` deadline
    /// over the handshake read loop so a broker that accepts the TCP SYN but
    /// never replies to `CommandConnect` surfaces a bounded `Io(TimedOut)`
    /// instead of parking forever. ADR-0052's dual cap scopes to the *dial*;
    /// this extends the same total budget to the handshake (Java
    /// `operationTimeoutMs` parity).
    /// Since [ADR-0125](../../specs/adr/0125-deadline-on-a-pending-producer-open.md) it is
    /// also the deadline on a pending `CommandProducer` that NO caller is waiting on — a
    /// reconnect rebuild, an ADR-0080 retry re-issue, or ADR-0106's in-place re-attach — for
    /// any producer that has attached at least once. An open the broker never answers expires
    /// with `code=-1, "producer open timeout"`, consumes one
    /// [`OperationRetryConfig`](crate::OperationRetryConfig) attempt, and either re-issues or
    /// terminalizes the producer instead of leaving its send-drain gate shut for the life of
    /// the connection (issue #887). A first attachment is excluded: the runtime's own open
    /// loop owns and bounds it with this same budget.
    /// Since [ADR-0153](../../specs/adr/0153-bound-a-pending-seek-by-operation-timeout.md) it is
    /// also the deadline on a pending `CommandSeek`, awaited or forgotten, measured from the
    /// instant the seek was issued: a seek the broker never answers fails with
    /// `code=-1, "seek timeout"` and the consumer is recovered as after a rejected seek.
    /// Since [ADR-0158](../../specs/adr/0158-bound-a-pending-consumer-subscribe-by-operation-timeout.md)
    /// it is also the deadline on a pending re-attach `CommandSubscribe` of a consumer that has
    /// attached at least once — the consumer twin of the producer open above: the in-place
    /// re-subscribe after a broker close (PIP-307's, naming an assigned broker, and the URL-less
    /// same-broker one), a reconnect rebuild, a retry re-issue or a seek's re-subscribe.
    /// It is measured from the first connection tick after the request was emitted, not from
    /// the last decoded frame, so a re-issue after a long back-off is never expired before the
    /// broker can answer it. A subscribe the broker never answers expires with `code=-1,
    /// "consumer subscribe timeout"` and is one more established re-attach failure
    /// ([ADR-0157](../../specs/adr/0157-reattach-established-handles-until-closed-and-rehome-on-ownership-move.md)):
    /// it re-issues, and terminalizes the consumer only under the opt-in
    /// `established_reattach_limit` or for a scalable segment child's bounded
    /// [`OperationRetryConfig`](crate::OperationRetryConfig), instead of leaving a parked
    /// `receive()` and every later broker close without a re-subscribe (issue #936). A first
    /// subscribe is excluded for the reason a first attachment is.
    /// One re-attach is not covered: the connection-owned post-seek re-subscribe (a forgotten
    /// seek, or a rejected or timed-out seek that found the consumer torn down) of a consumer
    /// whose `receiver_queue_size` is zero, because withdrawing its flow release also clears the
    /// token that marks a subscribe generation current. A broker that never answers it leaves
    /// that consumer unattached until its next broker close or the next reconnect.
    /// ([ADR-0052](../../specs/adr/0052-initial-connect-timeout-retry.md),
    /// [ADR-0080](../../specs/adr/0080-configurable-operation-retry-policy.md),
    /// [ADR-0125](../../specs/adr/0125-deadline-on-a-pending-producer-open.md),
    /// [ADR-0153](../../specs/adr/0153-bound-a-pending-seek-by-operation-timeout.md),
    /// [ADR-0158](../../specs/adr/0158-bound-a-pending-consumer-subscribe-by-operation-timeout.md))
    pub operation_timeout: Duration,
    /// Per-attempt timeout for the *initial* TCP/TLS dial. A dial that does not
    /// complete within this budget is abandoned and retried (see
    /// [`Self::connect_max_retries`]). Mirrors Java's `connectionTimeoutMs`.
    /// Default `10 s` (Java `connectionTimeoutMs`).
    /// ([ADR-0052](../../specs/adr/0052-initial-connect-timeout-retry.md))
    pub connect_timeout: Duration,
    /// Bounded retries for the *initial* dial when it times out or fails with a
    /// transient I/O error. `0` means a single attempt (no retry). Each retry
    /// re-dials after an exponential backoff. The Pulsar handshake that follows
    /// a successful dial is NOT retried here — surviving mid-stream transport
    /// drops is the supervisor's job ([`Self::supervisor`]). Default `8`.
    pub connect_max_retries: u32,
    /// Default compression for producers (overridable per producer).
    pub default_compression: CompressionKind,
    /// Default max-message-size if the broker omits it. Pulsar default = 5 MiB.
    pub default_max_message_size: usize,
    /// Optional proxy-to-broker URL for the binary proxy path.
    pub proxy_to_broker_url: Option<String>,
    /// Optional auto-reconnect supervisor. When `Some`, runtime engines wrap the
    /// driver loop in a backoff-driven reconnect cycle that survives transport
    /// failures. `None` (the default) keeps the pre-supervisor behavior — driver
    /// exits on the first I/O error. Mirrors Java's `PulsarClientImpl` reconnect
    /// loop.
    pub supervisor: Option<crate::supervisor::SupervisorConfig>,
    /// Client-wide publish memory budget in bytes. `0` (the default)
    /// disables the limit. The runtime client builds one
    /// [`MemoryLimitController`](crate::MemoryLimitController) from this
    /// field and shares it with every connection it opens (ADR-0111); every
    /// `Producer::send` reserves against it before queueing into the sans-io
    /// state machine, and sends that would push the pending bytes past the
    /// limit are gated by [`memory_limit_policy`](Self::memory_limit_policy).
    /// Mirrors Java `ClientBuilder#memoryLimit`.
    pub memory_limit_bytes: u64,
    /// Policy applied when the client-wide publish memory budget is
    /// exhausted. Defaults to [`MemoryLimitPolicy::FailImmediately`] to match
    /// the Java client default. [`MemoryLimitPolicy::ProducerBlock`] makes
    /// the runtime park the offending send future on the client's
    /// [`MemoryLimitController`](crate::MemoryLimitController) until enough
    /// budget frees up. Ignored when
    /// [`memory_limit_bytes`](Self::memory_limit_bytes) is `0`.
    pub memory_limit_policy: MemoryLimitPolicy,
    /// Cap on the *total* number of in-flight broker LOOKUP +
    /// partitioned-topic-metadata requests on this connection. `0` (the
    /// default) preserves the historical unbounded behaviour and matches
    /// Java.
    ///
    /// Set to a small positive value (e.g. `1024`) to harden the client
    /// against pending-lookup memory amplification by a misbehaving or
    /// hostile broker — closes the "pending-lookup memory amplification"
    /// finding from the lookup multi-agent review. Requests that would
    /// exceed the cap surface synchronously as `LookupOutcome::Failed
    /// { code: 0, message: "lookup rejected: max pending" }` without ever
    /// touching the wire.
    pub max_pending_lookups: usize,
    /// Allow-list for broker-advertised redirect URLs (PIP-188
    /// `TopicMigrated`, `CommandLookupTopicResponse` proxy URLs,
    /// `CommandCloseProducer` / `CommandCloseConsumer` reassignment URLs).
    ///
    /// `None` (the default) is permissive: the runtime trusts every
    /// URL the broker advertises and honours it on the next handshake
    /// under the same [`AuthProvider`](crate::auth::AuthProvider). This
    /// preserves pre-allow-list behaviour.
    ///
    /// `Some(allow_list)` is defence-in-depth: the runtime validates every
    /// broker-advertised URL through
    /// [`RedirectUrlAllowList::is_allowed`] before re-dialling. A
    /// rejected URL surfaces a
    /// [`ConnectionEvent::RedirectUrlRejected`](crate::event::ConnectionEvent::RedirectUrlRejected)
    /// and short-circuits the re-dial; the runtime keeps using the
    /// original URL (no credentials are sent to the rejected host).
    ///
    /// See [`RedirectUrlAllowList`] for the threat-model rationale.
    pub redirect_url_allow_list: Option<RedirectUrlAllowList>,
    /// Backstop deadline for an in-flight ack (`Connection::ack` and its
    /// grouped/chunk-auto-ack internal callers) that never gets a
    /// `CommandAckResponse`. `handle_timeout` reaps any ack whose
    /// `enqueued_at + ack_response_timeout` has elapsed with a synthetic
    /// `code=-1, message="ack timeout"` error, mirroring the `send_timeout`
    /// shape (ADR-0072). Default `Some(30 s)` — Java-parity canonical
    /// default (mirrors [`CreateProducerRequest::send_timeout`](Self)'s
    /// 30 s default, #304). `None` disables the backstop entirely: no
    /// deadline is ever computed by `poll_timeout` and no spurious wakeups
    /// are scheduled (load-bearing for moonpool determinism — an armed
    /// deadline that never fires would still perturb the simulated clock's
    /// wake schedule).
    ///
    /// This is independent of the issue #346 same-broker `CloseConsumer`
    /// sweep, which fails orphaned acks immediately rather than waiting out
    /// this deadline; the backstop only matters when the broker goes silent
    /// without ever tearing the consumer down (e.g. a dropped
    /// `CommandAckResponse` on an otherwise healthy connection).
    pub ack_response_timeout: Option<Duration>,
    /// Cadence at which `handle_timeout` re-samples every producer's and
    /// consumer's rolling rate window
    /// ([`ProducerState::record_rate_window`](crate::producer::ProducerState::record_rate_window)
    /// /
    /// [`ConsumerState::record_rate_window`](crate::consumer::ConsumerState::record_rate_window)),
    /// which is what makes `ProducerStats::msgs_per_sec` /
    /// `bytes_per_sec` and their `ConsumerStats` counterparts nonzero.
    /// Mirrors Java `ClientConfigurationData.statsIntervalSeconds`, whose
    /// recorders self-tick on the client-wide `HashedWheelTimer`; magnetar
    /// expresses the same obligation as a deadline on the existing
    /// `poll_timeout` / `handle_timeout` loop instead of a task
    /// (ADR-0089).
    ///
    /// Default `Some(60 s)` — the Java-parity canonical value. `None`
    /// disables the sweep entirely: no deadline is ever computed by
    /// `poll_timeout` and no spurious wakeups are scheduled (load-bearing
    /// for moonpool determinism — an armed deadline that never fires would
    /// still perturb the simulated clock's wake schedule, exactly as
    /// documented for [`Self::ack_response_timeout`] above). Java spells the
    /// same disable as `statsIntervalSeconds = 0`, which
    /// `ClientBuilder::stats_interval(Duration::ZERO)` maps onto.
    ///
    /// The per-slot baseline is each slot's existing `last_rate_snapshot`
    /// timestamp, so a slot created mid-window has none yet: its first
    /// sweep only seeds a baseline and it reports `0.0` for one further
    /// interval. Java's recorders have the identical property (a recorder
    /// constructed mid-window publishes its first rate one
    /// `statsIntervalSeconds` later), so this is parity-correct rather
    /// than a rounding artefact.
    pub stats_interval: Option<Duration>,
    /// Per-consumer stall watchdog window (issue #414). `handle_timeout` surfaces one
    /// [`ConsumerStalled`](crate::event::ConnectionEvent::ConsumerStalled) event for a
    /// consumer whose client-accounted balance remained positive over an empty receive queue, in a
    /// dispatch-eligible state, for this long without a single dispatch unit arriving —
    /// and exactly one per stall episode, re-armed by the next dispatch. See
    /// [`ConsumerState::poll_stall`](crate::consumer::ConsumerState::poll_stall).
    ///
    /// The connection keepalive of ADR-0058 cannot cover this: a broker whose Shared
    /// dispatcher has wedged for ONE subscription keeps answering `PING` with `PONG`, so
    /// `last_activity` never ages and no connection-level deadline ever fires. Issue #414
    /// is exactly that shape — survivors of a consumer-churn window receive ~20 messages
    /// then nothing, one ghost consumer with an empty name has broker-reported
    /// `availablePermits = -177300`, `acks_failed` stays 0, and the client reports no error.
    ///
    /// **Default `None` — the mechanism ships disarmed.** Two reasons, both precedented
    /// here: an armed deadline that never fires still perturbs the moonpool engine's
    /// simulated wake schedule (the rationale [`Self::ack_response_timeout`] and
    /// [`Self::stats_interval`] both carry), and ADR-0089 landed its sweep off for exactly
    /// this reason so the flip could be its own bisectable commit with its own seed sweep.
    /// There is no Java counterpart forcing a parity value either — the Java client has no
    /// per-consumer dispatch watchdog.
    ///
    /// `Some(Duration::from_secs(30))` is the recommended production value: it matches
    /// [`Self::keepalive_interval`] and [`Self::ack_response_timeout`], so a stall is
    /// reported on roughly the cadence at which every other silence on the connection is
    /// already judged, and it is far longer than any legitimate broker dispatch gap on a
    /// subscription that holds permits over an empty queue. Shorter windows start
    /// reporting ordinary idle backlogs; much longer ones defeat the point of a watchdog.
    ///
    /// Emitting the event is the only effect **unless**
    /// [`Self::consumer_stall_auto_recovery`] is also set; otherwise recovery stays an
    /// explicit
    /// [`Connection::resubscribe_consumer_in_place`](crate::Connection::resubscribe_consumer_in_place).
    pub consumer_stall_timeout: Option<Duration>,
    /// Bounded automatic recovery for the stall watchdog (issue #414, ADR-0103):
    /// the maximum number of in-place re-subscribes
    /// ([`Connection::resubscribe_consumer_in_place`](crate::Connection::resubscribe_consumer_in_place))
    /// the watchdog may drive **per consumer, per stall streak**.
    ///
    /// At most one attempt is made per stall episode, and an episode can only close once
    /// per [`Self::consumer_stall_timeout`] window, so the bound is a cap on a sequence
    /// that is already rate-limited to one re-subscribe per window. The counter resets to
    /// zero on **real progress only** — one broker dispatch unit actually arriving
    /// (`ConsumerState::record_dispatch_unit`). It deliberately does NOT reset at the
    /// churn boundaries that zero the permit mirrors, because the recovery's own
    /// close-and-re-subscribe is one of them and resetting there would make the bound
    /// infinite.
    ///
    /// **Default `None` — off, exactly like [`Self::consumer_stall_timeout`].** It is also
    /// inert without that knob: no stall window means no stall episode means nothing to
    /// recover from. `Some(0)` is the same as `None` (a budget of zero attempts).
    ///
    /// A consumer the broker has reported as a **Failover standby**
    /// (`ConsumerState::is_active == Some(false)`, issue #348) is skipped entirely: the
    /// stall is still reported, but no attempt is made and no budget is spent. A standby
    /// satisfies the stall predicate exactly as a wedged consumer does and never receives
    /// the dispatch unit that would reset the budget, so without that skip an armed
    /// recovery would spend its whole budget on every healthy standby in a failover group.
    ///
    /// Each attempt closes this consumer id and re-attaches it on the live socket (ADR-0108
    /// — a `CommandSubscribe` for a consumer id the broker still holds is a broker-side
    /// no-op, so the close is what makes the re-attach real), which repairs **this client's
    /// own slot** in the broker's dispatcher and costs redelivery of whatever it was holding
    /// un-acked. Issue #414 observed `availablePermits = -177300` on one ghost consumer
    /// with an empty name while all fresh consumers stopped progressing; no aggregate
    /// value was captured. An attempt does not lift a corrupted aggregate at all: the close
    /// returns this consumer's remaining permits and the re-subscribe's grant takes them back,
    /// so one recovery is permit-NEUTRAL. That is why the bound exists and why it stays small:
    /// once it is exhausted the client stops and logs the escalation (`pulsar-admin topics
    /// unload`) rather than acting forever against a fault it cannot repair. A `Failover` or
    /// non-durable subscription is refused outright, so an armed budget never spends
    /// anything on one. See
    /// [`docs/consumer-stall-recovery.md`](https://github.com/CleverCloud/magnetar/blob/main/docs/consumer-stall-recovery.md).
    pub consumer_stall_auto_recovery: Option<u32>,
    /// Engine-arming slot for the ADR-0048 buggify fault-injection helper
    /// (ADR-0097 swarm configurations). Default [`crate::Buggify::disabled`]
    /// — a zero-sized no-op unless the `buggify` Cargo feature is enabled
    /// AND an engine chooses to honour the slot.
    ///
    /// Only the **moonpool** engine reads this field: it installs the
    /// helper on every connection it constructs (initial dial and every
    /// supervised re-dial share the config, so the fire-counter map
    /// survives resets). The tokio engine deliberately ignores the slot,
    /// preserving ADR-0048's guarantee that production binaries never see
    /// synthetic faults; `buggify_off_is_nop.rs` pins that contract.
    pub buggify: crate::Buggify,
    /// Queue the per-operation *observational* events on
    /// [`Connection::poll_event`](crate::Connection::poll_event): one
    /// [`Message`](crate::event::ConnectionEvent::Message) /
    /// [`MessageReceivedFromShadow`](crate::event::ConnectionEvent::MessageReceivedFromShadow)
    /// per delivered message, and the
    /// [`SendReceipt`](crate::event::ConnectionEvent::SendReceipt),
    /// [`SendError`](crate::event::ConnectionEvent::SendError),
    /// [`AckResponse`](crate::event::ConnectionEvent::AckResponse),
    /// [`PartitionedMetadataResponse`](crate::event::ConnectionEvent::PartitionedMetadataResponse)
    /// and terminal (`Connect` / `Failed`)
    /// [`LookupResponse`](crate::event::ConnectionEvent::LookupResponse) events.
    ///
    /// **Default `false`**
    /// ([ADR-0159](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0159-emit-observational-events-only-on-opt-in.md)).
    /// None of these events carries anything a caller needs: a delivered message is taken
    /// with [`Connection::pop_message`](crate::Connection::pop_message), and every operation
    /// outcome is settled through [`Connection::take_outcome`](crate::Connection::take_outcome)
    /// and its waker before the event would be queued. Neither runtime engine drains them,
    /// so while they were emitted by default a queued `Message` pinned its payload (and the
    /// read allocation that payload is a zero-copy slice of) until the next reconnect
    /// (issue #942).
    ///
    /// `true` is for a caller that drives the sans-io [`Connection`](crate::Connection)
    /// itself and wants to observe these events (tests, tracing harnesses). It must drain
    /// them with `poll_event` / `poll_event_if`: while enabled, the queue is still bounded by
    /// [`EVENT_QUEUE_OBSERVATIONAL_CAP`](crate::conn::EVENT_QUEUE_OBSERVATIONAL_CAP), past
    /// which new observational events are dropped and counted in
    /// [`Connection::dropped_observational_events`](crate::Connection::dropped_observational_events).
    /// Driver-facing events (lookup redirects, lifecycle, auth, watchers, …) are queued
    /// either way.
    pub emit_observational_events: bool,
}

/// Policy applied when the configured client-wide publish memory budget is
/// exhausted. Mirrors Java `org.apache.pulsar.client.api.MemoryLimitPolicy`.
///
/// The proto crate exposes this enum so the runtime engines can read the
/// policy from [`ConnectionConfig`] without going through a higher-level
/// re-export. The user-facing `magnetar::MemoryLimitPolicy` re-export
/// in the facade crate is the same shape and converts 1:1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MemoryLimitPolicy {
    /// Reject the send synchronously with `MemoryLimitExceeded`. Mirrors
    /// Java `MemoryLimitPolicy.FAIL_IMMEDIATELY` (the Java default).
    #[default]
    FailImmediately,
    /// Park the send future until enough budget frees up. Every release
    /// anywhere in the client wakes every parked send through the client's
    /// [`MemoryLimitController`](crate::MemoryLimitController). Mirrors Java
    /// `MemoryLimitPolicy.PRODUCER_BLOCK`.
    ///
    /// Implemented per
    /// [ADR-0020](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0020-memory-limit-producer-block.md)
    /// as amended by
    /// [ADR-0111](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0111-share-one-memory-limit-controller-per-client.md)
    /// — the wait uses wakers keyed by never-reused ids behind a
    /// `parking_lot::Mutex` (not a channel), honouring
    /// [ADR-0003](https://github.com/CleverCloud/magnetar/blob/main/specs/adr/0003-no-channels-rule.md).
    ProducerBlock,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            client_version: format!("magnetar/{}", env!("CARGO_PKG_VERSION")),
            auth_method_name: "none".to_owned(),
            auth_data: None,
            protocol_version: crate::SUPPORTED_PROTOCOL_VERSION,
            feature_flags: pb::FeatureFlags::default(),
            keepalive_interval: Duration::from_secs(30),
            operation_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(10),
            connect_max_retries: 8,
            default_compression: CompressionKind::None,
            default_max_message_size: 5 * 1024 * 1024,
            proxy_to_broker_url: None,
            supervisor: None,
            memory_limit_bytes: 0,
            memory_limit_policy: MemoryLimitPolicy::FailImmediately,
            max_pending_lookups: 0,
            redirect_url_allow_list: None,
            // Java-parity canonical default (#304 / ADR-0072 send_timeout mirror): an
            // ack whose CommandAckResponse never arrives fails deterministically after
            // 30s instead of hanging the caller's `ack().await` forever.
            ack_response_timeout: Some(Duration::from_secs(30)),
            // Java-parity canonical default: `ClientConfigurationData
            // .statsIntervalSeconds` is 60. ADR-0089 landed the mechanism with
            // the sweep off so this flip could be its own one-line commit,
            // bisectable on its own moonpool seed sweep.
            stats_interval: Some(Duration::from_mins(1)),
            // Issue #414: the watchdog ships disarmed. It has no Java-parity default to
            // inherit, and an armed deadline perturbs the moonpool wake schedule even
            // when it never fires — ADR-0089's precedent is to land the mechanism off so
            // the flip is its own bisectable commit with its own seed sweep. The
            // recommended production value is documented on the field.
            consumer_stall_timeout: None,
            // Issue #414 / ADR-0103: automatic recovery ships off for the same reason the
            // watchdog above does, plus one of its own — it acts on the broker, and an
            // action nobody asked for is not a default. It is inert anyway while
            // `consumer_stall_timeout` is `None`.
            consumer_stall_auto_recovery: None,
            buggify: crate::Buggify::disabled(),
            // Issue #942 / ADR-0159: no runtime engine drains these events, so emitting them
            // by default only retained message payloads (and their read buffers) until the
            // next reconnect. A sans-io caller that observes them opts in.
            emit_observational_events: false,
        }
    }
}

#[cfg(test)]
mod memory_limit_config_tests {
    use super::{ConnectionConfig, MemoryLimitPolicy};

    #[test]
    fn producer_block_policy_survives_connection_config_clone() {
        let config = ConnectionConfig {
            memory_limit_bytes: 64,
            memory_limit_policy: MemoryLimitPolicy::ProducerBlock,
            ..ConnectionConfig::default()
        };

        let cloned = config.clone();
        assert_eq!(cloned.memory_limit_bytes, 64);
        assert_eq!(cloned.memory_limit_policy, MemoryLimitPolicy::ProducerBlock,);
    }
}

#[cfg(test)]
mod redirect_url_allow_list_tests {
    //! Unit tests for [`RedirectUrlAllowList`] — sans-io behaviour only.
    //! The runtime-side wiring is exercised in
    //! `magnetar-runtime-tokio/tests/topic_migrated_allow_list.rs` and the
    //! mirrored moonpool / differential layers.

    use super::{ConnectionConfig, RedirectUrlAllowList};

    #[test]
    fn default_redirect_allow_list_is_permissive() {
        let cfg = ConnectionConfig::default();
        assert!(
            cfg.redirect_url_allow_list.is_none(),
            "default must be permissive (None) to preserve pre-allow-list behaviour",
        );
    }

    /// ADR-0097: the buggify engine-arming slot defaults to the disarmed
    /// helper on every build axis, so a config that never touches the
    /// field cannot inject faults — the ADR-0048 disabled-is-NOP
    /// contract holds through the new slot.
    #[test]
    fn default_buggify_slot_is_disarmed() {
        let cfg = ConnectionConfig::default();
        assert!(
            !cfg.buggify.is_armed(),
            "ConnectionConfig::default() must carry a disarmed Buggify slot",
        );
    }

    #[test]
    fn hosts_variant_matches_on_host_case_insensitive() {
        let list = RedirectUrlAllowList::Hosts(vec![
            "broker-a.example.com".to_owned(),
            "broker-b.example.com".to_owned(),
        ]);
        assert!(list.is_allowed("pulsar://broker-a.example.com:6650"));
        assert!(list.is_allowed("pulsar+ssl://broker-b.example.com:6651"));
        // Case-insensitive: the broker may advertise upper-case authority.
        assert!(list.is_allowed("pulsar://BROKER-A.example.com:6650"));
    }

    #[test]
    fn hosts_variant_rejects_unlisted_hosts() {
        let list = RedirectUrlAllowList::Hosts(vec!["broker-a.example.com".to_owned()]);
        assert!(!list.is_allowed("pulsar://attacker.example.com:6650"));
        assert!(!list.is_allowed("pulsar://10.0.0.1:6650"));
    }

    #[test]
    fn hosts_variant_rejects_unparseable_url() {
        // Defensive default: parse-failure means "we cannot verify the
        // host", so we reject. A misbehaving broker should not be able to
        // bypass the gate by sending a malformed URL.
        let list = RedirectUrlAllowList::Hosts(vec!["broker-a.example.com".to_owned()]);
        assert!(!list.is_allowed("not-a-url"));
        assert!(!list.is_allowed(""));
    }

    #[test]
    fn exact_variant_requires_literal_match() {
        let list = RedirectUrlAllowList::Exact(vec![
            "pulsar://broker-a.example.com:6650".to_owned(),
            "pulsar+ssl://broker-b.example.com:6651".to_owned(),
        ]);
        assert!(list.is_allowed("pulsar://broker-a.example.com:6650"));
        assert!(list.is_allowed("pulsar+ssl://broker-b.example.com:6651"));
        // Different port: rejected (the host alone is not enough under Exact).
        assert!(!list.is_allowed("pulsar://broker-a.example.com:7000"));
        // Different scheme: rejected.
        assert!(!list.is_allowed("pulsar+ssl://broker-a.example.com:6650"));
    }

    #[test]
    fn empty_list_rejects_every_url() {
        let hosts = RedirectUrlAllowList::Hosts(Vec::new());
        let exact = RedirectUrlAllowList::Exact(Vec::new());
        assert!(!hosts.is_allowed("pulsar://broker.example.com:6650"));
        assert!(!exact.is_allowed("pulsar://broker.example.com:6650"));
    }

    #[test]
    fn hosts_variant_admits_ip_literal_authority() {
        let list = RedirectUrlAllowList::Hosts(vec!["10.0.0.5".to_owned()]);
        assert!(list.is_allowed("pulsar://10.0.0.5:6650"));
        assert!(!list.is_allowed("pulsar://10.0.0.6:6650"));
    }

    #[test]
    fn hosts_variant_admits_ipv6_bracketed_authority() {
        let list = RedirectUrlAllowList::Hosts(vec!["::1".to_owned()]);
        assert!(list.is_allowed("pulsar://[::1]:6650"));
        assert!(list.is_allowed("pulsar+ssl://[::1]:6651"));
        assert!(!list.is_allowed("pulsar://[::2]:6650"));
    }

    #[test]
    fn hosts_variant_rejects_non_pulsar_scheme() {
        let list = RedirectUrlAllowList::Hosts(vec!["broker.example.com".to_owned()]);
        // A malicious broker that advertises `http://`, `tcp://` or any
        // other scheme should fail the gate even when the host matches —
        // we only ever re-dial Pulsar URLs.
        assert!(!list.is_allowed("http://broker.example.com:6650"));
        assert!(!list.is_allowed("tcp://broker.example.com:6650"));
        assert!(!list.is_allowed("javascript:broker.example.com"));
    }
}

#[cfg(test)]
mod ack_response_timeout_config_tests {
    //! Pins the [`ConnectionConfig::ack_response_timeout`] default and its
    //! `None`-disables round trip through `Clone` (issue #346). The
    //! runtime-side wiring (`handle_timeout` reap sweep, `poll_timeout`
    //! deadline) is exercised by `magnetar-proto`'s
    //! `consumer_close_contract_tests` and the cross-runtime ladder in
    //! `magnetar-runtime-tokio` / `magnetar-runtime-moonpool` /
    //! `magnetar-differential`.

    use core::time::Duration;

    use super::ConnectionConfig;

    #[test]
    fn default_ack_response_timeout_matches_send_timeout_java_parity() {
        let cfg = ConnectionConfig::default();
        assert_eq!(
            cfg.ack_response_timeout,
            Some(Duration::from_secs(30)),
            "ack_response_timeout default must be Some(30s), mirroring the #304 \
             send_timeout Java-parity default (ADR-0072)",
        );
    }

    #[test]
    fn ack_response_timeout_none_disables_and_round_trips_through_clone() {
        let cfg = ConnectionConfig {
            ack_response_timeout: None,
            ..ConnectionConfig::default()
        };
        let cloned = cfg.clone();
        assert_eq!(
            cloned.ack_response_timeout, None,
            "None must survive Clone unchanged — the engines clone the config \
             at each dial site",
        );
    }
}

#[cfg(test)]
mod stats_interval_config_tests {
    //! Pins the [`ConnectionConfig::stats_interval`] default and its round trip
    //! through `Clone` (ADR-0089). The sweep itself — `poll_timeout` arming the
    //! deadline and `handle_timeout` re-sampling every slot — is exercised by
    //! `conn_state_tests::stats_interval_*` in this crate and the cross-runtime
    //! ladder in `magnetar-runtime-tokio` / `magnetar-runtime-moonpool` /
    //! `magnetar-differential`.

    use core::time::Duration;

    use super::ConnectionConfig;

    #[test]
    fn default_stats_interval_matches_java_stats_interval_seconds() {
        let cfg = ConnectionConfig::default();
        assert_eq!(
            cfg.stats_interval,
            Some(Duration::from_mins(1)),
            "stats_interval default must be Some(60s), mirroring Java's \
             ClientConfigurationData.statsIntervalSeconds (ADR-0089). Java \
             spells the disable as 0; magnetar spells it as None, reachable \
             through ClientBuilder::stats_interval(Duration::ZERO)",
        );
    }

    #[test]
    fn stats_interval_none_round_trips_as_the_disable() {
        let cfg = ConnectionConfig {
            stats_interval: None,
            ..ConnectionConfig::default()
        };
        assert_eq!(
            cfg.clone().stats_interval,
            None,
            "None is the disable and must survive Clone — the engines clone the \
             config at each dial site",
        );
    }

    #[test]
    fn stats_interval_survives_clone() {
        let cfg = ConnectionConfig {
            stats_interval: Some(Duration::from_mins(1)),
            ..ConnectionConfig::default()
        };
        let cloned = cfg.clone();
        assert_eq!(
            cloned.stats_interval,
            Some(Duration::from_mins(1)),
            "the engines clone the config at each dial site, so a set interval \
             must survive Clone unchanged",
        );
    }
}

#[cfg(test)]
mod connect_resilience_config_tests {
    //! Layer (a) of the ADR-0024 four-layer policy for the dual-cap
    //! initial-dial retry (ADR-0052). Pins the [`ConnectionConfig`]
    //! defaults the moonpool + tokio engines read when bounding the
    //! initial connect, and confirms the dual-cap fields survive a
    //! round-trip through `Clone` (the engines clone the config off the
    //! `ConnectionShared` per dial site).
    //!
    //! The runtime-side wiring is exercised in
    //! `magnetar-runtime-moonpool/tests/connect_resilience.rs`, the
    //! mirrored `magnetar-runtime-tokio/tests/connect_resilience.rs`, the
    //! `magnetar-differential` equivalence layer, and the e2e suite.

    use core::time::Duration;

    use super::ConnectionConfig;

    #[test]
    fn default_dual_cap_matches_java_client() {
        let cfg = ConnectionConfig::default();
        // Per-attempt initial-dial budget — exact Java `connectionTimeoutMs`.
        assert_eq!(
            cfg.connect_timeout,
            Duration::from_secs(10),
            "connect_timeout default must be 10s (Java connectionTimeoutMs parity)",
        );
        // Count backstop — Java's reconnect-attempt count for the initial dial.
        assert_eq!(
            cfg.connect_max_retries, 8,
            "connect_max_retries default must be 8 (count backstop)",
        );
        // Total connect-operation budget — Java `operationTimeoutMs`. The
        // dual cap stops the retry loop on whichever of count / budget
        // trips first.
        assert_eq!(
            cfg.operation_timeout,
            Duration::from_secs(30),
            "operation_timeout default must be 30s (total connect-operation budget)",
        );
    }

    #[test]
    fn dual_cap_fields_round_trip_through_clone() {
        // The engines clone the config at each dial site
        // (`connect_plain_with_resolver`, `connect_tls`, pool `build_entry`),
        // so the dual-cap fields must survive `Clone` byte-identically.
        let cfg = ConnectionConfig {
            connect_timeout: Duration::from_millis(1_234),
            connect_max_retries: 3,
            operation_timeout: Duration::from_millis(7_777),
            ..ConnectionConfig::default()
        };
        let cloned = cfg.clone();
        assert_eq!(cloned.connect_timeout, Duration::from_millis(1_234));
        assert_eq!(cloned.connect_max_retries, 3);
        assert_eq!(cloned.operation_timeout, Duration::from_millis(7_777));
    }

    #[test]
    fn operation_timeout_is_the_handshake_and_setup_operation_budget() {
        // ADR-0052 + ADR-0080: the same configured duration bounds the
        // post-dial handshake and each later caller-visible setup operation.
        // Pin that an explicit tight budget round-trips independently of the
        // dial caps.
        let cfg = ConnectionConfig {
            operation_timeout: Duration::from_secs(2),
            ..ConnectionConfig::default()
        };
        assert_eq!(
            cfg.operation_timeout,
            Duration::from_secs(2),
            "operation_timeout must carry the caller's handshake/setup budget verbatim",
        );
        // The handshake budget is independent of the dial caps — extending
        // the cap to the handshake must not couple it to either dial field.
        assert_eq!(cfg.connect_timeout, Duration::from_secs(10));
        assert_eq!(cfg.connect_max_retries, 8);
    }

    #[test]
    fn zero_retries_is_a_valid_fail_fast_config() {
        // `connect_max_retries = 0` means a single dial attempt with no
        // retry — the fail-fast shape the tokio integration test exercises.
        // Confirm the field accepts it and the other caps stay independent.
        let cfg = ConnectionConfig {
            connect_max_retries: 0,
            ..ConnectionConfig::default()
        };
        assert_eq!(cfg.connect_max_retries, 0);
        assert_eq!(cfg.connect_timeout, Duration::from_secs(10));
        assert_eq!(cfg.operation_timeout, Duration::from_secs(30));
    }
}

/// Result of consuming a pending op via
/// [`Connection::take_outcome`](crate::conn::Connection::take_outcome).
#[derive(Debug, Clone)]
pub enum OpOutcome {
    /// A `CommandSendReceipt` correlated with the publish.
    SendReceipt {
        /// Sequence id of the publish.
        sequence_id: SequenceId,
        /// Broker-assigned message id.
        message_id: MessageId,
    },
    /// A `CommandSendError` correlated with the publish.
    SendError {
        /// Sequence id of the publish.
        sequence_id: SequenceId,
        /// `ServerError` code.
        code: i32,
        /// Broker error message.
        message: String,
    },
    /// Generic broker success (request id matched but no payload).
    Success {
        /// Request id of the originating request.
        request_id: RequestId,
    },
    /// Generic broker error.
    Error {
        /// Request id of the originating request.
        request_id: RequestId,
        /// `ServerError` code.
        code: i32,
        /// Broker error message.
        message: String,
    },
    /// Lookup outcome.
    LookupResponse {
        /// Request id of the originating lookup.
        request_id: RequestId,
        /// The outcome of the lookup.
        outcome: LookupOutcome,
    },
    /// Partitioned-topic metadata.
    PartitionedMetadata {
        /// Request id of the originating request.
        request_id: RequestId,
        /// Number of partitions.
        partitions: u32,
        /// Optional error if the request failed.
        error: Option<(i32, String)>,
    },
    /// `CommandNewTxnResponse` correlated with a `new_txn` call.
    NewTxn {
        /// Request id of the originating request.
        request_id: RequestId,
        /// Resulting transaction id on success, or the [`TxnError`] on failure.
        result: Result<TxnId, TxnError>,
    },
    /// `CommandAddPartitionToTxnResponse` correlated with an `add_partition_to_txn` call.
    AddPartitionToTxn {
        /// Request id of the originating request.
        request_id: RequestId,
        /// `Ok(())` on success.
        result: Result<(), TxnError>,
    },
    /// `CommandAddSubscriptionToTxnResponse` correlated with an `add_subscription_to_txn` call.
    AddSubscriptionToTxn {
        /// Request id of the originating request.
        request_id: RequestId,
        /// `Ok(())` on success.
        result: Result<(), TxnError>,
    },
    /// `CommandEndTxnResponse` correlated with an `end_txn` call.
    EndTxn {
        /// Request id of the originating request.
        request_id: RequestId,
        /// Final transaction state on success.
        result: Result<TxnState, TxnError>,
    },
    /// `CommandGetLastMessageIdResponse` correlated with a `get_last_message_id` call.
    LastMessageId {
        /// Request id of the originating request.
        request_id: RequestId,
        /// Broker's view of the last published message id on the topic.
        last_message_id: MessageId,
        /// Optional consumer mark-delete position (where the broker thinks this consumer's
        /// cursor is).
        consumer_mark_delete_position: Option<MessageId>,
    },
    /// `CommandWatchTopicListSuccess` correlated with a `watch_topic_list` call —
    /// the initial snapshot for a topic-list watcher (PIP-145).
    TopicListSnapshot {
        /// Request id of the originating request.
        request_id: RequestId,
        /// Id this connection allocated to the watcher. Every later
        /// [`ConnectionEvent::TopicListChanged`](crate::event::ConnectionEvent::TopicListChanged)
        /// the broker addresses to the watcher carries it.
        watcher_id: u64,
        /// Topics currently matching the watcher's namespace + pattern.
        topics: Vec<String>,
    },
    /// `CommandGetSchemaResponse` correlated with a
    /// [`Connection::get_schema`](crate::conn::Connection::get_schema) call.
    ///
    /// Carries the schema-registry round-trip outcome: `Ok((schema, version))` on success,
    /// `Err((code, message))` on failure.
    GetSchemaResponse {
        /// Request id of the originating `CommandGetSchema`.
        request_id: RequestId,
        /// The schema-registry round-trip outcome.
        result: crate::event::GetSchemaResult,
    },
    /// Synthetic outcome surfaced to every waiter when the underlying broker
    /// connection drops and the supervisor begins a reconnect. Callers detect
    /// the lost session via the embedded `PendingOpKey` and decide whether to
    /// retry the operation against the freshly-handshaked connection. Mirrors
    /// the "session-lost" failure mode of Java
    /// `ClientCnx#handleConnectionClosed`.
    SessionLost {
        /// The original op key (request id or `(producer, sequence_id)`)
        /// whose future is being woken up with this outcome.
        key: PendingOpKey,
    },
    /// Synthetic *terminal* outcome surfaced to every waiter when the
    /// connection drops with no recovery path — a plain (non-supervised)
    /// driver hitting a fatal decode, a peer close, or an I/O error.
    ///
    /// Distinct from [`OpOutcome::SessionLost`], which is load-bearing for the
    /// supervisor's transparent at-least-once replay (it deliberately keeps
    /// `Send` keys pending for re-issue). `Terminal` instead resolves *every*
    /// pending op — including `Send` keys — so the user-facing future returns a
    /// terminal error (`PeerClosed`) promptly instead of hanging forever.
    /// Installed by [`Connection::fail_all_pending`](crate::conn::Connection::fail_all_pending).
    Terminal {
        /// The original op key (request id or `(producer, sequence_id)`) whose
        /// future is being woken up with this terminal outcome.
        key: PendingOpKey,
        /// Human-readable reason for the terminal drop (peer close, decode
        /// error, I/O error). Never carries secret material (ADR-0054).
        reason: String,
    },
}

/// Parameters for opening a producer.
#[derive(Debug, Clone)]
pub struct CreateProducerRequest {
    /// Topic name.
    pub topic: String,
    /// Optional producer name (broker assigns one if `None`).
    pub producer_name: Option<String>,
    /// Compression codec.
    pub compression: CompressionKind,
    /// Whether the producer wishes to enable batching.
    pub enable_batching: bool,
    /// Whether the producer wishes to enable chunking.
    pub enable_chunking: bool,
    /// Max batch size in bytes.
    pub max_batch_size_bytes: usize,
    /// Max messages per batch.
    pub max_messages_in_batch: usize,
    /// Optional schema to advertise.
    pub schema: Option<pb::Schema>,
    /// Mirrors Java `ProducerBuilder#initialSequenceId`. When `Some(n)`, the producer starts
    /// allocating sequence ids from `n` instead of `0`. Useful for at-least-once
    /// resume-on-restart from a known checkpoint.
    pub initial_sequence_id: Option<u64>,
    /// Producer access mode. Mirrors `CommandProducer.producer_access_mode`. Defaults to
    /// `Shared`; switch to `Exclusive` / `WaitForExclusive` / `ExclusiveWithFencing` for
    /// single-writer-per-topic patterns.
    pub access_mode: pb::ProducerAccessMode,
    /// Mirrors `CommandProducer.metadata` — broker-side KV metadata advertised at producer
    /// open. Surfaces on the broker dashboard alongside the producer.
    pub producer_metadata: Vec<(String, String)>,
    /// Mirrors Java `ProducerBuilder#sendTimeout`. When set, any in-flight send whose
    /// `enqueued_at + timeout` has elapsed surfaces a synthetic
    /// `SendError(code=-1, "send timeout")` on the next `Connection::handle_timeout`
    /// tick. `None` disables the sweep.
    ///
    /// [`Default`] is `Some(30s)` — byte-for-byte the Apache Pulsar Java client's
    /// `sendTimeoutMs = 30000` (ADR-0072). A send whose receipt is lost, dropped, or
    /// corrupted in flight therefore fails deterministically with a timeout error
    /// instead of hanging forever. Pass `None` explicitly to restore the unbounded
    /// (never-times-out) semantics.
    pub send_timeout: Option<Duration>,
    /// Mirrors Java `ProducerBuilder#batchingMaxPublishDelay`. When set and batching is
    /// enabled, the state machine flushes any non-empty batch whose oldest message has
    /// been waiting longer than this duration. Caps end-to-end latency for batched sends
    /// that would otherwise sit until the batch fills. `None` (the default) means the
    /// batch only flushes on size / count limits.
    pub batching_max_publish_delay: Option<Duration>,
}

impl Default for CreateProducerRequest {
    fn default() -> Self {
        Self {
            topic: String::new(),
            producer_name: None,
            compression: CompressionKind::None,
            enable_batching: false,
            enable_chunking: false,
            max_batch_size_bytes: 128 * 1024,
            max_messages_in_batch: 1000,
            schema: None,
            initial_sequence_id: None,
            access_mode: pb::ProducerAccessMode::Shared,
            producer_metadata: Vec::new(),
            // Java-parity default (ADR-0072): `ProducerBuilder#sendTimeout` defaults
            // to 30 000 ms. A send whose receipt is lost/corrupted in flight then
            // fails deterministically with a timeout rather than hanging forever.
            send_timeout: Some(Duration::from_secs(30)),
            batching_max_publish_delay: None,
        }
    }
}

/// Parameters for opening a consumer.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct SubscribeRequest {
    /// Maximum uncompressed bytes accepted for one message; this is independent of the wire
    /// frame ceiling. Defaults to [`crate::MAX_FRAME_SIZE`].
    pub max_uncompressed_message_size: usize,
    /// Topic name.
    pub topic: String,
    /// Subscription name.
    pub subscription: String,
    /// Subscription type (`Exclusive`, `Shared`, `Failover`, `Key_Shared`).
    pub sub_type: pb::command_subscribe::SubType,
    /// Receiver queue size. With the default [`crate::receiver_queue::Fixed`]
    /// policy this is the fixed permit count; with an explicit
    /// [`Self::receiver_queue_policy`] it is ignored (the policy's
    /// `initial()` seeds the target instead). Mirrors Java
    /// `ConsumerBuilder#receiverQueueSize`.
    pub receiver_queue_size: usize,
    /// Pluggable receiver-queue-size policy (issue #301, PIP-74). `None` (the
    /// default) means a [`crate::receiver_queue::Fixed`] queue of
    /// [`Self::receiver_queue_size`] — behaviour identical to the pre-#301
    /// client. `Some(policy)` (e.g. [`crate::receiver_queue::Auto`]) lets the
    /// queue self-tune. Carried as `Arc<dyn>` so a reconnect subscribe replay
    /// clones the handle, not the policy.
    pub receiver_queue_policy:
        Option<std::sync::Arc<dyn crate::receiver_queue::ReceiverQueuePolicy>>,
    /// Spacing between [`crate::receiver_queue::ReceiverQueuePolicy::adjust`]
    /// ticks when [`Self::receiver_queue_policy`] is set (issue #301). `None`
    /// disables auto-adjust (the default, and the only sensible value for a
    /// `Fixed` policy). Mirrors the cadence Java drives its auto-scale check on.
    pub receiver_queue_adjust_interval: Option<Duration>,
    /// Initial position to read from.
    ///
    /// A non-durable `Exclusive` or `Failover` consumer that did not start at the latest message
    /// re-attaches with `Earliest`, for a cluster where its position is past the end (ADR-0167).
    pub initial_position: pb::command_subscribe::InitialPosition,
    /// Consumer name (optional — broker assigns one).
    pub consumer_name: Option<String>,
    /// Optional schema.
    pub schema: Option<pb::Schema>,
    /// Whether the subscription is durable.
    pub durable: bool,
    /// Read from the compacted (key-deduplicated) view of the topic. Required by TableView and
    /// by any "latest-value-per-key" workflow against compacted topics. Mirrors
    /// `CommandSubscribe.read_compacted`.
    pub read_compacted: bool,
    /// Mirrors `CommandSubscribe.priority_level`. The broker uses it for Shared / Failover
    /// dispatch ordering. `None` means default (broker treats as 0).
    pub priority_level: Option<i32>,
    /// Mirrors `CommandSubscribe.subscription_properties` — per-subscription key/value
    /// metadata visible to the broker dashboard.
    pub subscription_properties: Vec<(String, String)>,
    /// Optional [`KeySharedConfig`] for `Key_Shared` subscriptions. Ignored for other
    /// subscription types.
    pub key_shared: Option<KeySharedConfig>,
    /// Optional starting message id for a fresh subscription. Mirrors Java
    /// `ReaderBuilder#startMessageId` / `ConsumerBuilder#startMessageId` and the
    /// `CommandSubscribe.start_message_id` wire field. Has no effect on a subscription
    /// that already has a persisted cursor. A non-durable `Exclusive` or `Failover` consumer
    /// re-attaches behind the last message handed to the application instead (ADR-0167).
    pub start_message_id: Option<MessageId>,
    /// Mirrors `CommandSubscribe.replicate_subscription_state`. When `Some(true)`, the broker
    /// replicates this subscription's cursor across geo-replicated clusters. Defaults to
    /// `None` (broker decision).
    pub replicate_subscription_state: Option<bool>,
    /// Mirrors `CommandSubscribe.force_topic_creation`. When `Some(false)` the broker fails
    /// the subscribe if the topic doesn't already exist. Defaults to `None` (broker default,
    /// which is `true`).
    pub force_topic_creation: Option<bool>,
    /// Mirrors `CommandSubscribe.start_message_rollback_duration_sec`. Rolls the subscription
    /// cursor back by N seconds at subscribe time, so the consumer re-reads recent history.
    /// A non-durable `Exclusive` or `Failover` consumer sends it only until it has a position of
    /// its own (ADR-0167).
    pub start_message_rollback_duration_sec: Option<u64>,
    /// Mirrors Java `DeadLetterPolicy#maxRedeliverCount`. When a message has been redelivered
    /// more than this many times, the consumer routes it into the dead-letter queue instead
    /// of the user-facing queue. `0` disables DLQ routing.
    pub max_redeliver_count: u32,
    /// Mirrors Java `DeadLetterPolicy#deadLetterTopic`. Where the consumer republishes
    /// messages that exceeded `max_redeliver_count`. Convention if `None`:
    /// `<topic>-<subscription>-DLQ` (matches the Java client default).
    pub dead_letter_topic: Option<String>,
    /// Mirrors `CommandSubscribe.metadata` — broker-side KV metadata advertised at
    /// subscribe time. Surfaces on the broker dashboard alongside the consumer.
    pub consumer_metadata: Vec<(String, String)>,
    /// Mirrors Java `ConsumerBuilder#negativeAckRedeliveryDelay`. When `Some(d)`, nacked
    /// messages stay locally tracked for `d` before the redelivery command goes out. `None`
    /// means the redelivery is sent immediately (the default).
    pub negative_ack_redelivery_delay: Option<Duration>,
    /// Mirrors Java `ConsumerBuilder#ackTimeout`. When `Some(d)`, every delivered message
    /// is tracked client-side; if no positive ack arrives within `d`, the consumer forces a
    /// redelivery. `None` disables the tracker (the default).
    pub ack_timeout: Option<Duration>,
    /// Mirrors Java `ConsumerBuilder#ackTimeoutRedeliveryBackoff`. PIP-37: when set together
    /// with [`Self::ack_timeout`], the ack-timeout deadline for each delivered message is
    /// computed via
    /// [`crate::trackers::nack::MultiplierRedeliveryBackoff::delay_for`] using the
    /// broker-reported `redelivery_count` on the incoming message. `None` keeps the flat
    /// `ack_timeout` window.
    pub ack_timeout_backoff: Option<crate::trackers::nack::MultiplierRedeliveryBackoff>,
    /// Mirrors Java `ConsumerBuilder#acknowledgmentGroupTime`. When `Some(d)`, calls to
    /// the runtime `Consumer::ack_grouped` family stage acks in an in-memory tracker and
    /// flush them as a single coalesced `CommandAck` every `d`. Trades broker-confirmation
    /// guarantees for lower ack-bandwidth on high-throughput consumers. `None` keeps every
    /// ack synchronous (the default).
    pub ack_group_time: Option<Duration>,
    /// Mirrors Java `ConsumerBuilder#cryptoFailureAction`. Controls what the consumer does
    /// when payload decryption fails (PIP-4). `Fail` (default) propagates the error to the
    /// caller; `Discard` silently drops the message; `Consume` delivers the encrypted
    /// ciphertext as-is.
    pub crypto_failure_action: CryptoFailureAction,
    /// Mirrors Java `ConsumerBuilder#maxPendingChunkedMessage` (default `10`).
    /// Bounds the number of distinct incomplete chunked messages the consumer
    /// buffers; on breach the oldest is evicted. `0` disables the cap.
    pub max_pending_chunked_message: usize,
    /// Mirrors Java `ConsumerBuilder#autoAckOldestChunkedMessageOnQueueFull`
    /// (default `false`). When `true`, an evicted/expired partial's first-chunk
    /// id is acked before drop; when `false`, it is dropped without acking so
    /// the broker redelivers the whole message.
    pub auto_ack_oldest_chunked_message_on_queue_full: bool,
    /// Mirrors Java `ConsumerBuilder#expireTimeOfIncompleteChunkedMessage`
    /// (default `60s`). Incomplete chunked messages older than this are swept
    /// on the connection's existing timeout tick. `None` disables expiry.
    pub expire_time_of_incomplete_chunked_message: Option<Duration>,
    /// Defer payload transformation, chunk reassembly, and batch expansion to
    /// an owning scalable aggregate. Internal M1 children enable this so their
    /// single receive budget can reserve every controlled allocation first.
    #[doc(hidden)]
    pub defer_payload_processing: bool,
    /// Enable PIP-486 bucket dispatch for an assignment-owned Key_Shared child.
    #[doc(hidden)]
    pub entry_bucket_dispatch: bool,
}

/// PIP-4 decryption failure handling. Mirrors Java
/// `org.apache.pulsar.client.api.ConsumerCryptoFailureAction`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CryptoFailureAction {
    /// Surface the decryption error to the caller (default — fail-fast). Matches the
    /// pre-PIP-4 behavior.
    #[default]
    Fail,
    /// Silently drop the message and continue receiving. The caller never sees the
    /// undecryptable payload — useful when some keys are rotated out and lingering
    /// messages encrypted with retired keys should be ignored.
    Discard,
    /// Deliver the encrypted ciphertext + the `EncryptionKeys` metadata as-is to the
    /// caller, who can then attempt out-of-band decryption.
    Consume,
}

/// Mirrors Java's `KeySharedPolicy`. Configures how a `Key_Shared` subscription distributes
/// messages with the same partition key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeySharedConfig {
    /// Routing mode — broker-managed `AutoSplit` or client-pinned `Sticky`.
    pub mode: pb::KeySharedMode,
    /// For `Sticky` mode: the hash ranges this consumer claims. Ignored for `AutoSplit`.
    pub sticky_hash_ranges: Vec<(i32, i32)>,
    /// Tolerate out-of-order delivery within the same key group. Mirrors
    /// `KeySharedMeta.allow_out_of_order_delivery`.
    pub allow_out_of_order_delivery: bool,
}

impl Default for KeySharedConfig {
    fn default() -> Self {
        Self {
            mode: pb::KeySharedMode::AutoSplit,
            sticky_hash_ranges: Vec::new(),
            allow_out_of_order_delivery: false,
        }
    }
}

impl Default for SubscribeRequest {
    fn default() -> Self {
        Self {
            max_uncompressed_message_size: crate::MAX_FRAME_SIZE,
            topic: String::new(),
            subscription: String::new(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            receiver_queue_size: 1000,
            receiver_queue_policy: None,
            receiver_queue_adjust_interval: None,
            initial_position: pb::command_subscribe::InitialPosition::Latest,
            consumer_name: None,
            schema: None,
            durable: true,
            read_compacted: false,
            priority_level: None,
            subscription_properties: Vec::new(),
            key_shared: None,
            start_message_id: None,
            replicate_subscription_state: None,
            force_topic_creation: None,
            start_message_rollback_duration_sec: None,
            max_redeliver_count: 0,
            dead_letter_topic: None,
            consumer_metadata: Vec::new(),
            negative_ack_redelivery_delay: None,
            ack_timeout: None,
            ack_timeout_backoff: None,
            ack_group_time: None,
            crypto_failure_action: CryptoFailureAction::Fail,
            max_pending_chunked_message: crate::consumer::DEFAULT_MAX_PENDING_CHUNKED_MESSAGE,
            auto_ack_oldest_chunked_message_on_queue_full: false,
            expire_time_of_incomplete_chunked_message: Some(
                crate::consumer::DEFAULT_EXPIRE_TIME_OF_INCOMPLETE_CHUNKED_MESSAGE,
            ),
            defer_payload_processing: false,
            entry_bucket_dispatch: false,
        }
    }
}

/// Ack request — covers both individual and cumulative semantics.
#[derive(Debug, Clone)]
pub struct AckRequest {
    /// The message ids to ack.
    pub message_ids: Vec<MessageId>,
    /// Whether this is an `Individual` or `Cumulative` ack.
    pub ack_type: pb::command_ack::AckType,
    /// Optional ack-time properties. Mirrors Java
    /// `Consumer#acknowledgeAsync(MessageId, Map<String, Long>)`. The broker stores them
    /// alongside the cursor for diagnostic / replay tooling.
    pub properties: Vec<(String, i64)>,
    /// Optional transaction id (PIP-31). When set, the ack participates in the open
    /// transaction — it only takes effect when the transaction commits. Mirrors Java
    /// `Consumer#acknowledgeAsync(MessageId, Transaction)`.
    pub txn_id: Option<crate::txn::TxnId>,
}

/// Seek target — either to a message id or to a publish-time.
#[derive(Debug, Clone)]
pub enum SeekTarget {
    /// Seek to a specific message id.
    MessageId(MessageId),
    /// Seek with the complete ordinary protobuf id. Scalable restored
    /// positions use this form to retain chunk and partial-batch fields.
    MessageIdData(pb::MessageIdData),
    /// Seek to a specific publish timestamp (ms since UNIX epoch).
    PublishTime(u64),
}

/// The established handle a re-attach failure belongs to (issue #935, ADR-0157).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReattachTarget {
    /// An established producer.
    Producer(ProducerHandle),
    /// An established consumer.
    Consumer(ConsumerHandle),
}

/// Where an established re-attach failure came from (issue #935, ADR-0157).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReattachFailureSource {
    /// The broker answered the re-attach `CommandProducer` / `CommandSubscribe` with a
    /// `CommandError`.
    OpenError,
    /// The re-attach `CommandProducer` (ADR-0125) or `CommandSubscribe` (ADR-0158) was not
    /// answered within `operation_timeout`.
    OpenTimeout,
    /// The retry leg's lookup or routing step failed. The running leg owns the next
    /// attempt, so a `Retry` pushes nothing.
    Lookup,
}

/// Outcome of [`crate::Connection::note_established_failure`] (issue #935, ADR-0157).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReattachDecision {
    /// Keep re-attaching.
    Retry {
        /// The handle's consecutive failed re-attach count, this failure included.
        attempts: u32,
        /// Whether the caller should log this failure at WARN rather than DEBUG: the first
        /// failure, every power-of-two attempt, and every change of broker code.
        log_escalate: bool,
    },
    /// The handle was terminalized with this failure.
    Terminal(crate::error::TerminalFailure),
}

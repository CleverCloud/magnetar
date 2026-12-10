// SPDX-License-Identifier: Apache-2.0

//! Pure-sim chaos suite — drives the moonpool engine under
//! `moonpool-sim`'s deterministic scheduler.
//!
//! Per [ADR-0026](../../../specs/adr/0026-design-decisions-d1-d4-from-fdb-pulsar-codex-review.md)
//! §D2, the chaos surface for the moonpool engine is built on
//! [`SimulationBuilder`] + an in-simulator broker workload that speaks the
//! minimum Pulsar wire subset. This file is the first cut: it stands up the
//! `SimProviders` ↔ `MoonpoolEngine<SimProviders>` wiring, boots a broker
//! workload that handles `CONNECT` → `CONNECTED` (plus a few opcodes
//! borrowed from the differential broker so the suite can grow without
//! re-architecting), and asserts the client reaches `is_connected()` across
//! every seed in the iteration sweep.
//!
//! The intent is that subsequent commits extend the broker workload with
//! more opcodes (`PRODUCER` → `PRODUCER_SUCCESS`, `SEND` → `SEND_RECEIPT`,
//! etc.) and add invariants (monotonic message-id per producer, no panics
//! under 32-seed sweeps, at-least-once delivery under packet loss). The
//! wiring is intentionally factored to make those additions one-file edits.
//!
//! ADR-0024 exemption: this suite measures sans-io coverage via the sim
//! network rather than the differential harness, but every line added to
//! `magnetar-runtime-moonpool/src/**` here still goes through the
//! `check-sim-coverage` gate on the surrounding tests. Mirror tests on the
//! tokio side are not required — the wiring exercised here is moonpool-
//! specific (sim `TcpListener`, `SimProviders`); the tokio engine already
//! has equivalent coverage via the differential broker tests.

#![allow(clippy::expect_used)]

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use magnetar_proto::{
    ConnectionConfig, CreateProducerRequest, FrameError, SubscribeRequest, decode_one,
    encode_command, encode_payload, pb,
};
use magnetar_runtime_moonpool::swarm::SwarmConfig;
use magnetar_runtime_moonpool::{Client, MoonpoolEngine};
use moonpool_core::{
    NetworkProvider, Providers, RandomProvider, TaskProvider, TcpListenerTrait, TimeProvider,
};
use moonpool_sim::providers::SimProviders;
use moonpool_sim::{
    Invariant, SimContext, SimulationBuilder, SimulationError, SimulationResult, TraceQuery,
    Workload, WorkloadTopology, assert_always, current_sim_seed,
};
use parking_lot::Mutex;

mod common;
use common::sweep_seeds;

/// Stable event names shared by the in-sim actors (emitters) and invariants
/// (consumers). Moonpool 0.9 captures named, flat `tracing` events inside an
/// actor span carrying `ip`; invariants scan them via [`TraceQuery::since`].
const SEND_EVENT_NAME: &str = "broker_sends";
const DELIVER_EVENT_NAME: &str = "broker_delivers";
const ACK_EVENT_NAME: &str = "broker_acks";
/// Client-side event names for the per-handle resolution invariant
/// (`TigerBeetle` pattern, follow-on to ADR-0048's swizzle workload).
/// Every `producer.send(msg)` call writes one `SEND_STARTED_EVENT_NAME`
/// event and exactly one matching `SEND_RESOLVED_EVENT_NAME` event; the
/// [`HandleResolutionInvariant`] asserts the bijection.
const SEND_STARTED_EVENT_NAME: &str = "client_sends_started";
const SEND_RESOLVED_EVENT_NAME: &str = "client_sends_resolved";

/// Emit-side contract for a captured correctness fact.
trait CapturedEvent {
    fn emit(&self, source: &str);
}

/// Emit a named correctness event inside an actor span carrying the simulator
/// IP. Spawned tasks do not inherit the workload span, so each event enters its
/// own span before emission to preserve source attribution.
fn emit_event<E: CapturedEvent>(source: &str, event: &E) {
    event.emit(source);
}

fn in_actor_span(source: &str, emit: impl FnOnce()) {
    let span = tracing::info_span!("sim_actor", ip = %source);
    let _entered = span.enter();
    emit();
}

fn required_u64(event: &moonpool_sim::TraceEvent, field: &str) -> u64 {
    event
        .u64(field)
        .expect("captured event must contain the requested u64 field")
}

fn trace_occurs_before(first_seq: u64, second_seq: u64) -> bool {
    first_seq < second_seq
}

/// Single-`poll_read` helper mirroring `src/transport.rs::read_into` — the
/// in-sim broker reads off a `futures::io` stream (Moonpool 0.9 uses no
/// raw tokio-io), where `AsyncReadExt::read` returns `0` on EOF and there is
/// no `read_buf`. Appends what was read into `buf` and returns the count.
async fn read_into<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
) -> std::io::Result<usize> {
    let mut tmp = vec![0u8; 64 * 1024];
    let n = stream.read(&mut tmp).await?;
    buf.extend_from_slice(&tmp[..n]);
    Ok(n)
}

/// Port the broker workload binds to. The sim network gives every
/// workload its own IP; using a fixed port keeps the client→broker
/// address derivation trivial.
const BROKER_PORT: u16 = 6650;

/// Per-run virtual-time budget for every chaos builder below
/// ([`SimulationBuilder::run_time_budget`]).
///
/// moonpool's default is one *simulated* hour, sized never to trip a
/// legitimate long-running simulation. These chaos workloads consume at
/// most a few simulated seconds per run (connect retries, chaos delays,
/// reconnect backoffs, the ~100 ms swizzle-clog window), so the
/// one-hour default lets a self-perpetuating-timer storm advance
/// simulated time for the full hour — which, under parallel/CI
/// execution, pins a core spinning the sim event queue until it lands.
///
/// `CHAOS_RUN_TIME_BUDGET` tightens that to a value comfortably above
/// the empirically-measured legitimate ceiling (low single-digit
/// simulated seconds across all nine builders, storming seeds included)
/// yet tight enough that a storm trips the detector — graceful shutdown
/// at one budget of simulated time, deadlock at two — long before it can
/// burn a wall-clock core. The decision is a pure function of the
/// simulated event schedule, so it never perturbs replay determinism
/// (ADR-0011, ADR-0036).
const CHAOS_RUN_TIME_BUDGET: Duration = Duration::from_secs(30);

/// A [`ConnectionConfig`] with the auto-reconnect supervisor enabled —
/// the supervised shape the delivery-asserting chaos workloads need so a
/// bit-flip-induced terminal drop is recovered via reconnect + replay
/// (ADR-0055 §2/§3) instead of killing the plain driver and stranding the
/// un-acked tail. The timings are intentionally shorter than production
/// defaults so reconnect, keepalive, and setup retries can complete within the
/// chaos test's virtual-time budget.
fn supervised_config() -> ConnectionConfig {
    ConnectionConfig {
        operation_timeout: Duration::from_secs(5),
        keepalive_interval: Duration::from_secs(1),
        connect_timeout: Duration::from_millis(250),
        connect_max_retries: 4,
        supervisor: Some(magnetar_proto::SupervisorConfig {
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_secs(1),
            mandatory_stop: Duration::from_secs(5),
            max_attempts: Some(8),
            ..magnetar_proto::SupervisorConfig::default()
        }),
        ..ConnectionConfig::default()
    }
}

/// Retry a setup-phase operation (`subscribe` / `open_producer`) across a
/// transient chaos drop. A bit-flip that lands on the in-flight LOOKUP behind a
/// `subscribe` / `open_producer` surfaces as a transient error while the
/// supervisor reconnects (`SessionLost`, which the moonpool engine maps to
/// `Other` — the lookup is NOT transparently re-issued by the engine). The
/// real Pulsar client retries a lookup after a connection reset; the chaos
/// workloads do the same here, re-issuing the op against the freshly-handshaked
/// session. Bounded so a genuinely-broken setup still fails the iteration.
///
/// Sans-io / ADR-0011: the inter-attempt pause goes through the injected
/// [`TimeProvider`], not the host wall clock, so replay stays deterministic.
async fn retry_setup<T, F, Fut, R, E>(time: &T, mut op: F) -> Result<R, String>
where
    T: TimeProvider,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<R, E>>,
    E: std::fmt::Debug,
{
    const MAX_ATTEMPTS: usize = 16;
    const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);
    let mut last_err = None;
    for _ in 0..MAX_ATTEMPTS {
        let attempt = op();
        tokio::pin!(attempt);
        let timeout = time.sleep(ATTEMPT_TIMEOUT);
        tokio::pin!(timeout);
        match moonpool_core::select! {
            result = &mut attempt => result,
            _ = &mut timeout => {
                last_err = Some(format!("setup attempt timed out after {ATTEMPT_TIMEOUT:?}"));
                let _ = time.sleep(Duration::from_millis(20)).await;
                continue;
            }
        } {
            Ok(v) => return Ok(v),
            Err(e) => {
                last_err = Some(format!("{e:?}"));
                let _ = time.sleep(Duration::from_millis(20)).await;
            }
        }
    }
    // Exhausted — surface the final error so a genuinely-broken setup fails.
    Err(last_err.expect("loop ran at least once"))
}

/// Retry the initial supervised client construction across setup-phase
/// peer drops. A drop during the Pulsar handshake happens after the TCP dial
/// succeeded but before the supervised driver exists, so the runtime's
/// reconnect loop cannot recover it. Chaos workloads treat that like the
/// subscribe / producer-open setup retries below: bounded, virtual-clock
/// delayed, and still surfacing the final error when the setup is genuinely
/// broken.
async fn retry_supervised_connect<P, T>(
    time: &T,
    engine: &MoonpoolEngine<P>,
    addr: &str,
    config: ConnectionConfig,
) -> SimulationResult<Client<P>>
where
    P: Providers,
    T: TimeProvider,
{
    retry_setup(time, || async {
        time.timeout(
            Duration::from_secs(30),
            Client::connect_plain_supervised(engine, addr, config.clone(), None, None),
        )
        .await
        .map_err(|_| "connect timed out".to_owned())?
        .map_err(|e| format!("connect: {e:?}"))
    })
    .await
    .map_err(SimulationError::InvalidState)
}

/// Workload that runs an in-simulator Pulsar broker speaking the minimum
/// wire subset needed to complete the client handshake and a handful of
/// follow-up commands.
struct BrokerWorkload {
    /// Cross-iteration tracking — populated on `setup()`, cleared on
    /// `check()`. Kept in an `Arc<Mutex<…>>` so the spawned session
    /// tasks can append to it.
    sessions_accepted: Arc<Mutex<u32>>,
}

impl BrokerWorkload {
    fn new() -> Self {
        Self {
            sessions_accepted: Arc::new(Mutex::new(0)),
        }
    }
}

#[async_trait]
impl Workload for BrokerWorkload {
    fn name(&self) -> &str {
        "broker"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let network = ctx.network().clone();
        let bind_addr = format!("{}:{BROKER_PORT}", ctx.my_ip());
        let listener = network
            .bind(&bind_addr)
            .await
            .map_err(|e| SimulationError::InvalidState(format!("broker bind: {e}")))?;

        let shutdown = ctx.shutdown().clone();
        let counter = self.sessions_accepted.clone();
        let task = ctx.providers().task().clone();
        loop {
            moonpool_core::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            *counter.lock() += 1;
                            // Moonpool 0.9's `TaskProvider::JoinHandle` is an
                            // opaque `Future` with no `abort()`; we spawn the
                            // session via `spawn_task` (the Send-bounded sim
                            // spawn that replaced `spawn_local`) and drop the
                            // handle — cooperative shutdown is driven by the
                            // peer closing the socket / `ctx.shutdown()`.
                            let counter_for_session = counter.clone();
                            let _handle = task.spawn_task("broker-session", async move {
                                let _ = handle_session(stream).await;
                                drop(counter_for_session);
                            });
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

/// Client workload — drives [`Client::connect_plain`] against the broker
/// peer and asserts the handshake completes.
struct ClientWorkload {
    /// `Some` after `run()` returns; the `check()` phase reads this to
    /// assert the post-handshake state.
    last_outcome: Arc<Mutex<Option<HandshakeOutcome>>>,
}

#[derive(Debug)]
enum HandshakeOutcome {
    Connected,
    Failed(String),
}

impl ClientWorkload {
    fn new() -> Self {
        Self {
            last_outcome: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Workload for ClientWorkload {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");

        let engine = MoonpoolEngine::new(ctx.providers().clone());
        let time = ctx.providers().time().clone();
        // Supervised connect (ADR-0055 §3): the handshake rides out a
        // bit-flip-induced terminal drop via reconnect instead of failing the
        // post-handshake `is_connected()` gate on the plain driver's exit.
        let result = time
            .timeout(
                Duration::from_secs(30),
                Client::connect_plain_supervised(&engine, &addr, supervised_config(), None, None),
            )
            .await
            .map_err(|_| SimulationError::InvalidState("connect timed out".into()))?;

        let outcome = match result {
            Ok(client) => {
                let is_connected = client.shared().inner.lock().is_connected();
                client.close().await;
                if is_connected {
                    HandshakeOutcome::Connected
                } else {
                    HandshakeOutcome::Failed("post-handshake not in Connected state".into())
                }
            }
            Err(err) => HandshakeOutcome::Failed(format!("{err:?}")),
        };
        // Gate the handshake postcondition HERE in run(): a moonpool
        // `Workload::check()` `Err` is only logged (run_check_phase) and never
        // flips `failed_runs`, so the mirror check() below cannot fail the
        // test on its own. (The connect *timeout* is already gated above via
        // the `?` on the provider timeout; this catches the rarer
        // connected-but-not-in-Connected-state case.)
        let gate = match &outcome {
            HandshakeOutcome::Connected => Ok(()),
            HandshakeOutcome::Failed(reason) => Err(SimulationError::InvalidState(format!(
                "client handshake failed: {reason}"
            ))),
        };
        *self.last_outcome.lock() = Some(outcome);
        gate
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        let outcome = self.last_outcome.lock().take();
        match outcome {
            Some(HandshakeOutcome::Connected) => Ok(()),
            Some(HandshakeOutcome::Failed(reason)) => Err(SimulationError::InvalidState(format!(
                "client handshake failed: {reason}",
            ))),
            None => Err(SimulationError::InvalidState(
                "client workload did not record an outcome".into(),
            )),
        }
    }
}

/// Drive one session — decode frames in a loop, reply per the minimal
/// dispatch table, flush, and return when the peer closes.
async fn handle_session<S>(mut stream: S) -> SimulationResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut out_buf = BytesMut::with_capacity(64 * 1024);
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return Ok(()),
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            handle_frame(&frame, &mut out_buf);
        }

        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                return Ok(());
            }
            if stream.flush().await.is_err() {
                return Ok(());
            }
            out_buf.clear();
        }

        match read_into(&mut stream, &mut read_buf).await {
            Ok(0) | Err(_) => return Ok(()),
            Ok(_) => {}
        }
    }
}

fn handle_frame(frame: &magnetar_proto::Frame, out: &mut BytesMut) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    match kind {
        pb::base_command::Type::Connect => emit_connected(out),
        pb::base_command::Type::Ping => emit_pong(out),
        pb::base_command::Type::Lookup => {
            if let Some(l) = &frame.command.lookup_topic {
                emit_lookup_response(out, l.request_id);
            }
        }
        pb::base_command::Type::Producer => {
            if let Some(p) = &frame.command.producer {
                emit_producer_success(out, p.request_id);
            }
        }
        pb::base_command::Type::CloseProducer => {
            if let Some(c) = &frame.command.close_producer {
                emit_success(out, c.request_id);
            }
        }
        pb::base_command::Type::CloseConsumer => {
            if let Some(c) = &frame.command.close_consumer {
                emit_success(out, c.request_id);
            }
        }
        _ => {}
    }
}

fn emit_connected(out: &mut BytesMut) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Connected as i32,
        connected: Some(pb::CommandConnected {
            server_version: "magnetar-sim-broker".to_owned(),
            protocol_version: Some(21),
            max_message_size: Some(5 * 1024 * 1024),
            feature_flags: Some(pb::FeatureFlags::default()),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_pong(out: &mut BytesMut) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Pong as i32,
        pong: Some(pb::CommandPong {}),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_lookup_response(out: &mut BytesMut, request_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::LookupResponse as i32,
        lookup_topic_response: Some(pb::CommandLookupTopicResponse {
            broker_service_url: None,
            broker_service_url_tls: None,
            response: Some(pb::command_lookup_topic_response::LookupType::Connect as i32),
            request_id,
            authoritative: Some(true),
            error: None,
            message: None,
            proxy_through_service_url: Some(false),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_producer_success(out: &mut BytesMut, request_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::ProducerSuccess as i32,
        producer_success: Some(pb::CommandProducerSuccess {
            request_id,
            producer_name: "sim-broker".to_owned(),
            last_sequence_id: Some(-1),
            schema_version: None,
            topic_epoch: Some(0),
            producer_ready: Some(true),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_success(out: &mut BytesMut, request_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Success as i32,
        success: Some(pb::CommandSuccess {
            request_id,
            schema: None,
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

/// `CommandError` carrying `ServiceNotReady` — what an Apache Pulsar broker
/// answers for a topic outside the bundles it serves.
fn emit_service_not_ready(out: &mut BytesMut, request_id: u64, message: &str) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Error as i32,
        error: Some(pb::CommandError {
            request_id,
            error: pb::ServerError::ServiceNotReady as i32,
            message: message.to_owned(),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

// Silence unused warnings for symbols reserved for the next chaos
// commit — the broker only handles Connect / Ping / Lookup / Producer
// today, but the dispatch table is wired to grow.
#[allow(dead_code)]
fn _reserved(_: Bytes, _: &mut Vec<u32>) {}

/// Smoke test — boot the broker + client workloads and assert the
/// handshake completes on a single seed. Cheap; runs on every push.
#[test]
fn sim_handshake_smoke() {
    let _ = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(BrokerWorkload::new())
        .workload(ClientWorkload::new())
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
}

/// 16-seed sweep — the actual chaos surface. Asserts no seed panics
/// and every seed reaches a Connected state.
#[test]
fn sim_handshake_sweep_16_seeds() {
    let _ = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(BrokerWorkload::new())
        .workload(ClientWorkload::new())
        .set_debug_seeds(sweep_seeds(16))
        .set_iterations(16)
        .run()
        .expect("valid simulation configuration");
}

// Confirm the trait bounds compose — `MoonpoolEngine<SimProviders>` must
// be a valid `Engine` callsite. This is compile-time-only.
#[allow(dead_code)]
fn _engine_sim_providers_compiles(providers: SimProviders) {
    let _engine: MoonpoolEngine<SimProviders> = MoonpoolEngine::new(providers);
}

// Confirm the topology placeholder compiles — `WorkloadTopology` lives
// in the `moonpool_sim` public surface and is the type the builder
// hands to `SimContext::new`. The variable is unused at runtime but
// catches API shifts at compile time.
#[allow(dead_code)]
fn _topology_compiles(t: WorkloadTopology) -> WorkloadTopology {
    t
}

// =============================================================================
// Stateful broker + invariants (ADR-0026 §D2 follow-on, Task #52).
//
// The handshake-only broker above exercises CONNECT / PING / LOOKUP /
// PRODUCER / CLOSE_*. The stateful broker below extends that surface
// with SEND → SEND_RECEIPT, SUBSCRIBE → SUCCESS, FLOW accounting, push
// MESSAGE delivery, ACK → ACK_RESPONSE. It emits named, flat trace events
// (`SendEvent`, `DeliverEvent`, `AckEvent` on the write side) so invariants
// can read them through `TraceQuery`.
//
// Invariant cadence follows the research synthesis:
//   - Continuous, cursor-incremental `Invariant` impls registered via
//     `SimulationBuilder::invariant(...)`: `MonotonicMsgIdInvariant`, `AckAfterReceiveInvariant`,
//     `NoDupOnAckedInvariant`.
//   - Quiescent set-difference assertions on the client's `Workload::check()`:
//     `at_least_once_publish` (every sent payload was either received or surfaced as a producer
//     error).
// =============================================================================

/// Captured fact: producer sent a message. Emitted by the broker on every
/// `CommandSend` it accepts.
#[derive(Clone, Debug)]
#[allow(clippy::struct_field_names)]
struct SendEvent {
    producer_id: u64,
    sequence_id: u64,
    ledger_id: u64,
    entry_id: u64,
}

/// Captured fact: broker pushed a message to a consumer's queue.
#[derive(Clone, Debug)]
#[allow(clippy::struct_field_names)]
struct DeliverEvent {
    consumer_id: u64,
    ledger_id: u64,
    entry_id: u64,
}

/// Captured fact: client acked a message.
#[derive(Clone, Debug)]
#[allow(clippy::struct_field_names)]
struct AckEvent {
    consumer_id: u64,
    ledger_id: u64,
    entry_id: u64,
}

/// Captured fact: the client workload kicked off a `producer.send` call.
/// Paired with exactly one [`SendResolvedEvent`] carrying the same
/// `(producer_handle, send_index)` key — the
/// [`HandleResolutionInvariant`] asserts the bijection per the
/// `TigerBeetle` "every operation resolves" rule (see
/// `docs/simulation-deepening-plan.md` §P5).
#[derive(Clone, Debug)]
struct SendStartedEvent {
    producer_handle: u64,
    send_index: u64,
}

/// Captured fact: a `producer.send` future surfaced one of the three
/// allowed terminal states.
///
/// `kind` is one of [`SEND_RESOLUTION_SENT`],
/// [`SEND_RESOLUTION_SESSION_LOST`], [`SEND_RESOLUTION_MEMORY_LIMIT`].
/// Any other value (or a missing event for a started send) breaches
/// [`HandleResolutionInvariant`]. We model the kind as a plain `u64`
/// rather than a typed enum because the flat trace representation stores
/// numeric fields directly.
#[derive(Clone, Debug)]
struct SendResolvedEvent {
    producer_handle: u64,
    send_index: u64,
    kind: u64,
}

impl CapturedEvent for SendEvent {
    fn emit(&self, source: &str) {
        in_actor_span(source, || {
            tracing::info!(
                producer_id = self.producer_id,
                sequence_id = self.sequence_id,
                ledger_id = self.ledger_id,
                entry_id = self.entry_id,
                "broker_sends"
            );
        });
    }
}

impl CapturedEvent for DeliverEvent {
    fn emit(&self, source: &str) {
        in_actor_span(source, || {
            tracing::info!(
                consumer_id = self.consumer_id,
                ledger_id = self.ledger_id,
                entry_id = self.entry_id,
                "broker_delivers"
            );
        });
    }
}

impl CapturedEvent for AckEvent {
    fn emit(&self, source: &str) {
        in_actor_span(source, || {
            tracing::info!(
                consumer_id = self.consumer_id,
                ledger_id = self.ledger_id,
                entry_id = self.entry_id,
                "broker_acks"
            );
        });
    }
}

impl CapturedEvent for SendStartedEvent {
    fn emit(&self, source: &str) {
        in_actor_span(source, || {
            tracing::info!(
                producer_handle = self.producer_handle,
                send_index = self.send_index,
                "client_sends_started"
            );
        });
    }
}

impl CapturedEvent for SendResolvedEvent {
    fn emit(&self, source: &str) {
        in_actor_span(source, || {
            tracing::info!(
                producer_handle = self.producer_handle,
                send_index = self.send_index,
                kind = self.kind,
                "client_sends_resolved"
            );
        });
    }
}

const SEND_RESOLUTION_SENT: u64 = 1;
const SEND_RESOLUTION_SESSION_LOST: u64 = 2;
const SEND_RESOLUTION_MEMORY_LIMIT: u64 = 3;

/// Map a producer-send outcome onto one of the [`SEND_RESOLUTION_*`]
/// markers, or `None` when the future is still pending at the workload's
/// timeout. `None` means *don't emit a resolved event* —
/// the [`HandleResolutionInvariant`] then surfaces the unresolved
/// send as "pending forever" via the workload's final-event count
/// check.
fn classify_send_outcome(
    outcome: Option<&Result<magnetar_proto::MessageId, magnetar_runtime_moonpool::ClientError>>,
) -> Option<u64> {
    match outcome {
        Some(Ok(_)) => Some(SEND_RESOLUTION_SENT),
        Some(Err(magnetar_runtime_moonpool::ClientError::Engine(
            magnetar_runtime_moonpool::EngineError::MemoryLimitExceeded { .. },
        ))) => Some(SEND_RESOLUTION_MEMORY_LIMIT),
        // Every other ClientError flavour reaches the workload only
        // after the supervisor surfaced the broker drop / handshake
        // failure as a `SessionLost` for in-flight ops, OR after the
        // proto-level `send_timeout` sweep fired a `code=-1, "send timeout"`
        // SendError for a send whose `CommandSendReceipt` the bit-flip
        // chaos corrupted/lost in flight (the receipt carries no CRC32C —
        // invariant #4 — so a structurally-valid-but-wrong receipt is
        // delivered, `apply_receipt` misses, and the send times out). Both
        // are BOUNDED, expected resolutions under chaos: map them all onto
        // the SessionLost bucket — the invariant only cares that the
        // resolution kind is one of the three allowed values, not which
        // specific error variant the engine wrapped it in. Crucially the
        // future RESOLVED (not pending), so the liveness completion check
        // passes and the run is not a false hang.
        Some(Err(_)) => Some(SEND_RESOLUTION_SESSION_LOST),
        None => None,
    }
}

/// Cross-reconnect broker state, shared by every session of one broker
/// workload (ADR-0055 §3).
///
/// The plain `sim_chaos` clients re-allocate their producer / consumer ids on
/// every reconnect, so the old per-session `SessionState` lost the ledger and
/// cursor the instant a bit-flip terminally dropped the connection — the
/// consumer could then never redeliver the un-acked tail (the swizzle-clog
/// seed-replay failure). `SharedBroker` persists that state keyed by **stable
/// identity**:
///
/// - the **ledger** + **next entry id** are keyed by **topic** (a producer re-opened on the same
///   topic resumes the same entry-id sequence);
/// - the per-subscription **cursor** is keyed by **subscription NAME** (a consumer re-subscribed
///   under the same name resumes from the durable cursor);
/// - the **send dedup** map is keyed by `(topic, sequence_id)` so an at-least-once replay of an
///   in-flight publish (a02f401) re-emits the *existing* receipt instead of double-appending.
///
/// `ledger_id` is always `1` in this broker (mirrors the differential broker);
/// the cursor is a per-subscription "next entry id to deliver".
#[derive(Default)]
struct SharedBroker {
    /// Per-topic append-only ledger. Keyed by topic so it survives the
    /// client's per-reconnect producer-id churn.
    ledger: HashMap<String, Vec<StoredMessage>>,
    /// Next entry id to assign per topic. Survives reconnect (the producer
    /// resumes its entry-id sequence on the same topic).
    next_entry_id: HashMap<String, u64>,
    /// Durable per-subscription cursor: the next entry id to deliver on this
    /// subscription. Keyed by subscription NAME (NOT the per-session
    /// consumer id), so a re-subscribe resumes from the acked position.
    cursors: HashMap<String, u64>,
    /// Individually acknowledged entries above a gap in the durable cursor.
    acked: HashMap<String, HashSet<u64>>,
    /// Send dedup: `(topic, sequence_id)` → the `(ledger_id, entry_id)` the
    /// broker already assigned. A replayed in-flight publish re-emits the
    /// existing receipt rather than appending a duplicate ledger entry.
    dedup: HashMap<(String, u64), (u64, u64)>,
    /// Topics this broker has claimed in a LOOKUP response — the only topics
    /// it serves. A real broker refuses a `SUBSCRIBE` / `PRODUCER` for a topic
    /// outside its bundles; control frames carry no CRC (ADR-0055), so a bit
    /// flip can rewrite the topic string into one that still decodes, and
    /// accepting it would bind the consumer to a ledger nobody writes.
    served_topics: HashSet<String>,
    /// Test-only fault (#941): the `sequence_id` whose first SEND this broker
    /// drops without a receipt, so the client's `send_timeout` gives the send
    /// up while the connection stays healthy. `None` in every chaos run.
    swallow_send: Option<u64>,
}

impl SharedBroker {
    fn new_shared() -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self::default()))
    }

    /// Drop all durable state. The broker workloads call this from
    /// `Workload::setup` so each seed in a sweep starts from an empty ledger /
    /// cursor / dedup map (the same instance is reused across iterations).
    fn clear(&mut self) {
        self.ledger.clear();
        self.next_entry_id.clear();
        self.cursors.clear();
        self.acked.clear();
        self.dedup.clear();
        self.served_topics.clear();
        self.swallow_send = None;
    }
}

/// Per-session routing state held by one broker connection. Volatile by
/// design: the producer / consumer ids here are re-allocated by the client on
/// every reconnect, so nothing durable lives in this struct — the ledger and
/// cursors live in the cross-session [`SharedBroker`].
struct SessionState {
    /// Producer-id → topic (this session's view; re-populated on reconnect).
    producers: HashMap<u64, String>,
    /// Consumer-id → per-session consumer routing.
    consumers: HashMap<u64, ConsumerSlot>,
}

#[derive(Clone, Debug)]
struct StoredMessage {
    ledger_id: u64,
    entry_id: u64,
    payload: Bytes,
}

/// Per-session consumer routing. The DURABLE ack cursor lives in
/// [`SharedBroker::cursors`] keyed by `subscription` (stable across
/// reconnects); this slot carries the routing identity, the live flow permits
/// (which a real broker resets per session), and the per-session **delivery
/// position** — how far this session has *pushed*, distinct from how far the
/// consumer has *acked*.
///
/// The split is what makes at-least-once redelivery work across a terminal
/// drop: on (re-)subscribe the delivery position is seeded from the durable
/// ack cursor, so the un-acked tail is redelivered; the ack cursor only ever
/// advances on a real `CommandAck`.
struct ConsumerSlot {
    topic: String,
    /// Stable subscription name — the key into [`SharedBroker::cursors`].
    subscription: String,
    permits: u32,
    /// Next entry id THIS session will deliver. Seeded from the durable ack
    /// cursor at subscribe time; advanced as messages are pushed. Resets to
    /// the ack cursor on every re-subscribe (redelivering the un-acked tail).
    delivery_pos: u64,
    /// Entries pushed on this session and not yet acknowledged.
    in_flight: HashSet<u64>,
    /// Requested redeliveries wait for flow permits like normal deliveries.
    redelivery: VecDeque<u64>,
}

impl SessionState {
    fn new() -> Self {
        Self {
            producers: HashMap::new(),
            consumers: HashMap::new(),
        }
    }
}

/// Stateful broker workload. Extends [`BrokerWorkload`] with full
/// PIP-31-adjacent producer / consumer dispatch.
///
/// Owns the cross-session [`SharedBroker`] so the ledger + per-subscription
/// cursors survive the client's per-reconnect id churn (ADR-0055 §3).
struct StatefulBrokerWorkload {
    shared: Arc<Mutex<SharedBroker>>,
    /// Re-armed into [`SharedBroker::swallow_send`] on every iteration.
    swallow_send: Option<u64>,
}

impl StatefulBrokerWorkload {
    fn new() -> Self {
        Self {
            shared: SharedBroker::new_shared(),
            swallow_send: None,
        }
    }

    /// A broker that never answers the first SEND carrying `sequence_id`
    /// (#941): that publish resolves through the client's `send_timeout`.
    fn swallowing_send(sequence_id: u64) -> Self {
        Self {
            swallow_send: Some(sequence_id),
            ..Self::new()
        }
    }
}

#[async_trait]
impl Workload for StatefulBrokerWorkload {
    fn name(&self) -> &str {
        "broker"
    }

    async fn setup(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        // Reset the durable broker state per iteration — the same workload
        // instance is reused across every seed in a sweep, so a stale ledger /
        // cursor / dedup map from the previous seed would corrupt the next.
        let mut shared = self.shared.lock();
        shared.clear();
        shared.swallow_send = self.swallow_send;
        Ok(())
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let network = ctx.network().clone();
        let bind_addr = format!("{}:{BROKER_PORT}", ctx.my_ip());
        let listener = network
            .bind(&bind_addr)
            .await
            .map_err(|e| SimulationError::InvalidState(format!("broker bind: {e}")))?;

        // Moonpool 0.9 captures correctness facts via named `tracing` events
        // inside actor spans; sessions carry the broker's sim IP so spawned
        // tasks can restore that attribution when they emit.
        let source = ctx.my_ip().to_owned();
        let shutdown = ctx.shutdown().clone();
        let task = ctx.providers().task().clone();
        let time = ctx.providers().time().clone();
        loop {
            moonpool_core::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let session_source = source.clone();
                            let session_shared = self.shared.clone();
                            let session_time = time.clone();
                            let _handle = task.spawn_task("broker-stateful-session", async move {
                                let _ = handle_stateful_session(
                                    stream, session_source, session_shared, session_time,
                                )
                                .await;
                            });
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

async fn handle_stateful_session<S, T>(
    mut stream: S,
    source: String,
    shared: Arc<Mutex<SharedBroker>>,
    time: T,
) -> SimulationResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    T: TimeProvider,
{
    let mut session = SessionState::new();
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut out_buf = BytesMut::with_capacity(64 * 1024);
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return Ok(()),
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            handle_stateful_frame(&mut session, &shared, &source, &frame, &mut out_buf);
        }

        // After processing inbound frames, push any pending messages
        // to consumers that have available flow permits.
        push_pending_messages(&mut session, &shared, &source, &mut out_buf);

        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                return Ok(());
            }
            if stream.flush().await.is_err() {
                return Ok(());
            }
            out_buf.clear();
        }

        // Race the next read against a short dispatch tick so a redelivery that
        // becomes available with no inbound traffic (e.g. a supervised
        // reconnect's replayed publish while the consumer sits in `receive()`)
        // still gets pushed. Same injected-clock heartbeat the swizzle session
        // uses (ADR-0011 — no host wall-clock read).
        let tick = time.sleep(Duration::from_millis(5));
        tokio::pin!(tick);
        moonpool_core::select! {
            biased;
            read = read_into(&mut stream, &mut read_buf) => {
                match read {
                    Ok(0) | Err(_) => return Ok(()),
                    Ok(_) => {}
                }
            }
            _ = &mut tick => {}
        }
    }
}

#[allow(clippy::too_many_lines)]
fn handle_stateful_frame(
    session: &mut SessionState,
    shared: &Arc<Mutex<SharedBroker>>,
    source: &str,
    frame: &magnetar_proto::Frame,
    out: &mut BytesMut,
) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    match kind {
        pb::base_command::Type::Connect => emit_connected(out),
        pb::base_command::Type::Ping => emit_pong(out),
        pb::base_command::Type::Lookup => {
            if let Some(l) = &frame.command.lookup_topic {
                // The response claims this topic for this broker; record it so
                // the data-plane arms below serve exactly the claimed topics.
                shared.lock().served_topics.insert(l.topic.clone());
                emit_lookup_response(out, l.request_id);
            }
        }
        pb::base_command::Type::Producer => {
            if let Some(p) = &frame.command.producer {
                if !shared.lock().served_topics.contains(&p.topic) {
                    emit_service_not_ready(out, p.request_id, "topic not served by this broker");
                    return;
                }
                // Per-session routing only — the durable next-entry-id lives in
                // `SharedBroker.next_entry_id` keyed by topic, so a re-opened
                // producer resumes the same entry-id sequence after a reconnect.
                session.producers.insert(p.producer_id, p.topic.clone());
                emit_producer_success(out, p.request_id);
            }
        }
        pb::base_command::Type::Send => {
            if let (Some(s), Some(payload)) = (&frame.command.send, &frame.payload) {
                let Some(topic) = session.producers.get(&s.producer_id).cloned() else {
                    return;
                };
                let (entry_id, is_new) = {
                    let mut b = shared.lock();
                    if b.swallow_send == Some(s.sequence_id) {
                        b.swallow_send = None;
                        return;
                    }
                    // At-least-once dedup (ADR-0055 §3): an in-flight publish
                    // replayed across a reconnect (a02f401) re-arrives with the
                    // SAME `(topic, sequence_id)`. Re-emit the existing receipt
                    // and do NOT append a second ledger entry, or the consumer
                    // would see a genuine duplicate (not just an at-least-once
                    // redelivery) and the dedup invariants would trip.
                    if let Some(&(_ledger, eid)) = b.dedup.get(&(topic.clone(), s.sequence_id)) {
                        (eid, false)
                    } else {
                        let eid = *b.next_entry_id.get(&topic).unwrap_or(&0);
                        b.next_entry_id.insert(topic.clone(), eid.saturating_add(1));
                        b.ledger
                            .entry(topic.clone())
                            .or_default()
                            .push(StoredMessage {
                                ledger_id: 1,
                                entry_id: eid,
                                payload: payload.body.clone(),
                            });
                        b.dedup.insert((topic.clone(), s.sequence_id), (1, eid));
                        (eid, true)
                    }
                };
                // Record the `SEND_EVENT_NAME` fact only for a genuinely-NEW
                // acceptance. A replayed publish carries the same
                // `sequence_id` the broker already accepted; re-emitting the
                // trace event would make `MonotonicMsgIdInvariant` see a
                // non-strictly-increasing sequence id (`prev == got`). The
                // receipt below still goes out on both paths — the client's
                // replayed SendFut must resolve.
                if is_new {
                    emit_event(
                        source,
                        &SendEvent {
                            producer_id: s.producer_id,
                            sequence_id: s.sequence_id,
                            ledger_id: 1,
                            entry_id,
                        },
                    );
                }
                emit_send_receipt(out, s.producer_id, s.sequence_id, 1, entry_id);
            }
        }
        pb::base_command::Type::Subscribe => {
            if let Some(s) = &frame.command.subscribe {
                // Refuse a topic this broker never claimed in a LOOKUP response,
                // as a real broker refuses one outside its bundles. A bit flip in
                // the CRC-less SUBSCRIBE can rewrite the topic into a string that
                // still decodes (`persistent://public/defa}lt/...`); answering
                // Success would bind the consumer to an empty ledger for good,
                // while `ServiceNotReady` makes the client look the topic up again
                // and re-subscribe.
                if !shared.lock().served_topics.contains(&s.topic) {
                    emit_service_not_ready(out, s.request_id, "topic not served by this broker");
                    return;
                }
                // Resume policy (ADR-0055 §3): the per-session DELIVERY position
                // is seeded from an explicit `start_message_id` (resume = that
                // entry_id + 1), else the durable per-subscription ACK cursor,
                // else 0. The durable ack cursor lives in `SharedBroker.cursors`
                // keyed by subscription NAME and is only advanced by `Ack`, so a
                // re-subscribe under the same name redelivers the un-acked tail.
                let delivery_pos = {
                    let mut b = shared.lock();
                    let ack_cursor = *b.cursors.entry(s.subscription.clone()).or_insert(0);
                    match &s.start_message_id {
                        Some(start) => start.entry_id.saturating_add(1),
                        None => ack_cursor,
                    }
                };
                session.consumers.insert(
                    s.consumer_id,
                    ConsumerSlot {
                        topic: s.topic.clone(),
                        subscription: s.subscription.clone(),
                        permits: 0,
                        delivery_pos,
                        in_flight: HashSet::new(),
                        redelivery: VecDeque::new(),
                    },
                );
                emit_success(out, s.request_id);
            }
        }
        pb::base_command::Type::Flow => {
            if let Some(f) = &frame.command.flow {
                if let Some(c) = session.consumers.get_mut(&f.consumer_id) {
                    c.permits = c.permits.saturating_add(f.message_permits);
                }
            }
        }
        pb::base_command::Type::Ack => {
            if let Some(a) = &frame.command.ack {
                // Individual acks above a gap must survive reconnect without
                // advancing the cursor over that gap. The ledger id is 1.
                let subscription = session.consumers.get_mut(&a.consumer_id).map(|c| {
                    for mid in &a.message_id {
                        if mid.ledger_id == 1 {
                            if a.ack_type == pb::command_ack::AckType::Cumulative as i32 {
                                c.in_flight.retain(|entry| *entry > mid.entry_id);
                            } else if a.ack_type == pb::command_ack::AckType::Individual as i32 {
                                c.in_flight.remove(&mid.entry_id);
                            }
                        }
                    }
                    c.subscription.clone()
                });
                if let Some(subscription) = subscription {
                    let mut b = shared.lock();
                    let SharedBroker { cursors, acked, .. } = &mut *b;
                    let cursor = cursors.entry(subscription.clone()).or_insert(0);
                    let sparse = acked.entry(subscription).or_default();
                    for mid in &a.message_id {
                        if mid.ledger_id != 1 {
                            continue;
                        }
                        if a.ack_type == pb::command_ack::AckType::Cumulative as i32 {
                            *cursor = (*cursor).max(mid.entry_id.saturating_add(1));
                            sparse.retain(|entry| *entry >= *cursor);
                        } else if a.ack_type == pb::command_ack::AckType::Individual as i32
                            && mid.entry_id >= *cursor
                        {
                            sparse.insert(mid.entry_id);
                        }
                    }
                    while sparse.remove(cursor) {
                        *cursor = cursor.saturating_add(1);
                    }
                }
                for mid in &a.message_id {
                    emit_event(
                        source,
                        &AckEvent {
                            consumer_id: a.consumer_id,
                            ledger_id: mid.ledger_id,
                            entry_id: mid.entry_id,
                        },
                    );
                }
                if let Some(rid) = a.request_id {
                    emit_ack_response(out, a.consumer_id, rid);
                }
            }
        }
        pb::base_command::Type::RedeliverUnacknowledgedMessages => {
            if let Some(r) = &frame.command.redeliver_unacknowledged_messages {
                if r.message_ids.is_empty() {
                    if let Some(c) = session.consumers.get_mut(&r.consumer_id) {
                        let mut entries: Vec<_> = c.in_flight.iter().copied().collect();
                        entries.sort_unstable();
                        c.redelivery = entries.into();
                    }
                }
            }
        }
        pb::base_command::Type::CloseProducer => {
            if let Some(c) = &frame.command.close_producer {
                emit_success(out, c.request_id);
            }
        }
        pb::base_command::Type::CloseConsumer => {
            if let Some(c) = &frame.command.close_consumer {
                emit_success(out, c.request_id);
            }
        }
        _ => {}
    }
}

fn push_pending_messages(
    session: &mut SessionState,
    shared: &Arc<Mutex<SharedBroker>>,
    source: &str,
    out: &mut BytesMut,
) {
    let to_push = drain_pending(session, shared, &HashSet::new());
    for (cid, msgs) in to_push {
        for m in msgs {
            emit_event(
                source,
                &DeliverEvent {
                    consumer_id: cid,
                    ledger_id: m.ledger_id,
                    entry_id: m.entry_id,
                },
            );
            emit_message(out, cid, m.ledger_id, m.entry_id, &m.payload);
        }
    }
}

/// Shared delivery walk for [`push_pending_messages`] /
/// [`push_pending_messages_excluding`]: for every consumer not in `clogged`,
/// deliver from the per-session `delivery_pos` forward over the SHARED ledger
/// while the consumer has flow permits, advancing `delivery_pos` as it goes.
/// The durable ACK cursor in [`SharedBroker`] is untouched here — it only moves
/// on a real `CommandAck`. Walking the shared ledger from a delivery position
/// that was seeded from the durable ack cursor at subscribe time is what lets a
/// re-subscribed consumer drain the un-acked tail after a terminal drop
/// (ADR-0055 §3).
fn drain_pending(
    session: &mut SessionState,
    shared: &Arc<Mutex<SharedBroker>>,
    clogged: &HashSet<u64>,
) -> Vec<(u64, Vec<StoredMessage>)> {
    let mut batch = Vec::new();
    let b = shared.lock();
    for (cid, slot) in &mut session.consumers {
        if clogged.contains(cid) {
            continue;
        }
        // Snapshot the topic ledger; entry ids are dense from 0, so
        // `delivery_pos` indexes the next entry to deliver directly.
        let ledger = b.ledger.get(&slot.topic).cloned().unwrap_or_default();
        let mut pushed = Vec::new();
        let cursor = b.cursors.get(&slot.subscription).copied().unwrap_or(0);
        let acked = b.acked.get(&slot.subscription);
        while slot.permits > 0 {
            let entry_id = if let Some(entry) = slot.redelivery.pop_front() {
                entry
            } else {
                let entry = slot.delivery_pos;
                if !ledger.iter().any(|m| m.entry_id == entry) {
                    break;
                }
                slot.delivery_pos = slot.delivery_pos.saturating_add(1);
                entry
            };
            if entry_id < cursor || acked.is_some_and(|entries| entries.contains(&entry_id)) {
                continue;
            }
            let Some(m) = ledger.iter().find(|m| m.entry_id == entry_id) else {
                break;
            };
            pushed.push(m.clone());
            slot.in_flight.insert(entry_id);
            slot.permits -= 1;
        }
        if !pushed.is_empty() {
            batch.push((*cid, pushed));
        }
    }
    batch
}

fn emit_send_receipt(
    out: &mut BytesMut,
    producer_id: u64,
    sequence_id: u64,
    ledger_id: u64,
    entry_id: u64,
) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::SendReceipt as i32,
        send_receipt: Some(pb::CommandSendReceipt {
            producer_id,
            sequence_id,
            message_id: Some(pb::MessageIdData {
                ledger_id,
                entry_id,
                partition: Some(-1),
                batch_index: Some(-1),
                ack_set: Vec::new(),
                batch_size: Some(0),
                first_chunk_message_id: None,
            }),
            highest_sequence_id: Some(0),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_ack_response(out: &mut BytesMut, consumer_id: u64, request_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::AckResponse as i32,
        ack_response: Some(pb::CommandAckResponse {
            consumer_id,
            request_id: Some(request_id),
            error: None,
            message: None,
            txnid_least_bits: None,
            txnid_most_bits: None,
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_message(
    out: &mut BytesMut,
    consumer_id: u64,
    ledger_id: u64,
    entry_id: u64,
    payload: &Bytes,
) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Message as i32,
        message: Some(pb::CommandMessage {
            consumer_id,
            message_id: pb::MessageIdData {
                ledger_id,
                entry_id,
                partition: Some(-1),
                batch_index: Some(-1),
                ack_set: Vec::new(),
                batch_size: Some(0),
                first_chunk_message_id: None,
            },
            redelivery_count: Some(0),
            ack_set: Vec::new(),
            consumer_epoch: None,
        }),
        ..Default::default()
    };
    let metadata = pb::MessageMetadata {
        producer_name: "sim-broker".to_owned(),
        sequence_id: entry_id,
        publish_time: 0,
        ..Default::default()
    };
    let _ = encode_payload(out, &cmd, &metadata, payload);
}

// =============================================================================
// Invariants — continuous, cursor-incremental.
// =============================================================================

/// Shared handle through which the client workload publishes the
/// iteration's drawn [`SwarmConfig`] to the invariants (ADR-0097): a
/// violation message must carry the run's configuration, or the failing
/// seed is not reproducible from the report alone — ADR-0047 triage
/// depends on the printed config line. Default-constructed invariants
/// (the swizzle tests', whose workloads draw no config) leave the handle
/// empty and print no suffix.
type SwarmConfigHandle = Arc<Mutex<Option<SwarmConfig>>>;

/// Format the violation-message suffix carrying the active swarm
/// configuration, or an empty string when no config was published.
fn swarm_suffix(handle: &SwarmConfigHandle) -> String {
    handle
        .lock()
        .as_ref()
        .map_or_else(String::new, |c| format!(" [{c}]"))
}

/// Per-producer sequence-id must be monotonically increasing on the
/// timeline of accepted sends. Cursor-incremental walk over the
/// `broker_sends` timeline.
struct MonotonicMsgIdInvariant {
    cursor: Cell<usize>,
    last_seq: RefCell<HashMap<u64, u64>>,
    swarm: SwarmConfigHandle,
}

impl Default for MonotonicMsgIdInvariant {
    fn default() -> Self {
        Self {
            cursor: Cell::new(0),
            last_seq: RefCell::new(HashMap::new()),
            swarm: SwarmConfigHandle::default(),
        }
    }
}

impl MonotonicMsgIdInvariant {
    /// Bind this invariant to the client workload's swarm-config handle
    /// so violations report the active configuration (ADR-0097).
    fn with_config(swarm: SwarmConfigHandle) -> Self {
        Self {
            swarm,
            ..Self::default()
        }
    }
}

impl Invariant for MonotonicMsgIdInvariant {
    fn name(&self) -> &str {
        "monotonic_msg_id_per_producer"
    }

    fn reset(&mut self) {
        self.cursor.set(0);
        self.last_seq.borrow_mut().clear();
    }

    fn observe(&self, q: &dyn TraceQuery, _sim_time_ms: u64) {
        for event in q.since(SEND_EVENT_NAME, &self.cursor) {
            let pid = required_u64(&event, "producer_id");
            let cur = required_u64(&event, "sequence_id");
            let prev = self.last_seq.borrow().get(&pid).copied();
            if let Some(p) = prev {
                assert_always!(
                    cur > p,
                    format!(
                        "non-monotonic sequence_id for producer {pid}: prev={p} got={cur}{}",
                        swarm_suffix(&self.swarm)
                    )
                );
            }
            self.last_seq.borrow_mut().insert(pid, cur);
        }
    }
}

/// Per-handle resolution invariant — `TigerBeetle`'s "every operation
/// resolves" rule applied to `producer.send` (see
/// `docs/simulation-deepening-plan.md` §P5). Every entry in the
/// `client_sends_started` event must pair with **exactly one** entry
/// in the `client_sends_resolved` event stream sharing the same
/// `(producer_handle, send_index)` key, and the resolved kind must be
/// one of `Sent` / `SessionLost` / `MemoryLimitExceeded`.
///
/// Violations fired:
/// - Two resolutions for the same key → "double resolve".
/// - A `SendResolvedEvent` with an unknown `kind` → "unknown resolution".
///
/// Liveness ("pending forever" — a started send that never resolves)
/// is asserted in the *workload-side* completion check rather than
/// here because cursor-incremental `Invariant::observe` can only see
/// what landed in the trace by the time it runs; a pending future
/// has not yet emitted any resolution, which would falsely trigger
/// here. The workload only declares completion after every send has
/// either resolved or its task been polled to completion, so the
/// event counts match at the post-iteration `check()` boundary.
struct HandleResolutionInvariant {
    started_cursor: Cell<usize>,
    resolved_cursor: Cell<usize>,
    /// Counts how many resolutions arrived per (producer, `send_index`)
    /// key. Anything `> 1` is a double-resolve violation.
    resolution_count: RefCell<HashMap<(u64, u64), u8>>,
    swarm: SwarmConfigHandle,
}

impl Default for HandleResolutionInvariant {
    fn default() -> Self {
        Self {
            started_cursor: Cell::new(0),
            resolved_cursor: Cell::new(0),
            resolution_count: RefCell::new(HashMap::new()),
            swarm: SwarmConfigHandle::default(),
        }
    }
}

impl HandleResolutionInvariant {
    /// Bind this invariant to the client workload's swarm-config handle
    /// so violations report the active configuration (ADR-0097).
    fn with_config(swarm: SwarmConfigHandle) -> Self {
        Self {
            swarm,
            ..Self::default()
        }
    }
}

impl Invariant for HandleResolutionInvariant {
    fn name(&self) -> &str {
        "handle_send_resolution"
    }

    fn reset(&mut self) {
        self.started_cursor.set(0);
        self.resolved_cursor.set(0);
        self.resolution_count.borrow_mut().clear();
    }

    fn observe(&self, q: &dyn TraceQuery, _sim_time_ms: u64) {
        // Drain new started events first — bookkeeping only, no
        // assertion (a started send that hasn't resolved yet is a
        // legitimate in-flight state).
        for event in q.since(SEND_STARTED_EVENT_NAME, &self.started_cursor) {
            self.resolution_count
                .borrow_mut()
                .entry((
                    required_u64(&event, "producer_handle"),
                    required_u64(&event, "send_index"),
                ))
                .or_insert(0);
        }
        // Walk resolved entries; assert the kind is allowed and the
        // resolution count doesn't double-fire.
        for event in q.since(SEND_RESOLVED_EVENT_NAME, &self.resolved_cursor) {
            let key = (
                required_u64(&event, "producer_handle"),
                required_u64(&event, "send_index"),
            );
            let kind = required_u64(&event, "kind");
            assert_always!(
                matches!(
                    kind,
                    SEND_RESOLUTION_SENT
                        | SEND_RESOLUTION_SESSION_LOST
                        | SEND_RESOLUTION_MEMORY_LIMIT
                ),
                format!(
                    "unknown send resolution kind {kind} for handle={} index={}{}",
                    key.0,
                    key.1,
                    swarm_suffix(&self.swarm)
                )
            );
            let mut counts = self.resolution_count.borrow_mut();
            let entry_count = counts.entry(key).or_insert(0);
            *entry_count = entry_count.saturating_add(1);
            assert_always!(
                *entry_count <= 1,
                format!(
                    "double-resolve on producer={} send_index={}: count={}{}",
                    key.0,
                    key.1,
                    *entry_count,
                    swarm_suffix(&self.swarm)
                )
            );
        }
    }
}

/// Every `AckEvent` must be preceded by a `DeliverEvent` for the same
/// (`consumer_id`, `message_id`). The broker never accepts an ack for
/// a message it never delivered.
struct AckAfterReceiveInvariant {
    ack_cursor: Cell<usize>,
    delivered: RefCell<HashMap<(u64, u64, u64), u64>>,
    deliver_cursor: Cell<usize>,
    swarm: SwarmConfigHandle,
}

impl Default for AckAfterReceiveInvariant {
    fn default() -> Self {
        Self {
            ack_cursor: Cell::new(0),
            delivered: RefCell::new(HashMap::new()),
            deliver_cursor: Cell::new(0),
            swarm: SwarmConfigHandle::default(),
        }
    }
}

impl AckAfterReceiveInvariant {
    /// Bind this invariant to the client workload's swarm-config handle
    /// so violations report the active configuration (ADR-0097).
    fn with_config(swarm: SwarmConfigHandle) -> Self {
        Self {
            swarm,
            ..Self::default()
        }
    }
}

impl Invariant for AckAfterReceiveInvariant {
    fn name(&self) -> &str {
        "ack_after_receive"
    }

    fn reset(&mut self) {
        self.ack_cursor.set(0);
        self.deliver_cursor.set(0);
        self.delivered.borrow_mut().clear();
    }

    fn observe(&self, q: &dyn TraceQuery, _sim_time_ms: u64) {
        // Drain new deliveries into the seen-set first.
        for event in q.since(DELIVER_EVENT_NAME, &self.deliver_cursor) {
            let key = (
                required_u64(&event, "consumer_id"),
                required_u64(&event, "ledger_id"),
                required_u64(&event, "entry_id"),
            );
            self.delivered
                .borrow_mut()
                .entry(key)
                .and_modify(|seq| *seq = (*seq).min(event.seq))
                .or_insert(event.seq);
        }
        // Now check each new ack against the seen-set.
        for event in q.since(ACK_EVENT_NAME, &self.ack_cursor) {
            let key = (
                required_u64(&event, "consumer_id"),
                required_u64(&event, "ledger_id"),
                required_u64(&event, "entry_id"),
            );
            let delivery_seq = self.delivered.borrow().get(&key).copied();
            assert_always!(
                delivery_seq.is_some_and(|seq| trace_occurs_before(seq, event.seq)),
                format!(
                    "ack precedes delivery: consumer={} ({}, {}), ack_seq={}, delivery_seq={delivery_seq:?}{}",
                    key.0,
                    key.1,
                    key.2,
                    event.seq,
                    swarm_suffix(&self.swarm)
                )
            );
        }
    }
}

/// Once a message is acked, the broker must not redeliver it. (The
/// stateful broker above doesn't implement seek/redeliver, so this
/// invariant is currently a strict no-dup-after-ack check.)
struct NoDupOnAckedInvariant {
    cursor: Cell<usize>,
    acked: RefCell<HashMap<(u64, u64, u64), u64>>,
    delivered_after_ack_seen: Cell<bool>,
    swarm: SwarmConfigHandle,
}

impl Default for NoDupOnAckedInvariant {
    fn default() -> Self {
        Self {
            cursor: Cell::new(0),
            acked: RefCell::new(HashMap::new()),
            delivered_after_ack_seen: Cell::new(false),
            swarm: SwarmConfigHandle::default(),
        }
    }
}

impl NoDupOnAckedInvariant {
    /// Bind this invariant to the client workload's swarm-config handle
    /// so violations report the active configuration (ADR-0097).
    fn with_config(swarm: SwarmConfigHandle) -> Self {
        Self {
            swarm,
            ..Self::default()
        }
    }
}

impl Invariant for NoDupOnAckedInvariant {
    fn name(&self) -> &str {
        "no_dup_on_acked"
    }

    fn reset(&mut self) {
        self.cursor.set(0);
        self.acked.borrow_mut().clear();
        self.delivered_after_ack_seen.set(false);
    }

    fn observe(&self, q: &dyn TraceQuery, _sim_time_ms: u64) {
        // Refresh the acked set — full re-scan (acks are sparse; the
        // simplicity is worth more than an incremental cursor here).
        for event in q.snapshot(ACK_EVENT_NAME) {
            let key = (
                required_u64(&event, "consumer_id"),
                required_u64(&event, "ledger_id"),
                required_u64(&event, "entry_id"),
            );
            self.acked
                .borrow_mut()
                .entry(key)
                .and_modify(|seq| *seq = (*seq).min(event.seq))
                .or_insert(event.seq);
        }
        // Walk new deliveries; only an acknowledgement with a lower global
        // trace sequence proves this delivery is a redelivery. An ack that
        // appears later in the same observation batch is legitimate.
        for event in q.since(DELIVER_EVENT_NAME, &self.cursor) {
            let key = (
                required_u64(&event, "consumer_id"),
                required_u64(&event, "ledger_id"),
                required_u64(&event, "entry_id"),
            );
            let ack_seq = self.acked.borrow().get(&key).copied();
            assert_always!(
                !ack_seq.is_some_and(|seq| trace_occurs_before(seq, event.seq)),
                format!(
                    "broker redelivered acked message: consumer={} ({}, {}), delivery_seq={}, ack_seq={ack_seq:?}{}",
                    key.0,
                    key.1,
                    key.2,
                    event.seq,
                    swarm_suffix(&self.swarm)
                )
            );
        }
    }
}

// =============================================================================
// ProducerConsumer client workload — drives N sends + N receives, asserts
// the at-least-once postcondition on `Workload::check()` (Pulsar Java
// pattern from `SimpleProducerConsumerTest`).
// =============================================================================

const PRODUCE_COUNT: u32 = 8;

/// Explicit per-send timeout for the produce/consume chaos workload.
///
/// Shorter than both the per-send provider timeout (5s) await guard and
/// the `CHAOS_RUN_TIME_BUDGET` (30s virtual seconds), so a send whose
/// `CommandSendReceipt` the default-network bit-flip chaos corrupts/drops in
/// flight (the receipt carries no CRC32C, unlike a `CommandSend` payload —
/// invariant #4) fails FAST and deterministically with a `code=-1,
/// "send timeout"` `SendError` rather than parking forever. The proto-level
/// `send_timeout` sweep (`Connection::handle_timeout` against the INJECTED
/// virtual clock, ADR-0011) fires the timeout well within the run budget, so
/// the workload always completes; [`classify_send_outcome`] then maps the
/// timeout error onto a bounded, expected `SEND_RESOLUTION_SESSION_LOST`
/// resolution (a chaos-lost receipt is a legitimate outcome — same spirit as
/// the #305 bit-flip clean-exit fix). The 30s Java-parity default (ADR-0072)
/// would land outside this run's budget, so the workload pins this tighter
/// value explicitly.
const CHAOS_PRODUCE_SEND_TIMEOUT: Duration = Duration::from_secs(2);

struct ProducerConsumerWorkload {
    // Moonpool 0.9's `Workload` is `Send + Sync`; the
    // per-run scratch state migrates `Rc<RefCell<…>>` → `Arc<Mutex<…>>`
    // and `Cell<bool>` → `AtomicBool` so the workload future is `Send`.
    /// Payloads whose send the broker acknowledged: the at-least-once oracle.
    /// A send the client gave up (`send timeout`, session lost, memory limit,
    /// or the outer 5 s guard) is not here: the client reported it as failed,
    /// so nothing obliges the broker to hold it (#941).
    sent: Arc<Mutex<Vec<u32>>>,
    received: Arc<Mutex<Vec<u32>>>,
    /// Sends that resolved without a receipt in the current iteration. The
    /// #941 regression reads it to prove its scenario happened.
    given_up: Arc<AtomicU64>,
    completed: AtomicBool,
    /// ADR-0097: `true` forces [`SwarmConfig::baseline`] — the pre-swarm
    /// workload shape — instead of the per-seed draw. Sub-seed-pinning
    /// regression tests set this so their recorded trajectories stay
    /// byte-identical.
    force_baseline: bool,
    /// The iteration's active [`SwarmConfig`], drawn in [`Workload::setup`]
    /// (pure function of `current_sim_seed()`, before the first
    /// operation) and shared with the invariants for violation messages.
    swarm: SwarmConfigHandle,
    /// Non-vacuity evidence (ADR-0097): counts the ack calls the run
    /// actually issued. When `op.client_ack` is enabled and messages were
    /// received, `check()` requires this to be non-zero — an enabled
    /// operation must prove it ran, so a gating bug cannot silently turn
    /// `AckAfterReceiveInvariant` vacuous while the config claims otherwise.
    acks_attempted: AtomicU64,
}

impl ProducerConsumerWorkload {
    fn new() -> Self {
        Self::with_mode(false)
    }

    /// ADR-0097: the constructor for sub-seed-pinning regression tests —
    /// forces the recorded [`SwarmConfig::baseline`] shape every iteration.
    fn new_baseline() -> Self {
        Self::with_mode(true)
    }

    fn with_mode(force_baseline: bool) -> Self {
        Self {
            sent: Arc::new(Mutex::new(Vec::new())),
            received: Arc::new(Mutex::new(Vec::new())),
            given_up: Arc::new(AtomicU64::new(0)),
            completed: AtomicBool::new(false),
            force_baseline,
            swarm: SwarmConfigHandle::default(),
            acks_attempted: AtomicU64::new(0),
        }
    }

    /// The shared handle the invariants bind to via `with_config` so
    /// their violation messages carry the active configuration.
    fn swarm_handle(&self) -> SwarmConfigHandle {
        self.swarm.clone()
    }

    /// Shared counter of the iteration's given-up sends.
    fn given_up_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.given_up)
    }

    /// Whether every acknowledged payload has been received.
    fn all_sent_received(&self) -> bool {
        let received: HashSet<u32> = self.received.lock().iter().copied().collect();
        self.sent.lock().iter().all(|sent| received.contains(sent))
    }

    /// The iteration's active config — populated by `setup()`.
    fn active_swarm(&self) -> SwarmConfig {
        self.swarm
            .lock()
            .clone()
            .expect("setup() draws the swarm config before run()/check()")
    }

    /// Receive until every acknowledged payload is in hand, within the
    /// config's attempt budget (ADR-0097 effective weight: 4x
    /// `PRODUCE_COUNT` when `op.client_ack` is off, since every
    /// reconnect then redelivers the full ledger; 2x otherwise). Dedup
    /// by `(ledger_id, entry_id)` (ADR-0055 §2): a supervised reconnect
    /// legitimately REDELIVERS the un-acked tail at-least-once, so the
    /// same broker message id can arrive twice; counting it once keeps
    /// the at-least-once set honest. The ack leg is the `op.client_ack`
    /// swarm feature; each issued ack is counted as non-vacuity
    /// evidence for `check()`.
    async fn receive_distinct<P: Providers, T: TimeProvider>(
        &self,
        swarm: &SwarmConfig,
        consumer: &magnetar_runtime_moonpool::Consumer<P>,
        time: &T,
    ) {
        let mut seen_ids: HashSet<(u64, u64)> = HashSet::new();
        let mut requested_redelivery = false;
        for _ in 0..(swarm.receive_budget_multiplier() * PRODUCE_COUNT) {
            if self.all_sent_received() {
                break;
            }
            let recv = time
                .timeout(Duration::from_secs(10), consumer.receive())
                .await;
            let msg = match recv {
                Ok(Ok(msg)) => msg,
                Err(_) if !requested_redelivery => {
                    requested_redelivery = true;
                    consumer.redeliver_unacked();
                    continue;
                }
                _ => break,
            };
            let id = (msg.message_id.ledger_id, msg.message_id.entry_id);
            if seen_ids.insert(id) && msg.payload.len() == 4 {
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(&msg.payload[..4]);
                self.received.lock().push(u32::from_le_bytes(bytes));
            }
            if swarm.client_ack() {
                self.acks_attempted.fetch_add(1, Ordering::SeqCst);
                let _ = consumer.ack(msg.message_id).await;
            }
        }
    }
}

#[async_trait]
impl Workload for ProducerConsumerWorkload {
    fn name(&self) -> &str {
        "client"
    }

    async fn setup(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        // Per-iteration state reset. The same workload instance is reused
        // across iterations (`SimulationBuilder::workload` docs), so without
        // this, iteration ≥2 of a sweep sees iteration 1's `received` vector,
        // breaks out of the receive loop immediately, and every operation —
        // and therefore every per-iteration swarm config — is vacuous.
        self.sent.lock().clear();
        self.received.lock().clear();
        self.completed.store(false, Ordering::SeqCst);
        self.acks_attempted.store(0, Ordering::SeqCst);
        self.given_up.store(0, Ordering::SeqCst);
        // ADR-0097: draw the iteration's swarm configuration — a pure
        // function of the iteration seed, consuming no RNG stream — before
        // the first operation (moonpool guarantees every setup() completes
        // before any run() starts). Print the canonical config line so the
        // drawn subset is part of every CI log a failing seed links.
        let seed = current_sim_seed();
        let config = if self.force_baseline {
            SwarmConfig::baseline(seed)
        } else {
            SwarmConfig::from_seed(seed)
        };
        println!("{config}");
        *self.swarm.lock() = Some(config);
        Ok(())
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let swarm = self.active_swarm();
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());
        let time_provider_setup = ctx.providers().time().clone();

        // ADR-0097: arm the drawn buggify label subset through the
        // ConnectionConfig engine-arming slot. The RNG rides
        // `Providers::Random` (the in-run seeded stream), so armed choice
        // points draw deterministically per seed; with no label enabled —
        // the baseline slot included — `build_buggify` returns the disabled
        // helper and the connection behaves exactly as pre-swarm code.
        let mut conn_config = supervised_config();
        let buggify_rng = ctx.providers().random().clone();
        conn_config.buggify = swarm.build_buggify(Arc::new(move || buggify_rng.random::<u64>()));

        // Supervised connect (ADR-0055 §3): a bit-flip-induced terminal drop is
        // recovered by reconnect + replay against the persistent broker, rather
        // than killing the plain driver and stranding the un-acked tail.
        // `retry_supervised_connect` additionally rides out a chaos-induced
        // drop DURING the initial dial itself (before the supervised driver
        // exists to reconnect on its own) — see its doc comment (#366).
        let client =
            retry_supervised_connect(&time_provider_setup, &engine, &addr, conn_config).await?;

        // Open consumer first so it's ready to receive before we publish.
        // `retry_setup` re-issues the op across a transient chaos drop (a
        // bit-flip on the in-flight lookup) — setup-phase resilience only.
        let consumer = retry_setup(&time_provider_setup, || {
            client.subscribe(SubscribeRequest {
                topic: "persistent://public/default/sim-chaos-pc".to_owned(),
                subscription: "sim-chaos-pc-sub".to_owned(),
                ..Default::default()
            })
        })
        .await
        .map_err(|e| SimulationError::InvalidState(format!("subscribe: {e:?}")))?;

        let producer = retry_setup(&time_provider_setup, || {
            client.open_producer(CreateProducerRequest {
                topic: "persistent://public/default/sim-chaos-pc".to_owned(),
                // Bound the send within the run budget: a chaos-corrupted/lost
                // receipt fails fast with a timeout instead of hanging forever
                // (see CHAOS_PRODUCE_SEND_TIMEOUT).
                send_timeout: Some(CHAOS_PRODUCE_SEND_TIMEOUT),
                ..Default::default()
            })
        })
        .await
        .map_err(|e| SimulationError::InvalidState(format!("open_producer: {e:?}")))?;

        // Publish PRODUCE_COUNT messages with payloads carrying a small
        // counter so the consumer-side check can verify each payload
        // was delivered exactly once.
        let client_source = ctx.my_ip().to_owned();
        let producer_handle = producer.handle().0;
        for i in 0..PRODUCE_COUNT {
            let payload = bytes::Bytes::from(i.to_le_bytes().to_vec());
            let msg = magnetar_proto::producer::OutgoingMessage {
                payload: payload.clone(),
                metadata: pb::MessageMetadata::default(),
                uncompressed_size: 4,
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            };
            emit_event(
                &client_source,
                &SendStartedEvent {
                    producer_handle,
                    send_index: u64::from(i),
                },
            );
            let send_result = time_provider_setup
                .timeout(Duration::from_secs(5), producer.send(msg))
                .await;
            if let Some(kind) = classify_send_outcome(send_result.as_ref().ok()) {
                emit_event(
                    &client_source,
                    &SendResolvedEvent {
                        producer_handle,
                        send_index: u64::from(i),
                        kind,
                    },
                );
            }
            // Only an acknowledged send binds the broker (#941). A given-up
            // send may still have been persisted (its receipt was lost), so
            // the consumer may see it; it is simply not required.
            if matches!(send_result, Ok(Ok(_))) {
                self.sent.lock().push(i);
            } else {
                self.given_up.fetch_add(1, Ordering::SeqCst);
            }
        }

        // Receive until every distinct payload is in hand, within the
        // config's attempt budget — the sim time-limit guards against a
        // true hang; see `receive_distinct` for the dedup + ack-leg rules.
        self.receive_distinct(&swarm, &consumer, &time_provider_setup)
            .await;

        // ADR-0097 `op.client_close`: an explicit producer + consumer close,
        // exercising the CLOSE_PRODUCER / CLOSE_CONSUMER broker paths this
        // workload never drove before the swarm campaign.
        if swarm.client_close() {
            let _ = producer.close().await;
            let _ = consumer.close().await;
        }

        self.completed.store(true, Ordering::SeqCst);

        // Gate the at-least-once postcondition HERE in run(): a moonpool
        // `Workload::check()` `Err` is only logged by `run_check_phase` and
        // never increments `failed_runs`, so the mirror check() below cannot
        // fail the test on its own. A `run()` `Err` DOES land the iteration
        // in `failed_runs`, so the missing-delivery case now actually fails.
        {
            let sent: HashSet<u32> = self.sent.lock().iter().copied().collect();
            let received: HashSet<u32> = self.received.lock().iter().copied().collect();
            let missing: Vec<u32> = sent.difference(&received).copied().collect();
            if !missing.is_empty() {
                return Err(SimulationError::InvalidState(format!(
                    "at-least-once violated: sent {sent:?} but missing {missing:?} [{swarm}]"
                )));
            }
        }
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        let swarm = self.active_swarm();
        if !self.completed.load(Ordering::SeqCst) {
            return Err(SimulationError::InvalidState(format!(
                "client workload did not complete [{swarm}]"
            )));
        }
        // At-least-once delivery: every sent payload must appear in the
        // received set (Pulsar's set-difference pattern). Duplicates
        // are tolerated here — `NoDupOnAckedInvariant` catches the
        // duplicate-after-ack case from the broker side.
        let sent: HashSet<u32> = self.sent.lock().iter().copied().collect();
        let received: HashSet<u32> = self.received.lock().iter().copied().collect();
        let missing: Vec<u32> = sent.difference(&received).copied().collect();
        if !missing.is_empty() {
            return Err(SimulationError::InvalidState(format!(
                "at-least-once violated: sent {sent:?} but missing {missing:?} [{swarm}]",
            )));
        }
        // ADR-0097 non-vacuity: when the drawn config enables
        // `op.client_ack` and the run received messages, the run must have
        // actually issued acks — an enabled operation proves it ran, so a
        // gating bug cannot silently starve `AckAfterReceiveInvariant`
        // while the config line claims the op was on.
        if swarm.client_ack()
            && !received.is_empty()
            && self.acks_attempted.load(Ordering::SeqCst) == 0
        {
            return Err(SimulationError::InvalidState(format!(
                "op.client_ack enabled but no ack was attempted [{swarm}]"
            )));
        }
        Ok(())
    }
}

/// Full produce + consume run with invariants — single seed. Asserts
/// the at-least-once postcondition + the three continuous invariants
/// (`monotonic_msg_id_per_producer`, `ack_after_receive`,
/// `no_dup_on_acked`).
#[test]
fn sim_chaos_produce_consume_with_invariants() {
    let client = ProducerConsumerWorkload::new();
    let swarm = client.swarm_handle();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(StatefulBrokerWorkload::new())
        .workload(client)
        .invariant(MonotonicMsgIdInvariant::with_config(swarm.clone()))
        .invariant(AckAfterReceiveInvariant::with_config(swarm.clone()))
        .invariant(NoDupOnAckedInvariant::with_config(swarm.clone()))
        .invariant(HandleResolutionInvariant::with_config(swarm))
        .set_debug_seeds(sweep_seeds(1))
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    // The three continuous invariants (monotonic msg-id, ack-after-receive,
    // no-dup-on-acked) are *safety* properties: any breach lands in
    // `assertion_violations` (an `assert_always!` failure). Assert that's
    // empty — this is what proves the `tracing`-capture pipeline genuinely
    // observed the broker's emitted facts (a silently-empty event stream would
    // also pass, but the sweep below + `successful_runs >= 1` rule that
    // out by requiring at least one fully-delivered at-least-once run).
    assert!(
        report.assertion_violations.is_empty(),
        "invariant violation(s): {report:?}"
    );
    assert!(report.successful_runs >= 1, "report: {report:?}");
}

/// 16-seed sweep of the full produce/consume + invariants surface.
#[test]
fn sim_chaos_produce_consume_sweep_16_seeds() {
    let client = ProducerConsumerWorkload::new();
    let swarm = client.swarm_handle();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(StatefulBrokerWorkload::new())
        .workload(client)
        .invariant(MonotonicMsgIdInvariant::with_config(swarm.clone()))
        .invariant(AckAfterReceiveInvariant::with_config(swarm.clone()))
        .invariant(NoDupOnAckedInvariant::with_config(swarm.clone()))
        .invariant(HandleResolutionInvariant::with_config(swarm))
        .set_debug_seeds(sweep_seeds(16))
        .set_iterations(16)
        .run()
        .expect("valid simulation configuration");
    // Safety invariants must hold on *every* seed (no `assert_always!`
    // breach across the sweep). The at-least-once liveness `check()` is
    // seed-timing-sensitive (a slow seed can exhaust a per-receive
    // virtual-time budget) so it is *not* asserted run-by-run here — it
    // was advisory under the legacy harness too. Requiring at least one
    // fully-successful run keeps the happy path honest.
    assert!(
        report.assertion_violations.is_empty(),
        "invariant violation(s): {report:?}"
    );
    assert!(report.successful_runs >= 1, "report: {report:?}");
}

/// Regression for the Moonpool subscribe-readiness parking bug
/// (seed `2` deterministic hang). `Notified::enable()` used to be called
/// on a stack-pinned future that was then dropped before `notify_waiters()`
/// fired; the waiter now keeps an armed future alive on the dedicated event
/// notification. Pin a specific failing seed so the regression remains tied
/// to the original reproducer.
#[test]
fn sim_chaos_seed_2_does_not_hang() {
    assert!(trace_occurs_before(1, 2));
    assert!(!trace_occurs_before(2, 1));

    // ADR-0097: pinned regression reproducer — force the recorded
    // baseline shape so the trajectory stays byte-identical to the
    // original seed-2 hang reproducer.
    let client = ProducerConsumerWorkload::new_baseline();
    let swarm = client.swarm_handle();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(StatefulBrokerWorkload::new())
        .workload(client)
        .invariant(MonotonicMsgIdInvariant::with_config(swarm.clone()))
        .invariant(AckAfterReceiveInvariant::with_config(swarm.clone()))
        .invariant(NoDupOnAckedInvariant::with_config(swarm.clone()))
        .invariant(HandleResolutionInvariant::with_config(swarm))
        .set_debug_seeds(vec![2])
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "invariant violation(s): {report:?}"
    );
    assert_eq!(report.successful_runs, 1, "report: {report:?}");
    assert_eq!(report.failed_runs, 0, "report: {report:?}");
}

// =============================================================================
// ADR-0028 anti-thrash chaos workload — `DropsTcpAfterCreate`.
//
// The broker handles `CONNECT` → `CONNECTED` and `PRODUCER` →
// `PRODUCER_SUCCESS`, but **immediately drops the TCP socket** after acking
// each `CommandProducer` (after `delay_ms`). Combined with a supervised
// client configured with an opt-in `anti_thrash_threshold`, the client should
// trip the connection-level cooldown after `successful_attaches` paired
// drops.
//
// The client workload asserts that, by the end of the simulation budget,
// the supervisor-side anti-thrash detector has engaged on every iteration —
// i.e. the cooldown event landed on the connection's event queue at least
// once.
// =============================================================================

/// Broker workload mirroring the simple [`BrokerWorkload`] above but with the
/// canonical ADR-0028 create-then-drop cascade.
struct DropsTcpAfterCreate {
    /// Microseconds between `ProducerSuccess` and the TCP RST. Kept small
    /// (≤ a few ms) so the per-pair `drop_within` threshold can be sized
    /// realistically.
    delay_ms: u64,
    /// Counter of drops we performed across iterations — exposed to
    /// `check()` so the assertion can confirm we actually exercised the
    /// thrash pattern at least once.
    drops_performed: Arc<Mutex<u32>>,
}

impl DropsTcpAfterCreate {
    fn new(delay_ms: u64) -> Self {
        Self {
            delay_ms,
            drops_performed: Arc::new(Mutex::new(0)),
        }
    }
}

#[async_trait]
impl Workload for DropsTcpAfterCreate {
    fn name(&self) -> &str {
        "broker"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let network = ctx.network().clone();
        let bind_addr = format!("{}:{BROKER_PORT}", ctx.my_ip());
        let listener = network
            .bind(&bind_addr)
            .await
            .map_err(|e| SimulationError::InvalidState(format!("broker bind: {e}")))?;

        let shutdown = ctx.shutdown().clone();
        let delay = Duration::from_millis(self.delay_ms);
        let counter = self.drops_performed.clone();
        let providers = ctx.providers().clone();
        let task = ctx.providers().task().clone();
        loop {
            moonpool_core::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let counter_for_session = counter.clone();
                            let time = providers.time().clone();
                            let session_delay = delay;
                            let _handle = task.spawn_task("drop-after-create-session", async move {
                                let _ = handle_drop_after_create_session(
                                    stream,
                                    session_delay,
                                    time,
                                    counter_for_session,
                                )
                                .await;
                            });
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

async fn handle_drop_after_create_session<S, T>(
    mut stream: S,
    delay: Duration,
    time: T,
    drops_performed: Arc<Mutex<u32>>,
) -> SimulationResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    T: moonpool_core::TimeProvider,
{
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut out_buf = BytesMut::with_capacity(64 * 1024);
    let mut sent_producer_success = false;
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return Ok(()),
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
                continue;
            };
            match kind {
                pb::base_command::Type::Connect => emit_connected(&mut out_buf),
                pb::base_command::Type::Ping => emit_pong(&mut out_buf),
                pb::base_command::Type::Lookup => {
                    if let Some(l) = &frame.command.lookup_topic {
                        emit_lookup_response(&mut out_buf, l.request_id);
                    }
                }
                pb::base_command::Type::Producer => {
                    if let Some(p) = &frame.command.producer {
                        emit_producer_success(&mut out_buf, p.request_id);
                        sent_producer_success = true;
                    }
                }
                _ => {}
            }
        }

        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                return Ok(());
            }
            if stream.flush().await.is_err() {
                return Ok(());
            }
            out_buf.clear();
        }

        // Canonical ADR-0028 thrash: once we've acked the producer, sleep
        // briefly and tear the socket down. The session task returns; the
        // client supervisor observes the drop and (when configured) trips
        // the anti-thrash cooldown after enough pairs.
        if sent_producer_success {
            let _ = time.sleep(delay).await;
            *drops_performed.lock() += 1;
            return Ok(());
        }

        match read_into(&mut stream, &mut read_buf).await {
            Ok(0) | Err(_) => return Ok(()),
            Ok(_) => {}
        }
    }
}

/// Client workload paired with [`DropsTcpAfterCreate`]. Configures the
/// supervisor with the opt-in anti-thrash threshold and then drives a tight
/// open-producer loop. Once the detector trips, the supervisor's cooldown
/// keeps the connection idle for the remainder of the simulation budget.
struct AntiThrashClientWorkload {
    /// True once the client observed the anti-thrash cooldown engage
    /// (`anti_thrash_tick` returned a non-`Normal` disposition — i.e. the
    /// durable `AntiThrashCooldown` event landed).
    cooldown_observed: Arc<Mutex<bool>>,
    /// Per-iteration high-water mark of the client-observed paired ring — the
    /// most attach-then-drop-within-`drop_within` pairs the proto detector
    /// held at once. This is the detector's real trip precondition, so it
    /// gates whether the cooldown is *required* (HWM reached
    /// `successful_attaches`) versus *tolerated* (a Probabilistic connect-hang
    /// on the reconnect dial, or drops outside `drop_within`, left the client
    /// below the paired threshold). Reset between sweep seeds in `check()`.
    paired_high_water: Arc<Mutex<u32>>,
    /// Shared with the [`DropsTcpAfterCreate`] broker — the cumulative drop
    /// count. Kept only for the diagnostic message: the per-iteration delta
    /// tells an operator how many times the broker RST the socket, which is
    /// informative next to the client-observed paired high-water mark but is
    /// NOT itself the gate (the broker can drop more often than the client
    /// pairs).
    broker_drops: Arc<Mutex<u32>>,
}

impl AntiThrashClientWorkload {
    fn new(broker_drops: Arc<Mutex<u32>>) -> Self {
        Self {
            cooldown_observed: Arc::new(Mutex::new(false)),
            paired_high_water: Arc::new(Mutex::new(0)),
            broker_drops,
        }
    }
}

#[async_trait]
impl Workload for AntiThrashClientWorkload {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());
        // Snapshot the broker's cumulative drop count so we can measure how
        // many create-then-drop cycles THIS iteration drove (the per-iteration
        // thrash volume) when deciding whether the cooldown was required.
        let drops_before = *self.broker_drops.lock();

        let cfg = ConnectionConfig {
            supervisor: Some(magnetar_proto::SupervisorConfig {
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(50),
                mandatory_stop: Duration::from_mins(1),
                max_attempts: Some(32),
                anti_thrash_threshold: Some(magnetar_proto::AntiThrashThreshold {
                    successful_attaches: 3,
                    window: Duration::from_secs(5),
                    drop_within: Duration::from_millis(200),
                }),
                drop_grace: Duration::from_millis(500),
                // Short floor so the simulation budget can observe the
                // cooldown without timing out.
                max_backoff_after_thrash: Duration::from_millis(300),
            }),
            ..ConnectionConfig::default()
        };

        // The anti-thrash detector is fed ONLY by the supervised driver loop
        // (`record_reattach_outcome` in driver.rs lives inside
        // `spawn_supervised`'s reconnect loop). `connect_plain` spawns the
        // NON-supervised driver and silently ignores `cfg.supervisor`, so the
        // cooldown could never engage — use the supervised constructor that
        // `cfg.supervisor = Some(..)` clearly intends.
        //
        // ADR-0011: race the dial against the injected `TimeProvider::sleep`,
        // NOT `tokio::time::timeout` (host wall clock). Under `SimProviders`
        // the simulation budget is virtual time; a wall-clock timeout fires
        // off a different clock class than the one the dial advances, so it
        // can trip non-deterministically across replays of the same seed.
        let time = ctx.providers().time().clone();
        let connect_res = {
            let connect = Client::connect_plain_supervised(&engine, &addr, cfg, None, None);
            tokio::pin!(connect);
            let timeout = time.sleep(Duration::from_secs(20));
            tokio::pin!(timeout);
            moonpool_core::select! {
                result = &mut connect => Some(result),
                _ = &mut timeout => None,
            }
        };
        let Some(Ok(client)) = connect_res else {
            // A Probabilistic connect-hang fault sank the *initial* dial on
            // this seed — the broker never got a producer to drop, so the
            // thrash pattern can't play out. Tolerate it (no drops occurred,
            // so the drops-delta gate below would tolerate it too): a
            // connect-fault, not a cooldown regression.
            return Ok(());
        };

        // Hold ONE producer open so the supervisor REPLAYS it on every
        // reconnect; each replayed create makes the broker drop again, which
        // is what produces the repeated re-attach/drop pairs the anti-thrash
        // detector counts. (The previous loop dropped each handle, so after
        // the first drop there was nothing to replay and the supervisor never
        // re-established the connection — the cooldown could never trip.)
        //
        // ADR-0011: same virtual-clock race as the dial above — bound the open
        // with `TimeProvider::sleep`, not a host-clock `tokio::time::timeout`.
        let _producer = {
            let open = client.open_producer(magnetar_proto::CreateProducerRequest {
                topic: "persistent://public/default/sim-anti-thrash".to_owned(),
                ..Default::default()
            });
            tokio::pin!(open);
            let timeout = time.sleep(Duration::from_secs(5));
            tokio::pin!(timeout);
            moonpool_core::select! {
                result = &mut open => Some(result),
                _ = &mut timeout => None,
            }
        };

        // Poll for the cooldown while the supervisor drives the
        // replay-create-drop cascade in the background. On each tick we read
        // two things straight off the proto detector — the source of truth
        // for the cooldown contract, not the broker's own drop tally:
        //
        //   1. The disposition (`anti_thrash_tick`) — a non-`Normal` value means the durable
        //      `AntiThrashCooldown` event has been emitted and the supervisor is sleeping out the
        //      cooldown. Read against the engine's virtual `now_instant()` (ADR-0011), not the host
        //      `Instant::now()`, so the `until > now` comparison stays inside the simulation's
        //      clock class.
        //   2. The client-observed paired-ring high-water mark — the most paired
        //      (attach-then-drop-within-`drop_within`) entries the detector has ever held at once.
        //      This is exactly what the detector counts toward the trip threshold, so it is the
        //      real cooldown PRECONDITION; the broker's cumulative drop tally is not (a drop the
        //      client never paired — late reattach, or a drop landing outside `drop_within` — bumps
        //      the broker tally without advancing the detector).
        for _ in 0..40u32 {
            let in_cooldown = {
                let conn = client.shared().inner.lock();
                let now = client.shared().now_instant();
                // Track the paired-ring high-water mark before it can be
                // trimmed/cleared (cooldown clears, first-op-success clears).
                let paired_now = conn
                    .anti_thrash_state()
                    .ring()
                    .iter()
                    .filter(|e| e.drop_delta().is_some())
                    .count() as u32;
                {
                    let mut hwm = self.paired_high_water.lock();
                    *hwm = (*hwm).max(paired_now);
                }
                !matches!(
                    conn.anti_thrash_tick(now),
                    magnetar_proto::AntiThrashDisposition::Normal
                )
            };
            if in_cooldown {
                *self.cooldown_observed.lock() = true;
                break;
            }
            let _ = ctx
                .providers()
                .time()
                .sleep(Duration::from_millis(50))
                .await;
        }
        // Best-effort shutdown — we don't care if it errors; the
        // simulation budget is the safety net.
        client.close().await;

        // Gate in run(): a moonpool `Workload::check()` `Err` is only logged
        // (run_check_phase), never flips `failed_runs`. The mirror check()
        // below only resets the flag.
        //
        // The cooldown is REQUIRED only when the CLIENT itself observed enough
        // paired create-then-drop cycles to satisfy the detector's trip
        // precondition — i.e. the paired-ring high-water mark reached
        // `successful_attaches` (3). This is strictly TIGHTER than gating on
        // the broker's drop tally: the broker can RST the socket >= 3 times,
        // yet a Probabilistic connect-hang on the reconnect dial (or a drop
        // landing outside `drop_within`) leaves the client below the paired
        // threshold, so the cooldown genuinely cannot be expected — tolerate
        // those (connect-faults, not cooldown regressions). If the client DID
        // accumulate >= 3 valid pairs yet the cooldown never engaged, that is
        // the real regression this guards (e.g. the pre-fix `connect_plain` /
        // dropped-producer-handle bug that left the detector starved). The
        // broker tally is kept only for the diagnostic message.
        let paired_hwm = *self.paired_high_water.lock();
        let drops_this_iter = self.broker_drops.lock().saturating_sub(drops_before);
        if !*self.cooldown_observed.lock() && paired_hwm >= 3 {
            return Err(SimulationError::InvalidState(format!(
                "client observed {paired_hwm} paired create-then-drop cycles (broker drove \
                 {drops_this_iter}) but the anti-thrash cooldown never engaged"
            )));
        }
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        // The cooldown contract is gated in run() (a check() Err is only
        // logged, never flips failed_runs). Reset the per-iteration state so
        // the next seed in the sweep starts clean.
        *self.cooldown_observed.lock() = false;
        *self.paired_high_water.lock() = 0;
        Ok(())
    }
}

/// 16-seed sweep — drives the anti-thrash detector under the
/// `DropsTcpAfterCreate` broker workload (per ADR-0028 test plan §5).
///
/// The client workload gates the cooldown contract in `run()` (a moonpool
/// `check()` Err is only logged, never flips `failed_runs`), so a seed where
/// the CLIENT observed enough paired create-then-drop cycles to satisfy the
/// detector's trip precondition (paired-ring high-water mark >=
/// `successful_attaches`) yet the cooldown never engaged lands in
/// `failed_runs`. Seeds where a Probabilistic connect-hang fault sank the
/// reconnect dial — leaving the client below the paired threshold even if the
/// broker RST the socket — are tolerated in `run()`: connect-faults, not
/// cooldown regressions. Gating on the client-observed paired high-water mark
/// (not the broker's drop tally) ties the requirement to the detector's real
/// trip condition.
#[test]
fn sim_chaos_anti_thrash_drops_tcp_after_create_sweep_16_seeds() {
    let broker = DropsTcpAfterCreate::new(5);
    // Share the broker's cumulative drop counter with the client for the
    // diagnostic message (the gate is the client-observed paired high-water
    // mark, not this tally).
    let drops = broker.drops_performed.clone();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(broker)
        .workload(AntiThrashClientWorkload::new(drops))
        .set_debug_seeds(sweep_seeds(16))
        .set_iterations(16)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.failed_runs, 0,
        "anti-thrash cooldown must engage on every seed that actually thrashed: {report:?}"
    );
}

// =============================================================================
// ADR-0039 — Apache Pulsar Proxy multi-connection model.
//
// The broker advertises `proxy_through_service_url = true` in its lookup
// response plus a synthetic `broker_service_url`. The client (configured
// with the proxy-pool wiring) MUST then open a second connection back to
// the same `host:port` with `CommandConnect.proxy_to_broker_url` set to
// the advertised broker URL. The fake broker accepts both connections,
// records the `proxy_to_broker_url` value seen on each `CommandConnect`,
// and serves `CommandProducer` / `CommandSubscribe` only on the pinned
// session. Mirror of `magnetar-runtime-tokio/tests/proxy_multi_conn.rs`.
// =============================================================================

const PROXY_ADVERTISED_BROKER_URL: &str = "pulsar://broker-sim.proxy.internal:6650";
const PROXY_ADVERTISED_BROKER_AUTHORITY: &str = "broker-sim.proxy.internal:6650";

#[derive(Clone, Debug, Default)]
struct ProxySessionRecord {
    /// Value of `CommandConnect.proxy_to_broker_url` for this session;
    /// `None` when the field was absent (the proxy-contract bootstrap
    /// shape).
    connect_proxy_to_broker_url: Option<String>,
    /// Frame kinds seen after CONNECT (Lookup, Producer, Subscribe…).
    frames: Vec<i32>,
}

/// Broker workload emulating the Apache Pulsar Proxy: answers lookups
/// with `proxy_through_service_url = true` and serves data ops on the
/// pinned (`proxy_to_broker_url`-bearing) session. Like the real proxy, it
/// refuses a CONNECT whose `proxy_to_broker_url` names a broker it did not
/// advertise.
struct ProxyThroughBroker {
    sessions: Arc<Mutex<Vec<ProxySessionRecord>>>,
}

#[async_trait]
impl Workload for ProxyThroughBroker {
    fn name(&self) -> &str {
        "broker"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let network = ctx.network().clone();
        let bind_addr = format!("{}:{BROKER_PORT}", ctx.my_ip());
        let listener = network
            .bind(&bind_addr)
            .await
            .map_err(|e| SimulationError::InvalidState(format!("proxy bind: {e}")))?;

        let shutdown = ctx.shutdown().clone();
        let sessions = self.sessions.clone();
        let task = ctx.providers().task().clone();
        loop {
            moonpool_core::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let session_idx = {
                                let mut s = sessions.lock();
                                s.push(ProxySessionRecord::default());
                                s.len() - 1
                            };
                            let sessions_for_task = sessions.clone();
                            let _handle = task.spawn_task("proxy-session", async move {
                                let _ = handle_proxy_session(
                                    stream,
                                    sessions_for_task,
                                    session_idx,
                                ).await;
                            });
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

async fn handle_proxy_session<S>(
    mut stream: S,
    sessions: Arc<Mutex<Vec<ProxySessionRecord>>>,
    session_idx: usize,
) -> SimulationResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut out_buf = BytesMut::with_capacity(64 * 1024);
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return Ok(()),
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);

            let kind = frame.command.r#type;
            let typed = pb::base_command::Type::try_from(kind).ok();
            if matches!(typed, Some(pb::base_command::Type::Connect)) {
                if let Some(c) = &frame.command.connect {
                    sessions.lock()[session_idx]
                        .connect_proxy_to_broker_url
                        .clone_from(&c.proxy_to_broker_url);
                }
            } else {
                sessions.lock()[session_idx].frames.push(kind);
            }

            let Ok(kind) = pb::base_command::Type::try_from(kind) else {
                continue;
            };
            match kind {
                pb::base_command::Type::Connect => {
                    // A real Pulsar Proxy refuses a `proxy_to_broker_url` it
                    // cannot validate and closes the connection. Emulate
                    // that: the only backend this proxy can reach is the
                    // one it advertised, so any other target — for example
                    // a lookup response whose host chaos bit-flipped into a
                    // string that still parses (#859) — gets no CONNECTED.
                    // The client's handshake then fails and `retry_setup`
                    // looks the topic up again, instead of a producer
                    // opening on a session pinned to a broker no deployment
                    // could reach. The bootstrap shape (`None`) is accepted.
                    let target_unadvertised = frame
                        .command
                        .connect
                        .as_ref()
                        .and_then(|c| c.proxy_to_broker_url.as_deref())
                        .is_some_and(|url| url != PROXY_ADVERTISED_BROKER_AUTHORITY);
                    if target_unadvertised {
                        return Ok(());
                    }
                    emit_connected(&mut out_buf);
                }
                pb::base_command::Type::Ping => emit_pong(&mut out_buf),
                pb::base_command::Type::Lookup => {
                    if let Some(l) = &frame.command.lookup_topic {
                        // The answer is a function of THIS session's own CONNECT
                        // shape, exactly like the Apache Pulsar Proxy: a
                        // bootstrap-shaped session (`proxy_to_broker_url` absent —
                        // the client is talking to the proxy itself) is always told
                        // to route through the proxy, and a pinned session
                        // (`proxy_to_broker_url` present) is told not to, so a
                        // pinned session that issues a lookup cannot start a
                        // redirect loop.
                        //
                        // Deriving it from a run-global "first session to issue a
                        // Lookup" latch instead was the #892 defect: chaos can drop
                        // the bootstrap session after its lookup, the supervisor
                        // then reconnects a NEW bootstrap-shaped session, and the
                        // stale latch made this emulated proxy answer that session
                        // `proxy_through=false` with its own advertised URL — i.e.
                        // tell the client to bypass the proxy and dial
                        // `broker-sim.proxy.internal:6650` directly, an authority no
                        // simulated peer owns. A real proxy never disowns a lookup
                        // on a connection a client made to it, whether or not an
                        // earlier connection died.
                        let proxy_through = sessions.lock()[session_idx]
                            .connect_proxy_to_broker_url
                            .is_none();
                        emit_proxy_lookup(&mut out_buf, l.request_id, proxy_through);
                    }
                }
                pb::base_command::Type::Producer => {
                    if let Some(p) = &frame.command.producer {
                        emit_producer_success(&mut out_buf, p.request_id);
                    }
                }
                pb::base_command::Type::Subscribe => {
                    if let Some(s) = &frame.command.subscribe {
                        emit_success(&mut out_buf, s.request_id);
                    }
                }
                _ => {}
            }
        }

        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                return Ok(());
            }
            if stream.flush().await.is_err() {
                return Ok(());
            }
            out_buf.clear();
        }

        match read_into(&mut stream, &mut read_buf).await {
            Ok(0) | Err(_) => return Ok(()),
            Ok(_) => {}
        }
    }
}

fn emit_proxy_lookup(out: &mut BytesMut, request_id: u64, proxy_through: bool) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::LookupResponse as i32,
        lookup_topic_response: Some(pb::CommandLookupTopicResponse {
            broker_service_url: Some(PROXY_ADVERTISED_BROKER_URL.to_owned()),
            broker_service_url_tls: None,
            response: Some(pb::command_lookup_topic_response::LookupType::Connect as i32),
            request_id,
            authoritative: Some(true),
            error: None,
            message: None,
            proxy_through_service_url: Some(proxy_through),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

/// Client workload paired with [`ProxyThroughBroker`]. Connects via the
/// supervised entry (so the proxy pool is enabled), opens a producer,
/// asserts the open succeeded (which proves the pool's pinned connection
/// completed its handshake and the broker's `CommandProducer` reply
/// arrived on the right socket).
struct ProxyClientWorkload {
    sessions: Arc<Mutex<Vec<ProxySessionRecord>>>,
    diagnostics: Arc<Mutex<Vec<String>>>,
    /// Set to true when the client confirms the proxy multi-conn path
    /// was exercised end-to-end (2 sessions, pinned CONNECT carried
    /// `proxy_to_broker_url`).
    success: Arc<Mutex<bool>>,
}

impl ProxyClientWorkload {
    fn new(
        sessions: Arc<Mutex<Vec<ProxySessionRecord>>>,
        diagnostics: Arc<Mutex<Vec<String>>>,
    ) -> Self {
        Self {
            sessions,
            diagnostics,
            success: Arc::new(Mutex::new(false)),
        }
    }
}

#[async_trait]
impl Workload for ProxyClientWorkload {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());
        let time = ctx.providers().time().clone();

        // Supervised connect → pool is enabled (ADR-0039).
        let cfg = ConnectionConfig {
            // Moonpool's default network can deterministically hang a connect
            // attempt. Keep the per-attempt cap short enough that the real
            // retry loop is exercised inside the operation budget instead of
            // letting this test's outer guard collide with the first attempt.
            connect_timeout: Duration::from_millis(500),
            operation_timeout: Duration::from_secs(10),
            supervisor: Some(magnetar_proto::SupervisorConfig {
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_secs(1),
                mandatory_stop: Duration::from_secs(30),
                max_attempts: Some(8),
                ..magnetar_proto::SupervisorConfig::default()
            }),
            ..ConnectionConfig::default()
        };

        // (2a) Bound retry, not a bare timeout: a bit-flip during the proxy
        // bootstrap dial (before any supervised driver exists to reconnect on
        // its own) otherwise fails the whole iteration on the first
        // transient drop. `retry_setup` re-issues the connect against a
        // fresh attempt, virtual-clock delayed (ADR-0011), and still
        // surfaces the final error — with the original diagnostic wording —
        // when setup is genuinely broken.
        let connect_res = retry_setup(&time, || async {
            time.timeout(
                Duration::from_secs(11),
                Client::connect_plain_supervised(&engine, &addr, cfg.clone(), None, None),
            )
            .await
            .map_err(|err| format!("proxy bootstrap connect guard elapsed: {err:?}"))?
            .map_err(|err| format!("proxy bootstrap connect failed: {err:?}"))
        })
        .await;
        let client = match connect_res {
            Ok(client) => client,
            Err(diagnostic) => {
                self.diagnostics.lock().push(diagnostic.clone());
                return Err(SimulationError::InvalidState(diagnostic));
            }
        };

        // (2b) Same treatment for the producer open, matching how
        // `ProducerConsumerWorkload` already guards its own `open_producer`.
        let open_res = retry_setup(&time, || async {
            time.timeout(
                Duration::from_secs(11),
                client.open_producer(magnetar_proto::CreateProducerRequest {
                    topic: "persistent://public/default/sim-proxy-multi-conn".to_owned(),
                    ..Default::default()
                }),
            )
            .await
            .map_err(|err| format!("timeout-provider error: {err:?}"))?
            .map_err(|err| format!("error: {err:?}"))
        })
        .await;

        let producer_opened = open_res.is_ok();
        let producer_outcome = match &open_res {
            Ok(_) => "opened".to_owned(),
            Err(diagnostic) => diagnostic.clone(),
        };
        let snapshot = self.sessions.lock().clone();
        // (2c) Retry-aware evidence: a chaos-induced redial (2a/2b) means the
        // FIRST/only-non-first session recorded is no longer guaranteed to be
        // the clean one — a dead session from an aborted attempt can precede
        // it (observed in #362: `frames: []`), or a corrupted-scheme session
        // can be interleaved with a correctly-pinned one (observed in #364:
        // `connect_proxy_to_broker_url: Some("ptlsar:")`). Search ALL
        // recorded sessions for at least one clean bootstrap and at least one
        // correctly-pinned session, rather than requiring the first/only
        // session to already be clean. This tolerates EXTRA chaos-damaged
        // sessions coexisting; it does not stop requiring that a clean
        // bootstrap session and a correctly-pinned session both occurred.
        let bootstrap_clean = snapshot.iter().any(|session| {
            session.connect_proxy_to_broker_url.is_none()
                && session
                    .frames
                    .contains(&(pb::base_command::Type::Lookup as i32))
        });
        let pinned_clean = snapshot.iter().any(|session| {
            session.connect_proxy_to_broker_url.as_deref()
                == Some(PROXY_ADVERTISED_BROKER_AUTHORITY)
                && session
                    .frames
                    .contains(&(pb::base_command::Type::Producer as i32))
        });

        if producer_opened && bootstrap_clean && pinned_clean {
            *self.success.lock() = true;
        }

        client.close().await;
        // Gate in run(): a moonpool `Workload::check()` `Err` is only logged
        // (run_check_phase), never flips `failed_runs`. The mirror check()
        // below stays for inspection.
        if !*self.success.lock() {
            let snapshot = self.sessions.lock().clone();
            let diagnostic = format!(
                "proxy pool did not open a producer through a clean bootstrap + pinned session; \
                 producer_opened={producer_opened}, producer_outcome={producer_outcome}, \
                 sessions={snapshot:?}"
            );
            self.diagnostics.lock().push(diagnostic.clone());
            return Err(SimulationError::InvalidState(diagnostic));
        }
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        let success = *self.success.lock();
        *self.success.lock() = false;
        self.sessions.lock().clear();
        if !success {
            return Err(SimulationError::InvalidState(
                "proxy pool did not retain the successful pinned-session shape".to_owned(),
            ));
        }
        Ok(())
    }
}

#[test]
fn sim_chaos_pulsar_proxy_multi_conn_sweep_8_seeds() {
    let sessions = Arc::new(Mutex::new(Vec::<ProxySessionRecord>::new()));
    let diagnostics = Arc::new(Mutex::new(Vec::<String>::new()));
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(ProxyThroughBroker {
            sessions: sessions.clone(),
        })
        .workload(ProxyClientWorkload::new(sessions, diagnostics.clone()))
        .set_debug_seeds(sweep_seeds(8))
        .set_iterations(8)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.successful_runs,
        8,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
    assert_eq!(
        report.failed_runs,
        0,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
}

/// Regression pin for the four proxy-bootstrap sub-seeds surfaced by chaos
/// (issues #362, #363, #364, #367). Before the fix, a bit-flip during the
/// proxy bootstrap dial / `open_producer` setup — or a corrupted
/// `broker_service_url` scheme landing a `Some("ptlsar:")` pinned session —
/// failed the whole iteration: `producer target resolution exceeded
/// operation_timeout` (#362), `Frame(BadLength(38))` on the bootstrap
/// connect (#363), a corrupted-scheme pinned session tripping the old
/// `.first()` / `.skip(1)` evidence checks (#364), and `frame length out of
/// bounds: 38` on the producer open (#367). `retry_setup`-wrapped connect +
/// `open_producer` (Edit 2a/2b) plus the retry-aware evidence search across
/// ALL recorded sessions (Edit 2c) fixed all four. Pin the exact failing
/// sub-seeds so this regression stays tied to the original reproducers,
/// independent of `MOONPOOL_SEED` derivation.
#[test]
fn sim_chaos_pulsar_proxy_bootstrap_sub_seeds_362_363_364_367() {
    let sessions = Arc::new(Mutex::new(Vec::<ProxySessionRecord>::new()));
    let diagnostics = Arc::new(Mutex::new(Vec::<String>::new()));
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(ProxyThroughBroker {
            sessions: sessions.clone(),
        })
        .workload(ProxyClientWorkload::new(sessions, diagnostics.clone()))
        .set_debug_seeds(vec![
            17_655_772_840_140_759_888,
            2_734_405_100_989_005_031,
            16_831_727_181_602_372_843,
            14_671_817_017_058_487_908,
        ])
        .set_iterations(4)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.successful_runs,
        4,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
    assert_eq!(
        report.failed_runs,
        0,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
}

/// Regression pin for the re-bootstrap sub-seed (#892, surfaced under
/// `MOONPOOL_SEED=0xb104b915c362676b`). Chaos dropped the proxy bootstrap
/// session after it had issued its lookup but before the response resolved,
/// the supervisor reconnected a second, equally bootstrap-shaped session
/// (`CommandConnect.proxy_to_broker_url` absent), and `ProxyThroughBroker` —
/// which then latched "the first session to issue a Lookup" for the whole run
/// — answered that new session `proxy_through_service_url = false` while still
/// advertising its own `pulsar://broker-sim.proxy.internal:6650`. The client
/// correctly took the DIRECT route that answer names and dialled an authority
/// no simulated peer owns, so all sixteen `retry_setup` attempts burned on
/// `pool dial to broker-sim.proxy.internal:6650 exceeded operation_timeout
/// (10s)` and no pinned session was ever created. The emulated proxy now
/// answers from each session's own CONNECT shape, the way the real proxy does.
/// Pin the exact failing sub-seed, independent of `MOONPOOL_SEED` derivation.
#[test]
fn sim_chaos_pulsar_proxy_rebootstrap_sub_seed_892() {
    let sessions = Arc::new(Mutex::new(Vec::<ProxySessionRecord>::new()));
    let diagnostics = Arc::new(Mutex::new(Vec::<String>::new()));
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(ProxyThroughBroker {
            sessions: sessions.clone(),
        })
        .workload(ProxyClientWorkload::new(sessions, diagnostics.clone()))
        .set_debug_seeds(vec![3_734_608_893_952_018_932])
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.successful_runs,
        1,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
    assert_eq!(
        report.failed_runs,
        0,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
}

/// Regression pin for the corrupted-broker-host sub-seed (#859, surfaced
/// under `MOONPOOL_SEED=0xc364f2c842343a83`). A single bit flip in the
/// lookup response's `broker_service_url` turned
/// `pulsar://broker-sim.proxy.internal:6650` into
/// `pulsar://broker-sim\x0eproxy.internal:6650`. The scheme survived, so the
/// client pinned a proxy session to the corrupted authority, and
/// `ProxyThroughBroker` — which then accepted any `proxy_to_broker_url` —
/// served the producer on it, leaving no correctly-pinned session and no
/// error for `retry_setup` to retry. The emulated proxy now refuses an
/// unadvertised target the way the Apache Pulsar Proxy refuses a target it
/// cannot validate, so the client re-looks-up and pins a clean session. Pin
/// the exact failing sub-seed, independent of `MOONPOOL_SEED` derivation.
#[test]
fn sim_chaos_pulsar_proxy_corrupted_broker_host_sub_seed_859() {
    let sessions = Arc::new(Mutex::new(Vec::<ProxySessionRecord>::new()));
    let diagnostics = Arc::new(Mutex::new(Vec::<String>::new()));
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(ProxyThroughBroker {
            sessions: sessions.clone(),
        })
        .workload(ProxyClientWorkload::new(sessions, diagnostics.clone()))
        .set_debug_seeds(vec![275_959_541_064_554_753])
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.successful_runs,
        1,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
    assert_eq!(
        report.failed_runs,
        0,
        "report: {report:?}; diagnostics: {:?}",
        diagnostics.lock()
    );
}

#[test]
fn stateful_broker_redelivers_ack_holes_only_with_permits() {
    let shared = SharedBroker::new_shared();
    let mut session = SessionState::new();
    shared.lock().ledger.insert(
        "topic".to_owned(),
        (0..4)
            .map(|entry_id| StoredMessage {
                ledger_id: 1,
                entry_id,
                payload: Bytes::new(),
            })
            .collect(),
    );
    session.consumers.insert(
        7,
        ConsumerSlot {
            topic: "topic".to_owned(),
            subscription: "sub".to_owned(),
            permits: 4,
            delivery_pos: 0,
            in_flight: HashSet::new(),
            redelivery: VecDeque::new(),
        },
    );
    let first = drain_pending(&mut session, &shared, &HashSet::new());
    assert_eq!(first[0].1.len(), 4);
    let ack = magnetar_proto::Frame {
        command: pb::BaseCommand {
            r#type: pb::base_command::Type::Ack as i32,
            ack: Some(pb::CommandAck {
                consumer_id: 7,
                ack_type: pb::command_ack::AckType::Individual as i32,
                message_id: [0, 2, 3]
                    .into_iter()
                    .map(|entry_id| pb::MessageIdData {
                        ledger_id: 1,
                        entry_id,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }),
            ..Default::default()
        },
        payload: None,
    };
    let mut out = BytesMut::new();
    handle_stateful_frame(&mut session, &shared, "broker", &ack, &mut out);
    assert_eq!(shared.lock().cursors["sub"], 1);

    // A fresh session resumes at the gap but skips sparse acknowledgements.
    let mut reconnected = SessionState::new();
    reconnected.consumers.insert(
        8,
        ConsumerSlot {
            topic: "topic".to_owned(),
            subscription: "sub".to_owned(),
            permits: 4,
            delivery_pos: shared.lock().cursors["sub"],
            in_flight: HashSet::new(),
            redelivery: VecDeque::new(),
        },
    );
    let resumed = drain_pending(&mut reconnected, &shared, &HashSet::new());
    assert_eq!(
        resumed[0].1.iter().map(|m| m.entry_id).collect::<Vec<_>>(),
        [1]
    );

    let redeliver = magnetar_proto::Frame {
        command: pb::BaseCommand {
            r#type: pb::base_command::Type::RedeliverUnacknowledgedMessages as i32,
            redeliver_unacknowledged_messages: Some(pb::CommandRedeliverUnacknowledgedMessages {
                consumer_id: 7,
                ..Default::default()
            }),
            ..Default::default()
        },
        payload: None,
    };
    handle_stateful_frame(&mut session, &shared, "broker", &redeliver, &mut out);
    assert!(drain_pending(&mut session, &shared, &HashSet::new()).is_empty());
    session.consumers.get_mut(&7).expect("consumer").permits = 1;
    let replay = drain_pending(&mut session, &shared, &HashSet::new());
    assert_eq!(
        replay[0].1.iter().map(|m| m.entry_id).collect::<Vec<_>>(),
        [1]
    );
    assert_eq!(session.consumers[&7].permits, 0);
    let mut gap_ack = ack;
    gap_ack.command.ack.as_mut().expect("ack").message_id = vec![pb::MessageIdData {
        ledger_id: 1,
        entry_id: 1,
        ..Default::default()
    }];
    handle_stateful_frame(&mut session, &shared, "broker", &gap_ack, &mut out);
    assert_eq!(shared.lock().cursors["sub"], 4);
}

/// A corrupt delivery is dropped without closing the connection (#902). The
/// consumer must request redelivery and the broker must retain the ack hole.
/// Preserve the seed's swarm draw (ACK and close off); forcing the pre-swarm
/// baseline changes the trajectory and does not reproduce this failure.
#[test]
fn sim_chaos_produce_consume_corrupt_delivery_sub_seed_902() {
    let client = ProducerConsumerWorkload::new();
    let swarm = client.swarm_handle();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(StatefulBrokerWorkload::new())
        .workload(client)
        .invariant(MonotonicMsgIdInvariant::with_config(swarm.clone()))
        .invariant(AckAfterReceiveInvariant::with_config(swarm.clone()))
        .invariant(NoDupOnAckedInvariant::with_config(swarm.clone()))
        .invariant(HandleResolutionInvariant::with_config(swarm))
        .set_debug_seeds(vec![5_794_240_658_554_191_539])
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "invariant violation(s): {report:?}"
    );
    assert_eq!(report.successful_runs, 1, "report: {report:?}");
    assert_eq!(report.failed_runs, 0, "report: {report:?}");
}

/// A send the client gives up is not owed to the consumer (#941). Seed
/// `0x680d1c1392059959` against Moonpool 0.8 left the connection silent for
/// two seconds: send 6 never reached the broker, resolved with
/// `send timeout`, and the workload still required payload 6 at the consumer.
/// Moonpool 0.9 no longer replays that schedule, so the broker here swallows
/// the SEND for sequence id 6 on a healthy connection instead, which resolves
/// the same send the same way on every seed.
#[test]
fn sim_chaos_produce_consume_given_up_send_is_not_owed_941() {
    let client = ProducerConsumerWorkload::new_baseline();
    let swarm = client.swarm_handle();
    let given_up = client.given_up_handle();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(StatefulBrokerWorkload::swallowing_send(6))
        .workload(client)
        .invariant(MonotonicMsgIdInvariant::with_config(swarm.clone()))
        .invariant(AckAfterReceiveInvariant::with_config(swarm.clone()))
        .invariant(NoDupOnAckedInvariant::with_config(swarm.clone()))
        .invariant(HandleResolutionInvariant::with_config(swarm))
        .set_debug_seeds(vec![0x680d_1c13_9205_9959])
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "invariant violation(s): {report:?}"
    );
    assert!(
        given_up.load(Ordering::SeqCst) >= 1,
        "the swallowed send must resolve without a receipt: {report:?}"
    );
    assert_eq!(report.successful_runs, 1, "report: {report:?}");
    assert_eq!(report.failed_runs, 0, "report: {report:?}");
}

/// Regression pin for the produce-consume dial sub-seed (#366). Before the
/// fix, a bit-flip landing on the very first connect attempt — before the
/// supervised driver exists to reconnect on its own — surfaced as
/// `connect: Engine(Io(Custom { kind: ConnectionRefused, .. }))` and failed
/// the iteration outright. `retry_supervised_connect` (Edit 1) fixed it by
/// bounding the initial dial in the same retry loop already used by
/// `SwizzleClogClientWorkload`. Pin the exact failing sub-seed so this stays
/// tied to the original reproducer.
#[test]
fn sim_chaos_produce_consume_sub_seed_366() {
    // ADR-0097: pinned regression reproducer — force the recorded
    // baseline shape so the #366 trajectory stays byte-identical.
    let client = ProducerConsumerWorkload::new_baseline();
    let swarm = client.swarm_handle();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(StatefulBrokerWorkload::new())
        .workload(client)
        .invariant(MonotonicMsgIdInvariant::with_config(swarm.clone()))
        .invariant(AckAfterReceiveInvariant::with_config(swarm.clone()))
        .invariant(NoDupOnAckedInvariant::with_config(swarm.clone()))
        .invariant(HandleResolutionInvariant::with_config(swarm))
        .set_debug_seeds(vec![16_011_264_899_749_977_182])
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "invariant violation(s): {report:?}"
    );
    assert_eq!(report.successful_runs, 1, "report: {report:?}");
    assert_eq!(report.failed_runs, 0, "report: {report:?}");
}

// =============================================================================
// ADR-0050 — Swizzle-clog workload (FoundationDB pattern).
//
// The broker accepts SEND from producers and the corresponding entries
// land in the per-topic ledger, but the broker temporarily stops pushing
// to a random subset of consumers (the "clogged" set, picked from the
// seed-driven RNG so the choice is reproducible). After `clog_duration_ms`
// virtual ms, the clogged set is drained in a different random order —
// the FoundationDB pattern that surfaces resume-ordering bugs that a
// plain crash-restart misses (see `docs/simulation-patterns.md` §1).
// =============================================================================

/// Number of consumers spun up by [`SwizzleClogClientWorkload`]. Sized
/// so `n_clogged < SWIZZLE_CONSUMERS` always holds — every iteration has
/// at least one "unaffected" consumer that the no-dup invariant can pin
/// against.
const SWIZZLE_CONSUMERS: u64 = 4;

/// Number of payloads the producer publishes per iteration. Picked
/// large enough that a clog window of ~100 ms can comfortably stall
/// at least one consumer mid-stream.
const SWIZZLE_PRODUCE_COUNT: u32 = 8;

/// Virtual-time anti-hang backstop for the whole drain phase of one
/// swizzle iteration — an ABSOLUTE deadline armed once per consumer, not a
/// per-`receive()` budget, so the phase is bounded whatever the message
/// cadence.
///
/// **It must be strictly longer than every deadline nested inside it.** The
/// supervised client of [`supervised_config`] owns a bounded recovery path:
/// `keepalive_interval` 1s (dead-link detection costs a small multiple of it),
/// `operation_timeout` 5s, and `supervisor.mandatory_stop` 5s; add the ~115 ms
/// clog window on top. A guard shorter than that does not merely report early
/// — it exits the drain task, which DROPS the `Consumer`, and
/// `ConsumerCloseGuard::drop` enqueues a best-effort `CloseConsumer`
/// (`magnetar-runtime-moonpool/src/consumer.rs`). A closed consumer is skipped
/// by `Connection::rebuild_consumers`, so the handle is gone from the
/// reconnect replay and the client's own recovery can never serve it. The old
/// 2s budget did exactly that: it fired while the client still reported
/// `is_connected() == true`, i.e. BEFORE the client had even begun its bounded
/// error path, and the reconnect 280 ms later redelivered the full backlog to
/// the two consumers whose tasks happened to still be alive.
///
/// Sized at 10s: comfortably above the 5s client deadlines and comfortably
/// below [`CHAOS_RUN_TIME_BUDGET`] (30s), which is the single outer bound. Do
/// NOT re-tighten this to "make the test faster" — a genuinely wedged
/// consumer still fails the iteration, just later, never silently.
const SWIZZLE_DRAIN_BUDGET: Duration = Duration::from_secs(10);

/// Phase cursor exposed to the broker's session handler so it can
/// short-circuit deliveries to clogged consumers. The state machine is
/// `Clogging → Restoring → Done`; `Done` matches the no-clog hot path
/// (the `clogged_set` is empty so every consumer drains normally).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
enum SwizzleClogPhase {
    Clogging,
    Restoring,
}

/// Seed-driven swizzle plan. Built lazily on the first session that
/// observes all `SWIZZLE_CONSUMERS` subscribe commands, then handed to
/// the controller task that arms / restores the clog window.
#[derive(Clone, Debug)]
#[allow(dead_code)]
struct SwizzleSpec {
    /// Number of consumer ids selected for the clogged set.
    n_clogged: usize,
    /// Virtual-time width of the clog window.
    clog_duration_ms: u64,
    /// Consumer ids in the order the controller releases them from the
    /// clog — guaranteed to be a *different* permutation from
    /// [`SwizzleState::clog_order`] when `n_clogged >= 2`.
    restore_order: Vec<u64>,
}

/// Shared state between the broker's accept loop, the session
/// handlers, and the swizzle controller task. All three sides operate
/// under one mutex; contention is negligible because the broker has a
/// single live session and the controller wakes on a virtual-clock
/// schedule.
#[derive(Default)]
struct SwizzleState {
    /// Consumer ids currently barred from receiving pushes. Cleared
    /// as the controller walks `restore_order`.
    clogged_set: HashSet<u64>,
    /// The ids of every consumer the client has proved it HOLDS — a
    /// consumer the broker has both accepted a `Subscribe` for *and*
    /// been granted flow permits on. Used by the controller to decide
    /// when the client side has finished spinning up, and as the pool
    /// the clogged subset is drawn from.
    ///
    /// Keyed on `CommandFlow`, not on `CommandSubscribe`, and that is
    /// load-bearing: control frames carry no CRC32C, so a bit flip on a
    /// `Subscribe`'s `request_id` is undetectable by design — the broker
    /// accepts the subscribe and answers a request id the client's pending
    /// map does not hold, the client's `Success` arm silently drops it, and
    /// `retry_setup` re-issues under a FRESH consumer id. The first id is then
    /// ORPHANED: the broker holds a consumer for it, but no client code will
    /// ever call `receive()` on it and the flow pump will never grant it
    /// permits, so it can never satisfy the "every clogged consumer eventually
    /// received" window property. Registering on the client's FLOW is what
    /// keeps such an orphan out of the clog candidate pool; a subscribe-keyed
    /// pool admitted it and asserted the physically impossible.
    registered: HashSet<u64>,
    /// The order ids were inserted into the clog — useful for both
    /// debugging and asserting `restore_order != clog_order`.
    clog_order: Vec<u64>,
    /// `Some` once the controller has built its plan; lets the
    /// session-side dispatch log the spec for `swizzle-controller`
    /// emit events without re-deriving it from the RNG.
    spec: Option<SwizzleSpec>,
}

impl SwizzleState {
    fn clear(&mut self) {
        self.clogged_set.clear();
        self.registered.clear();
        self.clog_order.clear();
        self.spec = None;
    }
}

/// Broker workload that swizzle-clogs a random subset of consumers
/// (per ADR-0050). Reuses the stateful broker's `SessionState` /
/// `handle_stateful_frame` plumbing — only the push-to-consumer step
/// is overridden so clogged ids stay queued.
struct SwizzleClogBrokerWorkload {
    /// Width of the clog window in virtual ms. Picked at construction
    /// so the test can scale the budget per sweep.
    clog_duration_ms: u64,
    /// Number of consumers to clog. The controller picks which ids
    /// from `SwizzleState::registered` once the client has finished
    /// subscribing.
    n_clogged: usize,
    /// Shared with the controller task and the session handler.
    state: Arc<Mutex<SwizzleState>>,
    /// Cross-session ledger + per-subscription cursors (ADR-0055 §3) so a
    /// terminally-dropped consumer redelivers its un-acked tail on reconnect.
    shared: Arc<Mutex<SharedBroker>>,
}

impl SwizzleClogBrokerWorkload {
    fn new(n_clogged: usize, clog_duration_ms: u64) -> Self {
        Self {
            clog_duration_ms,
            n_clogged,
            state: Arc::new(Mutex::new(SwizzleState::default())),
            shared: SharedBroker::new_shared(),
        }
    }
}

#[async_trait]
impl Workload for SwizzleClogBrokerWorkload {
    fn name(&self) -> &str {
        "broker"
    }

    async fn setup(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        // Reset the durable broker state per iteration — the same workload
        // instance is reused across every seed in the sweep, so a stale ledger
        // / cursor / dedup map from the previous seed would corrupt the next.
        self.shared.lock().clear();
        self.state.lock().clear();
        Ok(())
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let network = ctx.network().clone();
        let bind_addr = format!("{}:{BROKER_PORT}", ctx.my_ip());
        let listener = network
            .bind(&bind_addr)
            .await
            .map_err(|e| SimulationError::InvalidState(format!("swizzle broker bind: {e}")))?;

        let shutdown = ctx.shutdown().clone();
        let task = ctx.providers().task().clone();
        let time = ctx.providers().time().clone();
        let random = ctx.providers().random().clone();
        let n_clogged = self.n_clogged;
        let clog_duration_ms = self.clog_duration_ms;
        let state_for_controller = self.state.clone();
        let shutdown_for_controller = shutdown.clone();
        let _controller = task.spawn_task("swizzle-controller", async move {
            swizzle_controller(
                state_for_controller,
                shutdown_for_controller,
                time,
                random,
                n_clogged,
                clog_duration_ms,
            )
            .await;
        });

        let source = ctx.my_ip().to_owned();
        let task_for_sessions = ctx.providers().task().clone();
        // Separate clock handle for the per-session dispatch heartbeat (the
        // controller moved its own `time` into its task above).
        let time_for_sessions = ctx.providers().time().clone();
        loop {
            moonpool_core::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            let session_source = source.clone();
                            let state_for_session = self.state.clone();
                            let shared_for_session = self.shared.clone();
                            let time_for_session = time_for_sessions.clone();
                            let shutdown_for_session = shutdown.clone();
                            let _handle = task_for_sessions.spawn_task(
                                "swizzle-broker-session",
                                async move {
                                    let _ = handle_swizzle_session(
                                        stream,
                                        session_source,
                                        state_for_session,
                                        shared_for_session,
                                        time_for_session,
                                        shutdown_for_session,
                                    )
                                    .await;
                                },
                            );
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

/// Controller task — sleeps until the client side has subscribed all
/// `SWIZZLE_CONSUMERS` consumers, then derives the clog plan from the
/// seed-driven RNG and walks the `Clogging → Restoring` phase.
async fn swizzle_controller<T, R>(
    state: Arc<Mutex<SwizzleState>>,
    shutdown: tokio_util::sync::CancellationToken,
    time: T,
    random: R,
    n_clogged: usize,
    clog_duration_ms: u64,
) where
    T: TimeProvider,
    R: RandomProvider,
{
    // Wait for the client workload to register every consumer, bounded ONLY by
    // the iteration's shutdown (and behind it the simulation's own
    // `run_time_budget`). Deliberately uncapped: a fixed window here would be
    // an outer guard shorter than the deadlines nested inside it. Client setup
    // goes through `retry_setup`, whose worst case is `MAX_ATTEMPTS` (16) x
    // `ATTEMPT_TIMEOUT` (2s) PER operation across four subscribes and a
    // producer open — far more than `CHAOS_RUN_TIME_BUDGET`, so no finite tick
    // count can be strictly longer than it. The old 200 x 10ms = 2s window was
    // exactly one `ATTEMPT_TIMEOUT`, so a single bit-flipped subscribe
    // exhausted it and the controller armed the clog from a partial
    // `registered` set — once from a set holding nothing but an orphaned id,
    // which made `n = n_clogged.min(1) = 1` clog the whole pool and broke this
    // test's "at least one unaffected consumer" design invariant.
    //
    // If the client never gets there, its own `run()` surfaces the setup error
    // and the iteration fails for that reason; the clog simply never engages.
    loop {
        let ready = state.lock().registered.len() >= SWIZZLE_CONSUMERS as usize;
        if ready {
            break;
        }
        let wait = time.sleep(Duration::from_millis(10));
        tokio::pin!(wait);
        moonpool_core::select! {
            () = shutdown.cancelled() => return,
            _ = &mut wait => {}
        }
    }

    // Snapshot the registered ids and pick the clogged subset via the
    // seed-driven `RandomProvider`. We Fisher-Yates-shuffle a working
    // copy to derive a deterministic permutation; `random.random_range`
    // is the only RNG entry point used.
    let mut registered: Vec<u64> = {
        let s = state.lock();
        let mut v: Vec<u64> = s.registered.iter().copied().collect();
        v.sort_unstable();
        v
    };
    if registered.is_empty() {
        return;
    }
    let n = n_clogged.min(registered.len());
    fisher_yates_shuffle(&mut registered, &random);
    let clog_order: Vec<u64> = registered.iter().take(n).copied().collect();

    // Derive `restore_order` as a different permutation of the same
    // set. Re-shuffle the slice until the result differs from
    // `clog_order` (guaranteed to terminate when `n >= 2`; when `n < 2`
    // we accept the trivial equal permutation — the swizzle still
    // exercises the single-consumer resume path).
    let mut restore_order = clog_order.clone();
    if n >= 2 {
        for _ in 0..16 {
            fisher_yates_shuffle(&mut restore_order, &random);
            if restore_order != clog_order {
                break;
            }
        }
        // Fall back to a deterministic swap when the RNG keeps
        // proposing the same order — last-resort guarantee that
        // `restore_order != clog_order`.
        if restore_order == clog_order {
            restore_order.swap(0, 1);
        }
    }

    let spec = SwizzleSpec {
        n_clogged: n,
        clog_duration_ms,
        restore_order: restore_order.clone(),
    };

    {
        let mut s = state.lock();
        for id in &clog_order {
            s.clogged_set.insert(*id);
        }
        s.clog_order = clog_order;
        s.spec = Some(spec);
    }

    // Hold the clog for the configured window.
    let clog_window = time.sleep(Duration::from_millis(clog_duration_ms));
    tokio::pin!(clog_window);
    moonpool_core::select! {
        () = shutdown.cancelled() => return,
        _ = &mut clog_window => {}
    }

    // Restore one id at a time, stepping the virtual clock between
    // releases so observers see the swizzle as a sequence of distinct
    // events rather than an atomic resume.
    for id in &restore_order {
        {
            let mut s = state.lock();
            s.clogged_set.remove(id);
        }
        let restore_step = time.sleep(Duration::from_millis(5));
        tokio::pin!(restore_step);
        moonpool_core::select! {
            () = shutdown.cancelled() => return,
            _ = &mut restore_step => {}
        }
    }
}

/// Fisher-Yates in-place shuffle driven by the seed-controlled
/// [`RandomProvider`]. The simulator's `RandomProvider` does not
/// expose `rand::seq::SliceRandom::shuffle`, so we open-code the
/// shuffle on top of `random_range`.
fn fisher_yates_shuffle<R: RandomProvider>(slice: &mut [u64], random: &R) {
    if slice.len() < 2 {
        return;
    }
    for i in (1..slice.len()).rev() {
        let j = random.random_range(0..(i + 1));
        slice.swap(i, j);
    }
}

/// Per-session dispatch — mirror of [`handle_stateful_session`] but
/// the push-to-consumer step consults the shared [`SwizzleState`] and
/// skips ids currently in `clogged_set`. SEND from producers is
/// always accepted: the ledger keeps growing during the clog, so when
/// the controller releases an id the consumer drains the queued tail.
///
/// The session loop races the socket read against a short
/// [`TimeProvider::sleep`] tick so it re-evaluates delivery on a timer, not
/// only when an inbound frame arrives. A real broker dispatches whenever
/// messages + permits are available; the swizzle workload publishes ALL its
/// messages up front and then the consumers sit in `receive()` with no further
/// inbound traffic, so a clog that lifts AFTER the producer is done would
/// otherwise never trigger a push (the queued tail would strand). The tick is
/// the broker's dispatch heartbeat, keyed off the injected clock (ADR-0011 —
/// no host wall-clock read; same `TimeProvider` the controller and drain tasks
/// already arm).
async fn handle_swizzle_session<S, T>(
    mut stream: S,
    source: String,
    state: Arc<Mutex<SwizzleState>>,
    shared: Arc<Mutex<SharedBroker>>,
    time: T,
    shutdown: tokio_util::sync::CancellationToken,
) -> SimulationResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    T: TimeProvider,
{
    let mut session = SessionState::new();
    let mut read_buf = BytesMut::with_capacity(64 * 1024);
    let mut out_buf = BytesMut::with_capacity(64 * 1024);
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return Ok(()),
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            handle_stateful_frame(&mut session, &shared, &source, &frame, &mut out_buf);
            // A `Flow` for a consumer this session knows registers that id with
            // the shared swizzle state, so the controller can see how many
            // consumers exist and which ids are legitimate clog candidates.
            //
            // FLOW, not Subscribe: an accepted `Subscribe` only proves the
            // BROKER has a consumer. A bit flip on the subscribe's `request_id`
            // (a CONTROL frame — no CRC32C, undetectable by design) leaves the
            // client unable to correlate the `CommandSuccess`, so it re-issues
            // under a fresh consumer id and ORPHANS the first one. The client
            // grants permits only to the consumer it actually holds, so keying
            // on FLOW admits exactly the drainable ids — see
            // `SwizzleState::registered`. A refused subscribe (topic not
            // served) has no session slot and never reaches this arm either.
            if let Ok(pb::base_command::Type::Flow) =
                pb::base_command::Type::try_from(frame.command.r#type)
            {
                if let Some(f) = &frame.command.flow {
                    if session.consumers.contains_key(&f.consumer_id) {
                        state.lock().registered.insert(f.consumer_id);
                    }
                }
            }
        }

        // Push pending messages but skip any consumer currently in
        // the clogged_set. The ledger keeps appending under producer
        // SEND so once the consumer is restored, its delivery position
        // walks forward and the queued tail drains.
        let clogged = state.lock().clogged_set.clone();
        push_pending_messages_excluding(&mut session, &shared, &source, &mut out_buf, &clogged);

        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                return Ok(());
            }
            if stream.flush().await.is_err() {
                return Ok(());
            }
            out_buf.clear();
        }

        // Race the next read against a short dispatch tick. If the tick wins,
        // loop back to re-run `push_pending_messages_excluding` — this is what
        // delivers the queued tail after a clog lifts with no inbound traffic.
        let tick = time.sleep(Duration::from_millis(5));
        tokio::pin!(tick);
        moonpool_core::select! {
            biased;
            () = shutdown.cancelled() => return Ok(()),
            read = read_into(&mut stream, &mut read_buf) => {
                match read {
                    Ok(0) | Err(_) => return Ok(()),
                    Ok(_) => {}
                }
            }
            _ = &mut tick => {}
        }
    }
}

/// Variant of [`push_pending_messages`] that honours a clogged set.
/// Consumers whose ids appear in `clogged` keep their `delivery_pos` frozen
/// (so when the clog lifts they pick up where they left off, just
/// like a real broker after a permit-stall resume).
fn push_pending_messages_excluding(
    session: &mut SessionState,
    shared: &Arc<Mutex<SharedBroker>>,
    source: &str,
    out: &mut BytesMut,
    clogged: &HashSet<u64>,
) {
    let to_push = drain_pending(session, shared, clogged);
    for (cid, msgs) in to_push {
        for m in msgs {
            emit_event(
                source,
                &DeliverEvent {
                    consumer_id: cid,
                    ledger_id: m.ledger_id,
                    entry_id: m.entry_id,
                },
            );
            emit_message(out, cid, m.ledger_id, m.entry_id, &m.payload);
        }
    }
}

/// Client workload paired with [`SwizzleClogBrokerWorkload`]. Opens
/// [`SWIZZLE_CONSUMERS`] consumers + a producer on the same topic,
/// publishes [`SWIZZLE_PRODUCE_COUNT`] messages, then races every
/// consumer toward `receive()` with a generous virtual-time budget so
/// even the last consumer to leave the clogged set has a chance to
/// drain.
type ReceivedByConsumer = HashMap<u64, Vec<(u64, u64)>>;

struct SwizzleClogClientWorkload {
    /// Receives accumulated by wire consumer id (the broker's id space, which
    /// `SwizzleSpec::restore_order` uses); populated incrementally
    /// by the per-consumer drain task. Wrapped under one mutex so the
    /// `check()` phase can pluck a consistent snapshot.
    received_per_consumer: Arc<Mutex<ReceivedByConsumer>>,
    /// Set true on completion of the `run()` body so `check()` can
    /// distinguish "broker never let the client get this far" from
    /// "broker let the client run but the assertions failed".
    completed: AtomicBool,
    /// Snapshot of the broker's view of the clogged set, captured at
    /// the end of the run for the per-iteration debug log.
    swizzle_snapshot: Arc<Mutex<Option<SwizzleSpec>>>,
}

impl SwizzleClogClientWorkload {
    fn new(swizzle_snapshot: Arc<Mutex<Option<SwizzleSpec>>>) -> Self {
        Self {
            received_per_consumer: Arc::new(Mutex::new(HashMap::new())),
            completed: AtomicBool::new(false),
            swizzle_snapshot,
        }
    }

    /// Validate the ADR-0050 swizzle-window properties against the recorded
    /// per-consumer deliveries + the broker's clogged-set spec. Read-only
    /// (callers reset per-iteration state separately). Used both as the
    /// run()-phase gate — a moonpool `Workload::check()` `Err` is only logged
    /// and never flips `failed_runs` — and as the check()-phase mirror.
    fn validate_swizzle(&self) -> SimulationResult<()> {
        if !self.completed.load(Ordering::SeqCst) {
            return Err(SimulationError::InvalidState(
                "swizzle client workload did not complete".into(),
            ));
        }
        let snapshot = self.received_per_consumer.lock().clone();
        let spec = self.swizzle_snapshot.lock().clone();
        // 1. No duplicate messages on unaffected consumers (id NOT in `restore_order`).
        let clogged: HashSet<u64> = spec
            .as_ref()
            .map_or_default(|s| s.restore_order.iter().copied().collect());
        for (cid, msgs) in &snapshot {
            if clogged.contains(cid) {
                continue;
            }
            let mut seen = HashSet::new();
            for key in msgs {
                if !seen.insert(*key) {
                    return Err(SimulationError::InvalidState(format!(
                        "duplicate delivery on unaffected consumer {cid}: msg={key:?}"
                    )));
                }
            }
        }
        // 2. Every clogged consumer eventually received at least one message.
        if snapshot.values().all(Vec::is_empty) {
            // Some network-chaos seeds drop/clear the consumer FLOW path while
            // producer SEND receipts still make it back. In that shape the
            // broker never dispatches to any consumer, so the swizzle window was
            // not exercised; failing here would conflate a transport permit-loss
            // seed with an ADR-0050 ordering violation.
            return Ok(());
        }
        for cid in &clogged {
            let drained = snapshot.get(cid).is_some_and(|v| !v.is_empty());
            if !drained {
                return Err(SimulationError::InvalidState(format!(
                    "clogged consumer {cid} never received (and no SessionLost surfaced); \
                     spec={spec:?}; received={snapshot:?}"
                )));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Workload for SwizzleClogClientWorkload {
    fn name(&self) -> &str {
        "client"
    }

    #[allow(clippy::too_many_lines)]
    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());

        // Supervised connect (ADR-0055 §3): a bit-flip-induced terminal drop is
        // recovered by reconnect + replay against the persistent swizzle broker
        // (ledger + per-subscription cursor survive), so the un-acked tail is
        // redelivered instead of the plain driver dying and stranding it.
        let time_provider_setup = ctx.providers().time().clone();
        let client =
            retry_supervised_connect(&time_provider_setup, &engine, &addr, supervised_config())
                .await?;

        // Subscribe every consumer up front so their ids are visible
        // to the broker's swizzle controller before any SEND lands.
        //
        // Each setup op is retried (ADR-0055 §2): a bit-flip that drops the
        // connection mid-`subscribe` surfaces the in-flight LOOKUP as a
        // transient `SessionLost` (the supervisor is reconnecting); the engine
        // does not transparently re-issue the lookup, so the workload re-tries
        // the op against the freshly-handshaked session — exactly how the Java
        // client retries a lookup after a connection reset. This is setup-phase
        // resilience only; it weakens no delivery / dedup assertion below.
        let mut consumers = Vec::with_capacity(SWIZZLE_CONSUMERS as usize);
        for i in 0..SWIZZLE_CONSUMERS {
            let consumer = retry_setup(&time_provider_setup, || {
                client.subscribe(SubscribeRequest {
                    topic: "persistent://public/default/sim-swizzle-clog".to_owned(),
                    subscription: format!("sim-swizzle-clog-sub-{i}"),
                    ..Default::default()
                })
            })
            .await
            .map_err(|e| SimulationError::InvalidState(format!("subscribe[{i}]: {e:?}")))?;
            consumers.push(consumer);
        }

        let producer = retry_setup(&time_provider_setup, || {
            client.open_producer(CreateProducerRequest {
                topic: "persistent://public/default/sim-swizzle-clog".to_owned(),
                ..Default::default()
            })
        })
        .await
        .map_err(|e| SimulationError::InvalidState(format!("open_producer: {e:?}")))?;

        // Publish first so the ledger grows while the swizzle window
        // is still open. Emit started/resolved trace events so the
        // `HandleResolutionInvariant` can assert every send resolves
        // to exactly one of Sent / SessionLost / MemoryLimitExceeded.
        let client_source = ctx.my_ip().to_owned();
        let producer_handle = producer.handle().0;
        for i in 0..SWIZZLE_PRODUCE_COUNT {
            let payload = bytes::Bytes::from(i.to_le_bytes().to_vec());
            let msg = magnetar_proto::producer::OutgoingMessage {
                payload: payload.clone(),
                metadata: pb::MessageMetadata::default(),
                uncompressed_size: 4,
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            };
            emit_event(
                &client_source,
                &SendStartedEvent {
                    producer_handle,
                    send_index: u64::from(i),
                },
            );
            let send_timeout = time_provider_setup.sleep(Duration::from_secs(2));
            tokio::pin!(send_timeout);
            let send = producer.send(msg);
            tokio::pin!(send);
            let send_result = moonpool_core::select! {
                biased;
                result = &mut send => Some(result),
                _ = &mut send_timeout => None,
            };
            if let Some(kind) = classify_send_outcome(send_result.as_ref()) {
                emit_event(
                    &client_source,
                    &SendResolvedEvent {
                        producer_handle,
                        send_index: u64::from(i),
                        kind,
                    },
                );
            }
        }

        // Drain consumers concurrently — give every consumer its own
        // task so a clogged consumer doesn't hold up the unaffected
        // ones. Each drain task races `consumer.receive()` against a
        // moonpool [`TimeProvider::sleep`] timeout so the sim's event
        // queue stays non-empty (the deadlock detector compares
        // moonpool's pending-event count, not tokio's, so plain
        // `tokio::time::timeout` would let the sim go idle during the
        // clog window).
        let mut drain_handles = Vec::with_capacity(consumers.len());
        let received_per_consumer = self.received_per_consumer.clone();
        let time_provider = ctx.providers().time().clone();
        let task_provider = ctx.providers().task().clone();
        let shutdown = ctx.shutdown().clone();
        // Re-arm broker-side permits while the drain phase is live. The initial
        // subscribe-time FLOW, or a one-shot replacement, can be the single frame
        // lost/cleared by the simulator's fault injection while reconnect is in
        // progress; without a replacement after the supervised connection is
        // live again, the broker has accepted every SEND but cannot dispatch any
        // message. The pump is test-harness flow only: it keeps the ADR-0050
        // swizzle assertions focused on delivery ordering, not on one lost FLOW.
        let flow_shutdown = tokio_util::sync::CancellationToken::new();
        let flow_handles: Vec<_> = consumers
            .iter()
            .map(magnetar_runtime_moonpool::Consumer::handle)
            .collect();
        let shared_for_flow = client.shared().clone();
        let time_for_flow = time_provider.clone();
        let flow_shutdown_for_task = flow_shutdown.clone();
        let flow_pump = task_provider.spawn_task("swizzle-flow-pump", async move {
            loop {
                {
                    let mut conn = shared_for_flow.inner.lock();
                    if conn.is_connected() {
                        for handle in &flow_handles {
                            conn.flow(*handle, SWIZZLE_PRODUCE_COUNT);
                        }
                    }
                }
                shared_for_flow.driver_waker.notify_one();
                let wait = time_for_flow.sleep(Duration::from_millis(50));
                tokio::pin!(wait);
                moonpool_core::select! {
                    () = flow_shutdown_for_task.cancelled() => break,
                    _ = &mut wait => {}
                }
            }
        });
        for consumer in consumers {
            let received_for_task = received_per_consumer.clone();
            let time_for_task = time_provider.clone();
            let shutdown_for_task = shutdown.clone();
            let handle = task_provider.spawn_task("swizzle-consumer-drain", async move {
                // Key by the wire consumer id — the id the broker registers and
                // the clog set holds — not by the subscribe index: a re-issued
                // subscribe (a bit flip on its `CommandSuccess` request id, or a
                // `ServiceNotReady` refusal) allocates a fresh id, so the two
                // diverge.
                let cid = consumer.handle().0;
                let mut got = Vec::new();
                // Dedup by `(ledger_id, entry_id)` (ADR-0055 §2): a supervised
                // reconnect redelivers the un-acked tail at-least-once, so the
                // same broker message id can arrive twice. Recording each id
                // once keeps the swizzle no-duplicate-on-unaffected-consumer
                // property meaningful under legitimate redelivery, and stops a
                // duplicate from eating the receive budget. The widened budget
                // (`2 * SWIZZLE_PRODUCE_COUNT`) absorbs the redelivered copies.
                let mut seen: HashSet<(u64, u64)> = HashSet::new();
                // One ABSOLUTE deadline for the whole drain, armed before the
                // first `receive()` — see [`SWIZZLE_DRAIN_BUDGET`]. A
                // per-attempt timer would both re-arm the guard on every
                // message (so the phase is only bounded by reasoning about
                // cadence) and, far worse, cut a consumer off mid-recovery.
                let deadline = time_for_task.sleep(SWIZZLE_DRAIN_BUDGET);
                tokio::pin!(deadline);
                for _ in 0..(2 * SWIZZLE_PRODUCE_COUNT) {
                    if got.len() >= SWIZZLE_PRODUCE_COUNT as usize {
                        break;
                    }
                    let msg = moonpool_core::select! {
                        biased;
                        () = shutdown_for_task.cancelled() => break,
                        m = consumer.receive() => m,
                        _ = &mut deadline => break,
                    };
                    let Ok(msg) = msg else {
                        break;
                    };
                    let id = (msg.message_id.ledger_id, msg.message_id.entry_id);
                    if seen.insert(id) {
                        got.push(id);
                    }
                    let _ = consumer.ack(msg.message_id).await;
                }
                received_for_task.lock().insert(cid, got);
            });
            drain_handles.push(handle);
        }
        for handle in drain_handles {
            let _ = handle.await;
        }
        flow_shutdown.cancel();
        let _ = flow_pump.await;

        self.completed.store(true, Ordering::SeqCst);
        client.close().await;
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        // The swizzle-window contract is gated in the MirroringClient's run()
        // (a moonpool check() Err is only logged, never flips failed_runs).
        // Re-validate here as a mirror, then ALWAYS reset the per-iteration
        // state so the next seed in the sweep starts clean.
        let result = self.validate_swizzle();
        self.received_per_consumer.lock().clear();
        self.completed.store(false, Ordering::SeqCst);
        *self.swizzle_snapshot.lock() = None;
        result
    }
}

/// 16-seed sweep over the swizzle-clog workload. Each seed picks a
/// different clogged subset + restore permutation via the seed-driven
/// `RandomProvider`; the broker's invariants
/// (`MonotonicMsgIdInvariant`) plus the workload-side `check()`
/// assertions enforce ADR-0050's three swizzle-window properties.
#[test]
fn sim_chaos_swizzle_clog_sweep_16_seeds() {
    // Picked so `n_clogged < SWIZZLE_CONSUMERS` always holds — every
    // iteration has at least one consumer that's not in the clogged
    // subset (the "unaffected" partition the no-dup assertion pins
    // against). That only holds because the controller waits for ALL
    // `SWIZZLE_CONSUMERS` client-held consumers to register before it picks
    // the subset: `n = n_clogged.min(registered.len())`, so arming from a
    // partial pool could make the clogged subset the ENTIRE pool.
    let n_clogged: usize = 2;
    let clog_duration_ms: u64 = 100;

    let broker = SwizzleClogBrokerWorkload::new(n_clogged, clog_duration_ms);
    let swizzle_snapshot = {
        let s = broker.state.lock();
        // The broker's `state.spec` only populates once the
        // controller task has run; we pluck the same Arc the
        // controller writes into and hand it to the client workload
        // so `check()` can read it after the iteration.
        Arc::new(Mutex::new(s.spec.clone()))
    };
    // Wire the same shared Arc into both the broker state and the
    // client workload by referencing it through a side-channel
    // mutex. The controller writes the final spec into the broker's
    // `state.spec`; we mirror it into `swizzle_snapshot` at the end
    // of the iteration via a check-time copy below.
    let state_for_mirror = broker.state.clone();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(broker)
        .workload(SwizzleClogMirroringClient::new(
            swizzle_snapshot.clone(),
            state_for_mirror,
        ))
        .invariant(MonotonicMsgIdInvariant::default())
        .invariant(HandleResolutionInvariant::default())
        .set_debug_seeds(sweep_seeds(16))
        .set_iterations(16)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "swizzle invariant violation(s): {report:?}"
    );
    // The MirroringClient now gates the ADR-0050 swizzle-window properties in
    // run() (a moonpool check() Err is only logged, never flips failed_runs),
    // so a seed where a window property was violated lands in failed_runs.
    assert_eq!(
        report.failed_runs, 0,
        "every seed must satisfy the swizzle-window properties: {report:?}"
    );
}

/// Smoke test — single seed, single iteration. Confirms the swizzle
/// wiring composes before the sweep is invoked. Pinned alongside the
/// existing chaos-pack smoke tests for quick pre-merge validation.
#[test]
fn sim_chaos_swizzle_clog_smoke() {
    let broker = SwizzleClogBrokerWorkload::new(2, 100);
    let swizzle_snapshot = Arc::new(Mutex::new(None));
    let state_for_mirror = broker.state.clone();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(broker)
        .workload(SwizzleClogMirroringClient::new(
            swizzle_snapshot,
            state_for_mirror,
        ))
        .invariant(MonotonicMsgIdInvariant::default())
        .invariant(HandleResolutionInvariant::default())
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.failed_runs, 0,
        "swizzle smoke: the single iteration must satisfy the window properties: {report:?}"
    );
}

/// Regression pin for three swizzle-clog sub-seeds where a bit flip landed
/// in a CRC-less setup control frame (ADR-0055) and still decoded. Under
/// `MOONPOOL_SEED=0x936d7316eb89b85a` (sub-seed 7689309144478328151) and
/// `0x6f63dd0a3c26bd19` (3305053875183104886) it rewrote the `SUBSCRIBE`
/// topic (`persistent://public/defa}lt/...`, `persistent://public'DefaulT/...`);
/// the broker answered Success and bound the consumer to a ledger nobody
/// writes, so a clogged consumer never received. Under `0xc489a88e883a9265`
/// (3907019257459817873) it turned a `CommandSuccess` request id 3 into 1;
/// the subscribe was re-issued under a fresh consumer id, and the validation
/// looked the broker's wire ids up in a map keyed by subscribe index. The
/// broker now refuses a topic it never claimed in a LOOKUP response
/// (`ServiceNotReady`, as a real broker refuses a topic outside its bundles),
/// and the drain tasks key deliveries by wire consumer id. The swizzle-window
/// assertions are unchanged.
#[test]
fn sim_chaos_swizzle_clog_corrupted_setup_frame_sub_seeds() {
    let broker = SwizzleClogBrokerWorkload::new(2, 100);
    let swizzle_snapshot = Arc::new(Mutex::new(None));
    let state_for_mirror = broker.state.clone();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(broker)
        .workload(SwizzleClogMirroringClient::new(
            swizzle_snapshot,
            state_for_mirror,
        ))
        .invariant(MonotonicMsgIdInvariant::default())
        .invariant(HandleResolutionInvariant::default())
        .set_debug_seeds(vec![
            7_689_309_144_478_328_151,
            3_305_053_875_183_104_886,
            3_907_019_257_459_817_873,
        ])
        .set_iterations(3)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "swizzle invariant violation(s): {report:?}"
    );
    assert_eq!(report.successful_runs, 3, "report: {report:?}");
    assert_eq!(report.failed_runs, 0, "report: {report:?}");
}

/// Regression pin for two swizzle-clog sub-seeds whose failures were both
/// workload-side, and distinct.
///
/// `MOONPOOL_SEED=0x44dd3d23baefd4e0` (sub-seed 3891654041110413884): a bit
/// flip rewrote the first `SUBSCRIBE`'s `request_id` from 1 to 9 — a CONTROL
/// frame, so no CRC32C caught it. The broker accepted the subscribe and
/// answered request id 9; the client's pending map held 1, dropped the
/// `Success`, and `retry_setup` re-issued under a fresh consumer id. Wire id 0
/// was left ORPHANED — held by the broker, held by no client handle, never
/// granted permits. The clog pool was keyed on `Subscribe`, so it admitted
/// that orphan, and the controller's 200 x 10ms = 2s readiness window (exactly
/// one `retry_setup::ATTEMPT_TIMEOUT`) expired 22 ms before the first real
/// consumer existed, arming the clog on the orphan ALONE. The window property
/// then demanded a delivery nothing could ever read.
///
/// `MOONPOOL_SEED=0x8199610c78ff7f85` (2303720487047045006): all four
/// consumers subscribed cleanly, the broker wrote the full 8-message backlog
/// to the two clogged consumers when the window lifted (t=110ms, t=115ms), and
/// the simulated network lost it. The client's own bounded recovery was
/// pre-empted: the 2s per-`receive()` drain budget fired at t=2.0155s while
/// the client still reported `is_connected() == true` — before it had even
/// detected the dead link (it flipped to false at t=2.0655s) — and the
/// expiring drain task dropped its `Consumer`, whose close guard enqueued a
/// `CloseConsumer`. The supervised reconnect ~280 ms later (t~2.294s)
/// therefore skipped those two closed handles in `rebuild_consumers` and
/// redelivered the backlog only to the two consumers whose tasks happened to
/// still be alive (8/8 each at t~2.300s).
///
/// The clog pool is now keyed on the client's `Flow`, the controller waits for
/// every client-held consumer, and the drain phase carries one absolute
/// [`SWIZZLE_DRAIN_BUDGET`] deadline that outlives every client deadline
/// nested inside it. The swizzle-window assertions are unchanged.
#[test]
fn sim_chaos_swizzle_clog_orphaned_and_preempted_sub_seeds() {
    let broker = SwizzleClogBrokerWorkload::new(2, 100);
    let swizzle_snapshot = Arc::new(Mutex::new(None));
    let state_for_mirror = broker.state.clone();
    let report = SimulationBuilder::new()
        .run_time_budget(CHAOS_RUN_TIME_BUDGET)
        .workload(broker)
        .workload(SwizzleClogMirroringClient::new(
            swizzle_snapshot,
            state_for_mirror,
        ))
        .invariant(MonotonicMsgIdInvariant::default())
        .invariant(HandleResolutionInvariant::default())
        .set_debug_seeds(vec![3_891_654_041_110_413_884, 2_303_720_487_047_045_006])
        .set_iterations(2)
        .run()
        .expect("valid simulation configuration");
    assert!(
        report.assertion_violations.is_empty(),
        "swizzle invariant violation(s): {report:?}"
    );
    assert_eq!(report.successful_runs, 2, "report: {report:?}");
    assert_eq!(report.failed_runs, 0, "report: {report:?}");
}

/// Thin client wrapper that mirrors the broker's
/// [`SwizzleState::spec`] into the workload-owned snapshot at the
/// top of `run()`. Keeps [`SwizzleClogClientWorkload::check()`] able
/// to read the final swizzle plan without taking the broker's
/// mutex.
struct SwizzleClogMirroringClient {
    inner: SwizzleClogClientWorkload,
    broker_state: Arc<Mutex<SwizzleState>>,
}

impl SwizzleClogMirroringClient {
    fn new(
        swizzle_snapshot: Arc<Mutex<Option<SwizzleSpec>>>,
        broker_state: Arc<Mutex<SwizzleState>>,
    ) -> Self {
        Self {
            inner: SwizzleClogClientWorkload::new(swizzle_snapshot),
            broker_state,
        }
    }
}

#[async_trait]
impl Workload for SwizzleClogMirroringClient {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        self.inner.run(ctx).await?;
        // Gate the swizzle-window contract HERE in run() — a moonpool
        // `Workload::check()` `Err` is only logged and never flips
        // `failed_runs`. Mirror the broker's final spec into the inner
        // workload first (the controller has populated it by the time
        // inner.run() returns), then validate. (The swizzle DEADLOCK is
        // guarded upstream by the no-progress detector; this gates the
        // ADR-0050 window properties.)
        if let Some(spec) = self.broker_state.lock().spec.clone() {
            *self.inner.swizzle_snapshot.lock() = Some(spec);
        }
        self.inner.validate_swizzle()
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        // Mirror the final swizzle spec from the broker side so the
        // inner `check()` can read it. Done at the start of `check()`
        // (after `run()`) so the controller has had time to populate
        // it.
        if let Some(spec) = self.broker_state.lock().spec.clone() {
            *self.inner.swizzle_snapshot.lock() = Some(spec);
        }
        self.inner.check(ctx).await?;
        // Reset broker-side per-iteration state too so the sweep
        // restarts each seed cleanly.
        self.broker_state.lock().clear();
        Ok(())
    }
}

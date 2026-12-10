// SPDX-License-Identifier: Apache-2.0

//! Layer (c) of the ADR-0024 four-layer policy for the dual-cap
//! initial-dial retry (ADR-0052): the dedicated moonpool *resilience*
//! test.
//!
//! ## What this pins
//!
//! `moonpool-sim`'s network provider injects connect faults by design —
//! the default [`moonpool_sim::ConnectFailureMode`] is `Probabilistic`,
//! so on a fraction of seeds the very first dial *hangs* (the broker
//! accepts the SYN but the establishment never completes). This is the
//! exact fault class that motivated ADR-0052's dual cap.
//!
//! The assertion here is the chaos-coverage pair to *keeping connect
//! faults on*: under the live `Probabilistic` connect-fault config, a
//! connect-hang on the supervised / pool dial MUST be **recovered**
//! (the retry re-dials and eventually handshakes) or surface as a
//! **bounded `operation_timeout` error** — it must NOT be a silent
//! infinite park. The proof of termination is that
//! [`SimulationBuilder::run`] returns at all: a single hung run would
//! never hand control back and the test harness would wedge. We tighten
//! the bound two ways so termination is fast *and* attributable:
//!
//! 1. a tight [`ConnectionConfig::operation_timeout`] total-budget cap (the ADR-0052 `now()`
//!    comparison, no new scheduled timer), and
//! 2. a tight [`SimulationBuilder::run_time_budget`] so the orchestrator's no-progress detector
//!    trips a deterministic deadlock rather than spinning a core if a storm ever out-paces the
//!    magnetar-side cap.
//!
//! Determinism note: the `operation_timeout` cap is a virtual-clock
//! `now()` comparison inside `dial_with_retry`, so it never arms a fresh
//! `TimeProvider` timer and never perturbs the simulated schedule
//! (ADR-0011, ADR-0052). Every seed is bit-for-bit reproducible.
//!
//! ## Post-dial handshake bound (ADR-0052, extended)
//!
//! ADR-0052's dual cap scopes to the *dial*. A separate gap remained: a
//! broker that accepts the TCP SYN but never replies to `CommandConnect`
//! left the post-dial `handshake_plain` read loop parking forever. The
//! last two tests here pin that the handshake is now bounded by
//! `operation_timeout` too — a silent broker surfaces a bounded
//! `Io(TimedOut)`, never a silent park. On the **direct** dial paths the
//! moonpool engine arms a single `TimeProvider::sleep` deadline over the
//! read loop (NOT a per-iteration `sleep`, and NOT a second timer on the
//! pool path — which is already bounded by `await_ready` — either of which
//! would perturb the deterministic schedule, the ADR-0052 footgun).
//!
//! ## Runtime-test-parity
//!
//! Four simulated initial-connect tests, two loopback redial tests, two
//! loopback connect-cancellation tests and one loopback failed-handshake test
//! live here; `magnetar-runtime-tokio/tests/connect_resilience.rs` carries
//! nine mirrors so `check-runtime-test-parity` stays 1:1
//! (ADR-0024). The cancellation pair mirrors the tokio `Client::connect` /
//! `Client::from_socket` pair; moonpool has no `from_socket`, so its second
//! test cancels the unsupervised `connect_plain` entry beside the supervised
//! one, and its failed-handshake test runs `connect_plain` where the tokio
//! twin runs `from_socket`.

#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::BytesMut;
use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use magnetar_proto::{ConnectionConfig, FrameError, decode_one, encode_command, pb};
use magnetar_runtime_moonpool::{Client, ClientError, EngineError, MoonpoolEngine};
use moonpool_core::{NetworkProvider, Providers, TaskProvider, TcpListenerTrait};
use moonpool_sim::{SimContext, SimulationBuilder, SimulationError, SimulationResult, Workload};
use parking_lot::Mutex;

mod common;
use common::sweep_seeds;

/// Port the in-sim broker binds to. The sim network hands every workload
/// its own IP, so a fixed port keeps the client→broker derivation trivial.
const BROKER_PORT: u16 = 6650;

/// Per-run virtual-time budget. Comfortably above the legitimate connect
/// ceiling (a few simulated seconds: connect-fault hangs bounded by the
/// 2 s `operation_timeout` below, plus a couple of retry backoffs) yet
/// tight enough that any runaway connect-storm trips the orchestrator's
/// no-progress detector instead of burning a wall-clock core. Pure
/// function of the simulated schedule → never perturbs replay
/// determinism (ADR-0011, ADR-0036).
const RUN_TIME_BUDGET: Duration = Duration::from_secs(30);

/// Tight total connect-operation budget. Small enough that a hung dial
/// surfaces as a bounded `operation_timeout` error in low single-digit
/// simulated seconds, large enough that the happy path (and a couple of
/// recovered retries) still completes. The cap is a `now()` comparison,
/// not a scheduled timer (ADR-0052).
const TIGHT_OPERATION_TIMEOUT: Duration = Duration::from_secs(2);

/// Outcome the client workload records — every variant is *bounded*. The
/// invariant the `check()` enforces is that no run ends without one of
/// these (a silent park would leave it `None`, and `run()` would never
/// return in the first place).
#[derive(Clone, Debug)]
enum ConnectOutcome {
    /// The dial (after any recovered retries) handshaked to `Connected`.
    Recovered,
    /// The dial was abandoned with a bounded error — the dual cap
    /// (`operation_timeout` / `connect_max_retries`) tripped. Carries the
    /// stringified error for diagnostics.
    BoundedError(String),
}

/// In-sim broker speaking the minimum subset to complete the handshake:
/// `CONNECT` → `CONNECTED`, plus `PING` → `PONG` so a recovered
/// connection's keepalive stays live for the brief window before close.
struct BrokerWorkload;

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
        let task = ctx.providers().task().clone();
        loop {
            moonpool_sim::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            // Spawn the session so the accept loop keeps
                            // servicing reconnect dials (the supervised
                            // client may re-dial after a connect-fault).
                            // moonpool main's `JoinHandle` has no `abort()`;
                            // cooperative shutdown is driven by the peer
                            // closing the socket / `ctx.shutdown()`.
                            let _handle = task.spawn_task("broker-session", async move {
                                let _ = handle_session(stream).await;
                            });
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

/// Drive one broker session — decode frames, reply per the minimal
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

        let mut tmp = vec![0u8; 64 * 1024];
        match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => return Ok(()),
            Ok(n) => read_buf.extend_from_slice(&tmp[..n]),
        }
    }
}

fn handle_frame(frame: &magnetar_proto::Frame, out: &mut BytesMut) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    match kind {
        pb::base_command::Type::Connect => {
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
        pb::base_command::Type::Ping => {
            let cmd = pb::BaseCommand {
                r#type: pb::base_command::Type::Pong as i32,
                pong: Some(pb::CommandPong {}),
                ..Default::default()
            };
            let _ = encode_command(out, &cmd);
        }
        _ => {}
    }
}

/// Client workload — supervised connect under the live Probabilistic
/// connect-fault config, with the dual cap tightened. Records exactly one
/// *bounded* outcome per run.
struct ClientWorkload {
    outcome: Arc<Mutex<Option<ConnectOutcome>>>,
}

impl ClientWorkload {
    fn new() -> Self {
        Self {
            outcome: Arc::new(Mutex::new(None)),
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

        // Supervised connect → wires the dial_with_retry dual cap and the
        // pool path (ADR-0039). The tight `operation_timeout` is the
        // total-budget half of the cap; `connect_max_retries` is the count
        // half. Either trips the loop first; whichever does, the dial
        // resolves to a bounded outcome.
        let cfg = ConnectionConfig {
            operation_timeout: TIGHT_OPERATION_TIMEOUT,
            supervisor: Some(magnetar_proto::SupervisorConfig {
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(200),
                mandatory_stop: Duration::from_secs(5),
                max_attempts: Some(4),
                ..magnetar_proto::SupervisorConfig::default()
            }),
            ..ConnectionConfig::default()
        };

        // NOTE: no `tokio::time::timeout` wrapper here — the whole point is
        // that the magnetar-side dual cap (plus the orchestrator detector)
        // bounds the dial. Wrapping it would mask a regression where the
        // cap stopped firing.
        let outcome = match Client::connect_plain_supervised(&engine, &addr, cfg, None, None).await
        {
            Ok(client) => {
                let is_connected = client.shared().inner.lock().is_connected();
                client.close().await;
                if is_connected {
                    ConnectOutcome::Recovered
                } else {
                    // Reached the supervised driver but not yet Connected —
                    // still a bounded, terminating outcome (the handshake
                    // future returned), recorded as such.
                    ConnectOutcome::BoundedError("post-handshake not Connected".to_owned())
                }
            }
            Err(err) => ConnectOutcome::BoundedError(format!("{err:?}")),
        };
        *self.outcome.lock() = Some(outcome);
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        let outcome = self.outcome.lock().take();
        match outcome {
            // Both arms are *bounded* — that's the resilience claim: a
            // connect-hang is either recovered or surfaces a bounded error,
            // never a silent park.
            Some(ConnectOutcome::Recovered) => Ok(()),
            Some(ConnectOutcome::BoundedError(reason)) => {
                // Surface the bounded error for diagnostics — it is NOT a
                // failure (a bounded `operation_timeout` / count-cap error is
                // a valid resilient outcome), but capturing it confirms the
                // dual cap, not a wedge, ended the dial.
                tracing::info!(
                    capture = true,
                    trail = "connect_bounded_error",
                    reason = %reason,
                );
                Ok(())
            }
            None => Err(SimulationError::InvalidState(
                "client recorded no outcome — the dial neither recovered nor \
                 surfaced a bounded operation_timeout error (silent park?)"
                    .into(),
            )),
        }
    }
}

/// Single-seed smoke: boot the broker + supervised client under the live
/// connect-fault config and assert the run terminates with a bounded
/// outcome. Cheap; runs on every push.
#[test]
fn moonpool_connect_hang_is_bounded_smoke() {
    let report = SimulationBuilder::new()
        .run_time_budget(RUN_TIME_BUDGET)
        .workload(BrokerWorkload)
        .workload(ClientWorkload::new())
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    // `run()` returning at all is the termination proof. The per-iteration
    // `check()` already rejected a `None` (silent-park) outcome, so a
    // successful run here means the dial resolved to a bounded outcome.
    assert_eq!(
        report.iterations, 1,
        "expected exactly one iteration to be dispatched and terminate: {report:?}",
    );
}

/// 16-seed sweep — the actual resilience surface. Under the default
/// `Probabilistic` connect-fault config, a fraction of these seeds hang
/// the first dial; every one of them must terminate (recovered or bounded
/// error) within the dual cap. A regression that dropped the cap would
/// leave a storming seed spinning until the `run_time_budget` detector
/// trips — still a deterministic termination, but `failed_runs` would
/// flag it. We assert no seed is left in an unbounded park.
#[test]
fn moonpool_connect_hang_is_bounded_sweep_16_seeds() {
    let report = SimulationBuilder::new()
        .run_time_budget(RUN_TIME_BUDGET)
        .workload(BrokerWorkload)
        .workload(ClientWorkload::new())
        .set_debug_seeds(sweep_seeds(16))
        .set_iterations(16)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.iterations, 16,
        "every seed must be dispatched and terminate (no silent hang): {report:?}",
    );
    // The `check()` rejects a `None` outcome, so any run that ended without
    // a bounded connect outcome would land in `failed_runs`. Require every
    // seed to have produced a bounded outcome.
    assert_eq!(
        report.failed_runs, 0,
        "a seed ended without a bounded connect outcome — the dual cap did \
         not bound a connect-hang: {report:?}",
    );
}

/// In-sim broker that accepts the TCP connection and reads the inbound
/// `CommandConnect` but **never replies**. This reproduces the post-dial
/// handshake hang ADR-0052's dial cap does not cover: the dial succeeds
/// (SYN accepted), so `dial_with_retry` returns `Ok`, but the broker never
/// sends `CommandConnected`, so `handshake_plain`'s read loop would park
/// forever without the `operation_timeout` bound.
struct SilentBrokerWorkload;

#[async_trait]
impl Workload for SilentBrokerWorkload {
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
        let task = ctx.providers().task().clone();
        loop {
            moonpool_sim::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _peer)) => {
                            // Hold the socket open and drain reads, but never
                            // write a reply. The client's handshake must time
                            // out on `operation_timeout`, not on a peer close.
                            let _handle = task.spawn_task("silent-broker-session", async move {
                                let mut stream = stream;
                                let mut tmp = vec![0u8; 8 * 1024];
                                loop {
                                    match stream.read(&mut tmp).await {
                                        Ok(0) | Err(_) => return,
                                        Ok(_) => {}
                                    }
                                }
                            });
                        }
                        Err(_) => return Ok(()),
                    }
                }
            }
        }
    }
}

/// Client workload for the silent-broker path: a plain (unsupervised) dial
/// with a tight `operation_timeout`. The dial succeeds; the handshake then
/// stalls because the broker never sends `CommandConnected`. The expected
/// outcome is a bounded `Io(TimedOut)` error from `handshake_plain`, NOT a
/// silent park.
struct HandshakeTimeoutClientWorkload {
    outcome: Arc<Mutex<Option<ConnectOutcome>>>,
}

impl HandshakeTimeoutClientWorkload {
    fn new() -> Self {
        Self {
            outcome: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Workload for HandshakeTimeoutClientWorkload {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());

        let cfg = ConnectionConfig {
            operation_timeout: TIGHT_OPERATION_TIMEOUT,
            ..ConnectionConfig::default()
        };

        // No `tokio::time::timeout` wrapper — the whole point is that the
        // magnetar-side handshake deadline bounds the read loop. Wrapping it
        // would mask a regression where the cap stopped firing.
        let outcome = match Client::connect_plain(&engine, &addr, cfg).await {
            // Reaching `Connected` here would mean the silent broker somehow
            // replied — impossible by construction, so treat it as a bounded
            // (if surprising) outcome rather than a hang.
            Ok(client) => {
                client.close().await;
                ConnectOutcome::Recovered
            }
            Err(err) => ConnectOutcome::BoundedError(format!("{err:?}")),
        };
        *self.outcome.lock() = Some(outcome);
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        match self.outcome.lock().take() {
            Some(ConnectOutcome::BoundedError(reason)) => {
                // The bound must specifically be the `operation_timeout`
                // deadline (a TimedOut I/O error), not a peer close or any
                // other terminating path.
                if reason.contains("TimedOut") || reason.contains("operation_timeout") {
                    tracing::info!(
                        capture = true,
                        trail = "handshake_bounded_error",
                        reason = %reason,
                    );
                    Ok(())
                } else {
                    Err(SimulationError::InvalidState(format!(
                        "silent-broker handshake ended with a bounded error that was \
                         not a TimedOut operation_timeout: {reason}"
                    )))
                }
            }
            Some(ConnectOutcome::Recovered) => Err(SimulationError::InvalidState(
                "silent broker never replied to CONNECT, yet the client reported Connected".into(),
            )),
            None => Err(SimulationError::InvalidState(
                "client recorded no outcome — the handshake neither failed nor \
                 surfaced a bounded operation_timeout error (silent park?)"
                    .into(),
            )),
        }
    }
}

/// Post-dial handshake bound (ADR-0052, extended). The broker accepts the
/// TCP connection but never replies to `CommandConnect`; the dial succeeds
/// but the handshake would park forever without the `operation_timeout`
/// deadline `handshake_plain` arms over its read loop. Assert the client
/// surfaces a bounded `Io(TimedOut)` instead — the exact gap the dial-only
/// dual cap does not cover (GitHub #177, seed `0x269b4b0a1c962f41`).
#[test]
fn moonpool_silent_broker_handshake_is_bounded() {
    let report = SimulationBuilder::new()
        .run_time_budget(RUN_TIME_BUDGET)
        .workload(SilentBrokerWorkload)
        .workload(HandshakeTimeoutClientWorkload::new())
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    // `run()` returning at all is the termination proof; `check()` already
    // rejected a silent park (`None`), a spurious `Connected`, and any
    // bounded error that was not specifically a TimedOut operation_timeout.
    assert_eq!(
        report.iterations, 1,
        "the silent-broker handshake must be dispatched and terminate: {report:?}",
    );
    assert_eq!(
        report.failed_runs, 0,
        "the silent-broker handshake did not surface a bounded TimedOut outcome: {report:?}",
    );
}

/// Client workload that connects to the silent broker and records the
/// *structured* error variant + `io::ErrorKind` it surfaces. Drives the
/// `moonpool_silent_broker_error_is_timed_out_io` assertion below.
struct AssertTimedOutWorkload {
    msg: Arc<Mutex<Option<String>>>,
    kind: Arc<Mutex<Option<std::io::ErrorKind>>>,
}

#[async_trait]
impl Workload for AssertTimedOutWorkload {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let broker_ip = ctx
            .peer("broker")
            .ok_or_else(|| SimulationError::InvalidState("broker peer missing".into()))?;
        let addr = format!("{broker_ip}:{BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());
        let cfg = ConnectionConfig {
            operation_timeout: TIGHT_OPERATION_TIMEOUT,
            ..ConnectionConfig::default()
        };
        match Client::connect_plain(&engine, &addr, cfg).await {
            Ok(client) => {
                client.close().await;
            }
            Err(ClientError::Engine(EngineError::Io(io))) => {
                *self.msg.lock() = Some(io.to_string());
                *self.kind.lock() = Some(io.kind());
            }
            Err(other) => {
                *self.msg.lock() = Some(format!("non-Io: {other:?}"));
            }
        }
        Ok(())
    }

    async fn check(&mut self, _ctx: &SimContext) -> SimulationResult<()> {
        Ok(())
    }
}

/// Direct unit-style assertion on the wrapped error shape: a silent-broker
/// dial via the engine surfaces `ClientError::Engine(EngineError::Io)` with
/// `ErrorKind::TimedOut`. Keeps the structured variant pinned (the sweep
/// above only inspects the stringified outcome).
#[test]
fn moonpool_silent_broker_error_is_timed_out_io() {
    let captured: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let captured_kind: Arc<Mutex<Option<std::io::ErrorKind>>> = Arc::new(Mutex::new(None));

    let report = SimulationBuilder::new()
        .run_time_budget(RUN_TIME_BUDGET)
        .workload(SilentBrokerWorkload)
        .workload(AssertTimedOutWorkload {
            msg: captured.clone(),
            kind: captured_kind.clone(),
        })
        .set_iterations(1)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(report.iterations, 1, "run must terminate: {report:?}");

    assert_eq!(
        captured_kind.lock().take(),
        Some(std::io::ErrorKind::TimedOut),
        "silent-broker handshake must surface ErrorKind::TimedOut, message was: {:?}",
        captured.lock().take(),
    );
}

/// Require the replacement socket to have reached the binary handshake.
async fn read_reconnect_connect(silent: &mut (impl AsyncRead + Unpin)) {
    let mut input = BytesMut::new();
    loop {
        let mut chunk = [0_u8; 4096];
        let n = silent.read(&mut chunk).await.expect("read CONNECT");
        assert_ne!(n, 0);
        input.extend_from_slice(&chunk[..n]);
        let mut frame_bytes = ToOwned::to_owned(&input).freeze();
        match decode_one(&mut frame_bytes) {
            Ok(frame) => {
                assert_eq!(frame.command.r#type, pb::base_command::Type::Connect as i32);
                break;
            }
            Err(FrameError::Incomplete { .. }) => {}
            Err(error) => panic!("invalid CONNECT: {error:?}"),
        }
    }
}

/// A successful TCP redial is not a completed Pulsar handshake. A silent
/// replacement must be abandoned so the supervisor can try a healthy session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervised_silent_reconnect_handshake_is_abandoned() {
    let engine = MoonpoolEngine::new(moonpool_core::TokioProviders::new());
    let listener = engine
        .providers()
        .network()
        .bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("address");
    let disconnect = std::sync::Arc::new(tokio::sync::Notify::new());
    let silent_connect = std::sync::Arc::new(tokio::sync::Notify::new());
    let abandoned = std::sync::Arc::new(tokio::sync::Notify::new());
    let broker = {
        let disconnect = ToOwned::to_owned(&disconnect);
        let silent_connect = ToOwned::to_owned(&silent_connect);
        let abandoned = ToOwned::to_owned(&abandoned);
        tokio::spawn(async move {
            let (initial, _) = listener.accept().await.expect("initial accept");
            let initial = tokio::spawn(handle_session(initial));
            disconnect.notified().await;
            initial.abort();
            assert!(
                initial
                    .await
                    .expect_err("initial socket dropped")
                    .is_cancelled()
            );

            let (mut silent, _) = listener.accept().await.expect("silent accept");
            read_reconnect_connect(&mut silent).await;
            silent_connect.notify_one();
            // Intentionally neither reply nor close: TCP establishment succeeds,
            // but the protocol handshake makes no progress.
            let mut unexpected = [0_u8; 1];
            assert_eq!(
                silent
                    .read(&mut unexpected)
                    .await
                    .expect("silent socket EOF"),
                0
            );
            abandoned.notify_one();
            let (recovered, _) = listener.accept().await.expect("recovered accept");
            handle_session(recovered).await.expect("recovered session");
        })
    };
    let config = ConnectionConfig {
        operation_timeout: Duration::from_millis(500),
        keepalive_interval: Duration::from_millis(250),
        supervisor: Some(magnetar_proto::SupervisorConfig {
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
            ..magnetar_proto::SupervisorConfig::default()
        }),
        ..ConnectionConfig::default()
    };
    let client = Client::connect_plain_supervised(&engine, &addr, config, None, None)
        .await
        .expect("initial handshake");
    disconnect.notify_one();
    tokio::time::timeout(Duration::from_secs(5), silent_connect.notified())
        .await
        .expect("supervisor sent CONNECT on the replacement socket");
    assert!(
        !client.is_connected(),
        "silent replacement is not connected"
    );
    let abandonment = tokio::time::timeout(Duration::from_secs(5), abandoned.notified()).await;
    let recovery = if abandonment.is_ok() {
        Some(
            tokio::time::timeout(Duration::from_secs(5), async {
                while !client.is_connected() {
                    tokio::task::yield_now().await;
                }
            })
            .await,
        )
    } else {
        None
    };
    let closed = tokio::time::timeout(Duration::from_secs(5), client.close()).await;
    broker.abort();
    let _ = broker.await;
    assert!(
        abandonment.is_ok(),
        "supervisor never abandoned the silent CONNECT handshake"
    );
    assert!(
        matches!(recovery, Some(Ok(()))),
        "supervisor did not recover on the next connection"
    );
    assert!(closed.is_ok(), "client close must finish");
}

/// A socket that never handshakes cannot reset the finite reconnect budget,
/// even when it stays open longer than the supervisor's stability window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervised_silent_handshakes_exhaust_attempt_budget() {
    let engine = MoonpoolEngine::new(moonpool_core::TokioProviders::new());
    let listener = engine
        .providers()
        .network()
        .bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("address");
    let disconnect = std::sync::Arc::new(tokio::sync::Notify::new());
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let broker = {
        let disconnect = ToOwned::to_owned(&disconnect);
        let attempts = ToOwned::to_owned(&attempts);
        tokio::spawn(async move {
            let (initial, _) = listener.accept().await.expect("initial accept");
            let initial = tokio::spawn(handle_session(initial));
            disconnect.notified().await;
            initial.abort();
            assert!(
                initial
                    .await
                    .expect_err("initial socket dropped")
                    .is_cancelled()
            );
            loop {
                let (mut silent, _) = listener.accept().await.expect("redial accept");
                attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut input = [0_u8; 4096];
                // Read CONNECT, but never reply. Only peer EOF ends this session.
                while silent.read(&mut input).await.expect("read until EOF") != 0 {}
            }
        })
    };
    let config = ConnectionConfig {
        operation_timeout: Duration::from_millis(100),
        keepalive_interval: Duration::from_millis(50),
        supervisor: Some(magnetar_proto::SupervisorConfig {
            max_attempts: Some(2),
            drop_grace: Duration::from_millis(10),
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
            ..magnetar_proto::SupervisorConfig::default()
        }),
        ..ConnectionConfig::default()
    };
    let client = Client::connect_plain_supervised(&engine, &addr, config, None, None)
        .await
        .expect("initial handshake");
    disconnect.notify_one();
    let exhausted = tokio::time::timeout(Duration::from_secs(5), async {
        while !client.shared().is_no_driver() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let observed = attempts.load(std::sync::atomic::Ordering::SeqCst);
    let closed = tokio::time::timeout(Duration::from_secs(5), client.close()).await;
    broker.abort();
    let _ = broker.await;
    assert!(
        exhausted.is_ok(),
        "silent handshakes reset the retry budget"
    );
    assert_eq!(observed, 2, "only the configured redials are permitted");
    assert!(closed.is_ok(), "client close must finish");
}

/// How long the peer of a cancelled connect may take to see the socket close. A healthy run
/// answers in milliseconds: this bound firing IS the defect (a leaked driver keeps the socket
/// open), it is not a timing assertion.
const PEER_EOF_BOUND: Duration = Duration::from_secs(5);

/// Cancel a connect that is parked on a handshake the broker never answers, and require the broker
/// to see the connection close. The moonpool engine handshakes on the transport before it spawns
/// the driver, so cancelling the connect drops the transport itself. Twin of the tokio
/// `tokio_cancelled_connect_does_not_leak_its_driver`, where the driver is spawned first.
async fn cancelled_connect_closes_the_socket(supervised: bool) {
    let engine = MoonpoolEngine::new(moonpool_core::TokioProviders::new());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("address").to_string();
    let connect_seen = Arc::new(tokio::sync::Notify::new());

    let broker = {
        let connect_seen = ToOwned::to_owned(&connect_seen);
        tokio::spawn(async move {
            let (mut stream, _peer) = listener.accept().await.expect("accept");
            let mut tmp = vec![0u8; 8 * 1024];
            let mut announced = false;
            loop {
                match tokio::io::AsyncReadExt::read(&mut stream, &mut tmp).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {
                        if !announced {
                            announced = true;
                            connect_seen.notify_one();
                        }
                    }
                }
            }
        })
    };

    // Default `operation_timeout`: the handshake bound must not be what ends the connect.
    let config = ConnectionConfig::default();
    assert!(
        config.operation_timeout > PEER_EOF_BOUND,
        "the handshake bound must outlast the EOF bound, or it could mask the leak",
    );
    let connect = async {
        if supervised {
            Client::connect_plain_supervised(&engine, &addr, config, None, None).await
        } else {
            Client::connect_plain(&engine, &addr, config).await
        }
    };
    tokio::select! {
        biased;
        () = connect_seen.notified() => {}
        outcome = connect => {
            panic!("the broker never answers CONNECT, yet connect returned {:?}", outcome.map(|_| ()));
        }
    }
    // The `connect` future was dropped by `select!` while parked on the handshake.

    let closed = tokio::time::timeout(PEER_EOF_BOUND, broker).await;
    assert!(
        closed.is_ok(),
        "the broker never saw the connection close within {PEER_EOF_BOUND:?} of the caller \
         cancelling the connect",
    );
}

/// Supervised entry (`Client::connect_plain_supervised`), the façade's bootstrap path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moonpool_cancelled_connect_does_not_leak_its_driver() {
    cancelled_connect_closes_the_socket(true).await;
}

/// Unsupervised entry (`Client::connect_plain`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moonpool_cancelled_connect_plain_does_not_leak_its_driver() {
    cancelled_connect_closes_the_socket(false).await;
}

/// Twin of the tokio `tokio_failed_from_socket_handshake_releases_its_driver`. The broker reads
/// the CONNECT and never answers, a short `operation_timeout` fails `connect_plain` with the
/// handshake bound's `TimedOut`, and the broker must then see the connection close. Moonpool
/// handshakes on the transport before it spawns the driver, so the failed handshake drops the
/// transport itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moonpool_failed_connect_plain_handshake_releases_its_socket() {
    let engine = MoonpoolEngine::new(moonpool_core::TokioProviders::new());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("address").to_string();
    let broker = tokio::spawn(async move {
        let (mut stream, _peer) = listener.accept().await.expect("accept");
        let mut tmp = vec![0u8; 8 * 1024];
        loop {
            match tokio::io::AsyncReadExt::read(&mut stream, &mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    });

    let config = ConnectionConfig {
        operation_timeout: Duration::from_millis(200),
        ..ConnectionConfig::default()
    };
    let outcome = tokio::time::timeout(
        PEER_EOF_BOUND,
        Client::connect_plain(&engine, &addr, config),
    )
    .await
    .expect("the handshake bound must fail `connect_plain` well inside the test bound");
    match outcome {
        Ok(_) => panic!("the broker never answers CONNECT, yet connect_plain returned a client"),
        Err(ClientError::Engine(EngineError::Io(io))) => assert_eq!(
            io.kind(),
            std::io::ErrorKind::TimedOut,
            "a silent broker must fail the handshake with ErrorKind::TimedOut, got: {io}",
        ),
        Err(other) => panic!(
            "expected the handshake bound's TimedOut ClientError::Engine(EngineError::Io), got: \
             {other:?}"
        ),
    }

    let closed = tokio::time::timeout(PEER_EOF_BOUND, broker).await;
    assert!(
        closed.is_ok(),
        "the broker never saw the connection close within {PEER_EOF_BOUND:?} of `connect_plain` \
         failing its handshake",
    );
}

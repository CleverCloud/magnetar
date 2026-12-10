// SPDX-License-Identifier: Apache-2.0

//! Issue #935 — an ESTABLISHED producer or consumer keeps re-attaching past
//! `OperationRetryConfig::max_retries`, like the Java client, and only a Java-terminal broker
//! outcome (or the opt-in `established_reattach_limit`) ends it with a typed
//! `ClientError::Terminated` — moonpool engine twin of
//! `crates/magnetar-runtime-tokio/tests/established_reattach.rs` (ADR-0024 cross-runtime test
//! parity, 1:1 test names), driven over `TokioProviders` in a `LocalSet` against the same
//! scripted loopback broker.
//!
//! The policy lives in the sans-io `magnetar_proto::Connection`, so this twin also carries the
//! ADR-0121 Moonpool-domain coverage of the new `conn.rs` and moonpool driver lines.
//! Layer (c) of the test policy; ADR-0157 records the decision.

#![forbid(unsafe_code)]
#![allow(clippy::expect_used)]
#![allow(clippy::too_many_lines)]
// `Some(None)` = close without an assigned URL, `None` = do not close.
#![allow(clippy::option_option)]

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    ConnectionConfig, CreateProducerRequest, FrameError, HandleState, OperationRetryConfig,
    RequestId, SubscribeRequest, TerminalFailureKind, decode_one, encode_command, encode_payload,
    pb,
};
use magnetar_runtime_moonpool::{Client, ClientError, MoonpoolEngine};
use moonpool_core::TokioProviders;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

mod common;
use common::HANG_GUARD;

/// How the broker answers one retry-leg lookup.
#[derive(Debug, Clone, Copy)]
enum LegLookup {
    /// A `CommandSuccess` for the lookup id: an outcome the leg does not expect.
    Unexpected,
    /// A lookup response carrying this broker error.
    Error(pb::ServerError),
    /// No answer at all: the lookup stays pending.
    Blackhole,
}

/// The broker's script and log, shared with the test body.
#[derive(Default)]
struct Script {
    /// Codes rejecting re-attach `CommandProducer`s (`epoch >= 1`), consumed in order.
    producer_rejects: Mutex<VecDeque<pb::ServerError>>,
    /// While set, every re-attach `CommandProducer` is rejected `ServiceNotReady`.
    hold_producer: AtomicBool,
    /// Codes rejecting re-subscribe `CommandSubscribe`s, consumed in order.
    subscribe_rejects: Mutex<VecDeque<pb::ServerError>>,
    /// Answers for lookups after the first one (the retry legs'), consumed in order.
    leg_lookups: Mutex<VecDeque<LegLookup>>,
    /// Close the producer after its first receipt, with this assigned URL.
    close_producer: Mutex<Option<Option<String>>>,
    /// Close the consumer after its first flow, with this assigned URL.
    close_consumer: Mutex<Option<Option<String>>>,
    /// Answer the first `CommandProducer` with a `CommandCloseProducer` instead of
    /// `ProducerSuccess`, while that open is still in flight.
    close_first_open: AtomicBool,
    /// Answer the first `CommandSubscribe` with a `CommandCloseConsumer` carrying this assigned
    /// URL instead of `CommandSuccess`, while that subscribe is still in flight.
    close_first_subscribe: Mutex<Option<String>>,
    /// `epoch` of every `CommandProducer`, in wire order.
    producer_opens: Mutex<Vec<Option<u64>>>,
    /// Session clock reading at every re-attach `CommandProducer`.
    reattach_times: Mutex<Vec<Duration>>,
    /// Number of `CommandSubscribe`s received.
    subscribes: AtomicUsize,
    /// How many first `CommandSubscribe`s (a consumer id the connection has not attached) to
    /// receive and never answer.
    unanswered_first_subscribes: AtomicUsize,
    /// How many re-subscribe `CommandSubscribe`s (a consumer id the connection attached
    /// before) to receive and never answer: neither `CommandSuccess` nor `CommandError`.
    unanswered_resubscribes: AtomicUsize,
    /// Answer each unanswered re-subscribe after all, but late: ahead of the answer to the next
    /// re-subscribe, the way a slow broker finally replies to a request the client gave up on.
    answer_unanswered_late: AtomicBool,
    /// Request ids of the unanswered re-subscribes, held for a late answer.
    late_replies: Mutex<Vec<u64>>,
    /// Answer each unanswered re-subscribe after all, but DURING the retry leg's back-off: just
    /// ahead of the leg's lookup response, the first frame the leg sends after waiting. `None`
    /// is off; `Some(None)` replies `CommandSuccess` and `Some(Some(code))` replies
    /// `CommandError` with that code.
    late_during_backoff: Mutex<Option<Option<pb::ServerError>>>,
    /// Request ids of the unanswered re-subscribes, held for [`Script::late_during_backoff`].
    backoff_replies: Mutex<Vec<u64>>,
    /// Session clock reading at every re-subscribe `CommandSubscribe`.
    resubscribe_times: Mutex<Vec<Duration>>,
    /// Number of consumer `CommandFlow`s received.
    flows: AtomicUsize,
    /// Number of lookups received.
    lookups: AtomicUsize,
    /// Accepted TCP connections.
    accepts: AtomicUsize,
}

/// Per-connection broker state.
#[derive(Default)]
struct Session {
    live_producers: std::collections::HashSet<u64>,
    /// Successful subscribes per consumer id.
    attached: HashMap<u64, usize>,
    pushed: bool,
}

fn policy() -> OperationRetryConfig {
    OperationRetryConfig {
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(20),
        max_retries: Some(2),
    }
}

fn outgoing(payload: &'static [u8]) -> OutgoingMessage {
    OutgoingMessage {
        payload: Bytes::from_static(payload),
        metadata: pb::MessageMetadata::default(),
        uncompressed_size: payload.len() as u32,
        num_messages: 1,
        txn_id: None,
        source_message_id: None,
    }
}

/// Consume one unit of a "do not answer the next n" budget; `false` once it is spent.
fn take_one(budget: &AtomicUsize) -> bool {
    // A compare-exchange loop rather than `fetch_update`, which newer toolchains deprecate in
    // favour of `try_update` (not available at the 1.95 MSRV).
    let mut left = budget.load(Ordering::SeqCst);
    while left > 0 {
        match budget.compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(current) => left = current,
        }
    }
    false
}

fn emit(out: &mut BytesMut, cmd: &pb::BaseCommand) {
    let _ = encode_command(out, cmd);
}

fn emit_error(out: &mut BytesMut, request_id: u64, code: pb::ServerError) {
    emit(
        out,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id,
                error: code as i32,
                message: format!("scripted {code:?}"),
            }),
            ..Default::default()
        },
    );
}

fn emit_success(out: &mut BytesMut, request_id: u64) {
    emit(
        out,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Success as i32,
            success: Some(pb::CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        },
    );
}

fn emit_lookup(out: &mut BytesMut, request_id: u64, error: Option<pb::ServerError>) {
    let response = if error.is_some() {
        pb::command_lookup_topic_response::LookupType::Failed
    } else {
        pb::command_lookup_topic_response::LookupType::Connect
    };
    emit(
        out,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::LookupResponse as i32,
            lookup_topic_response: Some(pb::CommandLookupTopicResponse {
                broker_service_url: None,
                broker_service_url_tls: None,
                response: Some(response as i32),
                request_id,
                authoritative: Some(true),
                error: error.map(|code| code as i32),
                message: error.map(|code| format!("scripted lookup {code:?}")),
                proxy_through_service_url: Some(false),
            }),
            ..Default::default()
        },
    );
}

fn emit_message(out: &mut BytesMut, consumer_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Message as i32,
        message: Some(pb::CommandMessage {
            consumer_id,
            message_id: pb::MessageIdData {
                ledger_id: 9,
                entry_id: 1,
                ..Default::default()
            },
            redelivery_count: Some(0),
            ack_set: vec![],
            consumer_epoch: None,
        }),
        ..Default::default()
    };
    let metadata = pb::MessageMetadata {
        producer_name: "established-reattach".to_owned(),
        sequence_id: 1,
        publish_time: 0,
        ..Default::default()
    };
    let _ = encode_payload(out, &cmd, &metadata, b"after-recovery");
}

fn answer(
    frame: &magnetar_proto::Frame,
    out: &mut BytesMut,
    script: &Script,
    s: &mut Session,
    now: Duration,
) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    let cmd = &frame.command;
    match kind {
        pb::base_command::Type::Connect => emit(
            out,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-established-reattach".to_owned(),
                    protocol_version: Some(21),
                    max_message_size: Some(5 * 1024 * 1024),
                    feature_flags: Some(pb::FeatureFlags::default()),
                }),
                ..Default::default()
            },
        ),
        pb::base_command::Type::Ping => emit(
            out,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::Pong as i32,
                pong: Some(pb::CommandPong {}),
                ..Default::default()
            },
        ),
        pb::base_command::Type::Lookup => {
            let Some(l) = &cmd.lookup_topic else { return };
            let seen = script.lookups.fetch_add(1, Ordering::SeqCst);
            if seen > 0 {
                let kind = *script.late_during_backoff.lock();
                for late in script.backoff_replies.lock().drain(..) {
                    match kind {
                        Some(None) => emit_success(out, late),
                        Some(Some(code)) => emit_error(out, late, code),
                        None => {}
                    }
                }
            }
            let leg = (seen > 0)
                .then(|| script.leg_lookups.lock().pop_front())
                .flatten();
            match leg {
                Some(LegLookup::Unexpected) => emit_success(out, l.request_id),
                Some(LegLookup::Error(code)) => emit_lookup(out, l.request_id, Some(code)),
                Some(LegLookup::Blackhole) => {}
                None => emit_lookup(out, l.request_id, None),
            }
        }
        pb::base_command::Type::Producer => {
            let Some(p) = &cmd.producer else { return };
            script.producer_opens.lock().push(p.epoch);
            let reattach = p.epoch.is_some_and(|e| e >= 1);
            if reattach {
                script.reattach_times.lock().push(now);
            }
            if !reattach && script.close_first_open.swap(false, Ordering::SeqCst) {
                emit(
                    out,
                    &pb::BaseCommand {
                        r#type: pb::base_command::Type::CloseProducer as i32,
                        close_producer: Some(pb::CommandCloseProducer {
                            producer_id: p.producer_id,
                            request_id: 0,
                            assigned_broker_service_url: None,
                            assigned_broker_service_url_tls: None,
                        }),
                        ..Default::default()
                    },
                );
                return;
            }
            let reject = if !reattach {
                None
            } else if script.hold_producer.load(Ordering::SeqCst) {
                Some(pb::ServerError::ServiceNotReady)
            } else {
                script.producer_rejects.lock().pop_front()
            };
            if let Some(code) = reject {
                emit_error(out, p.request_id, code);
            } else {
                s.live_producers.insert(p.producer_id);
                emit(
                    out,
                    &pb::BaseCommand {
                        r#type: pb::base_command::Type::ProducerSuccess as i32,
                        producer_success: Some(pb::CommandProducerSuccess {
                            request_id: p.request_id,
                            producer_name: "established-reattach".to_owned(),
                            last_sequence_id: Some(-1),
                            schema_version: None,
                            topic_epoch: Some(0),
                            producer_ready: Some(true),
                        }),
                        ..Default::default()
                    },
                );
            }
        }
        pb::base_command::Type::Send => {
            let Some(send) = &cmd.send else { return };
            if !s.live_producers.contains(&send.producer_id) {
                return;
            }
            emit(
                out,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::SendReceipt as i32,
                    send_receipt: Some(pb::CommandSendReceipt {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        message_id: Some(pb::MessageIdData {
                            ledger_id: 5,
                            entry_id: send.sequence_id,
                            ..Default::default()
                        }),
                        highest_sequence_id: None,
                    }),
                    ..Default::default()
                },
            );
            if let Some(url) = script.close_producer.lock().take() {
                s.live_producers.remove(&send.producer_id);
                emit(
                    out,
                    &pb::BaseCommand {
                        r#type: pb::base_command::Type::CloseProducer as i32,
                        close_producer: Some(pb::CommandCloseProducer {
                            producer_id: send.producer_id,
                            request_id: 0,
                            assigned_broker_service_url: url,
                            assigned_broker_service_url_tls: None,
                        }),
                        ..Default::default()
                    },
                );
            }
        }
        pb::base_command::Type::Subscribe => {
            let Some(sub) = &cmd.subscribe else { return };
            script.subscribes.fetch_add(1, Ordering::SeqCst);
            let resubscribe = s.attached.contains_key(&sub.consumer_id);
            if resubscribe {
                script.resubscribe_times.lock().push(now);
                for late in script.late_replies.lock().drain(..) {
                    emit_success(out, late);
                }
            }
            let close = (!resubscribe)
                .then(|| script.close_first_subscribe.lock().take())
                .flatten();
            if let Some(url) = close {
                emit(
                    out,
                    &pb::BaseCommand {
                        r#type: pb::base_command::Type::CloseConsumer as i32,
                        close_consumer: Some(pb::CommandCloseConsumer {
                            consumer_id: sub.consumer_id,
                            request_id: 0,
                            assigned_broker_service_url: Some(url),
                            assigned_broker_service_url_tls: None,
                        }),
                        ..Default::default()
                    },
                );
                return;
            }
            let unanswered = if resubscribe {
                &script.unanswered_resubscribes
            } else {
                &script.unanswered_first_subscribes
            };
            if take_one(unanswered) {
                if resubscribe && script.answer_unanswered_late.load(Ordering::SeqCst) {
                    script.late_replies.lock().push(sub.request_id);
                }
                if resubscribe && script.late_during_backoff.lock().is_some() {
                    script.backoff_replies.lock().push(sub.request_id);
                }
                return;
            }
            let reject = resubscribe
                .then(|| script.subscribe_rejects.lock().pop_front())
                .flatten();
            if let Some(code) = reject {
                emit_error(out, sub.request_id, code);
            } else {
                *s.attached.entry(sub.consumer_id).or_default() += 1;
                emit_success(out, sub.request_id);
            }
        }
        pb::base_command::Type::Flow => {
            let Some(flow) = &cmd.flow else { return };
            script.flows.fetch_add(1, Ordering::SeqCst);
            let attachments = s.attached.get(&flow.consumer_id).copied().unwrap_or(0);
            if attachments >= 2 && !s.pushed {
                s.pushed = true;
                emit_message(out, flow.consumer_id);
            } else if let Some(url) = script.close_consumer.lock().take() {
                emit(
                    out,
                    &pb::BaseCommand {
                        r#type: pb::base_command::Type::CloseConsumer as i32,
                        close_consumer: Some(pb::CommandCloseConsumer {
                            consumer_id: flow.consumer_id,
                            request_id: 0,
                            assigned_broker_service_url: url,
                            assigned_broker_service_url_tls: None,
                        }),
                        ..Default::default()
                    },
                );
            }
        }
        pb::base_command::Type::CloseProducer => {
            if let Some(c) = &cmd.close_producer {
                s.live_producers.remove(&c.producer_id);
                emit_success(out, c.request_id);
            }
        }
        pb::base_command::Type::CloseConsumer => {
            if let Some(c) = &cmd.close_consumer {
                emit_success(out, c.request_id);
            }
        }
        _ => {}
    }
}

async fn run_conn(stream: &mut tokio::net::TcpStream, script: &Script) {
    let started = tokio::time::Instant::now();
    let mut read_buf = BytesMut::with_capacity(8 * 1024);
    let mut out = BytesMut::with_capacity(8 * 1024);
    let mut session = Session::default();
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return,
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            answer(&frame, &mut out, script, &mut session, started.elapsed());
        }
        if !out.is_empty() {
            if stream.write_all(&out).await.is_err() || stream.flush().await.is_err() {
                return;
            }
            out.clear();
        }
        match stream.read_buf(&mut read_buf).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// Install, once per test binary, a subscriber that enables every event and discards the output,
/// so the fields and messages of the re-attach and re-home events are evaluated as they are in a
/// deployment that records them. Without one an event's body never runs, and the coverage gate
/// attributes each of its field and message lines on its own (LLVM 23 line attribution). Every
/// scripted broker installs it before it binds, so each test's own events are recorded.
fn log_every_event() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
        .with_writer(std::io::sink)
        .try_init();
}

/// In-memory sink of [`capture_warnings`].
#[derive(Clone, Default)]
struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureWriter {
    type Writer = CaptureWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Record every WARN the test thread emits into `captured` until the guard drops. The test body,
/// and with it the open or subscribe whose waiter warns, is polled on that thread, so a
/// thread-scoped subscriber sees the warning while the binary-wide one of [`log_every_event`]
/// keeps every other thread's events.
fn capture_warnings(captured: &CaptureWriter) -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
            .with_ansi(false)
            .with_writer(captured.clone())
            .finish(),
    )
}

/// Require a captured line holding `message` that also names every one of `fields`.
fn assert_warned(captured: &CaptureWriter, message: &str, fields: &[&str]) {
    let output = String::from_utf8_lossy(&captured.0.lock()).into_owned();
    let line = output
        .lines()
        .find(|line| line.contains(message))
        .unwrap_or_else(|| panic!("no warning {message:?} was captured"));
    for field in fields {
        assert!(line.contains(field), "the warning names {field:?}: {line}");
    }
}

/// Bind the scripted broker; returns its `host:port` (the moonpool engine dials a bare
/// address, not a `pulsar://` URL).
async fn spawn_broker(script: Arc<Script>) -> String {
    log_every_event();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("broker bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            script.accepts.fetch_add(1, Ordering::SeqCst);
            let script = script.clone();
            tokio::spawn(async move { run_conn(&mut stream, &script).await });
        }
    });
    addr.to_string()
}

type MpClient = Client<TokioProviders>;

/// Run one test body on a `LocalSet`: the moonpool engine spawns `!Send` provider tasks.
async fn local(body: impl std::future::Future<Output = ()>) {
    tokio::task::LocalSet::new().run_until(body).await;
}

async fn connect_to(addr: &str) -> MpClient {
    connect_to_with(addr, ConnectionConfig::default()).await
}

async fn connect_to_with(addr: &str, config: ConnectionConfig) -> MpClient {
    let engine = MoonpoolEngine::new(TokioProviders::new());
    tokio::time::timeout(
        HANG_GUARD,
        Client::connect_plain_supervised(&engine, addr, config, None, None),
    )
    .await
    .expect("connect did not time out")
    .expect("connect ok")
}

async fn connect(script: &Arc<Script>, limit: Option<u32>) -> MpClient {
    connect_with(script, limit, ConnectionConfig::default()).await
}

/// Shorter than the default 30 s so a deadline fires inside a test, and shorter than the
/// default 30 s keepalive interval so only the pending-subscribe arm can have produced the
/// deadline the driver wakes on.
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(1);

/// [`connect`] under an `operation_timeout` of [`SUBSCRIBE_TIMEOUT`].
async fn connect_deadline(script: &Arc<Script>, limit: Option<u32>) -> MpClient {
    connect_with(
        script,
        limit,
        ConnectionConfig {
            operation_timeout: SUBSCRIBE_TIMEOUT,
            ..ConnectionConfig::default()
        },
    )
    .await
}

async fn connect_with(
    script: &Arc<Script>,
    limit: Option<u32>,
    config: ConnectionConfig,
) -> MpClient {
    let addr = spawn_broker(script.clone()).await;
    connect_to_with(&addr, config)
        .await
        .with_operation_retry(policy())
        .with_established_reattach_limit(limit)
}

/// A client whose retry legs resolve the owner through its routing (`routed`), or a pool-less
/// client with no routing, whose legs look the topic up on their own connection.
async fn connect_shape(script: &Arc<Script>, routed: bool) -> MpClient {
    if routed {
        return connect(script, None).await;
    }
    let addr = spawn_broker(script.clone()).await;
    let engine = MoonpoolEngine::new(TokioProviders::new());
    tokio::time::timeout(
        HANG_GUARD,
        Client::connect_plain(&engine, &addr, ConnectionConfig::default()),
    )
    .await
    .expect("connect did not time out")
    .expect("connect ok")
    .with_operation_retry(policy())
}

async fn open(
    client: &MpClient,
    topic: &str,
    send_timeout: Option<Duration>,
) -> magnetar_runtime_moonpool::Producer<TokioProviders> {
    tokio::time::timeout(
        HANG_GUARD,
        client.open_producer(CreateProducerRequest {
            topic: topic.to_owned(),
            send_timeout,
            ..Default::default()
        }),
    )
    .await
    .expect("open_producer did not time out")
    .expect("open_producer ok")
}

async fn subscribe(
    client: &MpClient,
    topic: &str,
) -> magnetar_runtime_moonpool::Consumer<TokioProviders> {
    tokio::time::timeout(
        HANG_GUARD,
        client.subscribe(SubscribeRequest {
            topic: topic.to_owned(),
            subscription: "established-reattach".to_owned(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            ..Default::default()
        }),
    )
    .await
    .expect("subscribe did not time out")
    .expect("subscribe ok")
}

fn script_with(f: impl FnOnce(&Script)) -> Arc<Script> {
    let script = Script::default();
    f(&script);
    Arc::new(script)
}

fn rejects(code: pb::ServerError, n: usize) -> VecDeque<pb::ServerError> {
    std::iter::repeat_n(code, n).collect()
}

/// The request id of the lookup a retry leg just issued on `shared` — the connection's most
/// recent request — asserted still pending (the broker leaves it unanswered).
fn pending_leg_lookup(shared: &magnetar_runtime_moonpool::ConnectionShared) -> RequestId {
    let conn = shared.inner.lock();
    let lookup = RequestId(conn.peek_next_request_id_for_test() - 1);
    assert!(
        conn.has_pending_request_for_test(lookup),
        "the leg's lookup is pending"
    );
    lookup
}

/// Require that the leg which issued `lookup` ended promptly: its pending lookup is dropped
/// with it well before the 30 s `operation_timeout` that would otherwise end the wait. A leg
/// still parked on the blackholed lookup keeps the request registered, so this, unlike the
/// absence of a later re-attach, fails when the leg is not cancelled.
async fn assert_leg_lookup_dropped(
    shared: &magnetar_runtime_moonpool::ConnectionShared,
    lookup: RequestId,
) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while shared.inner.lock().has_pending_request_for_test(lookup) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the cancelled leg dropped its pending lookup");
}

async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(HANG_GUARD, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("condition was not reached");
}

/// Six `ServiceNotReady` rejections — three times `max_retries` — and the producer still
/// recovers on the same connection; before #935 the third rejection terminalized it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_recovers_after_more_rejections_than_max_retries() {
    local(async {
        let script = script_with(|s| {
            *s.close_producer.lock() = Some(None);
            *s.producer_rejects.lock() = rejects(pb::ServerError::ServiceNotReady, 6);
        });
        let client = connect(&script, None).await;
        let producer = open(
            &client,
            "persistent://public/default/reattach-935-moonpool",
            None,
        )
        .await;
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
            .await
            .expect("first send did not time out")
            .expect("first send ok");
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"after-unload")))
            .await
            .expect("send did not time out")
            .expect("the established producer outlives the retry budget");
        assert_eq!(producer.state(), HandleState::Ready);
        assert!(!producer.is_terminal());
        assert!(producer.terminal_failure().is_none());
        assert_eq!(
            script.producer_opens.lock().len(),
            1 + 7,
            "the initial open, six rejected re-attaches and the accepted one"
        );
        assert_eq!(script.accepts.load(Ordering::SeqCst), 1);
        client.close().await;
    })
    .await;
}

/// The consumer twin: six rejected re-subscribes, then a message published after recovery
/// is received.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_recovers_after_more_rejections_than_max_retries() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(None);
            *s.subscribe_rejects.lock() = rejects(pb::ServerError::ServiceNotReady, 6);
        });
        let client = connect(&script, None).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/resubscribe-935-moonpool",
        )
        .await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("the established consumer outlives the retry budget");
        assert_eq!(&message.payload[..], b"after-recovery");
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 1 + 7);
        assert_eq!(consumer.state(), HandleState::Ready);
        assert!(consumer.terminal_failure().is_none());
        client.close().await;
    })
    .await;
}

/// While re-attaching, `state()` reports the attempts and the last broker error,
/// `is_ready()` is false and `is_connected()` (connection-level) stays true.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reattaching_producer_reports_state_and_attempts() {
    local(async {
        let script = script_with(|s| {
            *s.close_producer.lock() = Some(None);
            s.hold_producer.store(true, Ordering::SeqCst);
        });
        let client = connect(&script, None).await;
        let producer = open(&client, "persistent://public/default/state-935-moonpool", None).await;
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
            .await
            .expect("first send did not time out")
            .expect("first send ok");
        wait_for(|| matches!(producer.state(), HandleState::Reattaching { attempts, .. } if attempts >= 1)).await;
        match producer.state() {
            HandleState::Reattaching {
                last_error: Some((code, _)),
                ..
            } => assert_eq!(code, pb::ServerError::ServiceNotReady as i32),
            other => panic!("expected Reattaching with the broker error, got {other:?}"),
        }
        assert!(!producer.is_ready());
        assert!(producer.is_connected(), "is_connected is connection-level");
        script.hold_producer.store(false, Ordering::SeqCst);
        wait_for(|| producer.state() == HandleState::Ready).await;
        client.close().await;
    })
    .await;
}

/// A send parked behind a re-attach fails on its own `send_timeout`; the producer survives
/// and a later send succeeds once the broker accepts the re-attach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_times_out_while_reattaching_but_producer_survives() {
    local(async {
        let script = script_with(|s| {
            *s.close_producer.lock() = Some(None);
            s.hold_producer.store(true, Ordering::SeqCst);
        });
        let client = connect(&script, None).await;
        let producer = open(
            &client,
            "persistent://public/default/send-timeout-935-moonpool",
            Some(Duration::from_millis(200)),
        )
        .await;
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
            .await
            .expect("first send did not time out")
            .expect("first send ok");
        let parked = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"parked")))
            .await
            .expect("send did not hang");
        assert!(
            matches!(parked, Err(ClientError::Broker { code: -1, .. })),
            "the parked send fails on its own timeout: {parked:?}"
        );
        assert!(!producer.is_terminal());
        script.hold_producer.store(false, Ordering::SeqCst);
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"after-release")))
            .await
            .expect("send did not time out")
            .expect("the producer survived its timed-out send");
        client.close().await;
    })
    .await;
}

/// The opt-in limit restores a bounded give-up, surfaced as a typed terminal error to the
/// in-flight send and to every later send.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn established_reattach_limit_surfaces_typed_terminal_send_error() {
    local(async {
        // Both client shapes: the limit set on a routed client reaches its connection pool,
        // and a pool-less client, which has none, keeps it on its one connection.
        for routed in [true, false] {
            let script = script_with(|s| {
                *s.close_producer.lock() = Some(None);
                s.hold_producer.store(true, Ordering::SeqCst);
            });
            let client = connect_shape(&script, routed)
                .await
                .with_established_reattach_limit(Some(1));
            let producer = open(
                &client,
                "persistent://public/default/limit-935-moonpool",
                None,
            )
            .await;
            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");
            let in_flight = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"in-flight")))
                .await
                .expect("send did not hang");
            let later = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"later")))
                .await
                .expect("send did not hang");
            for outcome in [in_flight, later] {
                match outcome {
                    Err(ClientError::Terminated(failure)) => {
                        assert_eq!(failure.kind, TerminalFailureKind::ReattachLimitExceeded);
                        assert_eq!(failure.code, pb::ServerError::ServiceNotReady as i32);
                    }
                    other => panic!("expected a typed terminal failure, got {other:?}"),
                }
            }
            assert!(producer.is_terminal());
            assert!(matches!(producer.state(), HandleState::Terminated(_)));
            client.close().await;
        }
    })
    .await;
}

/// Shared body of the producer terminal-code tests.
async fn producer_terminal_code(topic: &str, code: pb::ServerError, kind: TerminalFailureKind) {
    let script = script_with(|s| {
        *s.close_producer.lock() = Some(None);
        *s.producer_rejects.lock() = rejects(code, 1);
    });
    let client = connect(&script, None).await;
    let producer = open(&client, topic, None).await;
    tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
        .await
        .expect("first send did not time out")
        .expect("first send ok");
    let in_flight = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"in-flight")))
        .await
        .expect("send did not hang");
    let later = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"later")))
        .await
        .expect("send did not hang");
    for outcome in [in_flight, later] {
        match outcome {
            Err(ClientError::Terminated(failure)) => assert_eq!(failure.kind, kind),
            other => panic!("expected {kind:?}, got {other:?}"),
        }
    }
    assert_eq!(producer.terminal_failure().map(|f| f.kind), Some(kind));
    client.close().await;
}

/// `TopicTerminatedError` on a re-attach is Java-terminal and typed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topic_terminated_on_reattach_surfaces_typed_send_error() {
    local(async {
        producer_terminal_code(
            "persistent://public/default/terminated-935-moonpool",
            pb::ServerError::TopicTerminatedError,
            TerminalFailureKind::TopicTerminated,
        )
        .await;
    })
    .await;
}

/// `ProducerFenced` on a re-attach is Java-terminal and typed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fenced_reattach_surfaces_typed_error() {
    local(async {
        producer_terminal_code(
            "persistent://public/default/fenced-935-moonpool",
            pb::ServerError::ProducerFenced,
            TerminalFailureKind::ProducerFenced,
        )
        .await;
    })
    .await;
}

/// `TopicNotFound` on a re-subscribe ends the consumer: `receive()` resolves the typed
/// failure instead of the opaque `Closed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topic_not_found_on_resubscribe_surfaces_typed_receive_error() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(None);
            *s.subscribe_rejects.lock() = rejects(pb::ServerError::TopicNotFound, 1);
        });
        let client = connect(&script, None).await;
        let consumer = subscribe(&client, "persistent://public/default/deleted-935-moonpool").await;
        match tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang")
        {
            Err(ClientError::Terminated(failure)) => {
                assert_eq!(failure.kind, TerminalFailureKind::TopicNotFound);
            }
            other => panic!("expected a typed TopicNotFound, got {other:?}"),
        }
        assert!(consumer.is_terminal());
        assert!(matches!(consumer.state(), HandleState::Terminated(_)));
        client.close().await;
    })
    .await;
}

/// Authorization failures are retried for an established producer, like Java.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authorization_error_on_reattach_keeps_retrying() {
    local(async {
        let script = script_with(|s| {
            *s.close_producer.lock() = Some(None);
            *s.producer_rejects.lock() = rejects(pb::ServerError::AuthorizationError, 4);
        });
        let client = connect(&script, None).await;
        let producer = open(
            &client,
            "persistent://public/default/auth-935-moonpool",
            None,
        )
        .await;
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
            .await
            .expect("first send did not time out")
            .expect("first send ok");
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"after-auth")))
            .await
            .expect("send did not time out")
            .expect("authorization errors are retried for an established producer");
        assert_eq!(script.producer_opens.lock().len(), 1 + 5);
        client.close().await;
    })
    .await;
}

/// `CommandCloseConsumer` with an assigned URL (the Extensible-Load-Manager unload shape)
/// re-subscribes an established consumer in place; it used to stay detached forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_consumer_with_assigned_url_resubscribes_established_consumer() {
    local(async {
        let script = Arc::new(Script::default());
        let addr = spawn_broker(script.clone()).await;
        *script.close_consumer.lock() = Some(Some(format!("pulsar://{addr}")));
        let client = connect_to(&addr).await.with_operation_retry(policy());
        let consumer = subscribe(
            &client,
            "persistent://public/default/assigned-url-935-moonpool",
        )
        .await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang: the consumer re-subscribed")
            .expect("message after the in-place re-subscribe");
        assert_eq!(&message.payload[..], b"after-recovery");
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 2);
        client.close().await;
    })
    .await;
}

/// The boundary of the in-place re-attach: a `CommandCloseProducer` that lands while the
/// producer's FIRST open is still in flight is not re-attached, because the producer never
/// attached. The open's own waiter reads the close, warns with the producer's topic, and fails
/// the open with `ClientError::Closed`; nothing is retried, the connection stays up, and the
/// next open on the same client succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_producer_during_first_open_fails_the_open() {
    local(async {
        let captured = CaptureWriter::default();
        let warnings = capture_warnings(&captured);
        let script = script_with(|s| s.close_first_open.store(true, Ordering::SeqCst));
        let client = connect(&script, None).await;
        let topic = "persistent://public/default/close-during-open-moonpool";
        let result = tokio::time::timeout(
            HANG_GUARD,
            client.open_producer(CreateProducerRequest {
                topic: topic.to_owned(),
                ..Default::default()
            }),
        )
        .await
        .expect("the closed open did not hang");
        drop(warnings);
        match result {
            Err(ClientError::Closed) => {}
            other => panic!("expected ClientError::Closed, got {:?}", other.err()),
        }
        assert_warned(
            &captured,
            "broker closed producer while waiting for ProducerReady",
            &[topic],
        );
        assert_eq!(
            script.producer_opens.lock().len(),
            1,
            "the closed open is not retried"
        );
        let producer = open(&client, topic, None).await;
        assert_eq!(producer.state(), HandleState::Ready);
        assert_eq!(script.producer_opens.lock().len(), 2);
        assert_eq!(script.accepts.load(Ordering::SeqCst), 1, "no reconnect");
        client.close().await;
    })
    .await;
}

/// The consumer side of that boundary: a `CommandCloseConsumer` with a PIP-307 assigned URL
/// that lands while the consumer's FIRST subscribe is in flight is not re-subscribed in place,
/// because only an established consumer is. The subscribe's own waiter reads the close, warns
/// with the topic and subscription, and fails the subscribe with `ClientError::Closed`; nothing
/// is retried, the connection stays up, and the next subscribe on the same client succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_consumer_with_assigned_url_during_first_subscribe_fails_the_subscribe() {
    local(async {
        let captured = CaptureWriter::default();
        let warnings = capture_warnings(&captured);
        let script = script_with(|s| {
            *s.close_first_subscribe.lock() = Some(ASSIGNED_URL.to_owned());
        });
        let client = connect(&script, None).await;
        let topic = "persistent://public/default/close-during-subscribe-moonpool";
        let result = tokio::time::timeout(
            HANG_GUARD,
            client.subscribe(SubscribeRequest {
                topic: topic.to_owned(),
                subscription: "established-reattach".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                ..Default::default()
            }),
        )
        .await
        .expect("the closed subscribe did not hang");
        drop(warnings);
        match result {
            Err(ClientError::Closed) => {}
            other => panic!("expected ClientError::Closed, got {:?}", other.err()),
        }
        assert_warned(
            &captured,
            "broker closed consumer while waiting for SubscribeAcked",
            &[topic, "established-reattach"],
        );
        assert_eq!(
            script.subscribes.load(Ordering::SeqCst),
            1,
            "the closed subscribe is not retried"
        );
        let consumer = subscribe(&client, topic).await;
        assert_eq!(consumer.state(), HandleState::Ready);
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 2);
        assert_eq!(script.accepts.load(Ordering::SeqCst), 1, "no reconnect");
        client.close().await;
    })
    .await;
}

/// A retry-leg lookup answered with an unexpected outcome, then a transient lookup error,
/// no longer strands the producer: both feed the policy point and the leg loops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_leg_survives_unexpected_lookup_outcome() {
    local(async {
        // Both leg shapes: a routed client resolves the owner through its routing, an
        // unrouted one looks the topic up on its own connection.
        for routed in [true, false] {
            let script = script_with(|s| {
                *s.close_producer.lock() = Some(None);
                *s.producer_rejects.lock() = rejects(pb::ServerError::ServiceNotReady, 1);
                *s.leg_lookups.lock() = VecDeque::from([
                    LegLookup::Unexpected,
                    LegLookup::Error(pb::ServerError::ServiceNotReady),
                ]);
            });
            let client = connect_shape(&script, routed).await;
            let producer = open(
                &client,
                "persistent://public/default/strand-935-moonpool",
                None,
            )
            .await;
            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");
            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"after-strand")))
                .await
                .expect("send WEDGED: the unexpected lookup outcome stranded the producer")
                .expect("the leg recovers after its lookup failures");
            assert!(script.leg_lookups.lock().is_empty());
            assert_eq!(producer.state(), HandleState::Ready);
            client.close().await;
        }
    })
    .await;
}

/// A retry-leg lookup answered `TopicNotFound` is terminal and typed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_leg_lookup_topic_not_found_terminalizes() {
    local(async {
        // Both leg shapes: a routed client resolves the owner through its routing, an
        // unrouted one looks the topic up on its own connection.
        for routed in [true, false] {
            let script = script_with(|s| {
                *s.close_producer.lock() = Some(None);
                *s.producer_rejects.lock() = rejects(pb::ServerError::ServiceNotReady, 1);
                *s.leg_lookups.lock() =
                    VecDeque::from([LegLookup::Error(pb::ServerError::TopicNotFound)]);
            });
            let client = connect_shape(&script, routed).await;
            let producer = open(
                &client,
                "persistent://public/default/lookup-gone-935-moonpool",
                None,
            )
            .await;
            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");
            match tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"in-flight")))
                .await
                .expect("send did not hang")
            {
                Err(ClientError::Terminated(failure)) => {
                    assert_eq!(failure.kind, TerminalFailureKind::TopicNotFound);
                }
                other => panic!("expected a typed TopicNotFound, got {other:?}"),
            }
            client.close().await;
        }
    })
    .await;
}

/// A user close while the retry leg's lookup is still pending ends the leg at once: the leg
/// drops its pending lookup instead of waiting out the `operation_timeout`, and re-issues
/// nothing on the closed producer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_close_cancels_a_pending_retry_leg_lookup() {
    local(async {
        // Both leg shapes: a routed client resolves the owner through its routing, an
        // unrouted one looks the topic up on its own connection.
        for routed in [true, false] {
            let script = script_with(|s| {
                *s.close_producer.lock() = Some(None);
                *s.producer_rejects.lock() = rejects(pb::ServerError::ServiceNotReady, 1);
                *s.leg_lookups.lock() = VecDeque::from([LegLookup::Blackhole]);
            });
            let client = connect_shape(&script, routed).await;
            let producer = open(
                &client,
                "persistent://public/default/leg-cancel-935-moonpool",
                None,
            )
            .await;
            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");
            wait_for(|| script.lookups.load(Ordering::SeqCst) >= 2).await;
            let leg_lookup = pending_leg_lookup(client.shared());
            tokio::time::timeout(HANG_GUARD, producer.close())
                .await
                .expect("close did not hang")
                .expect("close ok");
            assert_leg_lookup_dropped(client.shared(), leg_lookup).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(
                script.producer_opens.lock().len(),
                2,
                "the cancelled leg re-issues nothing: the initial open and the rejected re-attach"
            );
            client.close().await;
        }
    })
    .await;
}

/// A scalable segment child keeps the bounded ADR-0080 policy: its leg counts an unexpected
/// lookup outcome as a retryable failure, and the producer terminalizes once
/// `max_retries` is exhausted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segment_child_still_terminalizes_after_bounded_budget() {
    local(async {
        let script = script_with(|s| {
            *s.close_producer.lock() = Some(None);
            s.hold_producer.store(true, Ordering::SeqCst);
            *s.leg_lookups.lock() = VecDeque::from([LegLookup::Unexpected]);
        });
        let client = connect(&script, None).await;
        let producer = open(
            &client,
            "segment://public/default/scalable-935-moonpool/0000",
            None,
        )
        .await;
        tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
            .await
            .expect("first send did not time out")
            .expect("first send ok");
        match tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"in-flight")))
            .await
            .expect("send did not hang")
        {
            Err(ClientError::Terminated(failure)) => {
                assert_eq!(failure.kind, TerminalFailureKind::ReattachLimitExceeded);
            }
            other => panic!("expected a bounded give-up, got {other:?}"),
        }
        assert_eq!(
            script.producer_opens.lock().len(),
            1 + 3,
            "the initial open plus three rejected re-attaches under max_retries = 2"
        );

        // A non-retryable leg lookup ends a segment child at once, with its broker code.
        let second = open(
            &client,
            "segment://public/default/scalable-935-moonpool/0001",
            None,
        )
        .await;
        *script.close_producer.lock() = Some(None);
        *script.leg_lookups.lock() =
            VecDeque::from([LegLookup::Error(pb::ServerError::TopicNotFound)]);
        tokio::time::timeout(HANG_GUARD, second.send(outgoing(b"first")))
            .await
            .expect("first send did not time out")
            .expect("first send ok");
        match tokio::time::timeout(HANG_GUARD, second.send(outgoing(b"in-flight")))
            .await
            .expect("send did not hang")
        {
            Err(ClientError::Terminated(failure)) => {
                assert_eq!(failure.kind, TerminalFailureKind::TopicNotFound);
            }
            other => panic!("expected the lookup's TopicNotFound, got {other:?}"),
        }
        client.close().await;
    })
    .await;
}

/// A FIRST subscribe the broker never answers stays with the client's open loop, which bounds
/// it by `operation_timeout` (issue #936, ADR-0158): the call resolves with the deadline error
/// at the deadline, the connection stays usable, and the next subscribe is answered. The
/// pending-subscribe deadline arms only for a consumer that has attached once, because a
/// first subscribe is user-driven and its injected-clock baseline may be a whole keepalive
/// interval old; this pins that the two owners do not both act on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unanswered_first_subscribe_resolves_with_a_timeout_at_the_deadline() {
    local(async {
        let script = script_with(|s| s.unanswered_first_subscribes.store(1, Ordering::SeqCst));
        let client = connect_deadline(&script, None).await;
        let topic = "persistent://public/default/first-subscribe-936-moonpool";
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(
            HANG_GUARD,
            client.subscribe(SubscribeRequest {
                topic: topic.to_owned(),
                subscription: "established-reattach".to_owned(),
                sub_type: pb::command_subscribe::SubType::Exclusive,
                ..Default::default()
            }),
        )
        .await
        .expect("the unanswered first subscribe did not hang");
        match result {
            Err(ClientError::Other(reason)) if reason.contains("exceeded operation_timeout") => {}
            other => panic!(
                "expected a timeout at the operation deadline, got {:?}",
                other.err()
            ),
        }
        assert!(
            started.elapsed() >= SUBSCRIBE_TIMEOUT.mul_f32(0.9),
            "the call must run to its deadline, not fail early: {:?}",
            started.elapsed()
        );
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 1);
        // The expired first attempt wedged nothing: a fresh subscribe on the connection lands.
        let consumer = subscribe(&client, topic).await;
        assert_eq!(consumer.state(), HandleState::Ready);
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 2);
        client.close().await;
    })
    .await;
}

/// The assigned URL a PIP-307 close names. It is only a flag on the in-place path: the retry
/// leg resolves the owner through lookup and never dials it.
const ASSIGNED_URL: &str = "pulsar://assigned-broker.invalid:6650";

/// Issue #936 (a), the wedge. An ESTABLISHED consumer's broker close carries a PIP-307 assigned
/// URL, so it re-subscribes in place — and the broker never answers that `CommandSubscribe`.
/// Before ADR-0158 nothing expired it: the flow release rides its reply, so `receive()` parked
/// forever and every later close was refused an in-place re-subscribe. Now the connection's
/// `operation_timeout` deadline (which the driver wakes on) feeds the ADR-0157 retry leg, the
/// leg's re-subscribe is answered, and the parked `receive()` resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unanswered_resubscribe_expires_at_the_deadline_and_receive_resumes() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(Some(ASSIGNED_URL.to_owned()));
            s.unanswered_resubscribes.store(1, Ordering::SeqCst);
        });
        let client = connect_deadline(&script, None).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/resubscribe-deadline-936-moonpool",
        )
        .await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang: the unanswered re-subscribe expired")
            .expect("a message after the retried subscribe");
        assert_eq!(&message.payload[..], b"after-recovery");
        assert_eq!(
            script.subscribes.load(Ordering::SeqCst),
            3,
            "the initial subscribe, the unanswered in-place one and the retry leg's"
        );
        let times = script.resubscribe_times.lock().clone();
        assert_eq!(times.len(), 2);
        assert!(
            times[1] >= times[0] + SUBSCRIBE_TIMEOUT.mul_f32(0.9),
            "the retry must wait for the deadline, not race it: {times:?}"
        );
        assert_eq!(consumer.state(), HandleState::Ready);
        assert!(consumer.terminal_failure().is_none());
        client.close().await;
    })
    .await;
}

/// Issue #936 (b): with the opt-in `established_reattach_limit` and a broker that never answers
/// a re-subscribe, the expiry terminalizes the consumer and the PARKED `receive()` resolves the
/// typed failure instead of waiting forever; nothing re-subscribes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unanswered_resubscribe_terminalizes_a_parked_receive_under_the_reattach_limit() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(Some(ASSIGNED_URL.to_owned()));
            s.unanswered_resubscribes.store(1_000, Ordering::SeqCst);
        });
        let client = connect_deadline(&script, Some(0)).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/resubscribe-limit-936-moonpool",
        )
        .await;
        match tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang: the expiry terminalized the consumer")
        {
            Err(ClientError::Terminated(failure)) => {
                assert_eq!(failure.kind, TerminalFailureKind::ReattachLimitExceeded);
                assert_eq!(failure.code, -1);
                assert_eq!(failure.message, "consumer subscribe timeout");
            }
            other => panic!("expected a typed ReattachLimitExceeded, got {other:?}"),
        }
        assert!(consumer.is_terminal());
        assert!(matches!(consumer.state(), HandleState::Terminated(_)));
        assert_eq!(
            script.subscribes.load(Ordering::SeqCst),
            2,
            "no re-subscribe follows a terminalized consumer"
        );
        client.close().await;
    })
    .await;
}

/// Issue #936 (d): the broker finally answers the expired re-subscribe, just ahead of the answer
/// to the retry that replaced it. The late reply finds no pending request and is ignored; the
/// consumer attaches once, on the retry, and releases exactly one initial flow after each of its
/// two attachments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_reply_to_an_expired_resubscribe_is_ignored() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(Some(ASSIGNED_URL.to_owned()));
            s.unanswered_resubscribes.store(1, Ordering::SeqCst);
            s.answer_unanswered_late.store(true, Ordering::SeqCst);
        });
        let client = connect_deadline(&script, None).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/resubscribe-late-936-moonpool",
        )
        .await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang")
            .expect("a message after the retried subscribe");
        assert_eq!(&message.payload[..], b"after-recovery");
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 3);
        assert_eq!(
            script.flows.load(Ordering::SeqCst),
            2,
            "one initial flow per attachment: the late reply released none"
        );
        assert_eq!(consumer.state(), HandleState::Ready);
        assert!(consumer.terminal_failure().is_none());
        client.close().await;
    })
    .await;
}

/// Issue #936 (d), the window ADR-0158 owns: the broker answers the expired re-subscribe
/// `CommandSuccess` while the retry leg is still BACKING OFF — the reply goes out just ahead of
/// the leg's lookup response — so nothing is pending for it. It must not release a second
/// initial flow nor arm a second leg: the consumer attaches once, on the leg's own re-issue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_success_during_the_backoff_of_an_expired_resubscribe_is_ignored() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(Some(ASSIGNED_URL.to_owned()));
            s.unanswered_resubscribes.store(1, Ordering::SeqCst);
            *s.late_during_backoff.lock() = Some(None);
        });
        let client = connect_deadline(&script, None).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/resubscribe-backoff-ok-936-moonpool",
        )
        .await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang")
            .expect("a message after the retried subscribe");
        assert_eq!(&message.payload[..], b"after-recovery");
        assert_eq!(script.subscribes.load(Ordering::SeqCst), 3);
        assert_eq!(
            script.lookups.load(Ordering::SeqCst),
            2,
            "the initial lookup and exactly one leg's"
        );
        assert_eq!(
            script.flows.load(Ordering::SeqCst),
            2,
            "one initial flow per attachment: the late Success released none"
        );
        assert_eq!(consumer.state(), HandleState::Ready);
        assert!(consumer.terminal_failure().is_none());
        client.close().await;
    })
    .await;
}

/// Issue #936 (d): the same window with a late `CommandError`. A retryable error for a request
/// nobody is waiting on any more must not be counted as one more failure: no second leg, no
/// second attempt, no second lookup.
///
/// A behavioural guard, not the witness: a superfluous second leg is dropped by
/// `retry_request_topic`'s own currency check before it reaches a lookup, so this test stays
/// green with the proto-level refusal of the late error removed (checked on both runtimes) and
/// cannot be what catches that regression. The witness is the `magnetar-proto` test
/// `late_error_during_the_backoff_of_an_expired_consumer_subscribe_arms_no_second_leg`, which
/// goes red with that refusal removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_error_during_the_backoff_of_an_expired_resubscribe_is_ignored() {
    local(async {
        let script = script_with(|s| {
            *s.close_consumer.lock() = Some(Some(ASSIGNED_URL.to_owned()));
            s.unanswered_resubscribes.store(1, Ordering::SeqCst);
            *s.late_during_backoff.lock() = Some(Some(pb::ServerError::ServiceNotReady));
        });
        let client = connect_deadline(&script, None).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/resubscribe-backoff-err-936-moonpool",
        )
        .await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not hang")
            .expect("a message after the retried subscribe");
        assert_eq!(&message.payload[..], b"after-recovery");
        assert_eq!(
            script.subscribes.load(Ordering::SeqCst),
            3,
            "no second re-issue: the late error armed no second leg"
        );
        assert_eq!(script.lookups.load(Ordering::SeqCst), 2);
        assert_eq!(script.flows.load(Ordering::SeqCst), 2);
        assert_eq!(consumer.state(), HandleState::Ready);
        assert!(consumer.terminal_failure().is_none());
        client.close().await;
    })
    .await;
}

/// Port the in-sim broker binds to.
const SIM_BROKER_PORT: u16 = 6650;

/// Long-unload rejections: about three and a half virtual minutes under the default policy.
const SIM_REJECTIONS: usize = 25;

/// One in-sim broker session over the simulated network, answering through the same
/// [`answer`] script as the loopback tests, stamped with the simulation clock.
async fn run_sim_conn<S, T>(mut stream: S, script: Arc<Script>, time: T)
where
    S: futures::io::AsyncRead + futures::io::AsyncWrite + Unpin,
    T: moonpool_core::TimeProvider,
{
    use futures::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut read_buf = BytesMut::with_capacity(8 * 1024);
    let mut out = BytesMut::with_capacity(8 * 1024);
    let mut session = Session::default();
    let mut chunk = vec![0_u8; 8 * 1024];
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(f) => f,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return,
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            answer(&frame, &mut out, &script, &mut session, time.now());
        }
        if !out.is_empty() {
            if stream.write_all(&out).await.is_err() || stream.flush().await.is_err() {
                return;
            }
            out.clear();
        }
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => read_buf.extend_from_slice(&chunk[..n]),
        }
    }
}

/// In-sim broker workload: closes the producer after its first receipt and rejects the
/// next [`SIM_REJECTIONS`] re-attaches with `ServiceNotReady`.
struct LongUnloadBroker {
    script: Arc<Script>,
    listener: Option<moonpool_sim::network::sim::SimTcpListener>,
}

#[async_trait::async_trait]
impl moonpool_sim::Workload for LongUnloadBroker {
    fn name(&self) -> &str {
        "broker"
    }

    async fn setup(
        &mut self,
        ctx: &moonpool_sim::SimContext,
    ) -> moonpool_sim::SimulationResult<()> {
        use moonpool_core::NetworkProvider as _;
        // A fresh script per iteration: the workload object is reused across seeds.
        self.script = script_with(|s| {
            *s.close_producer.lock() = Some(None);
            *s.producer_rejects.lock() = rejects(pb::ServerError::ServiceNotReady, SIM_REJECTIONS);
        });
        let bind_addr = format!("{}:{SIM_BROKER_PORT}", ctx.my_ip());
        self.listener = Some(ctx.network().bind(&bind_addr).await.map_err(|e| {
            moonpool_sim::SimulationError::InvalidState(format!("broker bind: {e}"))
        })?);
        Ok(())
    }

    async fn run(&mut self, ctx: &moonpool_sim::SimContext) -> moonpool_sim::SimulationResult<()> {
        use moonpool_core::{Providers as _, TaskProvider as _, TcpListenerTrait as _};
        let listener = self.listener.take().ok_or_else(|| {
            moonpool_sim::SimulationError::InvalidState("broker listener missing".to_owned())
        })?;
        let shutdown = ctx.shutdown().clone();
        let task = ctx.providers().task().clone();
        loop {
            moonpool_sim::select! {
                () = shutdown.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    let Ok((stream, _peer)) = accepted else { return Ok(()) };
                    let script = self.script.clone();
                    let time = ctx.providers().time().clone();
                    let _session = task.spawn_task("long-unload-broker-session", async move {
                        run_sim_conn(stream, script, time).await;
                    });
                }
            }
        }
    }
}

/// What one simulated run observed.
#[derive(Default)]
struct LongUnloadOutcome {
    recovered: usize,
    max_gap: Duration,
    span: Duration,
    reattaches: usize,
}

/// In-sim client workload: open, publish, ride out the unload, publish again.
struct LongUnloadClient {
    outcome: Arc<Mutex<LongUnloadOutcome>>,
}

#[async_trait::async_trait]
impl moonpool_sim::Workload for LongUnloadClient {
    fn name(&self) -> &str {
        "client"
    }

    async fn run(&mut self, ctx: &moonpool_sim::SimContext) -> moonpool_sim::SimulationResult<()> {
        let broker_ip = ctx.peer("broker").ok_or_else(|| {
            moonpool_sim::SimulationError::InvalidState("broker peer missing".to_owned())
        })?;
        let addr = format!("{broker_ip}:{SIM_BROKER_PORT}");
        let engine = MoonpoolEngine::new(ctx.providers().clone());
        let client = Client::connect_plain(&engine, &addr, ConnectionConfig::default())
            .await
            .map_err(|err| {
                moonpool_sim::SimulationError::InvalidState(format!("connect: {err}"))
            })?;
        let producer = client
            .open_producer(CreateProducerRequest {
                topic: "persistent://public/default/long-unload-935-moonpool".to_owned(),
                send_timeout: None,
                ..Default::default()
            })
            .await
            .map_err(|err| moonpool_sim::SimulationError::InvalidState(format!("open: {err}")))?;
        producer
            .send(outgoing(b"first"))
            .await
            .map_err(|err| moonpool_sim::SimulationError::InvalidState(format!("first: {err}")))?;
        producer
            .send(outgoing(b"after-long-unload"))
            .await
            .map_err(|err| {
                moonpool_sim::SimulationError::InvalidState(format!("after unload: {err}"))
            })?;
        let recovered = producer.state() == HandleState::Ready;
        self.outcome.lock().recovered += usize::from(recovered);
        client.close().await;
        Ok(())
    }
}

/// The moonpool twin of `established_reattach_survives_a_long_unload_with_paused_time`:
/// a long bundle unload under the DEFAULT policy, on the deterministic simulator's virtual
/// clock. Every run recovers, and every re-attach gap stays within twice `max_backoff` plus a
/// second of slack for the simulated network, the same bound as the tokio twin.
#[test]
fn established_reattach_survives_a_long_unload_under_virtual_time() {
    let outcome = Arc::new(Mutex::new(LongUnloadOutcome::default()));
    let broker = LongUnloadBroker {
        script: Arc::new(Script::default()),
        listener: None,
    };
    let report = moonpool_sim::SimulationBuilder::new()
        .workload(BrokerTap {
            inner: broker,
            outcome: outcome.clone(),
        })
        .workload(LongUnloadClient {
            outcome: outcome.clone(),
        })
        .set_debug_seeds(vec![1, 2])
        .set_iterations(2)
        .run()
        .expect("valid simulation configuration");
    assert_eq!(
        report.failed_runs, 0,
        "every simulated run recovers: {report:?}"
    );
    let outcome = outcome.lock();
    assert_eq!(outcome.recovered, 2, "both runs end Ready: {report:?}");
    assert_eq!(outcome.reattaches, 2 * (SIM_REJECTIONS + 1));
    let max_gap = OperationRetryConfig::default().max_backoff * 2 + Duration::from_secs(1);
    assert!(
        outcome.max_gap <= max_gap,
        "re-attach gap {:?} too long",
        outcome.max_gap
    );
    assert!(
        outcome.span >= Duration::from_mins(1),
        "the unload spanned virtual minutes"
    );
}

/// Wraps the broker so the test can read its script after each run.
struct BrokerTap {
    inner: LongUnloadBroker,
    outcome: Arc<Mutex<LongUnloadOutcome>>,
}

#[async_trait::async_trait]
impl moonpool_sim::Workload for BrokerTap {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn setup(
        &mut self,
        ctx: &moonpool_sim::SimContext,
    ) -> moonpool_sim::SimulationResult<()> {
        self.inner.setup(ctx).await
    }

    async fn run(&mut self, ctx: &moonpool_sim::SimContext) -> moonpool_sim::SimulationResult<()> {
        let result = self.inner.run(ctx).await;
        let times = self.inner.script.reattach_times.lock().clone();
        let mut outcome = self.outcome.lock();
        outcome.reattaches += times.len();
        for pair in times.windows(2) {
            outcome.max_gap = outcome.max_gap.max(pair[1].saturating_sub(pair[0]));
        }
        if let (Some(first), Some(last)) = (times.first(), times.last()) {
            outcome.span = outcome.span.max(last.saturating_sub(*first));
        }
        result
    }
}

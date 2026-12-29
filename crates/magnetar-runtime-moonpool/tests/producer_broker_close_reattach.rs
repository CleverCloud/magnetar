// SPDX-License-Identifier: Apache-2.0

//! Issue #451 — a broker `CommandCloseProducer` on a connection that STAYS UP
//! must re-attach the producer in place — moonpool engine twin of
//! `crates/magnetar-runtime-tokio/tests/producer_broker_close_reattach.rs`
//! (ADR-0024 cross-runtime test parity, 1:1 test names).
//!
//! `pulsar-admin topics unload` of one partition makes the owning broker write
//! `CommandCloseProducer` and detach the producer id while the TCP connection
//! keeps serving. No `Connection::reset` ever runs, so `rebuild_producers` never
//! fires; before ADR-0106 the slot stayed at `broker_ready = false` for the life
//! of the connection and every `send()` routed to it resolved
//! `code=-1 "send timeout"` until the process restarted.
//!
//! The recovery lives entirely in the sans-io `magnetar_proto::Connection`, so
//! this twin also gives the ADR-0024 `check-sim-coverage` gate its reach into
//! the new `conn.rs` lines (only the moonpool and differential binaries are
//! measured).

#![forbid(unsafe_code)]
#![allow(clippy::expect_used)]
#![allow(clippy::too_many_lines)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    ConnectionConfig, ConnectionEvent, CreateProducerRequest, FrameError, OperationRetryConfig,
    RequestId, decode_one, encode_command, pb,
};
use magnetar_runtime_moonpool::{Client, ClientError, ConnectionShared, MoonpoolEngine};
use moonpool_core::TokioProviders;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

mod common;
use common::HANG_GUARD;

/// What the mock broker observed, shared with the test body.
#[derive(Default)]
struct BrokerLog {
    /// `epoch` of every `CommandProducer` received, in wire order.
    producer_opens: Mutex<Vec<Option<u64>>>,
    /// `topic_epoch` of every `CommandProducer` received, in wire order.
    topic_epochs: Mutex<Vec<Option<u64>>>,
    /// How many TCP connections the broker accepted (a reconnect would be 2).
    accepts: AtomicUsize,
}

/// Per-connection broker behaviour knobs.
#[derive(Clone, Copy)]
struct BrokerBehaviour {
    /// Answer the FIRST re-attach (`epoch >= 1`) with `ServiceNotReady`.
    reject_first_reattach: bool,
    /// Another exclusive producer takes the topic, and leaves, before the re-attach: the
    /// topic epoch moves on.
    successor_owned_the_topic: bool,
}

/// Mutable per-connection broker state.
struct BrokerSession {
    /// Producer ids the broker currently considers attached.
    live_producers: std::collections::HashSet<u64>,
    /// Whether the one-shot close after the first receipt already fired.
    closed_once: bool,
    /// Whether the one-shot re-attach rejection already fired.
    rejected_once: bool,
    /// Epoch of the topic, which moves on with each new exclusive producer.
    topic_epoch: u64,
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

fn emit_connected(out: &mut BytesMut) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Connected as i32,
        connected: Some(pb::CommandConnected {
            server_version: "magnetar-producer-broker-close".to_owned(),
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

fn emit_producer_success(out: &mut BytesMut, request_id: u64, topic_epoch: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::ProducerSuccess as i32,
        producer_success: Some(pb::CommandProducerSuccess {
            request_id,
            producer_name: "producer-broker-close".to_owned(),
            last_sequence_id: Some(-1),
            schema_version: None,
            topic_epoch: Some(topic_epoch),
            producer_ready: Some(true),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_error(out: &mut BytesMut, request_id: u64, error: pb::ServerError, message: &str) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Error as i32,
        error: Some(pb::CommandError {
            request_id,
            error: error as i32,
            message: message.to_owned(),
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

fn emit_send_receipt(out: &mut BytesMut, producer_id: u64, sequence_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::SendReceipt as i32,
        send_receipt: Some(pb::CommandSendReceipt {
            producer_id,
            sequence_id,
            message_id: Some(pb::MessageIdData {
                ledger_id: 5,
                entry_id: sequence_id,
                ..Default::default()
            }),
            highest_sequence_id: None,
        }),
        ..Default::default()
    };
    let _ = encode_command(out, &cmd);
}

/// The broker-initiated close of an ATTACHED producer on a live socket — what
/// `ServerCnx.closeProducer` writes after `safelyRemoveProducer`.
fn emit_close_producer(out: &mut BytesMut, producer_id: u64) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::CloseProducer as i32,
        close_producer: Some(pb::CommandCloseProducer {
            producer_id,
            request_id: 0,
            assigned_broker_service_url: None,
            assigned_broker_service_url_tls: None,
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

fn answer_frame(
    frame: &magnetar_proto::Frame,
    out: &mut BytesMut,
    log: &BrokerLog,
    behaviour: BrokerBehaviour,
    session: &mut BrokerSession,
) {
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
                log.producer_opens.lock().push(p.epoch);
                log.topic_epochs.lock().push(p.topic_epoch);
                let is_reattach = p.epoch.is_some_and(|e| e >= 1);
                if behaviour.reject_first_reattach && is_reattach && !session.rejected_once {
                    // The bundle is still reloading: exactly what a real broker
                    // answers a `CommandProducer` arriving mid-unload.
                    session.rejected_once = true;
                    emit_error(
                        out,
                        p.request_id,
                        pb::ServerError::ServiceNotReady,
                        "namespace bundle is being unloaded",
                    );
                } else if p
                    .topic_epoch
                    .is_some_and(|epoch| epoch < session.topic_epoch)
                {
                    // `AbstractTopic.handleTopicEpochForExclusiveProducer`: a producer that
                    // sends no epoch would be taken for a new one, and accepted.
                    emit_error(
                        out,
                        p.request_id,
                        pb::ServerError::ProducerFenced,
                        "Topic epoch has already moved",
                    );
                } else {
                    session.live_producers.insert(p.producer_id);
                    emit_producer_success(out, p.request_id, session.topic_epoch);
                }
            }
        }
        pb::base_command::Type::Send => {
            if let Some(s) = &frame.command.send {
                if !session.live_producers.contains(&s.producer_id) {
                    // Pulsar's `recentlyClosedProducers` path: a send for a
                    // just-closed producer id is silently dropped.
                    return;
                }
                emit_send_receipt(out, s.producer_id, s.sequence_id);
                if !session.closed_once {
                    // The bundle is unloaded: detach the producer id and tell
                    // the client, on the SAME live connection.
                    session.closed_once = true;
                    session.live_producers.remove(&s.producer_id);
                    if behaviour.successor_owned_the_topic {
                        session.topic_epoch += 1;
                    }
                    emit_close_producer(out, s.producer_id);
                }
            }
        }
        pb::base_command::Type::CloseProducer => {
            if let Some(c) = &frame.command.close_producer {
                session.live_producers.remove(&c.producer_id);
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

async fn run_broker_conn(
    stream: &mut tokio::net::TcpStream,
    log: &BrokerLog,
    behaviour: BrokerBehaviour,
) {
    let mut read_buf = BytesMut::with_capacity(8 * 1024);
    let mut out = BytesMut::with_capacity(8 * 1024);
    let mut session = BrokerSession {
        live_producers: std::collections::HashSet::new(),
        closed_once: false,
        rejected_once: false,
        topic_epoch: 3,
    };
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
            answer_frame(&frame, &mut out, log, behaviour, &mut session);
        }
        if !out.is_empty() {
            if stream.write_all(&out).await.is_err() {
                return;
            }
            if stream.flush().await.is_err() {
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

/// Bind a broker and return its `host:port` (the moonpool engine's
/// `connect_plain` takes a bare address, not a `pulsar://` URL).
async fn spawn_broker(behaviour: BrokerBehaviour) -> (String, Arc<BrokerLog>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("broker bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    let log = Arc::new(BrokerLog::default());
    let log_task = log.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            log_task.accepts.fetch_add(1, Ordering::SeqCst);
            let log_conn = log_task.clone();
            tokio::spawn(async move {
                run_broker_conn(&mut stream, &log_conn, behaviour).await;
            });
        }
    });
    (addr, log)
}

/// REPRODUCTION (issue #451): the broker closes an attached producer on a
/// connection that stays up. The next `send()` can only succeed if the client
/// re-attaches the producer in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_recovers_after_same_broker_close_producer_without_reconnect() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let (addr, log) = spawn_broker(BrokerBehaviour {
                reject_first_reattach: false,
                successor_owned_the_topic: false,
            })
            .await;
            let engine = MoonpoolEngine::new(TokioProviders::new());
            let client = tokio::time::timeout(
                HANG_GUARD,
                Client::connect_plain(&engine, &addr, ConnectionConfig::default()),
            )
            .await
            .expect("connect did not time out")
            .expect("connect ok");
            let producer = tokio::time::timeout(
                HANG_GUARD,
                client.open_producer(CreateProducerRequest {
                    topic: "persistent://public/default/reattach-451-moonpool".to_owned(),
                    send_timeout: Some(Duration::from_secs(2)),
                    ..Default::default()
                }),
            )
            .await
            .expect("open_producer did not time out")
            .expect("open_producer ok");

            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");

            // The broker has now closed the producer on the live socket. This
            // send is the one that used to fail `code=-1 "send timeout"` forever.
            tokio::time::timeout(
                Duration::from_secs(10),
                producer.send(outgoing(b"after-close")),
            )
            .await
            .expect(
                "send WEDGED after a broker CommandCloseProducer on a live connection: the \
                 producer was never re-attached (issue #451)",
            )
            .expect("post-close send must resolve Ok after the in-place re-attach");

            assert_eq!(
                *log.producer_opens.lock(),
                vec![None, Some(1)],
                "the broker must see the initial open (no epoch) plus exactly one in-place \
                 re-attach at epoch 1"
            );
            assert_eq!(
                log.accepts.load(Ordering::SeqCst),
                1,
                "the re-attach happens on the SAME connection — no reconnect"
            );
            assert!(
                producer.last_disconnected_timestamp().is_none(),
                "a broker producer close is not a transport disconnect"
            );
            assert_eq!(
                producer.stats().total_send_failed,
                0,
                "no send may be failed by the re-attach"
            );
            client.close().await;
        })
        .await;
}

/// #451 primary real-world path: the broker fences the topic before writing the
/// close, so the immediate re-issue is answered `ServiceNotReady`. Recovery must
/// ride the ADR-0080 operation-retry leg (backoff + lookup + re-issue) and still
/// land on the same connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_recovers_when_first_reattach_is_rejected_service_not_ready() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let (addr, log) = spawn_broker(BrokerBehaviour {
                reject_first_reattach: true,
                successor_owned_the_topic: false,
            })
            .await;
            let engine = MoonpoolEngine::new(TokioProviders::new());
            let client = tokio::time::timeout(
                HANG_GUARD,
                Client::connect_plain(&engine, &addr, ConnectionConfig::default()),
            )
            .await
            .expect("connect did not time out")
            .expect("connect ok")
            .with_operation_retry(OperationRetryConfig {
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(1),
                max_retries: Some(3),
            });
            let producer = tokio::time::timeout(
                HANG_GUARD,
                client.open_producer(CreateProducerRequest {
                    topic: "persistent://public/default/reattach-451-moonpool-retry".to_owned(),
                    send_timeout: Some(Duration::from_secs(10)),
                    ..Default::default()
                }),
            )
            .await
            .expect("open_producer did not time out")
            .expect("open_producer ok");
            assert!(producer.is_ready(), "initial broker attachment is ready");

            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");

            // #463: a broker-close leaves this child not ready while the
            // connection remains live. Observe the transition before the
            // operation-retry leg reopens the attachment.
            tokio::time::timeout(HANG_GUARD, async {
                while producer.is_ready() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("broker-close readiness transition was not observed");
            assert!(producer.is_connected(), "the TCP connection remains up");

            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"after-close")))
                .await
                .expect(
                    "send WEDGED: the ServiceNotReady-rejected re-attach never rode the \
                     operation-retry leg (issue #451)",
                )
                .expect("post-close send must resolve Ok once the retried re-attach is acked");
            assert!(
                producer.is_ready(),
                "successful re-attach restores readiness"
            );

            assert_eq!(
                *log.producer_opens.lock(),
                vec![None, Some(1), Some(2)],
                "initial open, the rejected re-attach at epoch 1, then the retry leg's \
                 re-issue at epoch 2"
            );
            assert_eq!(
                log.accepts.load(Ordering::SeqCst),
                1,
                "the retry leg re-issues on the SAME connection — no reconnect"
            );
            assert!(
                producer.last_disconnected_timestamp().is_none(),
                "a rejected re-attach is not a transport disconnect"
            );
            client.close().await;
        })
        .await;
}

/// ADR-0168: another exclusive producer owned the topic between the close and the re-attach.
/// The re-attach sends back the epoch the broker gave this producer, so the broker fences it:
/// the next send fails for good instead of being written behind the successor's back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_exclusive_producer_is_fenced_on_reattach() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let (addr, log) = spawn_broker(BrokerBehaviour {
                reject_first_reattach: false,
                successor_owned_the_topic: true,
            })
            .await;
            let engine = MoonpoolEngine::new(TokioProviders::new());
            let client = tokio::time::timeout(
                HANG_GUARD,
                Client::connect_plain(&engine, &addr, ConnectionConfig::default()),
            )
            .await
            .expect("connect did not time out")
            .expect("connect ok");
            let producer = tokio::time::timeout(
                HANG_GUARD,
                client.open_producer(CreateProducerRequest {
                    topic: "persistent://public/default/stale-exclusive-moonpool".to_owned(),
                    access_mode: pb::ProducerAccessMode::ExclusiveWithFencing,
                    send_timeout: Some(Duration::from_secs(10)),
                    ..Default::default()
                }),
            )
            .await
            .expect("open_producer did not time out")
            .expect("open_producer ok");
            tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"first")))
                .await
                .expect("first send did not time out")
                .expect("first send ok");

            let late = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"late")))
                .await
                .expect("the late send must resolve");
            assert!(
                matches!(&late, Err(ClientError::Terminated(failure)) if failure.is_fenced()),
                "a producer whose topic had another owner must be fenced, got {late:?}"
            );
            assert_eq!(
                *log.topic_epochs.lock(),
                vec![None, Some(3)],
                "the re-attach sends back the epoch of the first attachment"
            );
            client.close().await;
        })
        .await;
}

/// #451 refusal branch: a close landing while the producer's FIRST open is
/// still in flight must leave that open's parked waiter in charge — no second
/// `CommandProducer` (which would leave one of the two replies unmatched) and
/// the `ProducerClosedByBroker` event still surfaces for the waiter to read.
///
/// Driven directly over the locked `Connection` (the `ack_orphan_close.rs`
/// idiom): the branch is about frames and events, not about I/O.
#[test]
fn close_during_in_flight_open_still_fails_the_open() {
    let t0 = std::time::Instant::now();
    let shared = ConnectionShared::new(ConnectionConfig::default());
    let mut conn = shared.inner.lock();
    conn.begin_handshake().expect("handshake");
    let mut connected = BytesMut::new();
    emit_connected(&mut connected);
    conn.handle_bytes(t0, &connected).expect("connected");
    while conn.poll_event().is_some() {}

    let open_rid = conn.peek_next_request_id_for_test();
    let handle = conn.create_producer(CreateProducerRequest {
        topic: "persistent://public/default/reattach-451-moonpool-in-flight".to_owned(),
        ..Default::default()
    });
    let _ = conn.poll_transmit();

    let mut close = BytesMut::new();
    emit_close_producer(&mut close, handle.0);
    conn.handle_bytes(t0, &close)
        .expect("handle close mid-open");

    let mut out = conn.poll_transmit();
    let mut reopens = 0_usize;
    while !out.is_empty() {
        let frame = decode_one(&mut out).expect("decode outbound");
        if frame.command.r#type == pb::base_command::Type::Producer as i32 {
            reopens += 1;
        }
    }
    assert_eq!(
        reopens, 0,
        "the open already in flight owns the next ProducerSuccess: no second CommandProducer"
    );

    let mut saw_close_event = false;
    while let Some(ev) = conn.poll_event() {
        if let ConnectionEvent::ProducerClosedByBroker { handle: h, .. } = ev {
            if h == handle {
                saw_close_event = true;
            }
        }
    }
    assert!(
        saw_close_event,
        "while an open is in flight its parked waiter owns the outcome, so the event must \
         still surface"
    );
    assert!(
        conn.producer_open_retry_is_current(handle, RequestId(open_rid)),
        "the in-flight open keeps owning the active generation"
    );
}

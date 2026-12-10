// SPDX-License-Identifier: Apache-2.0

//! Issue #942 / ADR-0159 — moonpool engine: a connection built with the default
//! `ConnectionConfig` queues no observational event, so nothing it receives
//! or acknowledges is retained behind the application's back.
//!
//! Until ADR-0159 every delivered message was cloned into `Connection::events`
//! as a `ConnectionEvent::Message`, and every receipt and ACK response queued
//! an event too. The driver loop never drains those variants, so under the
//! #415 cap the first `EVENT_QUEUE_OBSERVATIONAL_CAP` of them stayed queued
//! until the next reconnect — each `Message` pinning its payload and the 64 KiB
//! read block that payload is a zero-copy slice of.
//!
//! Both tests run the engine's real driver loop (socket read →
//! `handle_bytes_owned`) against a mock broker, push past the cap, and then
//! require the connection to hold no observational event and to have dropped
//! none.
//!
//! Each test pairs with a same-named test in
//! `crates/magnetar-runtime-tokio/tests/observational_event_retention.rs`
//! so `check-runtime-test-parity` stays 1:1 (ADR-0024). Layer (c) of the
//! four-layer test policy.

#![forbid(unsafe_code)]
#![allow(clippy::too_many_lines)] // the mock broker answers every verb in one match

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{Bytes, BytesMut};
use magnetar_proto::conn::EVENT_QUEUE_OBSERVATIONAL_CAP;
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    Connection, ConnectionConfig, ConnectionEvent, CreateProducerRequest, FrameError,
    SubscribeRequest, decode_one, encode_command, encode_payload, pb,
};
use magnetar_runtime_moonpool::{Client, MoonpoolEngine};
use moonpool_core::TokioProviders;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Past the cap with room to spare: before ADR-0159 the queue would hold the
/// cap's worth of events and have dropped the rest.
const TOTAL: u64 = EVENT_QUEUE_OBSERVATIONAL_CAP as u64 + 100;

/// Payload of every dispatched message — big enough that a retained clone is
/// not free.
const PAYLOAD: &[u8] = &[0x42; 1024];

/// Mock broker answering `CONNECT`, `PING`, `LOOKUP`, `SUBSCRIBE`, `PRODUCER`,
/// `SEND`, `ACK` and the closes, and dispatching up to [`TOTAL`] messages as
/// the consumer grants `FLOW` permits.
async fn spawn_dispatching_broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("broker bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                run_broker_conn(&mut stream).await;
            });
        }
    });
    addr.to_string()
}

async fn run_broker_conn(stream: &mut tokio::net::TcpStream) {
    let dispatched = Arc::new(AtomicU64::new(0));
    let mut read_buf = BytesMut::with_capacity(8 * 1024);
    let mut out_buf = BytesMut::with_capacity(64 * 1024);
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
            answer_frame(&frame, &dispatched, &mut out_buf);
        }
        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                return;
            }
            if stream.flush().await.is_err() {
                return;
            }
            out_buf.clear();
        }
        match stream.read_buf(&mut read_buf).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

fn success(request_id: u64, out: &mut BytesMut) {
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

fn dispatch(consumer_id: u64, entry_id: u64, out: &mut BytesMut) {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::Message as i32,
        message: Some(pb::CommandMessage {
            consumer_id,
            message_id: pb::MessageIdData {
                ledger_id: 1,
                entry_id,
                partition: None,
                batch_index: None,
                ack_set: vec![],
                batch_size: None,
                first_chunk_message_id: None,
            },
            redelivery_count: Some(0),
            ack_set: vec![],
            consumer_epoch: None,
        }),
        ..Default::default()
    };
    let metadata = pb::MessageMetadata {
        producer_name: "observational-retention".to_owned(),
        sequence_id: entry_id,
        publish_time: 0,
        ..Default::default()
    };
    let _ = encode_payload(out, &cmd, &metadata, PAYLOAD);
}

fn answer_frame(frame: &magnetar_proto::Frame, dispatched: &AtomicU64, out: &mut BytesMut) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    let command = &frame.command;
    match kind {
        pb::base_command::Type::Connect => {
            let cmd = pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-observational-retention".to_owned(),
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
        pb::base_command::Type::Lookup => {
            if let Some(l) = &command.lookup_topic {
                let cmd = pb::BaseCommand {
                    r#type: pb::base_command::Type::LookupResponse as i32,
                    lookup_topic_response: Some(pb::CommandLookupTopicResponse {
                        broker_service_url: None,
                        broker_service_url_tls: None,
                        response: Some(
                            pb::command_lookup_topic_response::LookupType::Connect as i32,
                        ),
                        request_id: l.request_id,
                        authoritative: Some(true),
                        error: None,
                        message: None,
                        proxy_through_service_url: Some(false),
                    }),
                    ..Default::default()
                };
                let _ = encode_command(out, &cmd);
            }
        }
        pb::base_command::Type::Subscribe => {
            if let Some(s) = &command.subscribe {
                success(s.request_id, out);
            }
        }
        pb::base_command::Type::Flow => {
            if let Some(flow) = &command.flow {
                for _ in 0..flow.message_permits {
                    let entry = dispatched.fetch_add(1, Ordering::SeqCst);
                    if entry >= TOTAL {
                        break;
                    }
                    dispatch(flow.consumer_id, entry, out);
                }
            }
        }
        pb::base_command::Type::Ack => {
            if let Some(ack) = &command.ack {
                let cmd = pb::BaseCommand {
                    r#type: pb::base_command::Type::AckResponse as i32,
                    ack_response: Some(pb::CommandAckResponse {
                        consumer_id: ack.consumer_id,
                        request_id: ack.request_id,
                        error: None,
                        message: None,
                        txnid_least_bits: None,
                        txnid_most_bits: None,
                    }),
                    ..Default::default()
                };
                let _ = encode_command(out, &cmd);
            }
        }
        pb::base_command::Type::Producer => {
            if let Some(p) = &command.producer {
                let cmd = pb::BaseCommand {
                    r#type: pb::base_command::Type::ProducerSuccess as i32,
                    producer_success: Some(pb::CommandProducerSuccess {
                        request_id: p.request_id,
                        producer_name: "observational-retention".to_owned(),
                        last_sequence_id: Some(-1),
                        schema_version: None,
                        topic_epoch: Some(0),
                        producer_ready: Some(true),
                    }),
                    ..Default::default()
                };
                let _ = encode_command(out, &cmd);
            }
        }
        pb::base_command::Type::Send => {
            if let Some(send) = &command.send {
                let cmd = pb::BaseCommand {
                    r#type: pb::base_command::Type::SendReceipt as i32,
                    send_receipt: Some(pb::CommandSendReceipt {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        message_id: Some(pb::MessageIdData {
                            ledger_id: 2,
                            entry_id: send.sequence_id,
                            partition: None,
                            batch_index: None,
                            ack_set: vec![],
                            batch_size: None,
                            first_chunk_message_id: None,
                        }),
                        highest_sequence_id: None,
                    }),
                    ..Default::default()
                };
                let _ = encode_command(out, &cmd);
            }
        }
        pb::base_command::Type::CloseConsumer => {
            if let Some(c) = &command.close_consumer {
                success(c.request_id, out);
            }
        }
        pb::base_command::Type::CloseProducer => {
            if let Some(c) = &command.close_producer {
                success(c.request_id, out);
            }
        }
        _ => {}
    }
}

/// Drain every queued event and count the observational ones.
fn queued_observational_events(conn: &mut Connection) -> usize {
    let mut observational = 0;
    while let Some(event) = conn.poll_event() {
        if matches!(
            event,
            ConnectionEvent::Message { .. }
                | ConnectionEvent::MessageReceivedFromShadow { .. }
                | ConnectionEvent::SendReceipt { .. }
                | ConnectionEvent::SendError { .. }
                | ConnectionEvent::AckResponse { .. }
                | ConnectionEvent::PartitionedMetadataResponse { .. }
                | ConnectionEvent::LookupResponse {
                    result: magnetar_proto::LookupOutcome::Connect { .. }
                        | magnetar_proto::LookupOutcome::Failed { .. },
                    ..
                }
        ) {
            observational += 1;
        }
    }
    observational
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_past_the_cap_retains_no_observational_events() {
    let local = tokio::task::LocalSet::new();
    local.run_until(consumer_past_the_cap()).await;
}

async fn consumer_past_the_cap() {
    let host_port = spawn_dispatching_broker().await;
    let engine = MoonpoolEngine::new(TokioProviders::new());
    let client = Client::connect_plain(&engine, &host_port, ConnectionConfig::default())
        .await
        .expect("connect");
    let consumer = client
        .subscribe(SubscribeRequest {
            topic: "persistent://public/default/observational-retention".to_owned(),
            subscription: "observational-retention".to_owned(),
            ..Default::default()
        })
        .await
        .expect("subscribe");

    for entry in 0..TOTAL {
        let message = consumer.receive().await.expect("receive");
        assert_eq!(message.message_id.entry_id, entry, "delivered in order");
        assert_eq!(message.payload.as_ref(), PAYLOAD);
        consumer.ack(message.message_id).await.expect("ack");
    }

    {
        let mut conn = client.shared().inner.lock();
        assert_eq!(
            conn.dropped_observational_events(),
            0,
            "no observational event is emitted, so none is dropped"
        );
        assert_eq!(
            queued_observational_events(&mut conn),
            0,
            "the connection retains no received message, ACK response or lookup event"
        );
    }
    consumer.close().await.expect("close");
    client.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_past_the_cap_retains_no_observational_events() {
    let local = tokio::task::LocalSet::new();
    local.run_until(producer_past_the_cap()).await;
}

async fn producer_past_the_cap() {
    let host_port = spawn_dispatching_broker().await;
    let engine = MoonpoolEngine::new(TokioProviders::new());
    let client = Client::connect_plain(&engine, &host_port, ConnectionConfig::default())
        .await
        .expect("connect");
    let producer = client
        .open_producer(CreateProducerRequest {
            topic: "persistent://public/default/observational-retention-producer".to_owned(),
            ..Default::default()
        })
        .await
        .expect("open producer");

    // Enqueue every send before awaiting any: each `send` stages its publish
    // synchronously, so the receipts stream back without one round-trip each.
    let sends: Vec<_> = (0..TOTAL)
        .map(|_| {
            producer.send(OutgoingMessage {
                payload: Bytes::from_static(PAYLOAD),
                metadata: pb::MessageMetadata::default(),
                uncompressed_size: PAYLOAD.len() as u32,
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            })
        })
        .collect();
    for send in sends {
        send.await.expect("send receipted");
    }

    {
        let mut conn = client.shared().inner.lock();
        assert_eq!(
            conn.dropped_observational_events(),
            0,
            "no observational event is emitted, so none is dropped"
        );
        assert_eq!(
            queued_observational_events(&mut conn),
            0,
            "the connection retains no send receipt or lookup event"
        );
    }
    producer.close().await.expect("close");
    client.close().await;
}

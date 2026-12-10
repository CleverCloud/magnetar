// SPDX-License-Identifier: Apache-2.0

//! Issue #942 / ADR-0159 — tokio ↔ moonpool differential equivalence. Layer
//! (d) of the ADR-0024 four-layer test policy.
//!
//! Each engine, built with the default `ConnectionConfig`, publishes past
//! `EVENT_QUEUE_OBSERVATIONAL_CAP` through the scripted broker, receives and
//! acknowledges every message back, and must then hold no observational
//! event and have dropped none. Both legs must also produce the same
//! user-visible `EventStream`: turning the events off changes nothing a caller
//! of the runtime API can see.
//!
//! Each leg gets its own broker so both see the same ledger positions.

use std::time::Duration;

use bytes::Bytes;
use magnetar_differential::broker::ScriptedBroker;
use magnetar_differential::{Event, EventStream};
use magnetar_proto::conn::EVENT_QUEUE_OBSERVATIONAL_CAP;
use magnetar_proto::{
    Connection, ConnectionConfig, ConnectionEvent, CreateProducerRequest, LookupOutcome,
    SubscribeRequest,
};
use magnetar_runtime_moonpool::{Client as MoonpoolClient, MoonpoolEngine};
use magnetar_runtime_tokio::Client as TokioClient;
use moonpool_core::TokioProviders;

/// Past the cap with room to spare.
const TOTAL: usize = EVENT_QUEUE_OBSERVATIONAL_CAP + 100;
const TOPIC: &str = "persistent://public/default/observational-retention";
const WAIT: Duration = Duration::from_secs(10);

fn payload(index: usize) -> Bytes {
    Bytes::from(format!("observational-retention-{index}"))
}

fn subscription() -> SubscribeRequest {
    SubscribeRequest {
        topic: TOPIC.to_owned(),
        subscription: "observational-retention".to_owned(),
        ..Default::default()
    }
}

fn producer() -> CreateProducerRequest {
    CreateProducerRequest {
        topic: TOPIC.to_owned(),
        ..Default::default()
    }
}

/// What one leg leaves behind on its connection.
#[derive(Debug, PartialEq, Eq)]
struct Retention {
    queued_observational: usize,
    dropped_observational: u64,
}

fn retention(conn: &mut Connection) -> Retention {
    let dropped_observational = conn.dropped_observational_events();
    let mut queued_observational = 0;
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
                    result: LookupOutcome::Connect { .. } | LookupOutcome::Failed { .. },
                    ..
                }
        ) {
            queued_observational += 1;
        }
    }
    Retention {
        queued_observational,
        dropped_observational,
    }
}

async fn tokio_leg() -> (EventStream, Retention) {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let client = TokioClient::connect(&broker.pulsar_url(), ConnectionConfig::default())
        .await
        .expect("tokio connect");
    let producer = client
        .open_producer(producer())
        .await
        .expect("tokio producer");
    let consumer = client
        .subscribe(subscription())
        .await
        .expect("tokio subscribe");
    let mut stream = EventStream::empty();
    // Enqueue every send before awaiting any, as the moonpool leg does.
    let sends: Vec<_> = (0..TOTAL)
        .map(|index| producer.send_bytes(payload(index)))
        .collect();
    for send in sends {
        let message_id = send.await.expect("send");
        stream.push(Event::Sent { message_id });
    }
    for _ in 0..TOTAL {
        let message = tokio::time::timeout(WAIT, consumer.receive())
            .await
            .expect("receive in time")
            .expect("receive");
        stream.push(Event::Received {
            payload: message.payload.to_vec(),
            message_id: message.message_id,
        });
        consumer.ack(message.message_id).await.expect("ack");
        stream.push(Event::Acked);
    }
    let retained = retention(&mut client.shared().inner.lock());
    consumer.close().await.expect("consumer close");
    producer.close().await.expect("producer close");
    client.close().await;
    broker.shutdown().await;
    (stream, retained)
}

async fn moonpool_leg() -> (EventStream, Retention) {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let engine = MoonpoolEngine::new(TokioProviders::new());
    let client =
        MoonpoolClient::connect_plain(&engine, &broker.host_port(), ConnectionConfig::default())
            .await
            .expect("moonpool connect");
    let producer = client
        .open_producer(producer())
        .await
        .expect("moonpool producer");
    let consumer = client
        .subscribe(subscription())
        .await
        .expect("moonpool subscribe");
    let mut stream = EventStream::empty();
    // Enqueue every send before awaiting any: each `send` stages its publish
    // synchronously, so the receipts stream back without one round-trip each.
    let sends: Vec<_> = (0..TOTAL)
        .map(|index| {
            producer.send(magnetar_proto::producer::OutgoingMessage {
                uncompressed_size: payload(index).len() as u32,
                payload: payload(index),
                metadata: magnetar_proto::pb::MessageMetadata::default(),
                num_messages: 1,
                txn_id: None,
                source_message_id: None,
            })
        })
        .collect();
    for send in sends {
        let message_id = send.await.expect("send");
        stream.push(Event::Sent { message_id });
    }
    for _ in 0..TOTAL {
        let message = tokio::time::timeout(WAIT, consumer.receive())
            .await
            .expect("receive in time")
            .expect("receive");
        stream.push(Event::Received {
            payload: message.payload.to_vec(),
            message_id: message.message_id,
        });
        consumer.ack(message.message_id).await.expect("ack");
        stream.push(Event::Acked);
    }
    let retained = retention(&mut client.shared().inner.lock());
    consumer.close().await.expect("consumer close");
    producer.close().await.expect("producer close");
    client.close().await;
    broker.shutdown().await;
    (stream, retained)
}

#[tokio::test(flavor = "current_thread")]
async fn engines_past_the_cap_retain_no_observational_events_and_stay_equivalent() {
    let (tokio_stream, tokio_retained) = tokio_leg().await;
    let (moonpool_stream, moonpool_retained) = moonpool_leg().await;

    let nothing = Retention {
        queued_observational: 0,
        dropped_observational: 0,
    };
    assert_eq!(
        tokio_retained, nothing,
        "tokio retained observational events"
    );
    assert_eq!(
        moonpool_retained, nothing,
        "moonpool retained observational events"
    );
    assert_eq!(tokio_stream.len(), 3 * TOTAL);
    assert_eq!(tokio_stream, moonpool_stream);
}

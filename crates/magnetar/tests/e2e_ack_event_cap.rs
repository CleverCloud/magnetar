// SPDX-License-Identifier: Apache-2.0

//! Exercise observational events and terminal ownership against a real broker.
//!
//! Since ADR-0159 (issue #942) a connection queues the observational events
//! (`Message`, `SendReceipt`, `AckResponse`, …) only when
//! `ConnectionConfig::emit_observational_events` is set.
//! `default_connection_retains_no_observational_events` pins that a default
//! connection retains none of them past the cap; the other tests opt in because
//! they observe those events, and pin the cap that still bounds an opted-in
//! connection.

use std::sync::Arc;
use std::time::Duration;

use magnetar::OutgoingMessage;
use magnetar::proto::pb::command_subscribe::{InitialPosition, SubType};
use magnetar::proto::{
    ConnectionConfig, ConnectionEvent, CreateProducerRequest, LookupOutcome, PendingOpKey,
    SubscribeRequest,
};
use magnetar::runtime_tokio::{Client, ConnectionShared};

mod common;

use common::pulsar::{Broker, Pulsar};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
const WAIT: Duration = Duration::from_secs(15);

async fn direct_client(running: &common::pulsar::Running) -> TestResult<Client> {
    client_with(running, true).await
}

/// `observe` sets `ConnectionConfig::emit_observational_events` (ADR-0159).
async fn client_with(running: &common::pulsar::Running, observe: bool) -> TestResult<Client> {
    let socket =
        tokio::net::TcpStream::connect((running.host.as_str(), running.binary_port)).await?;
    Ok(Client::from_socket(
        socket,
        ConnectionConfig {
            memory_limit_bytes: 1024 * 1024,
            emit_observational_events: observe,
            ..Default::default()
        },
    )
    .await?)
}

/// Drain every queued event and count the observational ones.
fn queued_observational_events(shared: &ConnectionShared) -> usize {
    let mut connection = shared.inner.lock();
    let mut observational = 0;
    while let Some(event) = connection.poll_event() {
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
            observational += 1;
        }
    }
    observational
}

fn topic(prefix: &str) -> String {
    format!(
        "persistent://public/default/{prefix}-{}",
        uuid::Uuid::new_v4().simple()
    )
}

async fn next_event(
    shared: &Arc<ConnectionShared>,
    predicate: impl Fn(&ConnectionEvent) -> bool,
) -> TestResult<ConnectionEvent> {
    Ok(tokio::time::timeout(WAIT, async {
        loop {
            if let Some(event) = shared.inner.lock().poll_event_if(&predicate) {
                return event;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?)
}

/// Issue #942: with the default config, a connection that publishes, receives
/// and acknowledges past the cap holds no observational event afterwards and
/// has dropped none, so no received message stays pinned until reconnect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_connection_retains_no_observational_events() -> TestResult {
    let broker = Pulsar::new(Broker::Default).advertise_container_address();
    let running = broker.start().await?;
    let topic = topic("magnetar-no-observation");
    let client = client_with(&running, false).await?;
    let consumer = client
        .subscribe(SubscribeRequest {
            topic: topic.clone(),
            subscription: "no-observation".to_owned(),
            sub_type: SubType::Exclusive,
            initial_position: InitialPosition::Earliest,
            ..Default::default()
        })
        .await?;
    let producer = client
        .open_producer(CreateProducerRequest {
            topic,
            ..Default::default()
        })
        .await?;
    let total = magnetar::proto::conn::EVENT_QUEUE_OBSERVATIONAL_CAP + 100;
    let payload = vec![0x42_u8; 1024];
    for _ in 0..total {
        tokio::time::timeout(WAIT, producer.send_bytes(payload.clone())).await??;
    }
    for _ in 0..total {
        let message = tokio::time::timeout(WAIT, consumer.receive()).await??;
        assert_eq!(message.payload.as_ref(), payload.as_slice());
        tokio::time::timeout(WAIT, consumer.ack(message.message_id)).await??;
    }
    assert_eq!(
        client.shared().inner.lock().dropped_observational_events(),
        0,
        "no observational event is emitted, so none is dropped"
    );
    assert_eq!(
        queued_observational_events(client.shared()),
        0,
        "the connection retains no message, receipt, ACK response or lookup event"
    );
    producer.close().await?;
    consumer.close().await?;
    client.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answered_acks_are_bounded_without_losing_completions() -> TestResult {
    let broker = Pulsar::new(Broker::Default).advertise_container_address();
    let running = broker.start().await?;
    let topic = topic("magnetar-ack-cap");
    let publisher = direct_client(&running).await?;
    let producer = publisher
        .open_producer(CreateProducerRequest {
            topic: topic.clone(),
            ..Default::default()
        })
        .await?;
    assert!(
        publisher
            .shared()
            .inner
            .lock()
            .producer(producer.handle())
            .is_some()
    );
    let total = magnetar::proto::conn::EVENT_QUEUE_OBSERVATIONAL_CAP + 100;
    for _ in 0..total {
        tokio::time::timeout(
            WAIT,
            producer.send(OutgoingMessage::with_payload(b"ack-cap".as_slice()).into()),
        )
        .await??;
    }
    producer.close().await?;
    publisher.close().await;

    let client = direct_client(&running).await?;
    let consumer = client
        .subscribe(SubscribeRequest {
            topic,
            subscription: "ack-cap".to_owned(),
            sub_type: SubType::Exclusive,
            initial_position: InitialPosition::Earliest,
            receiver_queue_size: 1,
            ..Default::default()
        })
        .await?;
    assert!(
        client
            .shared()
            .inner
            .lock()
            .consumer(consumer.handle())
            .is_some()
    );
    for _ in 0..total {
        let message = tokio::time::timeout(WAIT, consumer.receive()).await??;
        while client
            .shared()
            .inner
            .lock()
            .poll_event_if(|event| matches!(event, ConnectionEvent::Message { .. }))
            .is_some()
        {}
        // Even after the observation queue fills, every broker response must resolve its waiter.
        tokio::time::timeout(WAIT, consumer.ack(message.message_id)).await??;
    }
    {
        let mut connection = client.shared().inner.lock();
        let dropped = connection.dropped_observational_events();
        let mut acknowledgements = 0;
        while connection
            .poll_event_if(|event| matches!(event, ConnectionEvent::AckResponse { .. }))
            .is_some()
        {
            acknowledgements += 1;
        }
        assert!(
            dropped > 0,
            "the bounded queue never dropped an observation"
        );
        assert!(acknowledgements <= magnetar::proto::conn::EVENT_QUEUE_OBSERVATIONAL_CAP);
        assert!(acknowledgements > 0, "no ACK responses were observed");
    }
    consumer.close().await?;
    client.close().await;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn answered_unawaited_operations_and_closed_handles_are_released() -> TestResult {
    let broker = Pulsar::new(Broker::Default).advertise_container_address();
    let running = broker.start().await?;
    let client = direct_client(&running).await?;
    let topic = topic("magnetar-release");
    let producer = client
        .open_producer(CreateProducerRequest {
            topic: topic.clone(),
            ..Default::default()
        })
        .await?;
    let producer_handle = producer.handle();
    assert!(
        client
            .shared()
            .inner
            .lock()
            .producer(producer_handle)
            .is_some()
    );

    // SendFut is enqueued synchronously. Dropping it must not cancel the wire send,
    // and the real receipt must not leave an outcome for the absent caller.
    for _ in 0..20 {
        let mut send = Box::pin(producer.send_bytes(b"abandoned".as_slice()));
        assert!(futures_util::poll!(send.as_mut()).is_pending());
        drop(send);
        assert_eq!(client.shared().memory_limit.used_bytes(), 9);
        let event = next_event(client.shared(), |event| {
            matches!(event, ConnectionEvent::SendReceipt { handle, .. } if *handle == producer_handle)
        })
        .await?;
        let ConnectionEvent::SendReceipt { sequence_id, .. } = event else {
            unreachable!();
        };
        assert_eq!(client.shared().memory_limit.used_bytes(), 0);
        assert!(
            client
                .shared()
                .inner
                .lock()
                .take_outcome(PendingOpKey::Send(producer_handle, sequence_id))
                .is_none()
        );
    }
    producer.send_bytes(b"awaited".as_slice()).await?;

    // One subscription tests immediate fallback and one tests timed grouping.
    // In each case the real broker response supplies the precise request key.
    for (subscription, group_time) in [
        ("fallback", None),
        ("grouped", Some(Duration::from_millis(20))),
    ] {
        let consumer = client
            .subscribe(SubscribeRequest {
                topic: topic.clone(),
                subscription: subscription.to_owned(),
                sub_type: SubType::Exclusive,
                initial_position: InitialPosition::Earliest,
                ack_group_time: group_time,
                ..Default::default()
            })
            .await?;
        let handle = consumer.handle();
        assert!(client.shared().inner.lock().consumer(handle).is_some());
        for _ in 0..20 {
            let message = tokio::time::timeout(WAIT, consumer.receive()).await??;
            assert_eq!(message.payload.as_ref(), b"abandoned");
            consumer.ack_grouped(message.message_id);
            let event = next_event(client.shared(), |event| {
                matches!(event, ConnectionEvent::AckResponse { .. })
            })
            .await?;
            let ConnectionEvent::AckResponse {
                request_id: Some(id),
                result,
            } = event
            else {
                return Err("broker ACK response had no request id".into());
            };
            result.map_err(|error| format!("broker rejected grouped ACK: {error}"))?;
            assert!(
                client
                    .shared()
                    .inner
                    .lock()
                    .take_outcome(PendingOpKey::Request(id))
                    .is_none()
            );
        }
        let survivor = consumer.clone();
        consumer.close().await?;
        drop(survivor);
        assert!(client.shared().inner.lock().consumer(handle).is_none());
    }
    producer.close().await?;
    assert!(
        client
            .shared()
            .inner
            .lock()
            .producer(producer_handle)
            .is_none()
    );

    churn_handles(&client, &topic).await?;
    client.close().await;
    Ok(())
}

async fn churn_handles(client: &Client, topic: &str) -> TestResult {
    // Churn both explicit-close and final-clone paths on the same live connection.
    for index in 0..20 {
        let producer = client
            .open_producer(CreateProducerRequest {
                topic: topic.to_owned(),
                ..Default::default()
            })
            .await?;
        let handle = producer.handle();
        assert!(client.shared().inner.lock().producer(handle).is_some());
        producer.send_bytes(b"churn".as_slice()).await?;
        if index % 2 == 0 {
            producer.close().await?;
        } else {
            drop(producer);
        }
        tokio::time::timeout(WAIT, async {
            while client.shared().inner.lock().producer(handle).is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;

        let consumer = client
            .subscribe(SubscribeRequest {
                topic: topic.to_owned(),
                subscription: format!("churn-{index}"),
                ..Default::default()
            })
            .await?;
        let handle = consumer.handle();
        assert!(client.shared().inner.lock().consumer(handle).is_some());
        if index % 2 == 0 {
            consumer.close().await?;
        } else {
            drop(consumer);
        }
        tokio::time::timeout(WAIT, async {
            while client.shared().inner.lock().consumer(handle).is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
    }
    assert!(
        client.is_connected(),
        "churn must leave the connection usable"
    );
    Ok(())
}

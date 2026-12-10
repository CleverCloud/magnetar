// SPDX-License-Identifier: Apache-2.0

//! Issue #945 e2e — a partitioned consumer resumes one partition from a saved message id while the
//! other partitions keep their initial position, against a real Apache Pulsar broker (ADR-0163),
//! layer (e) of the ADR-0024 policy.
//!
//! A message id belongs to one partition: the broker stamps the partition index on every id it
//! delivers from a partition, and `PartitionedConsumerBuilder::start_message_id` sends the id only
//! in that partition's subscribe. The broker honours a start id for a non-durable subscription,
//! when it creates the subscription's cursor, so the resuming consumer is non-durable.
//!
//! Runs as a regular test under `cargo test` (ADR-0046): no `#[ignore]`, no feature gate.
//! Requires Docker and a reachable `apachepulsar/pulsar` image.

use std::collections::BTreeMap;
use std::time::Duration;

use magnetar::proto::MessageId;
use magnetar::proto::pb::command_subscribe::InitialPosition;
use magnetar::{OutgoingMessage, PartitionedConsumer, PulsarClient, PulsarError};

mod common;

use common::pulsar::start_pulsar;

/// Messages produced to partition 0 and partition 1.
const ON_ZERO: usize = 5;
const ON_ONE: usize = 3;
/// The saved cursor: the id of the message at this index on partition 0.
const RESUME_AT: usize = 2;

/// Receive `count` messages, returning each partition's payloads in order with their ids.
async fn drain(
    consumer: &PartitionedConsumer,
    topic: &str,
    count: usize,
) -> Result<BTreeMap<u32, Vec<(String, MessageId)>>, Box<dyn std::error::Error>> {
    let mut by_partition: BTreeMap<u32, Vec<(String, MessageId)>> = BTreeMap::new();
    for _ in 0..count {
        let received = tokio::time::timeout(Duration::from_secs(30), consumer.receive())
            .await
            .map_err(|_| "timed out waiting for a message")??;
        let partition: u32 = received
            .topic
            .strip_prefix(&format!("{topic}-partition-"))
            .ok_or("a message from outside the partitioned topic")?
            .parse()?;
        consumer
            .ack(&received.topic, received.message.message_id)
            .await?;
        by_partition.entry(partition).or_default().push((
            String::from_utf8(received.message.payload.to_vec())?,
            received.message.message_id,
        ));
    }
    Ok(by_partition)
}

fn payloads(messages: Option<&Vec<(String, MessageId)>>) -> Vec<&str> {
    messages.map_or_default(|m| m.iter().map(|(payload, _)| payload.as_str()).collect())
}

/// Partition 0 resumes from the saved id; partition 1 starts from the builder's initial position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_consumer_resumes_one_partition_from_its_saved_id()
-> Result<(), Box<dyn std::error::Error>> {
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let topic = format!(
        "persistent://public/default/magnetar-e2e-945-start-{}",
        uuid::Uuid::new_v4().simple()
    );
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "create-partitioned-topic",
            "-p",
            "2",
            topic.as_str(),
        ])
        .await?;
    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;

    for (partition, count) in [(0, ON_ZERO), (1, ON_ONE)] {
        let producer = client
            .producer(format!("{topic}-partition-{partition}"))
            .create()
            .await?;
        for i in 0..count {
            producer
                .send(
                    OutgoingMessage::with_payload(format!("p{partition}-{i}").into_bytes()).into(),
                )
                .await?;
        }
        producer.close().await?;
    }

    // Read everything once to learn the ids, as an application saving its cursor would.
    let capture = client
        .partitioned_consumer(topic.clone())
        .subscription("magnetar-e2e-945-capture")
        .durable(false)
        .initial_position(InitialPosition::Earliest)
        .subscribe()
        .await?;
    let seen = drain(&capture, &topic, ON_ZERO + ON_ONE).await?;
    capture.close().await?;
    let zero = seen.get(&0).ok_or("no message from partition 0")?;
    assert!(
        zero.iter().all(|(_, id)| id.partition == 0),
        "the broker names the partition in every id it delivers: {zero:?}"
    );
    let saved = zero[RESUME_AT].1;

    // An id naming a partition the topic does not have is refused before any subscribe.
    let out_of_range = client
        .partitioned_consumer(topic.clone())
        .subscription("magnetar-e2e-945-out-of-range")
        .durable(false)
        .start_message_id(MessageId {
            partition: 2,
            ..saved
        })
        .subscribe()
        .await;
    assert!(
        matches!(&out_of_range, Err(PulsarError::Config(m)) if m.contains("partition 2")),
        "{:?}",
        out_of_range.map(|_| ())
    );

    let resumed = client
        .partitioned_consumer(topic.clone())
        .subscription("magnetar-e2e-945-resume")
        .durable(false)
        .initial_position(InitialPosition::Earliest)
        .start_message_id(saved)
        .subscribe()
        .await?;
    let expected_zero: Vec<String> = (RESUME_AT..ON_ZERO).map(|i| format!("p0-{i}")).collect();
    let expected_one: Vec<String> = (0..ON_ONE).map(|i| format!("p1-{i}")).collect();
    let got = drain(&resumed, &topic, expected_zero.len() + expected_one.len()).await?;
    assert_eq!(
        payloads(got.get(&0)),
        expected_zero,
        "partition 0 starts at the saved id"
    );
    assert_eq!(
        payloads(got.get(&1)),
        expected_one,
        "partition 1 starts from the initial position"
    );
    // Nothing earlier on partition 0 arrives afterwards.
    let extra = tokio::time::timeout(Duration::from_millis(500), resumed.receive()).await;
    assert!(extra.is_err(), "unexpected extra message: {extra:?}");
    resumed.close().await?;
    client.close().await;
    Ok(())
}

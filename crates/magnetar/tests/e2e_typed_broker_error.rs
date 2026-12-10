// SPDX-License-Identifier: Apache-2.0

//! Issue #945 e2e — a real broker's refusal of a partitioned producer, a partitioned consumer or a
//! partition lookup reaches the application with the broker's `ServerError` code, against a real
//! Apache Pulsar broker (ADR-0162), layer (e) of the ADR-0024 policy.
//!
//! Before ADR-0162 these paths turned the engine error into `PulsarError::Other(String)`, so a
//! caller using `client.partitioned_producer(topic)` directly could not tell a permanent refusal
//! from a transient one without parsing a message. Each scenario here asserts the code through the
//! engine-agnostic `PulsarError::server_error`, and that it classifies as permanent under the
//! client's own retry policy (`is_retryable_broker_error`, ADR-0080).
//!
//! Runs as a regular test under `cargo test` (ADR-0046): no `#[ignore]`, no feature gate.
//! Requires Docker and a reachable `apachepulsar/pulsar` image.

use magnetar::proto::{OperationKind, is_retryable_broker_error, pb};
use magnetar::{PulsarClient, PulsarError};

mod common;

use common::pulsar::{Broker, Pulsar, start_pulsar};

/// Assert that `outcome` failed with the broker's `expected` code, permanent for `operation`.
fn assert_broker_code<T>(
    outcome: Result<T, PulsarError>,
    expected: pb::ServerError,
    operation: OperationKind,
    which: &str,
) {
    let Err(err) = outcome else {
        panic!("{which}: expected the broker's {expected:?} refusal, got Ok");
    };
    assert_eq!(err.server_error(), Some(expected), "{which}: {err:?}");
    assert!(
        !matches!(err, PulsarError::Other(_)),
        "{which}: the refusal must stay typed, got {err:?}"
    );
    let code = err.server_error_code().expect("a broker code");
    assert!(
        !is_retryable_broker_error(operation, code),
        "{which}: {expected:?} is a permanent refusal"
    );
}

/// A partitioned producer whose partition the broker refuses (the partition's topic was
/// terminated) fails `create()` with the broker's `TopicTerminatedError`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_producer_open_refusal_keeps_the_broker_code()
-> Result<(), Box<dyn std::error::Error>> {
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let topic = "persistent://public/default/magnetar-e2e-945-terminated-partition";
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "create-partitioned-topic",
            "-p",
            "2",
            topic,
        ])
        .await?;
    let partition = format!("{topic}-partition-1");
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "terminate",
            partition.as_str(),
        ])
        .await?;

    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;
    assert_eq!(client.partitions_for_topic(topic).await?, 2);
    assert_broker_code(
        client.partitioned_producer(topic.to_owned()).create().await,
        pb::ServerError::TopicTerminatedError,
        OperationKind::ProducerOpen,
        "PartitionedProducerBuilder::create",
    );

    client.close().await;
    drop(container);
    Ok(())
}

/// On a broker that does not auto-create topics, a partitioned producer and a partitioned
/// consumer on a topic that does not exist fail with the broker's `TopicNotFound`, and so does
/// the partition lookup when the broker refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_topic_refusal_keeps_the_broker_code() -> Result<(), Box<dyn std::error::Error>> {
    common::pulsar::init_tracing();
    let (service_url, _admin_url, container) = Pulsar::new(Broker::Default)
        .config("allowAutoTopicCreation", "false")
        .start()
        .await?
        .into_parts();
    let topic = "persistent://public/default/magnetar-e2e-945-missing";

    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;
    // The client asks for partition metadata with `metadata_auto_creation_enabled = true`, which
    // a broker may answer with `0` partitions for a topic that does not exist (the pre-PIP-344
    // behaviour) or refuse. A refusal must carry the broker's code.
    match client.partitions_for_topic(topic).await {
        Ok(partitions) => assert_eq!(partitions, 0, "a missing topic is not partitioned"),
        Err(err) => assert_eq!(
            err.server_error(),
            Some(pb::ServerError::TopicNotFound),
            "partitions_for_topic: {err:?}"
        ),
    }
    assert_broker_code(
        client.partitioned_producer(topic.to_owned()).create().await,
        pb::ServerError::TopicNotFound,
        OperationKind::ProducerOpen,
        "PartitionedProducerBuilder::create",
    );
    assert_broker_code(
        client
            .partitioned_consumer(topic.to_owned())
            .subscription("magnetar-e2e-945")
            .subscribe()
            .await,
        pb::ServerError::TopicNotFound,
        OperationKind::Subscribe,
        "PartitionedConsumerBuilder::subscribe",
    );

    client.close().await;
    drop(container);
    Ok(())
}

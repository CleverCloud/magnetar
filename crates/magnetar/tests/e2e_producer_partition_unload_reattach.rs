// SPDX-License-Identifier: Apache-2.0

//! Issue #451 e2e — a producer detached by `topics unload` on a connection that
//! stays up, against a real Apache Pulsar 4.x standalone broker.
//!
//! `bin/pulsar-admin topics unload <topic>-partition-1` makes the owning broker
//! remove the producer and write `CommandCloseProducer` on a connection that
//! keeps serving every other partition. A standalone broker has nowhere to
//! reassign the bundle to, so there is no TCP drop and no supervised reconnect —
//! exactly the production shape of issue #451.
//!
//! Before ADR-0106 the detached child producer stayed at `broker_ready = false`
//! for the life of the connection: `PartitionedProducer`'s round-robin router has
//! no readiness input, so every publish it routed to that partition failed
//! `code=-1 "send timeout"` after the configured `send_timeout`, forever.
//!
//! Issue #463 extends the first test: after the unload, one at a time (an
//! in-flight window of one), publishes must keep progressing within a single
//! bounded deadline, and both children must be ready again afterward. The
//! real broker's re-attach window is brief; the held-not-ready state and the
//! skip itself are pinned deterministically by the facade regression.
//!
//! Three tests:
//!
//! 1. `e2e_producer_partition_unload_reattach` — the regression. 20 publishes across 2 partitions
//!    after the unload must ALL resolve `Ok`, and no child may report a transport disconnect.
//! 2. `e2e_producer_exclusive_reattaches_after_unload` — an `Exclusive` producer that nobody
//!    replaced keeps its topic across an unload.
//! 3. `e2e_stale_exclusive_producer_cannot_take_the_topic_back` — a producer whose topic another
//!    one took during the unload is fenced on its re-attach, through the topic epoch (ADR-0168).
//!
//! A standalone broker runs the `ModularLoadManager`, so the close carries
//! `assigned_broker_service_url = None`. The `Some(url)` shape an
//! Extensible-Load-Manager multi-phase unload produces is covered by the proto,
//! runtime and differential layers instead.
//!
//! Runs as a regular test under `cargo test` (ADR-0046) — no `#[ignore]`, no
//! feature gate. Requires Docker on the host.

use std::time::Duration;

use magnetar::{MessageRoutingMode, OutgoingMessage, PulsarClient};

mod common;

use common::pulsar::start_pulsar;

const PARTITIONS: usize = 2;

/// REGRESSION (issue #451): unload ONE partition of a partitioned topic and keep
/// publishing. The round-robin router has no readiness input, so every
/// `1/PARTITIONS`-th publish lands on the detached child — before ADR-0106 each
/// of those failed `code=-1 "send timeout"` forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_producer_partition_unload_reattach() -> Result<(), Box<dyn std::error::Error>> {
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let topic = "persistent://public/default/magnetar-e2e-producer-unload-reattach";

    // `pulsar-admin` inside the container owns partitioned-topic creation here:
    // the unload below is exec'd the same way, so both go through one surface.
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

    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;

    let producer = client
        .partitioned_producer(topic.to_owned())
        .routing(MessageRoutingMode::RoundRobin)
        .send_timeout(Duration::from_secs(10))
        .create()
        .await?;

    // Warm up so every child producer is attached before the unload.
    for i in 0..(PARTITIONS * 2) {
        producer
            .send(OutgoingMessage::with_payload(
                format!("warmup-{i}").into_bytes(),
            ))
            .await?;
    }

    // Detach the producer on ONE partition. The standalone broker reloads the
    // bundle on itself: no TCP drop, so nothing resets the connection.
    container
        .exec([
            "bin/pulsar-admin",
            "topics",
            "unload",
            &format!("{topic}-partition-1"),
        ])
        .await?;

    // A sequential caller has W=1: a single send parked on the detached
    // child blocks its whole window. Bound the ENTIRE post-unload workload,
    // not just each send, so healthy progress cannot be hidden by repeated
    // per-send timeouts.
    tokio::time::timeout(Duration::from_secs(30), async {
        for i in 0..20 {
            let payload = format!("post-unload-{i}").into_bytes();
            producer
                .send(OutgoingMessage::with_payload(payload))
                .await
                .unwrap_or_else(|err| {
                    panic!("publish {i} failed after unloading {topic}-partition-1: {err:?}")
                });
        }
    })
    .await
    .expect("bounded W=1 publish window stalled after partition unload (issues #451 and #463)");
    assert!(
        producer.is_connected(),
        "partition unload did not drop the connection"
    );

    // A real unload may answer the first re-attach with ServiceNotReady;
    // ADR-0080 then holds the child behind a bounded retry backoff. The 20
    // publishes above can complete through the healthy child before that
    // backoff expires. Require eventual re-entry instead of assuming it has
    // already completed at the end of the fast publish loop.
    tokio::time::timeout(Duration::from_secs(30), async {
        while !producer.not_ready_partitions().is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("detached child did not become ready after bounded re-attach retry");

    let recovered_before = producer.child_producers()[1].stats().total_msgs_sent;
    for i in 0..4 {
        producer
            .send(OutgoingMessage::with_payload(
                format!("after-reattach-{i}").into_bytes(),
            ))
            .await?;
    }
    assert!(
        producer.child_producers()[1].stats().total_msgs_sent > recovered_before,
        "the recovered child must rejoin the round-robin rotation"
    );

    producer.close().await?;
    drop(container);
    Ok(())
}

/// The re-attach sends back the topic epoch the broker gave this producer. Nobody owned the topic
/// in between, so the epoch is still current and the producer keeps publishing (ADR-0168).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_producer_exclusive_reattaches_after_unload() -> Result<(), Box<dyn std::error::Error>>
{
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let topic = "persistent://public/default/magnetar-e2e-producer-unload-exclusive";

    let client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;

    let producer = client
        .producer(topic)
        .access_mode(magnetar::proto::pb::ProducerAccessMode::Exclusive)
        .send_timeout(Duration::from_secs(20))
        .create()
        .await?;
    producer
        .send(OutgoingMessage::with_payload(b"exclusive-warmup".to_vec()).into())
        .await?;

    // Twice: the second re-attach carries the epoch of the first one's answer.
    for round in 0..2 {
        container
            .exec(["bin/pulsar-admin", "topics", "unload", topic])
            .await?;
        tokio::time::timeout(
            Duration::from_secs(30),
            producer.send(OutgoingMessage::with_payload(b"exclusive-post-unload".to_vec()).into()),
        )
        .await
        .expect("an Exclusive producer's post-unload publish must RESOLVE, not hang")
        .unwrap_or_else(|err| panic!("publish refused after unload {round}: {err:?}"));
    }

    drop(container);
    Ok(())
}

/// `ExclusiveWithFencing` promises one writer. The former producer waits out its retry backoff
/// after the unload while its successor opens the topic; its re-attach must then be refused.
/// Before ADR-0168 it sent no topic epoch, so the broker took it for a new producer, fenced the
/// successor out and acknowledged the stale publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_stale_exclusive_producer_cannot_take_the_topic_back()
-> Result<(), Box<dyn std::error::Error>> {
    let (service_url, _admin_url, container) = start_pulsar().await?;
    let topic = "persistent://public/default/magnetar-e2e-stale-exclusive";
    let fencing = magnetar::proto::pb::ProducerAccessMode::ExclusiveWithFencing;

    // Longer than the time the successor needs to open the topic.
    let former_client = PulsarClient::builder()
        .service_url(service_url.clone())
        .operation_retry(magnetar::proto::OperationRetryConfig {
            initial_backoff: Duration::from_secs(10),
            max_backoff: Duration::from_secs(10),
            max_retries: Some(8),
        })
        .build()
        .await?;
    let former = former_client
        .producer(topic)
        .access_mode(fencing)
        .send_timeout(Duration::from_secs(30))
        .create()
        .await?;
    former
        .send(OutgoingMessage::with_payload(b"former".to_vec()).into())
        .await?;

    container
        .exec(["bin/pulsar-admin", "topics", "unload", topic])
        .await?;
    let successor_client = PulsarClient::builder()
        .service_url(service_url)
        .build()
        .await?;
    let successor = successor_client
        .producer(topic)
        .access_mode(fencing)
        .create()
        .await?;
    successor
        .send(OutgoingMessage::with_payload(b"successor".to_vec()).into())
        .await?;

    // Whatever the timing, a publish of the former producer is never acknowledged again.
    let stale = tokio::time::timeout(
        Duration::from_secs(60),
        former.send(OutgoingMessage::with_payload(b"stale".to_vec()).into()),
    )
    .await
    .expect("a stale producer's publish must RESOLVE, not hang");
    assert!(
        stale.is_err(),
        "the broker acknowledged a stale exclusive producer: {stale:?}"
    );

    drop(container);
    Ok(())
}

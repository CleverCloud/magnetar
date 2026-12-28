// SPDX-License-Identifier: Apache-2.0

//! Issue #958 e2e — a non-durable Exclusive consumer, `Reader` included, resumes after the last
//! message it handed to the application when it re-attaches, against a real Apache Pulsar broker.
//!
//! The broker keeps no cursor for a non-durable subscription: every `CommandSubscribe` opens a new
//! one at the start position the client sends. The client used to send the caller's original
//! position again, so a reader opened at "latest" (the default) skipped everything published while
//! it was detached, lost what it had prefetched and forgot its seeks, and a reader opened at
//! "earliest" read the topic again from the start. No error reported any of it.
//!
//! Each reconnect test runs one timeline. Messages carry their number as payload:
//!
//! * `1..=3` are read before the cut;
//! * `4..=6`, where a test uses them, sit in the client's receive queue, unread, at the cut;
//! * `7..=12` are published while the reader is detached: the shared [`frame_proxy`] cuts its
//!   connections and holds the broker's `CommandConnected` on the redials until they are stored;
//! * `13..=15` are published once the reader is attached again, so reading up to 15 proves that the
//!   reader is live and that whatever is still missing is lost, since the broker dispatches in
//!   order to an Exclusive consumer.
//!
//! The publisher has its own direct connection, which is never cut. The unload tests cut nothing:
//! `topics unload` detaches the consumer on a live connection. The durable tests are controls: the
//! broker owns their cursor, so they lose nothing with or without the fix. The nack test is a guard
//! that passes both ways too.
//!
//! Runs as a regular test under `cargo test` (ADR-0046): no `#[ignore]`, no feature gate.
//! Requires Docker and a reachable `apachepulsar/pulsar` image.
//!
//! [`frame_proxy`]: common::frame_proxy

use std::collections::BTreeSet;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::future::try_join_all;
use magnetar::proto::pb::base_command::Type;
use magnetar::proto::pb::command_subscribe::SubType;
use magnetar::{MessageId, OutgoingMessage, PulsarClient, PulsarError, Reader, SupervisorConfig};
use magnetar_admin::AdminClient;
use magnetar_runtime_tokio::{Consumer, Producer};
use tokio::sync::Mutex;
use uuid::Uuid;

mod common;

use common::frame_proxy::{FrameProxy, authority};
use common::pulsar::{Broker, Pulsar, Running, init_tracing};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Bound of every single wait.
const WAIT: Duration = Duration::from_secs(30);

/// Admin unloads each unload test performs under the steady publish.
const UNLOADS: usize = 10;

/// Publishes the broker acknowledges between two unloads, at least.
const STEADY: u32 = 50;

/// Payload of the last message of an unload test; the counter never reaches it.
const END: u32 = u32::MAX;

/// The broker the tests of this binary share while any of them runs. A `Weak`, because dropping
/// the last handle is what removes the container: a `static` that owned it would leak it.
static BROKER: Mutex<Weak<Running>> = Mutex::const_new(Weak::new());

async fn shared_broker() -> Result<Arc<Running>, Box<dyn std::error::Error>> {
    let mut shared = BROKER.lock().await;
    if let Some(broker) = shared.upgrade() {
        return Ok(broker);
    }
    init_tracing();
    let broker = Arc::new(Pulsar::new(Broker::Default).start().await?);
    *shared = Arc::downgrade(&broker);
    Ok(broker)
}

fn unique_topic(scenario: &str) -> String {
    format!(
        "persistent://public/default/magnetar-e2e-958-{scenario}-{}",
        Uuid::new_v4().simple()
    )
}

fn message(number: u32) -> magnetar::proto::producer::OutgoingMessage {
    OutgoingMessage::with_payload(number.to_string().into_bytes()).into()
}

fn number(payload: &[u8]) -> u32 {
    std::str::from_utf8(payload)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or_else(|| panic!("not a payload of this test: {payload:?}"))
}

/// Wait until `probe` holds, for the client state no future reports.
async fn wait_until(what: &str, mut probe: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !probe() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out after {WAIT:?} waiting until {what}"));
}

/// The consumer under test, behind the proxy.
enum Subject {
    Reader(Reader),
    Consumer(Consumer),
}

impl Subject {
    fn consumer(&self) -> &Consumer {
        match self {
            Self::Reader(reader) => reader.consumer(),
            Self::Consumer(consumer) => consumer,
        }
    }

    /// The next message, acknowledged unless a `Reader` read it.
    async fn next(&self) -> Result<u32, PulsarError> {
        match self {
            Self::Reader(reader) => Ok(number(&reader.read_next().await?.payload)),
            Self::Consumer(consumer) => {
                let received = consumer.receive().await?;
                consumer.ack(received.message_id).await?;
                Ok(number(&received.payload))
            }
        }
    }

    async fn read(&self, count: usize) -> Vec<u32> {
        let mut read = Vec::new();
        while read.len() < count {
            read.push(self.next_or_panic(&read).await);
        }
        read
    }

    /// Everything up to and including `last`.
    async fn read_through(&self, last: u32) -> Vec<u32> {
        let mut read = Vec::new();
        while read.last() != Some(&last) {
            read.push(self.next_or_panic(&read).await);
        }
        read
    }

    async fn next_or_panic(&self, so_far: &[u32]) -> u32 {
        tokio::time::timeout(WAIT, self.next())
            .await
            .unwrap_or_else(|_| panic!("no message within {WAIT:?}, after {so_far:?}"))
            .unwrap_or_else(|error| panic!("receive failed after {so_far:?}: {error}"))
    }

    async fn wait_for_prefetched(&self, count: usize) {
        wait_until(&format!("{count} unread messages are queued"), || {
            self.consumer().available_in_queue() >= count
        })
        .await;
    }
}

/// One topic, its publisher on a direct connection, and the client under test behind a proxy.
struct Scenario {
    topic: String,
    publisher: PulsarClient,
    producer: Producer,
    client: PulsarClient,
    proxy: FrameProxy,
    _broker: Arc<Running>,
}

impl Scenario {
    async fn new(name: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let broker = shared_broker().await?;
        let topic = unique_topic(name);
        let publisher = PulsarClient::builder()
            .service_url(&broker.service_url)
            .build()
            .await?;
        let producer = publisher.producer(&topic).batching(0, 0).create().await?;
        let proxy = FrameProxy::start(authority(&broker.service_url)).await?;
        let client = PulsarClient::builder()
            .service_url(proxy.url())
            .enable_reconnect(SupervisorConfig {
                initial_backoff: Duration::from_millis(20),
                max_backoff: Duration::from_millis(200),
                max_attempts: None,
                ..SupervisorConfig::default()
            })
            .build()
            .await?;
        Ok(Self {
            topic,
            publisher,
            producer,
            client,
            proxy,
            _broker: broker,
        })
    }

    /// Open a reader at `start`, or with no start position at all.
    async fn reader(&self, start: Option<MessageId>) -> Result<Subject, PulsarError> {
        let mut builder = self.client.reader(&self.topic);
        if let Some(start) = start {
            builder = builder.start_message_id(start);
        }
        Ok(Subject::Reader(builder.create().await?))
    }

    /// Publish `numbers`, one entry each, and return their ids.
    async fn publish(&self, numbers: RangeInclusive<u32>) -> Result<Vec<MessageId>, PulsarError> {
        let mut ids = Vec::new();
        for number in numbers {
            ids.push(self.producer.send(message(number)).await?);
        }
        Ok(ids)
    }

    /// Publish `numbers` as one batch entry.
    async fn publish_batch(&self, numbers: RangeInclusive<u32>) -> TestResult {
        let producer = self
            .publisher
            .producer(&self.topic)
            .batching(numbers.clone().count(), 1024 * 1024)
            .batching_max_publish_delay(WAIT)
            .create()
            .await?;
        let ids = try_join_all(numbers.map(|number| producer.send(message(number)))).await?;
        let entries: BTreeSet<_> = ids.iter().map(|id| (id.ledger_id, id.entry_id)).collect();
        assert_eq!(entries.len(), 1, "setup: not one batch entry: {ids:?}");
        producer.close().await?;
        Ok(())
    }

    /// Cut the client's connections, publish `7..=12` while it cannot attach, let it attach, then
    /// publish `13..=15`; return everything `subject` receives from there.
    async fn receive_across_a_cut(
        &self,
        subject: &Subject,
    ) -> Result<Vec<u32>, Box<dyn std::error::Error>> {
        self.proxy.hold_broker_frames_from(Type::Connected);
        let cut = self.proxy.cut();
        assert!(cut > 0, "setup: the client has no connection to cut");
        tokio::time::timeout(WAIT, self.proxy.wait_until(|proxy| proxy.holding() >= cut))
            .await
            .map_err(|_| "setup: the client never redialled")?;
        assert_eq!(
            subject.consumer().available_permits(),
            0,
            "setup: the consumer is not detached"
        );
        self.publish(7..=12).await?;
        self.proxy.release();
        // The client grants permits again once the broker has acknowledged the re-subscribe.
        wait_until("the consumer is attached again", || {
            subject.consumer().available_permits() > 0
        })
        .await;
        self.publish(13..=15).await?;
        Ok(subject.read_through(15).await)
    }

    async fn close(self, subject: Subject) -> TestResult {
        match subject {
            Subject::Reader(reader) => reader.close().await?,
            Subject::Consumer(consumer) => consumer.close().await?,
        }
        self.client.close().await;
        self.producer.close().await?;
        self.publisher.close().await;
        Ok(())
    }
}

/// Fail unless `after` is exactly `expected`, naming what was lost and what came again.
fn assert_resumed(before: &[u32], after: &[u32], expected: impl IntoIterator<Item = u32>) {
    let expected: Vec<u32> = expected.into_iter().collect();
    let lost: Vec<u32> = expected
        .iter()
        .copied()
        .filter(|number| !after.contains(number))
        .collect();
    let mut seen: BTreeSet<u32> = before.iter().copied().collect();
    let repeated: Vec<u32> = after
        .iter()
        .copied()
        .filter(|number| !seen.insert(*number))
        .collect();
    assert_eq!(
        after, expected,
        "after the re-attach: lost {lost:?}, repeated {repeated:?} (read before the cut: \
         {before:?})"
    );
}

/// Read `1..=3`, cut with nothing prefetched, and expect exactly `7..=15`.
async fn resumes_after_the_last_read(name: &str, start: Option<MessageId>) -> TestResult {
    let scenario = Scenario::new(name).await?;
    let subject = scenario.reader(start).await?;
    scenario.publish(1..=3).await?;
    let before = subject.read(3).await;
    assert_eq!(before, [1, 2, 3], "setup: the reads before the cut");
    let after = scenario.receive_across_a_cut(&subject).await?;
    assert_resumed(&before, &after, 7..=15);
    scenario.close(subject).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_at_the_default_start_receives_what_a_disconnect_missed() -> TestResult {
    resumes_after_the_last_read("default", None).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_at_latest_receives_what_a_disconnect_missed() -> TestResult {
    resumes_after_the_last_read("latest", Some(MessageId::LATEST)).await
}

/// The start position that repeats messages instead of losing them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_at_earliest_does_not_read_again_from_the_start() -> TestResult {
    resumes_after_the_last_read("earliest", Some(MessageId::EARLIEST)).await
}

/// The reset clears the receive queue, so the broker has to send `4..=6` again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_at_latest_receives_what_it_had_prefetched_unread() -> TestResult {
    let scenario = Scenario::new("prefetched").await?;
    let subject = scenario.reader(Some(MessageId::LATEST)).await?;
    scenario.publish(1..=3).await?;
    let before = subject.read(3).await;
    assert_eq!(before, [1, 2, 3], "setup: the reads before the cut");
    scenario.publish(4..=6).await?;
    subject.wait_for_prefetched(3).await;
    let after = scenario.receive_across_a_cut(&subject).await?;
    assert_resumed(&before, &after, 4..=15);
    scenario.close(subject).await
}

/// `1..=6` are one entry, which the broker can only send whole: the three members already read
/// must not come back with the three that were not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_cut_inside_a_batch_receives_the_rest_of_it_once() -> TestResult {
    let scenario = Scenario::new("batch").await?;
    let subject = scenario.reader(Some(MessageId::LATEST)).await?;
    scenario.publish_batch(1..=6).await?;
    let before = subject.read(3).await;
    assert_eq!(before, [1, 2, 3], "setup: the reads before the cut");
    subject.wait_for_prefetched(3).await;
    let after = scenario.receive_across_a_cut(&subject).await?;
    assert_resumed(&before, &after, 4..=15);
    scenario.close(subject).await
}

/// Where a seek test sends its reader, in a topic that already holds `1..=3`.
#[derive(Clone, Copy)]
enum Seek {
    Earliest,
    /// A publish time before every message.
    Timestamp,
    /// The id of this message.
    Message(u32),
}

/// A reader at the default start, so past `1..=3`, that then seeks back into them.
async fn reader_after_seek(
    name: &str,
    seek: Seek,
) -> Result<(Scenario, Subject), Box<dyn std::error::Error>> {
    let scenario = Scenario::new(name).await?;
    let ids = scenario.publish(1..=3).await?;
    let subject = scenario.reader(None).await?;
    let Subject::Reader(reader) = &subject else {
        unreachable!("Scenario::reader opens a reader")
    };
    match seek {
        Seek::Earliest => reader.seek_to_earliest().await?,
        Seek::Timestamp => reader.seek_to_timestamp(1).await?,
        Seek::Message(number) => reader.seek_to_message(ids[number as usize - 1]).await?,
    }
    Ok((scenario, subject))
}

async fn resumes_after_seek_and_read(name: &str, seek: Seek) -> TestResult {
    let (scenario, subject) = reader_after_seek(name, seek).await?;
    let before = subject.read(3).await;
    assert_eq!(before, [1, 2, 3], "setup: the reads after the seek");
    let after = scenario.receive_across_a_cut(&subject).await?;
    assert_resumed(&before, &after, 7..=15);
    scenario.close(subject).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_resumes_after_the_last_read_following_a_seek_to_earliest() -> TestResult {
    resumes_after_seek_and_read("seek-earliest", Seek::Earliest).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_resumes_after_the_last_read_following_a_seek_to_a_timestamp() -> TestResult {
    resumes_after_seek_and_read("seek-timestamp", Seek::Timestamp).await
}

/// A seek includes its target. Nothing was handed to the application since, so the target is still
/// owed after the cut, and a filter that treated it as already read would drop it.
async fn seek_target_survives_a_cut(name: &str, target: u32) -> TestResult {
    let (scenario, subject) = reader_after_seek(name, Seek::Message(target)).await?;
    let owed = 4 - target as usize;
    subject.wait_for_prefetched(owed).await;
    assert_eq!(
        subject.consumer().available_in_queue(),
        owed,
        "the broker must send the target and what follows it once"
    );
    let after = scenario.receive_across_a_cut(&subject).await?;
    assert_resumed(&[], &after, (target..=3).chain(7..=15));
    scenario.close(subject).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_cut_before_reading_keeps_its_seek_target() -> TestResult {
    seek_target_survives_a_cut("seek-message", 2).await
}

/// The first entry of the ledger has no entry before it to resume after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_cut_before_reading_keeps_its_seek_target_at_the_first_entry() -> TestResult {
    seek_target_survives_a_cut("seek-first-message", 1).await
}

/// Guard for the filter that drops what the broker sends again after a re-attach: a message the
/// application asked for again, with one received after it, is not such a repeat. This passes
/// without the fix too, so it checks only the redelivery and leaves losses to the other tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_durable_consumer_receives_a_nacked_message_again_after_a_disconnect() -> TestResult {
    let scenario = Scenario::new("nack").await?;
    let subject = Subject::Consumer(
        scenario
            .client
            .consumer(&scenario.topic)
            .subscription("nack")
            .subscription_type(SubType::Exclusive)
            .durable(false)
            .negative_ack_redelivery_delay(Duration::from_millis(1))
            .subscribe()
            .await?,
    );
    scenario.publish(1..=3).await?;
    assert_eq!(subject.read(3).await, [1, 2, 3], "setup: the first reads");
    scenario.receive_across_a_cut(&subject).await?;

    scenario.publish(16..=17).await?;
    let consumer = subject.consumer();
    let nacked = tokio::time::timeout(WAIT, consumer.receive()).await??;
    let later = tokio::time::timeout(WAIT, consumer.receive()).await??;
    assert_eq!(
        [number(&nacked.payload), number(&later.payload)],
        [16, 17],
        "setup: the reads after the re-attach"
    );
    consumer.negative_ack(nacked.message_id);
    // Returns once 16 has come again, and panics if it never does.
    subject.read_through(16).await;
    scenario.close(subject).await
}

/// Control for the timeline itself: only losses count, because a durable subscription may be sent
/// a message again when its acknowledgement was still in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_consumer_loses_nothing_across_a_disconnect() -> TestResult {
    let scenario = Scenario::new("durable").await?;
    let subject = Subject::Consumer(
        scenario
            .client
            .consumer(&scenario.topic)
            .subscription("durable-control")
            .subscribe()
            .await?,
    );
    scenario.publish(1..=3).await?;
    assert_eq!(subject.read(3).await, [1, 2, 3], "setup: the first reads");
    scenario.publish(4..=6).await?;
    subject.wait_for_prefetched(3).await;
    let after = scenario.receive_across_a_cut(&subject).await?;
    let lost: Vec<u32> = (4..=15).filter(|n| !after.contains(n)).collect();
    assert!(lost.is_empty(), "lost {lost:?}, received {after:?}");
    scenario.close(subject).await
}

/// Publish `1, 2, 3…` until `stop`, then [`END`]; return the numbers the broker acknowledged.
/// `acknowledged` follows the last of them.
async fn publish_steadily(
    producer: Producer,
    stop: Arc<AtomicBool>,
    acknowledged: Arc<AtomicU32>,
) -> Result<Vec<u32>, magnetar_runtime_tokio::ClientError> {
    let mut stored = Vec::new();
    for number in 1.. {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        if producer.send(message(number)).await.is_ok() {
            stored.push(number);
            acknowledged.store(number, Ordering::SeqCst);
        }
        // The publish rate, not a synchronisation.
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    producer.send(message(END)).await?;
    producer.close().await?;
    Ok(stored)
}

/// Unload the topic [`UNLOADS`] times under a steady publish, with every connection up, and expect
/// an Exclusive consumer to receive every publish the broker acknowledged.
async fn no_loss_across_unloads(name: &str, durable: bool) -> TestResult {
    let broker = shared_broker().await?;
    let admin = AdminClient::builder()
        .service_url(broker.admin_url.parse()?)
        .timeout(WAIT)
        .build()?;
    let topic = unique_topic(name);
    // Two clients, so the producer and the consumer re-attach independently.
    let publisher = PulsarClient::builder()
        .service_url(&broker.service_url)
        .build()
        .await?;
    let client = PulsarClient::builder()
        .service_url(&broker.service_url)
        .build()
        .await?;
    let consumer = client
        .consumer(&topic)
        .subscription("unload")
        .subscription_type(SubType::Exclusive)
        .durable(durable)
        .subscribe()
        .await?;
    let stop = Arc::new(AtomicBool::new(false));
    let acknowledged = Arc::new(AtomicU32::new(0));
    let publishing = tokio::spawn(publish_steadily(
        publisher.producer(&topic).batching(0, 0).create().await?,
        stop.clone(),
        acknowledged.clone(),
    ));

    let mut received = Vec::new();
    let mut receive_past = async |target: u32| -> TestResult {
        loop {
            let message = tokio::time::timeout(WAIT, consumer.receive())
                .await
                .map_err(|_| format!("nothing past {target} within {WAIT:?}"))??;
            // Not awaited: an acknowledgement an unload drops resolves only at its own timeout.
            consumer.ack_grouped(message.message_id);
            let number = number(&message.payload);
            received.push(number);
            if number > target {
                return Ok(());
            }
        }
    };
    for _ in 0..UNLOADS {
        // Receiving a message stored after the previous unload proves the consumer is attached
        // again, so each unload detaches a consumer that is up.
        receive_past(acknowledged.load(Ordering::SeqCst) + STEADY).await?;
        admin.topic_unload(&topic).await?;
    }
    receive_past(acknowledged.load(Ordering::SeqCst) + STEADY).await?;
    stop.store(true, Ordering::SeqCst);
    let stored = tokio::time::timeout(WAIT, publishing).await???;
    receive_past(END - 1).await?;

    let unique: BTreeSet<u32> = received.iter().copied().collect();
    let lost: Vec<u32> = stored
        .iter()
        .copied()
        .filter(|number| !unique.contains(number))
        .collect();
    let summary = format!(
        "durable={durable}: {} acknowledged publishes, {} received, {} repeated, {} lost over \
         {UNLOADS} unloads",
        stored.len(),
        received.len(),
        received.len() - unique.len(),
        lost.len(),
    );
    println!("{summary}");
    // Repeats are only reported: a publish whose receipt an unload dropped is sent again, and the
    // broker, which does not deduplicate here, then stores it twice.
    assert!(
        lost.is_empty(),
        "{summary}; first lost: {:?}",
        &lost[..lost.len().min(20)]
    );
    consumer.close().await?;
    client.close().await;
    publisher.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_durable_exclusive_consumer_loses_nothing_across_topic_unloads() -> TestResult {
    no_loss_across_unloads("unload-non-durable", false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_exclusive_consumer_loses_nothing_across_topic_unloads() -> TestResult {
    no_loss_across_unloads("unload-durable", true).await
}

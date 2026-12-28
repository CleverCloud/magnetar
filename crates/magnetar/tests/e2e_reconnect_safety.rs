// SPDX-License-Identifier: Apache-2.0

//! Real Pulsar regressions for reconnect safety issues #395, #396, #398, and #403.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::BytesMut;
use common::container::Container;
use futures_util::future::join_all;
use magnetar::proto::pb::command_subscribe::SubType;
use magnetar::{OutgoingMessage, PulsarClient, SupervisorConfig};
use magnetar_proto::{FrameError, decode_one, pb};
use magnetar_runtime_tokio::ClientError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use uuid::Uuid;

mod common;

use common::pulsar::{Broker, Pulsar};

const WAIT: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Observations {
    subscribe_start_ids: Vec<Option<pb::MessageIdData>>,
    ack_sets: Vec<Vec<i64>>,
    redeliveries: usize,
}

struct ReconnectGate {
    url: String,
    cut: Arc<Notify>,
    drop_next_receipt: Arc<AtomicBool>,
    block_broker_frames: Arc<AtomicBool>,
    broker_frames_released: Arc<Notify>,
    sessions: Arc<AtomicUsize>,
    closed_sessions: Arc<AtomicUsize>,
    observations: Arc<Mutex<Observations>>,
    changed: Arc<Notify>,
}

#[derive(Clone)]
struct RelayState {
    drop_next_receipt: Arc<AtomicBool>,
    block_broker_frames: Arc<AtomicBool>,
    broker_frames_released: Arc<Notify>,
    observations: Arc<Mutex<Observations>>,
    changed: Arc<Notify>,
}

impl ReconnectGate {
    async fn spawn(upstream: String) -> Result<Self, Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let cut = Arc::new(Notify::new());
        let drop_next_receipt = Arc::new(AtomicBool::new(false));
        let block_broker_frames = Arc::new(AtomicBool::new(false));
        let broker_frames_released = Arc::new(Notify::new());
        let sessions = Arc::new(AtomicUsize::new(0));
        let closed_sessions = Arc::new(AtomicUsize::new(0));
        let observations = Arc::new(Mutex::new(Observations::default()));
        let changed = Arc::new(Notify::new());

        let task_cut = cut.clone();
        let task_drop = drop_next_receipt.clone();
        let task_block = block_broker_frames.clone();
        let task_released = broker_frames_released.clone();
        let task_sessions = sessions.clone();
        let task_closed_sessions = ToOwned::to_owned(&closed_sessions);
        let task_observations = observations.clone();
        let task_changed = changed.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(broker) = TcpStream::connect(&upstream).await else {
                    drop(client);
                    continue;
                };
                task_sessions.fetch_add(1, Ordering::SeqCst);
                task_changed.notify_waiters();
                let session_cut = task_cut.clone();
                let session_drop = task_drop.clone();
                let session_block = task_block.clone();
                let session_released = task_released.clone();
                let session_observations = task_observations.clone();
                let session_changed = task_changed.clone();
                let session_closed_sessions = ToOwned::to_owned(&task_closed_sessions);
                tokio::spawn(async move {
                    let (client_read, client_write) = client.into_split();
                    let (broker_read, broker_write) = broker.into_split();
                    let relay_state = RelayState {
                        drop_next_receipt: session_drop,
                        block_broker_frames: session_block,
                        broker_frames_released: session_released,
                        observations: session_observations,
                        changed: ToOwned::to_owned(&session_changed),
                    };
                    tokio::select! {
                        _ = relay_frames(
                            client_read,
                            broker_write,
                            Direction::ClientToBroker,
                            relay_state.clone(),
                        ) => {}
                        _ = relay_frames(
                            broker_read,
                            client_write,
                            Direction::BrokerToClient,
                            relay_state,
                        ) => {}
                        () = session_cut.notified() => {}
                    }
                    session_closed_sessions.fetch_add(1, Ordering::SeqCst);
                    session_changed.notify_waiters();
                });
            }
        });

        Ok(Self {
            url: format!("pulsar://{address}"),
            cut,
            drop_next_receipt,
            block_broker_frames,
            broker_frames_released,
            sessions,
            closed_sessions,
            observations,
            changed,
        })
    }

    fn report_timeout(
        &self,
        phase: &str,
        durable: bool,
        (lower, higher): (Option<magnetar::MessageId>, Option<magnetar::MessageId>),
        error: tokio::time::error::Elapsed,
    ) -> tokio::time::error::Elapsed {
        let observed = self.observations.lock().expect("observation lock");
        eprintln!(
            "high-ACK reconnect timeout: phase={phase} durable={durable} lower={lower:?} higher={higher:?} proxy_sessions={} proxy_closed_sessions={} decoded_subscribes={} decoded_ack_entries={} decoded_redeliveries={}: {error}",
            self.sessions.load(Ordering::SeqCst),
            self.closed_sessions.load(Ordering::SeqCst),
            observed.subscribe_start_ids.len(),
            observed.ack_sets.len(),
            observed.redeliveries,
        );
        error
    }

    fn cut_current(&self) {
        self.cut.notify_waiters();
    }

    async fn cut_current_and_wait(&self) {
        let expected_closed = self.sessions.load(Ordering::SeqCst);
        self.cut_current();
        tokio::time::timeout(WAIT, async {
            loop {
                let changed = self.changed.notified();
                if self.closed_sessions.load(Ordering::SeqCst) >= expected_closed {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("requested proxy sessions did not terminate before releasing broker frames");
    }

    fn drop_next_receipt_and_cut(&self) {
        self.drop_next_receipt.store(true, Ordering::SeqCst);
    }

    fn block_broker_frames(&self) {
        self.block_broker_frames.store(true, Ordering::SeqCst);
    }

    fn release_broker_frames(&self) {
        self.block_broker_frames.store(false, Ordering::SeqCst);
        self.broker_frames_released.notify_waiters();
    }

    async fn wait_for_sessions(&self, count: usize) {
        tokio::time::timeout(WAIT, async {
            while self.sessions.load(Ordering::SeqCst) < count {
                self.changed.notified().await;
            }
        })
        .await
        .expect("client did not establish the expected proxy session count");
    }

    async fn wait_for_subscribes(&self, count: usize) -> Vec<Option<pb::MessageIdData>> {
        tokio::time::timeout(WAIT, async {
            loop {
                let current = self
                    .observations
                    .lock()
                    .expect("observation lock")
                    .subscribe_start_ids
                    .clone();
                if current.len() >= count {
                    return current;
                }
                self.changed.notified().await;
            }
        })
        .await
        .expect("expected CommandSubscribe was not observed")
    }

    async fn wait_for_acks(&self, count: usize) -> Vec<Vec<i64>> {
        tokio::time::timeout(WAIT, async {
            loop {
                let current = self
                    .observations
                    .lock()
                    .expect("observation lock")
                    .ack_sets
                    .clone();
                if current.len() >= count {
                    return current;
                }
                self.changed.notified().await;
            }
        })
        .await
        .expect("expected CommandAck was not observed")
    }

    async fn wait_for_redeliveries(&self, count: usize) {
        tokio::time::timeout(WAIT, async {
            loop {
                if self
                    .observations
                    .lock()
                    .expect("observation lock")
                    .redeliveries
                    >= count
                {
                    return;
                }
                self.changed.notified().await;
            }
        })
        .await
        .expect("expected CommandRedeliverUnacknowledgedMessages was not observed");
    }
}

#[derive(Clone, Copy)]
enum Direction {
    ClientToBroker,
    BrokerToClient,
}

async fn relay_frames<R, W>(
    mut reader: R,
    mut writer: W,
    direction: Direction,
    state: RelayState,
) -> std::io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buffered = BytesMut::with_capacity(64 * 1024);
    loop {
        let read = reader.read_buf(&mut buffered).await?;
        if read == 0 {
            return Ok(());
        }
        loop {
            let mut candidate = buffered.clone().freeze();
            let before = candidate.len();
            let frame = match decode_one(&mut candidate) {
                Ok(frame) => frame,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return Ok(()),
            };
            let consumed = before - candidate.len();
            let raw = buffered.split_to(consumed);
            if matches!(direction, Direction::BrokerToClient) {
                while state.block_broker_frames.load(Ordering::SeqCst) {
                    let released = state.broker_frames_released.notified();
                    if !state.block_broker_frames.load(Ordering::SeqCst) {
                        break;
                    }
                    released.await;
                }
            }
            match direction {
                Direction::ClientToBroker => {
                    let mut observed = false;
                    if let Some(subscribe) = frame.command.subscribe {
                        state
                            .observations
                            .lock()
                            .expect("observation lock")
                            .subscribe_start_ids
                            .push(subscribe.start_message_id);
                        observed = true;
                    }
                    if let Some(ack) = frame.command.ack {
                        let mut observations = state.observations.lock().expect("observation lock");
                        for message_id in ack.message_id {
                            observations.ack_sets.push(message_id.ack_set);
                        }
                        observed = true;
                    }
                    if frame.command.redeliver_unacknowledged_messages.is_some() {
                        state
                            .observations
                            .lock()
                            .expect("observation lock")
                            .redeliveries += 1;
                        observed = true;
                    }
                    if observed {
                        state.changed.notify_waiters();
                    }
                }
                Direction::BrokerToClient => {
                    if frame.command.send_receipt.is_some()
                        && state.drop_next_receipt.swap(false, Ordering::SeqCst)
                    {
                        return Ok(());
                    }
                }
            }
            writer.write_all(&raw).await?;
            writer.flush().await?;
        }
    }
}

/// Start the matrix broker (`Broker::Default`, so this suite runs on every Pulsar axis CI
/// exercises, ADR-0116) with batch-index acknowledgement on, and return (`host:port`,
/// `container_handle`).
async fn start_pulsar() -> Result<(String, Container), Box<dyn std::error::Error>> {
    let broker = Pulsar::new(Broker::Default)
        .config("acknowledgmentAtBatchIndexLevelEnabled", "true")
        .start()
        .await?;
    Ok((
        format!("{}:{}", broker.host, broker.binary_port),
        broker.container,
    ))
}

fn supervisor() -> SupervisorConfig {
    SupervisorConfig {
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(200),
        mandatory_stop: Duration::from_secs(30),
        max_attempts: Some(100),
        ..SupervisorConfig::default()
    }
}

fn assert_batch_reset_errors(results: Vec<Result<magnetar::MessageId, ClientError>>) {
    for result in results {
        match result {
            Err(ClientError::SendRejected { code, message }) => {
                assert_eq!(code, -1);
                assert_eq!(
                    message,
                    "batched send cannot be replayed after connection reset"
                );
            }
            other => panic!("expected a bounded batch reset error, got {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_batched_send_futures_resolve_for_every_reset_phase()
-> Result<(), Box<dyn std::error::Error>> {
    let (upstream, _container) = start_pulsar().await?;
    let gate = ReconnectGate::spawn(upstream).await?;
    let client = PulsarClient::builder()
        .service_url(&gate.url)
        .enable_reconnect(supervisor())
        .build()
        .await?;
    let topic = format!(
        "persistent://public/default/magnetar-e2e-batch-reset-{}",
        Uuid::new_v4()
    );
    let producer = client
        .producer(&topic)
        .batching(100, 1024 * 1024)
        .batching_max_publish_delay(Duration::from_secs(30))
        .create()
        .await?;
    // A successful non-batched receipt is the readiness barrier after each accepted proxy
    // session. `wait_for_sessions` alone observes TCP accept before the reconnect handshake and
    // producer rebuild have necessarily completed.
    let readiness_probe = client.producer(&topic).create().await?;

    // Before flush: both eager SendFuts are present in the batch container when the socket drops.
    let preflush: Vec<_> = [b"pre-a".as_slice(), b"pre-b".as_slice()]
        .into_iter()
        .map(|payload| producer.send(OutgoingMessage::with_payload(payload.to_vec()).into()))
        .collect();
    gate.cut_current();
    let preflush_results = tokio::time::timeout(WAIT, join_all(preflush)).await?;
    assert_batch_reset_errors(preflush_results);
    gate.wait_for_sessions(2).await;
    tokio::time::timeout(
        WAIT,
        readiness_probe
            .send(OutgoingMessage::with_payload(b"ready-after-preflush".to_vec()).into()),
    )
    .await??;

    // After flush, before receipt: suppress the ranged receipt and close that session.
    let flushed: Vec<_> = [b"flush-a".as_slice(), b"flush-b".as_slice()]
        .into_iter()
        .map(|payload| producer.send(OutgoingMessage::with_payload(payload.to_vec()).into()))
        .collect();
    gate.drop_next_receipt_and_cut();
    let (flush_result, flushed_results) = tokio::time::timeout(WAIT, async {
        tokio::join!(producer.flush(), join_all(flushed))
    })
    .await?;
    flush_result?;
    assert_batch_reset_errors(flushed_results);
    gate.wait_for_sessions(3).await;
    tokio::time::timeout(
        WAIT,
        readiness_probe.send(OutgoingMessage::with_payload(b"ready-after-flush".to_vec()).into()),
    )
    .await??;

    // After receipt: every SendFut succeeds before the cut and remains resolved across it.
    let control: Vec<_> = [b"ok-a".as_slice(), b"ok-b".as_slice()]
        .into_iter()
        .map(|payload| producer.send(OutgoingMessage::with_payload(payload.to_vec()).into()))
        .collect();
    let (flush_result, control_results) = tokio::time::timeout(WAIT, async {
        tokio::join!(producer.flush(), join_all(control))
    })
    .await?;
    flush_result?;
    for result in control_results {
        result?;
    }
    gate.cut_current();
    gate.wait_for_sessions(4).await;

    // A receipt on the fourth session proves the cut happened after the ranged receipt was
    // applied rather than merely leaving the previous successful futures undisturbed.
    tokio::time::timeout(
        WAIT,
        readiness_probe.send(OutgoingMessage::with_payload(b"ready-after-receipt".to_vec()).into()),
    )
    .await??;

    readiness_probe.close().await?;
    producer.close().await?;
    client.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
// One linear proxy timeline makes the durable and non-durable reattach frames unambiguous.
#[allow(clippy::too_many_lines)]
async fn e2e_partial_batch_ack_and_durable_cursor_survive_reconnect()
-> Result<(), Box<dyn std::error::Error>> {
    let (upstream, _container) = start_pulsar().await?;
    let gate = ReconnectGate::spawn(upstream).await?;
    let client = PulsarClient::builder()
        .service_url(&gate.url)
        .enable_reconnect(supervisor())
        .build()
        .await?;
    let topic = format!(
        "persistent://public/default/magnetar-e2e-ack-reset-{}",
        Uuid::new_v4()
    );
    let subscription = format!("magnetar-e2e-ack-reset-{}", Uuid::new_v4());
    let consumer = client
        .consumer(&topic)
        .subscription(&subscription)
        .subscription_type(SubType::Shared)
        .start_message_id(magnetar::proto::MessageId::EARLIEST)
        .subscribe()
        .await?;
    let producer = client
        .producer(&topic)
        .batching(4, 1024 * 1024)
        .batching_max_publish_delay(Duration::from_secs(30))
        .create()
        .await?;

    let sends: Vec<_> = (0..4)
        .map(|index| {
            producer
                .send(OutgoingMessage::with_payload(format!("batch-{index}").into_bytes()).into())
        })
        .collect();
    for result in join_all(sends).await {
        result?;
    }
    let mut original = Vec::new();
    for _ in 0..4 {
        original.push(tokio::time::timeout(WAIT, consumer.receive()).await??);
    }

    gate.cut_current();
    gate.wait_for_sessions(2).await;
    let subscribes = gate.wait_for_subscribes(2).await;
    let initial = subscribes[0]
        .as_ref()
        .expect("the fresh durable subscribe must retain its explicit start_message_id");
    assert_eq!((initial.ledger_id, initial.entry_id), (u64::MAX, u64::MAX));
    assert!(
        subscribes[1].is_none(),
        "the durable reattach must omit the local start_message_id (#398)"
    );

    // Drain the broker's reconnect redelivery before exercising a stale pre-reset MessageId.
    for _ in 0..4 {
        let _ = tokio::time::timeout(WAIT, consumer.receive()).await??;
    }
    let ack_count = gate
        .observations
        .lock()
        .expect("observation lock")
        .ack_sets
        .len();
    consumer.ack(original[0].message_id).await?;
    let ack_sets = gate.wait_for_acks(ack_count + 1).await;
    let stale_id = original[0].message_id;
    let all_unacked = (1_u64 << stale_id.batch_size) - 1;
    let expected_ack_set = vec![(all_unacked & !(1_u64 << stale_id.batch_index)) as i64];
    assert_eq!(
        ack_sets[ack_count], expected_ack_set,
        "a stale individual batch ack must clear exactly its requested index (#396)"
    );

    consumer.negative_ack(original[1].message_id);
    let redelivered = tokio::time::timeout(WAIT, consumer.receive()).await??;
    assert_eq!(
        redelivered.message_id.ledger_id,
        original[1].message_id.ledger_id
    );
    assert_eq!(
        redelivered.message_id.entry_id,
        original[1].message_id.entry_id
    );

    consumer.close().await?;
    let non_durable_subscribe_index = gate
        .observations
        .lock()
        .expect("observation lock")
        .subscribe_start_ids
        .len();
    let non_durable = client
        .consumer(&topic)
        .subscription(format!("magnetar-e2e-non-durable-{}", Uuid::new_v4()))
        .subscription_type(SubType::Exclusive)
        .durable(false)
        .start_message_id(magnetar::proto::MessageId::EARLIEST)
        .subscribe()
        .await?;
    let subscribes = gate
        .wait_for_subscribes(non_durable_subscribe_index + 1)
        .await;
    let non_durable_initial = subscribes[non_durable_subscribe_index]
        .as_ref()
        .expect("the fresh non-durable subscribe must retain its explicit start_message_id");
    assert_eq!(
        (non_durable_initial.ledger_id, non_durable_initial.entry_id),
        (u64::MAX, u64::MAX)
    );

    let plain_producer = client.producer(&topic).create().await?;
    plain_producer
        .send(OutgoingMessage::with_payload(b"non-durable".to_vec()).into())
        .await?;
    // The consumer starts at the earliest message: read past the topic's earlier batch.
    let non_durable_message = loop {
        let message = tokio::time::timeout(WAIT, non_durable.receive()).await??;
        non_durable.ack(message.message_id).await?;
        if message.payload.as_ref() == b"non-durable" {
            break message;
        }
    };

    gate.cut_current();
    gate.wait_for_sessions(3).await;
    let subscribes = gate
        .wait_for_subscribes(non_durable_subscribe_index + 2)
        .await;
    let resumed = subscribes[non_durable_subscribe_index + 1]
        .as_ref()
        .expect("a non-durable Exclusive reattach must send the position it resumes from");
    assert_eq!(
        (resumed.ledger_id, resumed.entry_id),
        (
            non_durable_message.message_id.ledger_id,
            non_durable_message.message_id.entry_id
        ),
        "a non-durable Exclusive reattach resumes behind the last message handed over (#958)"
    );
    plain_producer
        .send(OutgoingMessage::with_payload(b"after-reattach".to_vec()).into())
        .await?;
    let after_reattach = tokio::time::timeout(WAIT, non_durable.receive()).await??;
    assert_eq!(
        after_reattach.payload.as_ref(),
        b"after-reattach",
        "neither the topic's earlier messages nor the last one handed over may come back"
    );

    non_durable.close().await?;
    plain_producer.close().await?;
    producer.close().await?;
    client.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "temporary: intermittent ACK/NACK reconnect result; see docs/follow-ups.md §29 and ADR-0046 (apache/pulsar#26924 is an unproven lead)"]
async fn e2e_unconfirmed_high_ack_never_skips_nacked_lower_message()
-> Result<(), Box<dyn std::error::Error>> {
    let (upstream, _container) = start_pulsar().await?;
    exercise_unconfirmed_high_ack_reconnect(upstream.clone(), false).await?;
    exercise_unconfirmed_high_ack_reconnect(upstream, true).await?;
    Ok(())
}

async fn exercise_unconfirmed_high_ack_reconnect(
    upstream: String,
    durable: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let gate = ReconnectGate::spawn(upstream).await?;
    let client = PulsarClient::builder()
        .service_url(&gate.url)
        .enable_reconnect(supervisor())
        .build()
        .await?;
    let topic = format!(
        "persistent://public/default/magnetar-e2e-unconfirmed-ack-{}",
        Uuid::new_v4()
    );
    let consumer = client
        .consumer(&topic)
        .subscription(format!("magnetar-e2e-unconfirmed-ack-{}", Uuid::new_v4()))
        .subscription_type(SubType::Shared)
        .durable(durable)
        .negative_ack_redelivery_delay(Duration::from_millis(1))
        .start_message_id(magnetar::proto::MessageId::EARLIEST)
        .subscribe()
        .await?;
    let producer = client.producer(&topic).create().await?;

    producer
        .send(OutgoingMessage::with_payload(b"lower".to_vec()).into())
        .await?;
    producer
        .send(OutgoingMessage::with_payload(b"higher".to_vec()).into())
        .await?;
    let lower = tokio::time::timeout(WAIT, consumer.receive())
        .await
        .map_err(|error| gate.report_timeout("receive-lower", durable, (None, None), error))??;
    let lower_id = lower.message_id;
    let higher = tokio::time::timeout(WAIT, consumer.receive())
        .await
        .map_err(|error| {
            gate.report_timeout("receive-higher", durable, (Some(lower_id), None), error)
        })??;
    assert!(
        higher.message_id > lower.message_id,
        "the regression requires the acknowledged message to be above the nacked message"
    );

    let ack_count = gate
        .observations
        .lock()
        .expect("observation lock")
        .ack_sets
        .len();
    let redelivery_count = gate
        .observations
        .lock()
        .expect("observation lock")
        .redeliveries;
    gate.block_broker_frames();
    let ack_consumer = consumer.clone();
    let higher_id = higher.message_id;
    let ack_task = tokio::spawn(async move { ack_consumer.ack(higher_id).await });
    let _ = gate.wait_for_acks(ack_count + 1).await;
    consumer.negative_ack(lower.message_id);
    gate.wait_for_redeliveries(redelivery_count + 1).await;

    gate.cut_current_and_wait().await;
    gate.release_broker_frames();
    gate.wait_for_sessions(2).await;
    let ids = (Some(lower_id), Some(higher.message_id));
    let ack_result = tokio::time::timeout(WAIT, ack_task)
        .await
        .map_err(|error| gate.report_timeout("held-ack", durable, ids, error))??;
    assert!(
        ack_result.is_err(),
        "the held CommandAckResponse must leave the local ack unconfirmed"
    );
    let subscribes = gate.wait_for_subscribes(2).await;
    if durable {
        assert!(
            subscribes[1].is_none(),
            "the durable control must defer to the broker cursor"
        );
    } else {
        let start = subscribes[1]
            .as_ref()
            .expect("the non-durable reattach must retain its original start position");
        assert_eq!((start.ledger_id, start.entry_id), (u64::MAX, u64::MAX));
    }

    tokio::time::timeout(WAIT, async {
        loop {
            let message = consumer.receive().await?;
            if message.message_id == lower_id {
                return Ok::<(), ClientError>(());
            }
        }
    })
    .await
    .map_err(|error| gate.report_timeout("replay-lower", durable, ids, error))??;

    consumer.close().await?;
    producer.close().await?;
    client.close().await;
    Ok(())
}

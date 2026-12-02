// SPDX-License-Identifier: Apache-2.0

//! Issue #935 (ADR-0157) — tokio ↔ moonpool equivalence of the engine-level re-home of an
//! ESTABLISHED producer and consumer.
//!
//! ADR-0024 layer (d). `handle_rehome_equivalence.rs` pins the proto take / adopt / restore
//! primitives on both engines' `ConnectionShared`; this file drives the engines' own retry
//! legs end to end: two scripted loopback brokers, a real client per engine, the topic's
//! bundle moving from broker A to broker B. Each engine must resolve the owner through its
//! client routing, move the producer and the consumer onto its connection to B under the same
//! client-wide ids, replay the send queued while detached, keep the consumer's receive queue,
//! and leave A with nothing more to do. The broker-side observations of both runs must be
//! identical.

#![forbid(unsafe_code)]
#![allow(clippy::too_many_lines)]

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    ConnectionConfig, CreateProducerRequest, FrameError, HandleState, OperationRetryConfig,
    SubscribeRequest, SupervisorConfig, decode_one, encode_command, encode_payload, pb,
};
use moonpool_core::TokioProviders;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

const HANG_GUARD: Duration = Duration::from_secs(20);
/// Broker index of the bootstrap broker.
const A: usize = 0;
/// Broker index of the broker the bundle moves to.
const B: usize = 1;
const PRODUCER_TOPIC: &str = "persistent://public/default/diff-rehome-producer";
const CONSUMER_TOPIC: &str = "persistent://public/default/diff-rehome-consumer";

/// One frame a broker received, as the comparison needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    broker: usize,
    kind: &'static str,
    id: u64,
    epoch: Option<u64>,
}

#[derive(Default)]
struct Inbox {
    frames: Mutex<VecDeque<BytesMut>>,
    notify: Notify,
}

/// Both brokers' script and log.
#[derive(Default)]
struct World {
    urls: Mutex<Vec<String>>,
    /// The broker that owns every topic.
    owner: AtomicUsize,
    /// Messages broker A pushes on a consumer's first `CommandFlow`.
    push_on_first_flow: AtomicUsize,
    accepts: [AtomicUsize; 2],
    seen: Mutex<Vec<Seen>>,
    inboxes: [Mutex<Vec<Arc<Inbox>>>; 2],
}

impl World {
    fn url(&self, broker: usize) -> String {
        self.urls.lock()[broker].clone()
    }

    fn seen(&self, kind: &str) -> Vec<Seen> {
        self.seen
            .lock()
            .iter()
            .filter(|s| s.kind == kind)
            .cloned()
            .collect()
    }

    /// Push `command` to every session of `broker`.
    fn inject(&self, broker: usize, command: &pb::BaseCommand) {
        for inbox in self.inboxes[broker].lock().iter() {
            let mut frame = BytesMut::new();
            encode_command(&mut frame, command).expect("encode injected frame");
            inbox.frames.lock().push_back(frame);
            inbox.notify.notify_one();
        }
    }
}

fn emit(out: &mut BytesMut, command: &pb::BaseCommand) {
    encode_command(out, command).expect("encode");
}

fn emit_not_served(out: &mut BytesMut, request_id: u64) {
    emit(
        out,
        &pb::BaseCommand {
            r#type: pb::base_command::Type::Error as i32,
            error: Some(pb::CommandError {
                request_id,
                error: pb::ServerError::ServiceNotReady as i32,
                message: "Namespace bundle is not served by this instance".to_owned(),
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

fn emit_message(out: &mut BytesMut, consumer_id: u64, entry_id: u64) {
    let command = pb::BaseCommand {
        r#type: pb::base_command::Type::Message as i32,
        message: Some(pb::CommandMessage {
            consumer_id,
            message_id: pb::MessageIdData {
                ledger_id: 9,
                entry_id,
                ..Default::default()
            },
            redelivery_count: Some(0),
            ack_set: vec![],
            consumer_epoch: None,
        }),
        ..Default::default()
    };
    let metadata = pb::MessageMetadata {
        producer_name: "diff-rehome".to_owned(),
        sequence_id: entry_id,
        publish_time: 0,
        ..Default::default()
    };
    encode_payload(
        out,
        &command,
        &metadata,
        format!("queued-{entry_id}").as_bytes(),
    )
    .expect("encode message");
}

#[derive(Default)]
struct Session {
    live_producers: HashSet<u64>,
    flowed: HashSet<u64>,
}

fn answer(
    world: &World,
    broker: usize,
    session: &mut Session,
    frame: &magnetar_proto::Frame,
    out: &mut BytesMut,
) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    let command = &frame.command;
    let owner = world.owner.load(Ordering::SeqCst);
    let record = |kind: &'static str, id: u64, epoch: Option<u64>| {
        world.seen.lock().push(Seen {
            broker,
            kind,
            id,
            epoch,
        });
    };
    match kind {
        pb::base_command::Type::Connect => emit(
            out,
            &pb::BaseCommand {
                r#type: pb::base_command::Type::Connected as i32,
                connected: Some(pb::CommandConnected {
                    server_version: "magnetar-diff-rehome".to_owned(),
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
            let Some(lookup) = &command.lookup_topic else {
                return;
            };
            let broker_service_url = (broker != owner).then(|| world.url(owner));
            emit(
                out,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::LookupResponse as i32,
                    lookup_topic_response: Some(pb::CommandLookupTopicResponse {
                        broker_service_url,
                        broker_service_url_tls: None,
                        response: Some(
                            pb::command_lookup_topic_response::LookupType::Connect as i32,
                        ),
                        request_id: lookup.request_id,
                        authoritative: Some(true),
                        error: None,
                        message: None,
                        proxy_through_service_url: Some(false),
                    }),
                    ..Default::default()
                },
            );
        }
        pb::base_command::Type::Producer => {
            let Some(open) = &command.producer else {
                return;
            };
            record("producer", open.producer_id, open.epoch);
            if broker != owner {
                emit_not_served(out, open.request_id);
                return;
            }
            session.live_producers.insert(open.producer_id);
            emit(
                out,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::ProducerSuccess as i32,
                    producer_success: Some(pb::CommandProducerSuccess {
                        request_id: open.request_id,
                        producer_name: "diff-rehome-producer".to_owned(),
                        last_sequence_id: Some(-1),
                        schema_version: None,
                        topic_epoch: Some(0),
                        producer_ready: Some(true),
                    }),
                    ..Default::default()
                },
            );
        }
        pb::base_command::Type::Send => {
            let Some(send) = &command.send else { return };
            record("send", send.producer_id, None);
            if !session.live_producers.contains(&send.producer_id) {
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
                            ledger_id: u64::try_from(broker).expect("index") + 1,
                            entry_id: send.sequence_id,
                            ..Default::default()
                        }),
                        highest_sequence_id: None,
                    }),
                    ..Default::default()
                },
            );
        }
        pb::base_command::Type::Subscribe => {
            let Some(subscribe) = &command.subscribe else {
                return;
            };
            record("subscribe", subscribe.consumer_id, None);
            if broker == owner {
                emit_success(out, subscribe.request_id);
            } else {
                emit_not_served(out, subscribe.request_id);
            }
        }
        pb::base_command::Type::Flow => {
            let Some(flow) = &command.flow else { return };
            if broker == A && session.flowed.insert(flow.consumer_id) {
                let n = world.push_on_first_flow.swap(0, Ordering::SeqCst);
                for entry_id in 0..n {
                    emit_message(out, flow.consumer_id, entry_id as u64);
                }
            }
        }
        pb::base_command::Type::Ack => {
            let Some(ack) = &command.ack else { return };
            record("ack", ack.consumer_id, None);
            emit(
                out,
                &pb::BaseCommand {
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
                },
            );
        }
        pb::base_command::Type::CloseProducer => {
            if let Some(close) = &command.close_producer {
                session.live_producers.remove(&close.producer_id);
                emit_success(out, close.request_id);
            }
        }
        pb::base_command::Type::CloseConsumer => {
            if let Some(close) = &command.close_consumer {
                emit_success(out, close.request_id);
            }
        }
        _ => {}
    }
}

async fn run_session(mut stream: tokio::net::TcpStream, world: Arc<World>, broker: usize) {
    world.accepts[broker].fetch_add(1, Ordering::SeqCst);
    let inbox = Arc::new(Inbox::default());
    world.inboxes[broker].lock().push(inbox.clone());
    let mut read_buf = BytesMut::with_capacity(8 * 1024);
    let mut out = BytesMut::with_capacity(8 * 1024);
    let mut session = Session::default();
    loop {
        loop {
            let mut framed = read_buf.clone().freeze();
            let before = framed.len();
            let frame = match decode_one(&mut framed) {
                Ok(frame) => frame,
                Err(FrameError::Incomplete { .. }) => break,
                Err(_) => return,
            };
            let consumed = before - framed.len();
            let _ = read_buf.split_to(consumed);
            answer(&world, broker, &mut session, &frame, &mut out);
        }
        let injected: Vec<BytesMut> = inbox.frames.lock().drain(..).collect();
        for frame in injected {
            // A broker-side close drops the registration, as a real broker's unload does.
            if let Ok(decoded) = decode_one(&mut frame.clone().freeze())
                && let Some(close) = &decoded.command.close_producer
            {
                session.live_producers.remove(&close.producer_id);
            }
            out.extend_from_slice(&frame);
        }
        if !out.is_empty() {
            if stream.write_all(&out).await.is_err() || stream.flush().await.is_err() {
                return;
            }
            out.clear();
        }
        tokio::select! {
            read = stream.read_buf(&mut read_buf) => match read {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            },
            () = inbox.notify.notified() => {}
        }
    }
}

async fn spawn_broker(world: &Arc<World>, index: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("broker bind");
    let url = format!("pulsar://{}", listener.local_addr().expect("local_addr"));
    let world = world.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(run_session(stream, world.clone(), index));
        }
    });
    url
}

async fn two_brokers() -> Arc<World> {
    let world = Arc::new(World::default());
    let a = spawn_broker(&world, A).await;
    let b = spawn_broker(&world, B).await;
    *world.urls.lock() = vec![a, b];
    world.push_on_first_flow.store(2, Ordering::SeqCst);
    world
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

fn subscribe_request() -> SubscribeRequest {
    SubscribeRequest {
        topic: CONSUMER_TOPIC.to_owned(),
        subscription: "diff-rehome".to_owned(),
        sub_type: pb::command_subscribe::SubType::Exclusive,
        receiver_queue_size: 10,
        ..Default::default()
    }
}

fn close_producer(producer_id: u64) -> pb::BaseCommand {
    pb::BaseCommand {
        r#type: pb::base_command::Type::CloseProducer as i32,
        close_producer: Some(pb::CommandCloseProducer {
            producer_id,
            request_id: 0,
            assigned_broker_service_url: None,
            assigned_broker_service_url_tls: None,
        }),
        ..Default::default()
    }
}

fn close_consumer(consumer_id: u64) -> pb::BaseCommand {
    pb::BaseCommand {
        r#type: pb::base_command::Type::CloseConsumer as i32,
        close_consumer: Some(pb::CommandCloseConsumer {
            consumer_id,
            request_id: 0,
            assigned_broker_service_url: None,
            assigned_broker_service_url_tls: None,
        }),
        ..Default::default()
    }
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

/// What one engine's run looked like from the brokers and from the client.
#[derive(Debug, PartialEq, Eq)]
struct Observation {
    /// `(broker, producer id, epoch)` of every `CommandProducer`, in arrival order.
    producer_opens: Vec<(usize, u64, Option<u64>)>,
    /// `(broker, consumer id)` of every `CommandSubscribe`, in arrival order.
    subscribes: Vec<(usize, u64)>,
    /// The broker each `CommandSend` reached, in arrival order.
    sends: Vec<usize>,
    /// The broker each `CommandAck` reached.
    acks: Vec<usize>,
    /// Ledger of the send queued while the producer was detached (the receipting broker + 1).
    detached_send_ledger: u64,
    /// Payloads the consumer received after the move.
    received: Vec<Vec<u8>>,
    /// Sessions each broker accepted.
    accepts: [usize; 2],
    producer_state: HandleState,
    consumer_state: HandleState,
}

fn observe(world: &World) -> Observation {
    Observation {
        producer_opens: world
            .seen("producer")
            .into_iter()
            .map(|s| (s.broker, s.id, s.epoch))
            .collect(),
        subscribes: world
            .seen("subscribe")
            .into_iter()
            .map(|s| (s.broker, s.id))
            .collect(),
        sends: world.seen("send").into_iter().map(|s| s.broker).collect(),
        acks: world.seen("ack").into_iter().map(|s| s.broker).collect(),
        detached_send_ledger: 0,
        received: Vec::new(),
        accepts: [
            world.accepts[A].load(Ordering::SeqCst),
            world.accepts[B].load(Ordering::SeqCst),
        ],
        producer_state: HandleState::Closed,
        consumer_state: HandleState::Closed,
    }
}

async fn run_tokio() -> Observation {
    use magnetar_runtime_tokio::Client;
    let world = two_brokers().await;
    let client = tokio::time::timeout(
        HANG_GUARD,
        Client::connect(&world.url(A), ConnectionConfig::default()),
    )
    .await
    .expect("tokio connect did not time out")
    .expect("tokio connect ok")
    .with_operation_retry(policy());
    let producer = client
        .open_producer(CreateProducerRequest {
            topic: PRODUCER_TOPIC.to_owned(),
            ..Default::default()
        })
        .await
        .expect("tokio open_producer");
    producer.send(outgoing(b"on-a")).await.expect("first send");
    let consumer = client
        .subscribe(subscribe_request())
        .await
        .expect("tokio subscribe");
    wait_for(|| consumer.available_in_queue() == 2).await;

    // Producer first, then consumer: each leg runs to completion before the next move, so the
    // broker-side arrival order is the same on both engines.
    world.owner.store(B, Ordering::SeqCst);
    world.inject(A, &close_producer(producer.handle().0));
    wait_for(|| !producer.is_ready()).await;
    let detached = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"detached")))
        .await
        .expect("detached send did not time out")
        .expect("detached send published by the new owner");
    world.inject(A, &close_consumer(consumer.handle().0));
    wait_for(|| world.seen("subscribe").iter().any(|s| s.broker == B)).await;
    wait_for(|| consumer.state() == HandleState::Ready).await;
    let mut received = Vec::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("queued message survives the move");
        received.push(message.payload.to_vec());
        consumer.ack(message.message_id).await.expect("ack on B");
    }
    let mut observation = observe(&world);
    observation.detached_send_ledger = detached.ledger_id;
    observation.received = received;
    observation.producer_state = producer.state();
    observation.consumer_state = consumer.state();
    client.close().await;
    observation
}

async fn run_moonpool() -> Observation {
    use magnetar_runtime_moonpool::{Client, MoonpoolEngine};
    let world = two_brokers().await;
    let engine = MoonpoolEngine::new(TokioProviders::new());
    let config = ConnectionConfig {
        supervisor: Some(SupervisorConfig::default()),
        ..ConnectionConfig::default()
    };
    let addr = world.url(A).trim_start_matches("pulsar://").to_owned();
    let client = tokio::time::timeout(
        HANG_GUARD,
        Client::connect_plain_supervised(&engine, &addr, config, None, None),
    )
    .await
    .expect("moonpool connect did not time out")
    .expect("moonpool connect ok")
    .with_operation_retry(policy());
    let producer = client
        .open_producer(CreateProducerRequest {
            topic: PRODUCER_TOPIC.to_owned(),
            ..Default::default()
        })
        .await
        .expect("moonpool open_producer");
    producer.send(outgoing(b"on-a")).await.expect("first send");
    let consumer = client
        .subscribe(subscribe_request())
        .await
        .expect("moonpool subscribe");
    wait_for(|| consumer.available_in_queue() == 2).await;

    world.owner.store(B, Ordering::SeqCst);
    world.inject(A, &close_producer(producer.handle().0));
    wait_for(|| !producer.is_ready()).await;
    let detached = tokio::time::timeout(HANG_GUARD, producer.send(outgoing(b"detached")))
        .await
        .expect("detached send did not time out")
        .expect("detached send published by the new owner");
    world.inject(A, &close_consumer(consumer.handle().0));
    wait_for(|| world.seen("subscribe").iter().any(|s| s.broker == B)).await;
    wait_for(|| consumer.state() == HandleState::Ready).await;
    let mut received = Vec::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("queued message survives the move");
        received.push(message.payload.to_vec());
        consumer.ack(message.message_id).await.expect("ack on B");
    }
    let mut observation = observe(&world);
    observation.detached_send_ledger = detached.ledger_id;
    observation.received = received;
    observation.producer_state = producer.state();
    observation.consumer_state = consumer.state();
    client.close().await;
    observation
}

/// Both engines re-home an established producer and consumer onto the owning broker
/// identically: same client-wide ids and epochs on the same brokers, the detached send
/// published by B, the receive queue delivered after the move, the acks answered by B.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tokio_and_moonpool_rehome_established_handles_identically() {
    let tokio_run = run_tokio().await;
    let moonpool_run = tokio::task::LocalSet::new().run_until(run_moonpool()).await;

    assert_eq!(
        tokio_run, moonpool_run,
        "tokio and moonpool diverged on the re-home:\n\
         tokio    = {tokio_run:#?}\n\
         moonpool = {moonpool_run:#?}",
    );
    // The shared contract both satisfy: the last open and the detached send land on B.
    let last_open = tokio_run.producer_opens.last().copied();
    assert!(
        matches!(last_open, Some((B, _, Some(epoch))) if epoch >= 2),
        "re-homed onto B with the next epoch: {:?}",
        tokio_run.producer_opens
    );
    assert_eq!(tokio_run.detached_send_ledger, 2, "receipted by B");
    assert_eq!(tokio_run.sends, vec![A, B]);
    assert_eq!(tokio_run.acks, vec![B, B]);
    assert_eq!(
        tokio_run.received,
        vec![b"queued-0".to_vec(), b"queued-1".to_vec()]
    );
    assert_eq!(tokio_run.accepts, [1, 1], "one dial to B, no other");
    assert_eq!(tokio_run.producer_state, HandleState::Ready);
    assert_eq!(tokio_run.consumer_state, HandleState::Ready);
}

// SPDX-License-Identifier: Apache-2.0

//! Issue #935 — an ESTABLISHED producer or consumer follows its topic's bundle to the broker
//! that now owns it: the retry leg resolves the owner the way an open does (authoritative
//! lookup, redirect chase, pool) and, when that owner is another broker, moves the handle —
//! slot, pending sends, receive queue and wakers — onto the owner's connection (ADR-0157).
//! Moonpool engine over `TokioProviders` in a `LocalSet`, two scripted loopback brokers and
//! the production supervised driver loop.
//!
//! Each test pairs with a same-named test in
//! `crates/magnetar-runtime-tokio/tests/handle_rehome.rs` so
//! `cargo run -p xtask -- check-runtime-test-parity` stays balanced 1:1 (ADR-0024).
//! Layer (c) of the test policy. The tokio `from_socket` client maps to a pool-less
//! [`Client::connect_plain`] client here: neither has routing to re-home through.

#![forbid(unsafe_code)]
#![allow(clippy::too_many_lines)]

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::{
    ConnectionConfig, CreateProducerRequest, FrameError, HandleState, OperationRetryConfig,
    RequestId, SubscribeRequest, SupervisorConfig, decode_one, encode_command, encode_payload, pb,
};
use magnetar_runtime_moonpool::{ClientError, MoonpoolEngine};
use moonpool_core::TokioProviders;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

mod common;
use common::HANG_GUARD;

/// Bound of a receive that waits on a re-attach, so a re-attach that never completes fails in
/// seconds rather than after `HANG_GUARD`.
const RECEIVE_GUARD: Duration = Duration::from_secs(20);

/// How late a slow re-subscribe is answered (`World::slow_resubscribes`).
const SLOW_REPLY: Duration = Duration::from_millis(100);

type Client = magnetar_runtime_moonpool::Client<TokioProviders>;
type Producer = magnetar_runtime_moonpool::Producer<TokioProviders>;
type Consumer = magnetar_runtime_moonpool::Consumer<TokioProviders>;

/// Run a test body on a `LocalSet`, where the moonpool `TokioProviders` spawn their tasks.
async fn in_local_set(body: impl std::future::Future<Output = ()>) {
    tokio::task::LocalSet::new().run_until(body).await;
}

/// Broker index of the bootstrap broker.
const A: usize = 0;
/// Broker index of the second broker.
const B: usize = 1;

/// One frame a broker received, as the test needs to see it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    broker: usize,
    /// Accept order of the session on that broker.
    session: usize,
    kind: &'static str,
    /// Producer or consumer id.
    id: u64,
    /// `CommandProducer.epoch`, when relevant.
    epoch: Option<u64>,
    /// `CommandProducer.producer_name`, when relevant.
    name: Option<String>,
}

/// Frames the test pushes to every live session of one broker.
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
    /// A non-owner answers a lookup with `Redirect` to the owner instead of `Connect`.
    redirect: AtomicBool,
    /// Broker A leaves every lookup unanswered.
    blackhole_lookups_on_a: AtomicBool,
    /// Broker B leaves every `CommandProducer` unanswered.
    hold_producers_on_b: AtomicBool,
    /// The owner rejects this many re-attaching `CommandProducer`s / re-`CommandSubscribe`s.
    owner_rejects: AtomicUsize,
    /// The next this many re-`CommandSubscribe`s of an already subscribed consumer are left
    /// unanswered by whichever broker receives them: a broker that accepts the frame and
    /// never replies (#936).
    silent_resubscribes: AtomicUsize,
    /// The next this many answered re-`CommandSubscribe`s are answered after [`SLOW_REPLY`]:
    /// a broker that answers, but later than the retry leg's timer resolution, which a loopback
    /// answer otherwise always beats (#936).
    slow_resubscribes: AtomicUsize,
    /// Messages a broker pushes on a consumer's first `CommandFlow` of a session; the first
    /// such flow takes them all.
    push_on_first_flow: AtomicUsize,
    /// Broker A accepts the next `CommandSeek` and hands the topic to broker B in the same
    /// breath, as a bundle unloading right after the seek does.
    move_on_seek: AtomicBool,
    /// Leave every `CommandAck` unanswered.
    blackhole_acks: AtomicBool,
    /// Proxy mode: broker A is a Pulsar proxy and this logical broker owns every topic. Lookups
    /// answer `proxy_through_service_url = true`, and only a session whose `CommandConnect`
    /// names the owner serves producers.
    proxied_owner: Mutex<Option<String>>,
    accepts: [AtomicUsize; 2],
    seen: Mutex<Vec<Seen>>,
    inboxes: [Mutex<Vec<Arc<Inbox>>>; 2],
}

impl World {
    fn url(&self, broker: usize) -> String {
        self.urls.lock()[broker].clone()
    }

    fn seen(&self, broker: usize, kind: &str) -> Vec<Seen> {
        self.seen
            .lock()
            .iter()
            .filter(|s| s.broker == broker && s.kind == kind)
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

    fn take_owner_reject(&self) -> bool {
        take_one(&self.owner_rejects)
    }

    fn take_silent_resubscribe(&self) -> bool {
        take_one(&self.silent_resubscribes)
    }

    fn take_slow_resubscribe(&self) -> bool {
        take_one(&self.slow_resubscribes)
    }
}

/// Take one unit of a budget, if any is left. A compare-exchange loop rather than
/// `fetch_update`, which newer toolchains deprecate in favour of `try_update` (not available
/// at the 1.95 MSRV).
fn take_one(budget: &AtomicUsize) -> bool {
    let mut remaining = budget.load(Ordering::SeqCst);
    while remaining > 0 {
        match budget.compare_exchange(remaining, remaining - 1, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(_) => return true,
            Err(current) => remaining = current,
        }
    }
    false
}

fn emit(out: &mut BytesMut, command: &pb::BaseCommand) {
    encode_command(out, command).expect("encode");
}

fn emit_error(out: &mut BytesMut, request_id: u64) {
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
        producer_name: "rehome".to_owned(),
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

/// Per-session broker state.
#[derive(Default)]
struct Session {
    /// `CommandConnect.proxy_to_broker_url` of this session.
    proxy_to: Option<String>,
    live_producers: HashSet<u64>,
    flowed: HashSet<u64>,
    /// Hold the pending output back this long before writing it (a slow answer).
    reply_delay: Option<Duration>,
}

fn answer(
    world: &World,
    broker: usize,
    session_index: usize,
    session: &mut Session,
    frame: &magnetar_proto::Frame,
    out: &mut BytesMut,
) {
    let Ok(kind) = pb::base_command::Type::try_from(frame.command.r#type) else {
        return;
    };
    let command = &frame.command;
    let owner = world.owner.load(Ordering::SeqCst);
    let record = |kind: &'static str, id: u64, epoch: Option<u64>, name: Option<String>| {
        world.seen.lock().push(Seen {
            broker,
            session: session_index,
            kind,
            id,
            epoch,
            name,
        });
    };
    let proxied_owner = world.proxied_owner.lock().clone();
    match kind {
        pb::base_command::Type::Connect => {
            session.proxy_to = command
                .connect
                .as_ref()
                .and_then(|connect| connect.proxy_to_broker_url.clone());
            emit(
                out,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::Connected as i32,
                    connected: Some(pb::CommandConnected {
                        server_version: "magnetar-handle-rehome".to_owned(),
                        protocol_version: Some(21),
                        max_message_size: Some(5 * 1024 * 1024),
                        feature_flags: Some(pb::FeatureFlags::default()),
                    }),
                    ..Default::default()
                },
            );
        }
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
            record("lookup", 0, None, None);
            if broker == A && world.blackhole_lookups_on_a.load(Ordering::SeqCst) {
                return;
            }
            let (response, broker_service_url) = if proxied_owner.is_some() {
                (
                    pb::command_lookup_topic_response::LookupType::Connect,
                    proxied_owner.clone(),
                )
            } else if broker == owner {
                (pb::command_lookup_topic_response::LookupType::Connect, None)
            } else if world.redirect.load(Ordering::SeqCst) {
                (
                    pb::command_lookup_topic_response::LookupType::Redirect,
                    Some(world.url(owner)),
                )
            } else {
                (
                    pb::command_lookup_topic_response::LookupType::Connect,
                    Some(world.url(owner)),
                )
            };
            emit(
                out,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::LookupResponse as i32,
                    lookup_topic_response: Some(pb::CommandLookupTopicResponse {
                        broker_service_url,
                        broker_service_url_tls: None,
                        response: Some(response as i32),
                        request_id: lookup.request_id,
                        authoritative: Some(true),
                        error: None,
                        message: None,
                        proxy_through_service_url: Some(proxied_owner.is_some()),
                    }),
                    ..Default::default()
                },
            );
        }
        pb::base_command::Type::Producer => {
            let Some(open) = &command.producer else {
                return;
            };
            record(
                "producer",
                open.producer_id,
                open.epoch,
                open.producer_name.clone(),
            );
            let reattach = open.epoch.is_some_and(|epoch| epoch >= 1);
            let serves = match &proxied_owner {
                // The client names the backend as `host:port`, scheme stripped.
                Some(proxied) => {
                    session.proxy_to.as_deref() == Some(proxied.trim_start_matches("pulsar://"))
                }
                None => broker == owner,
            };
            if !serves || (reattach && world.take_owner_reject()) {
                emit_error(out, open.request_id);
                return;
            }
            if broker == B && world.hold_producers_on_b.load(Ordering::SeqCst) {
                return;
            }
            session.live_producers.insert(open.producer_id);
            emit(
                out,
                &pb::BaseCommand {
                    r#type: pb::base_command::Type::ProducerSuccess as i32,
                    producer_success: Some(pb::CommandProducerSuccess {
                        request_id: open.request_id,
                        producer_name: "rehome-producer".to_owned(),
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
            record("send", send.producer_id, None, None);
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
            let resubscribe = world
                .seen
                .lock()
                .iter()
                .any(|s| s.kind == "subscribe" && s.id == subscribe.consumer_id);
            record("subscribe", subscribe.consumer_id, None, None);
            if resubscribe && world.take_silent_resubscribe() {
                return;
            }
            let serves = match &proxied_owner {
                // The client names the backend as `host:port`, scheme stripped.
                Some(proxied) => {
                    session.proxy_to.as_deref() == Some(proxied.trim_start_matches("pulsar://"))
                }
                None => broker == owner,
            };
            if !serves || (resubscribe && world.take_owner_reject()) {
                emit_error(out, subscribe.request_id);
            } else {
                // A (re-)subscribed consumer holds no permits: its next flow is its first.
                session.flowed.remove(&subscribe.consumer_id);
                if resubscribe && world.take_slow_resubscribe() {
                    session.reply_delay = Some(SLOW_REPLY);
                }
                emit_success(out, subscribe.request_id);
            }
        }
        pb::base_command::Type::Flow => {
            let Some(flow) = &command.flow else { return };
            record("flow", flow.consumer_id, None, None);
            if session.flowed.insert(flow.consumer_id) {
                let n = world.push_on_first_flow.swap(0, Ordering::SeqCst);
                for entry_id in 0..n {
                    emit_message(out, flow.consumer_id, entry_id as u64);
                }
            }
        }
        pb::base_command::Type::Ack => {
            let Some(ack) = &command.ack else { return };
            record("ack", ack.consumer_id, None, None);
            if world.blackhole_acks.load(Ordering::SeqCst) {
                return;
            }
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
                record("close-producer", close.producer_id, None, None);
                session.live_producers.remove(&close.producer_id);
                emit_success(out, close.request_id);
            }
        }
        pb::base_command::Type::CloseConsumer => {
            if let Some(close) = &command.close_consumer {
                record("close-consumer", close.consumer_id, None, None);
                emit_success(out, close.request_id);
            }
        }
        pb::base_command::Type::Seek => {
            if let Some(seek) = &command.seek {
                record("seek", seek.consumer_id, None, None);
                emit_success(out, seek.request_id);
                if broker == A && world.move_on_seek.swap(false, Ordering::SeqCst) {
                    world.owner.store(B, Ordering::SeqCst);
                }
            }
        }
        _ => {}
    }
}

async fn run_session(mut stream: tokio::net::TcpStream, world: Arc<World>, broker: usize) {
    let session_index = world.accepts[broker].fetch_add(1, Ordering::SeqCst);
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
            answer(
                &world,
                broker,
                session_index,
                &mut session,
                &frame,
                &mut out,
            );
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
        if let Some(delay) = session.reply_delay.take() {
            tokio::time::sleep(delay).await;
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

/// Install, once per test binary, a subscriber that enables every event and discards the output,
/// so the fields and messages of the re-attach and re-home events are evaluated as they are in a
/// deployment that records them. Without one an event's body never runs, and the coverage gate
/// attributes each of its field and message lines on its own (LLVM 23 line attribution). Every
/// scripted broker installs it before it binds, so each test's own events are recorded.
fn log_every_event() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
        .with_writer(std::io::sink)
        .try_init();
}

/// Bind broker `index`; returns its `pulsar://` URL.
async fn spawn_broker(world: &Arc<World>, index: usize) -> String {
    log_every_event();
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

/// Two brokers, A owning every topic.
async fn two_brokers() -> Arc<World> {
    let world = Arc::new(World::default());
    let a = spawn_broker(&world, A).await;
    let b = spawn_broker(&world, B).await;
    *world.urls.lock() = vec![a, b];
    world
}

fn policy(initial_ms: u64, max_ms: u64) -> OperationRetryConfig {
    OperationRetryConfig {
        initial_backoff: Duration::from_millis(initial_ms),
        max_backoff: Duration::from_millis(max_ms),
        max_retries: Some(2),
    }
}

/// `host:port` of broker `index`, the address form the moonpool client dials.
fn addr(world: &World, broker: usize) -> String {
    world.url(broker).trim_start_matches("pulsar://").to_owned()
}

/// A supervised config, so the moonpool client builds its connection pool (ADR-0039).
fn supervised(config: ConnectionConfig) -> ConnectionConfig {
    ConnectionConfig {
        supervisor: Some(SupervisorConfig::default()),
        ..config
    }
}

async fn connect_with(world: &World, config: ConnectionConfig) -> Client {
    let engine = MoonpoolEngine::new(TokioProviders::new());
    tokio::time::timeout(
        HANG_GUARD,
        Client::connect_plain_supervised(&engine, &addr(world, A), supervised(config), None, None),
    )
    .await
    .expect("connect did not time out")
    .expect("connect ok")
}

async fn connect(world: &World, retry: OperationRetryConfig) -> Client {
    connect_with(world, ConnectionConfig::default())
        .await
        .with_operation_retry(retry)
}

/// A client whose requests expire after one second, shorter than any retry back-off a test
/// below sets, so a re-attach request that is not answered expires within the test's budget.
async fn connect_deadline(world: &World, retry: OperationRetryConfig) -> Client {
    connect_with(
        world,
        ConnectionConfig {
            operation_timeout: Duration::from_secs(1),
            ..ConnectionConfig::default()
        },
    )
    .await
    .with_operation_retry(retry)
}

async fn open(client: &Client, topic: &str) -> Producer {
    tokio::time::timeout(
        HANG_GUARD,
        client.open_producer(CreateProducerRequest {
            topic: topic.to_owned(),
            ..Default::default()
        }),
    )
    .await
    .expect("open_producer did not time out")
    .expect("open_producer ok")
}

async fn subscribe(client: &Client, topic: &str) -> Consumer {
    tokio::time::timeout(
        HANG_GUARD,
        client.subscribe(SubscribeRequest {
            topic: topic.to_owned(),
            subscription: "rehome".to_owned(),
            sub_type: pb::command_subscribe::SubType::Exclusive,
            receiver_queue_size: 10,
            ..Default::default()
        }),
    )
    .await
    .expect("subscribe did not time out")
    .expect("subscribe ok")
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

async fn send(producer: &Producer, payload: &'static [u8]) {
    tokio::time::timeout(HANG_GUARD, producer.send(outgoing(payload)))
        .await
        .expect("send did not time out")
        .expect("send ok");
}

fn close_producer(producer_id: u64, assigned: Option<String>) -> pb::BaseCommand {
    pb::BaseCommand {
        r#type: pb::base_command::Type::CloseProducer as i32,
        close_producer: Some(pb::CommandCloseProducer {
            producer_id,
            request_id: 0,
            assigned_broker_service_url: assigned,
            assigned_broker_service_url_tls: None,
        }),
        ..Default::default()
    }
}

fn close_consumer(consumer_id: u64, assigned: Option<String>) -> pb::BaseCommand {
    pb::BaseCommand {
        r#type: pb::base_command::Type::CloseConsumer as i32,
        close_consumer: Some(pb::CommandCloseConsumer {
            consumer_id,
            request_id: 0,
            assigned_broker_service_url: assigned,
            assigned_broker_service_url_tls: None,
        }),
        ..Default::default()
    }
}

/// The request id of the lookup a retry leg just issued on `shared` — the connection's most
/// recent request — asserted still pending (the broker leaves it unanswered).
fn pending_leg_lookup(shared: &magnetar_runtime_moonpool::ConnectionShared) -> RequestId {
    let conn = shared.inner.lock();
    let lookup = RequestId(conn.peek_next_request_id_for_test() - 1);
    assert!(
        conn.has_pending_request_for_test(lookup),
        "the leg's lookup is pending"
    );
    lookup
}

/// Require that the leg which issued `lookup` ended promptly: its pending lookup is dropped
/// with it well before the 30 s `operation_timeout` that would otherwise end the wait. A leg
/// still parked on the blackholed lookup keeps the request registered, so this, unlike the
/// absence of a later re-attach, fails when the leg is not cancelled.
async fn assert_leg_lookup_dropped(
    shared: &magnetar_runtime_moonpool::ConnectionShared,
    lookup: RequestId,
) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while shared.inner.lock().has_pending_request_for_test(lookup) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the cancelled leg dropped its pending lookup");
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

/// The bundle moves from A to B: A closes the producer and rejects its re-attach, the leg's
/// lookup names B, and the producer is re-homed there under the same id and name with the
/// next epoch. A send queued while it was detached is published on B, and A sees nothing
/// more of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_rehomes_to_the_lookup_owner_and_replays_pending_sends() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20)).await;
        let producer = open(&client, "persistent://public/default/rehome-producer").await;
        send(&producer, b"on-a").await;
        let id = producer.handle().0;

        world.owner.store(B, Ordering::SeqCst);
        world.inject(A, &close_producer(id, None));
        wait_for(|| !producer.is_ready()).await;
        let detached = producer.send(outgoing(b"queued-while-detached"));
        let message_id = tokio::time::timeout(HANG_GUARD, detached)
            .await
            .expect("send did not time out")
            .expect("the queued send is published by the new owner");
        assert_eq!(message_id.ledger_id, 2, "receipted by broker B");

        let opens_on_b = world.seen(B, "producer");
        assert_eq!(opens_on_b.len(), 1, "one re-attach on the new owner");
        assert_eq!(opens_on_b[0].id, id, "the client-wide id travels");
        let opens_on_a = world.seen(A, "producer");
        assert_eq!(
            opens_on_b[0].name,
            opens_on_a.last().and_then(|s| s.name.clone()),
            "the same name as the in-place re-attach on A: {opens_on_a:?} / {opens_on_b:?}"
        );
        assert!(
            opens_on_b[0].epoch > opens_on_a.last().and_then(|s| s.epoch),
            "the re-home is the next epoch"
        );
        let opens_on_a_after_move = opens_on_a.len();
        send(&producer, b"after-move").await;
        assert_eq!(world.seen(A, "producer").len(), opens_on_a_after_move);
        assert_eq!(
            world.seen(A, "send").len(),
            1,
            "only the pre-move send hit A"
        );
        assert_eq!(world.seen(B, "send").len(), 2);
        assert_eq!(producer.state(), HandleState::Ready);
        assert!(!producer.is_terminal());
        client.close().await;
    })
    .await;
}

/// A close that names the new owner (Java's 0 ms reconnect) makes the first leg skip the
/// backoff: with a five-second initial backoff, which jitter shortens to no less than four
/// seconds, the producer is on B within two. The margin keeps the bound discriminating: a leg
/// that slept even the shortest jittered backoff could not pass it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_rehome_after_close_with_assigned_url_skips_the_backoff() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect(&world, policy(5_000, 10_000)).await;
        let producer = open(&client, "persistent://public/default/rehome-immediate").await;
        send(&producer, b"on-a").await;

        world.owner.store(B, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        world.inject(A, &close_producer(producer.handle().0, Some(world.url(B))));
        wait_for(|| !world.seen(B, "producer").is_empty()).await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the first leg after a close naming the owner sleeps zero, took {:?}",
            started.elapsed()
        );
        send(&producer, b"on-b").await;
        assert_eq!(world.seen(B, "send").len(), 1);
        client.close().await;
    })
    .await;
}

/// The bootstrap broker answers the leg's lookup with a `Redirect`: the leg chases it to B
/// (never terminal, unlike the pre-#935 leg) and B, answering for itself, becomes the owner
/// the producer is re-homed to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_rehome_follows_a_redirected_lookup() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20)).await;
        let producer = open(&client, "persistent://public/default/rehome-redirect").await;
        send(&producer, b"on-a").await;

        world.owner.store(B, Ordering::SeqCst);
        world.redirect.store(true, Ordering::SeqCst);
        world.inject(A, &close_producer(producer.handle().0, None));
        wait_for(|| !producer.is_ready()).await;
        send(&producer, b"on-b").await;
        assert!(
            !world.seen(B, "lookup").is_empty(),
            "the redirect was chased"
        );
        assert_eq!(world.seen(B, "producer").len(), 1);
        assert_eq!(world.seen(B, "send").len(), 1);
        assert!(!producer.is_terminal());
        client.close().await;
    })
    .await;
}

/// Behind a Pulsar proxy every connection dials the proxy and names its backend broker in
/// `CommandConnect`: a bundle moving between two backends re-homes the producer onto the
/// proxy connection for the new backend, compared by backend broker URL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_rehomes_between_proxied_brokers() {
    in_local_set(async {
        let world = two_brokers().await;
        *world.proxied_owner.lock() = Some("pulsar://broker-x:6650".to_owned());
        let client = connect(&world, policy(5, 20)).await;
        let producer = open(&client, "persistent://public/default/rehome-proxied").await;
        send(&producer, b"via-x").await;
        assert_eq!(
            world.accepts[A].load(Ordering::SeqCst),
            2,
            "bootstrap + proxy to x"
        );
        let id = producer.handle().0;

        *world.proxied_owner.lock() = Some("pulsar://broker-y:6650".to_owned());
        world.inject(A, &close_producer(id, None));
        wait_for(|| !producer.is_ready()).await;
        send(&producer, b"via-y").await;
        assert_eq!(
            world.accepts[A].load(Ordering::SeqCst),
            3,
            "a proxy connection to y"
        );
        let opens: Vec<Seen> = world
            .seen(A, "producer")
            .into_iter()
            .filter(|s| s.id == id)
            .collect();
        assert_eq!(opens.first().map(|s| s.session), Some(1));
        assert_eq!(
            opens.last().map(|s| s.session),
            Some(2),
            "re-homed: {opens:?}"
        );
        assert_eq!(world.accepts[B].load(Ordering::SeqCst), 0);
        client.close().await;
    })
    .await;
}

/// A client configured with the very backend the proxy lookup names
/// (`ConnectionConfig::proxy_to_broker_url`): the proxy pool entry it opens dials the bootstrap
/// address with the bootstrap's own `proxy_to_broker_url`, yet it is that backend's entry, not a
/// bootstrap replica. A re-attach rejected there resolves the same backend, so the leg
/// re-attaches in place on that entry instead of moving the handle onto its own connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn producer_on_the_configured_proxy_backend_reattaches_in_place() {
    in_local_set(async {
        let world = two_brokers().await;
        *world.proxied_owner.lock() = Some("pulsar://broker-x:6650".to_owned());
        let config = ConnectionConfig {
            proxy_to_broker_url: Some("broker-x:6650".to_owned()),
            ..ConnectionConfig::default()
        };
        let client = connect_with(&world, config)
            .await
            .with_operation_retry(policy(5, 20));
        let producer = open(
            &client,
            "persistent://public/default/rehome-configured-proxy",
        )
        .await;
        send(&producer, b"via-x").await;
        assert_eq!(
            world.accepts[A].load(Ordering::SeqCst),
            2,
            "bootstrap + proxy entry for x"
        );
        let id = producer.handle().0;

        world.owner_rejects.store(1, Ordering::SeqCst);
        world.inject(A, &close_producer(id, None));
        wait_for(|| !producer.is_ready()).await;
        send(&producer, b"after").await;
        assert_eq!(world.accepts[A].load(Ordering::SeqCst), 2, "no other dial");
        assert_eq!(world.accepts[B].load(Ordering::SeqCst), 0);
        assert_eq!(
            world.seen(A, "lookup").len(),
            1 + 1,
            "one lookup for the leg"
        );
        let opens: Vec<usize> = world
            .seen(A, "producer")
            .into_iter()
            .filter(|s| s.id == id)
            .map(|s| s.session)
            .collect();
        assert_eq!(
            opens,
            vec![1, 1, 1],
            "open, rejected re-attach, in-place re-attach"
        );
        assert_eq!(producer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

/// Messages already in the receive queue when the bundle moves travel with the consumer and
/// are still delivered; the acknowledgement after the move goes to the new owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_rehomes_and_keeps_its_receive_queue() {
    in_local_set(async {
        let world = two_brokers().await;
        world.push_on_first_flow.store(2, Ordering::SeqCst);
        let client = connect(&world, policy(5, 20)).await;
        let consumer = subscribe(&client, "persistent://public/default/rehome-consumer").await;
        wait_for(|| consumer.available_in_queue() == 2).await;
        let id = consumer.handle().0;

        world.owner.store(B, Ordering::SeqCst);
        world.inject(A, &close_consumer(id, None));
        wait_for(|| !world.seen(B, "subscribe").is_empty()).await;
        wait_for(|| consumer.state() == HandleState::Ready).await;

        let mut received = Vec::new();
        for _ in 0..2 {
            let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
                .await
                .expect("receive did not time out")
                .expect("queued message survives the move");
            received.push(message);
        }
        assert_eq!(&received[0].payload[..], b"queued-0");
        assert_eq!(&received[1].payload[..], b"queued-1");
        tokio::time::timeout(HANG_GUARD, consumer.ack(received[0].message_id))
            .await
            .expect("ack did not time out")
            .expect("ack answered by the new owner");
        assert_eq!(world.seen(B, "ack").len(), 1);
        assert_eq!(world.seen(A, "ack"), Vec::<Seen>::new());
        assert_eq!(world.seen(B, "subscribe")[0].id, id);
        client.close().await;
    })
    .await;
}

/// An ESTABLISHED consumer whose broker closes it naming the new owner (PIP-307's graceful
/// unload, `assigned_broker_service_url = Some(url)`) is re-subscribed in place first.
/// The old broker, no longer the owner, rejects that re-subscribe with a retryable
/// `ServiceNotReady`, the retry lookup names broker B, and the consumer is re-homed there
/// instead of staying detached (#936): B's re-subscribe grants the initial flow, so the
/// consumer receives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_resubscribe_rejected_after_an_assigned_url_close_rehomes_and_receives() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20)).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/rehome-consumer-assigned",
        )
        .await;
        wait_for(|| world.seen(A, "flow").len() == 1).await;
        let id = consumer.handle().0;

        world.push_on_first_flow.store(1, Ordering::SeqCst);
        world.owner.store(B, Ordering::SeqCst);
        world.inject(A, &close_consumer(id, Some(world.url(B))));
        wait_for(|| !world.seen(B, "subscribe").is_empty()).await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("the consumer receives on the new owner");
        assert_eq!(&message.payload[..], b"queued-0");
        assert_eq!(
            world.seen(A, "subscribe").len(),
            2,
            "the initial subscribe and the rejected in-place re-subscribe"
        );
        assert_eq!(world.seen(B, "subscribe").len(), 1);
        assert_eq!(world.seen(B, "subscribe")[0].id, id);
        assert_eq!(world.seen(A, "flow").len(), 1, "no grant on the old owner");
        assert_eq!(
            world.seen(B, "flow").len(),
            1,
            "one initial window, granted by the new owner's re-subscribe"
        );
        assert_eq!(consumer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

/// #936 — the deadline of a re-issued consumer subscribe starts when the request is sent, not at
/// the last frame the connection decoded. The consumer lives on broker B (lookups go through
/// A), the back-off of the retry leg (1.2 s at least) is longer than `operation_timeout`
/// (1 s), and B decodes nothing in between, so a deadline measured from the connection's
/// last activity had already passed when each re-issued `CommandSubscribe` was sent: the
/// request was expired before the broker could answer it, and the consumer never came back.
/// The first re-subscribe is left unanswered and so expires into a second leg; the second is
/// answered 100 ms after it is sent, later than a zero-length timer fires (which an immediate
/// loopback answer would beat), and the consumer receives. A request that was expired before
/// its answer arrived shows as a fourth `CommandSubscribe`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_resubscribe_after_a_backoff_longer_than_the_operation_timeout_re_attaches() {
    in_local_set(async {
        let world = two_brokers().await;
        world.owner.store(B, Ordering::SeqCst);
        let client = connect_deadline(&world, policy(1500, 1500)).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/rehome-consumer-slow-backoff",
        )
        .await;
        wait_for(|| world.seen(B, "flow").len() == 1).await;
        let id = consumer.handle().0;

        world.silent_resubscribes.store(1, Ordering::SeqCst);
        world.slow_resubscribes.store(1, Ordering::SeqCst);
        world.push_on_first_flow.store(1, Ordering::SeqCst);
        world.inject(B, &close_consumer(id, None));
        let message = tokio::time::timeout(RECEIVE_GUARD, consumer.receive())
            .await
            .expect("receive did not time out: the re-issued subscribe was expired before it was answered")
            .expect("the consumer re-attaches and receives");
        assert_eq!(&message.payload[..], b"queued-0");
        assert_eq!(
            world.seen(B, "subscribe").len(),
            3,
            "the initial subscribe, the unanswered re-subscribe, and the answered one: an answer that arrives within operation_timeout of its request is never expired first"
        );
        assert_eq!(
            world.seen(B, "flow").len(),
            2,
            "the initial window, then one grant by the answered re-subscribe"
        );
        assert_eq!(consumer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

/// #936 — the old owner accepts the in-place re-subscribe that follows an assigned-URL close
/// and never answers it: the deadline expires it into a retry leg, the lookup names broker
/// B, and the consumer is re-homed there and receives (the silent twin of
/// `consumer_resubscribe_rejected_after_an_assigned_url_close_rehomes_and_receives`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_resubscribe_unanswered_after_an_assigned_url_close_rehomes_and_receives() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect_deadline(&world, policy(5, 20)).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/rehome-consumer-silent-owner",
        )
        .await;
        wait_for(|| world.seen(A, "flow").len() == 1).await;
        let id = consumer.handle().0;

        world.push_on_first_flow.store(1, Ordering::SeqCst);
        world.silent_resubscribes.store(1, Ordering::SeqCst);
        world.owner.store(B, Ordering::SeqCst);
        world.inject(A, &close_consumer(id, Some(world.url(B))));
        let message = tokio::time::timeout(RECEIVE_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("the consumer receives on the new owner");
        assert_eq!(&message.payload[..], b"queued-0");
        assert_eq!(
            world.seen(A, "subscribe").len(),
            2,
            "the initial subscribe and the unanswered in-place re-subscribe"
        );
        assert_eq!(world.seen(B, "subscribe").len(), 1);
        assert_eq!(world.seen(B, "subscribe")[0].id, id);
        assert_eq!(world.seen(A, "flow").len(), 1, "no grant on the old owner");
        assert_eq!(
            world.seen(B, "flow").len(),
            1,
            "one initial window, granted by the new owner's re-subscribe"
        );
        assert_eq!(consumer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

/// Behind a Pulsar proxy a `Some(url)` close of an established consumer is rejected in place
/// by the old backend's proxy connection, and the retry lookup names the other backend: the
/// consumer is re-homed onto the proxy connection for the new backend (#936), the mirror of
/// `producer_rehomes_between_proxied_brokers`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_rehomes_between_proxied_brokers_after_an_assigned_url_close() {
    in_local_set(async {
        let world = two_brokers().await;
        *world.proxied_owner.lock() = Some("pulsar://broker-x:6650".to_owned());
        let client = connect(&world, policy(5, 20)).await;
        let consumer = subscribe(
            &client,
            "persistent://public/default/rehome-consumer-proxied",
        )
        .await;
        wait_for(|| world.seen(A, "flow").len() == 1).await;
        assert_eq!(
            world.accepts[A].load(Ordering::SeqCst),
            2,
            "bootstrap + proxy to x"
        );
        let id = consumer.handle().0;

        world.push_on_first_flow.store(1, Ordering::SeqCst);
        *world.proxied_owner.lock() = Some("pulsar://broker-y:6650".to_owned());
        world.inject(
            A,
            &close_consumer(id, Some("pulsar://broker-y:6650".to_owned())),
        );
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("the consumer receives through the proxy connection for y");
        assert_eq!(&message.payload[..], b"queued-0");
        assert_eq!(
            world.accepts[A].load(Ordering::SeqCst),
            3,
            "a proxy connection to y"
        );
        let subscribes: Vec<Seen> = world
            .seen(A, "subscribe")
            .into_iter()
            .filter(|s| s.id == id)
            .collect();
        assert_eq!(subscribes.first().map(|s| s.session), Some(1));
        assert_eq!(
            subscribes.last().map(|s| s.session),
            Some(2),
            "re-homed: {subscribes:?}"
        );
        assert_eq!(world.accepts[B].load(Ordering::SeqCst), 0);
        assert_eq!(consumer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

/// An acknowledgement still awaiting the old broker's receipt when the consumer moves cannot
/// be answered any more: it fails at once instead of waiting for a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_rehome_fails_inflight_receipt_ack_fast() {
    in_local_set(async {
        let world = two_brokers().await;
        world.push_on_first_flow.store(1, Ordering::SeqCst);
        let client = connect(&world, policy(300, 600)).await;
        let consumer = subscribe(&client, "persistent://public/default/rehome-ack").await;
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("message");

        world.owner.store(B, Ordering::SeqCst);
        world.blackhole_acks.store(true, Ordering::SeqCst);
        world.inject(A, &close_consumer(consumer.handle().0, None));
        wait_for(|| world.seen(A, "subscribe").len() == 2).await;
        // Detached on A, its re-subscribe rejected: the ack is staged there and never answered.
        let ack = consumer.ack(message.message_id);
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(HANG_GUARD, ack)
            .await
            .expect("ack did not time out");
        assert!(
            matches!(result, Err(ClientError::Broker { code: -1, .. })),
            "the move fails the orphaned ack: {result:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(world.seen(A, "ack").len(), 1);
        wait_for(|| !world.seen(B, "subscribe").is_empty()).await;
        client.close().await;
    })
    .await;
}

/// The bundle moves right after a seek: the old owner accepts the seek, then rejects the
/// seek's re-subscribe, and the consumer is re-homed while the seek still awaits that
/// re-subscribe's acknowledgement on the old connection. The seek succeeds instead of reading
/// the handle's departure as a close, and the new owner's re-subscribe grants the initial
/// flow, so the consumer receives there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_rehomed_during_seek_resubscribe_completes_the_seek_and_receives() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20)).await;
        let consumer = subscribe(&client, "persistent://public/default/rehome-seek").await;
        wait_for(|| world.seen(A, "flow").len() == 1).await;

        world.push_on_first_flow.store(1, Ordering::SeqCst);
        world.move_on_seek.store(true, Ordering::SeqCst);
        tokio::time::timeout(HANG_GUARD, consumer.seek_to_earliest())
            .await
            .expect("seek did not time out")
            .expect("the seek succeeds although the consumer moved before its re-subscribe's ack");
        assert_eq!(
            world.seen(A, "subscribe").len(),
            2,
            "the initial subscribe and the rejected post-seek re-subscribe"
        );
        let message = tokio::time::timeout(HANG_GUARD, consumer.receive())
            .await
            .expect("receive did not time out")
            .expect("the consumer receives on the new owner");
        assert_eq!(&message.payload[..], b"queued-0");
        assert_eq!(world.seen(B, "subscribe").len(), 1);
        assert_eq!(
            world.seen(B, "flow").len(),
            1,
            "one initial window, granted by the new owner's re-subscribe"
        );
        assert_eq!(world.seen(A, "flow").len(), 1, "no grant on the old owner");
        assert_eq!(consumer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

/// With `connections_per_broker = 2`, a producer on the bootstrap broker's sibling
/// connection whose lookup still names that broker re-attaches in place: no new dial, no
/// move between the siblings.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_broker_lookup_with_fanout_does_not_rehome() {
    in_local_set(async {
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20))
            .await
            .with_connections_per_broker(2);
        let first = open(&client, "persistent://public/default/rehome-fanout-0").await;
        let second = open(&client, "persistent://public/default/rehome-fanout-1").await;
        send(&first, b"slot-0").await;
        send(&second, b"slot-1").await;
        assert_eq!(world.accepts[A].load(Ordering::SeqCst), 2);
        let id = second.handle().0;
        let sibling = world
            .seen(A, "producer")
            .iter()
            .find(|s| s.id == id)
            .expect("second producer opened")
            .session;

        world.owner_rejects.store(1, Ordering::SeqCst);
        world.inject(A, &close_producer(id, None));
        wait_for(|| {
            world
                .seen(A, "producer")
                .iter()
                .filter(|s| s.id == id)
                .count()
                == 3
        })
        .await;
        send(&second, b"after").await;
        let opens: Vec<Seen> = world
            .seen(A, "producer")
            .into_iter()
            .filter(|s| s.id == id)
            .collect();
        assert!(
            opens.iter().all(|s| s.session == sibling),
            "every re-attach stays on the sibling: {opens:?}"
        );
        assert_eq!(world.accepts[A].load(Ordering::SeqCst), 2, "no new dial");
        assert_eq!(world.accepts[B].load(Ordering::SeqCst), 0);
        assert!(
            world.seen(A, "lookup").len() >= 3,
            "the leg did resolve the owner"
        );
        client.close().await;
    })
    .await;
}

/// A user close that lands while the leg is still resolving the owner, or after the move
/// while the new owner has not answered the re-attach, resolves on whichever connection holds
/// the producer, and leaves it on neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_during_rehome_resolves_without_leak_or_hang() {
    in_local_set(async {
        // Close while the leg's owner lookup is unanswered: the leg ends at once and nothing moves.
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20)).await;
        let producer = open(&client, "persistent://public/default/rehome-close-lookup").await;
        send(&producer, b"on-a").await;
        let handle = producer.handle();
        world.owner.store(B, Ordering::SeqCst);
        world.blackhole_lookups_on_a.store(true, Ordering::SeqCst);
        world.inject(A, &close_producer(handle.0, None));
        wait_for(|| world.seen(A, "lookup").len() >= 2).await;
        let leg_lookup = pending_leg_lookup(client.shared());
        tokio::time::timeout(HANG_GUARD, producer.close())
            .await
            .expect("close did not time out")
            .expect("close answered by A");
        assert!(client.shared().inner.lock().producer(handle).is_none());
        assert_leg_lookup_dropped(client.shared(), leg_lookup).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(world.accepts[B].load(Ordering::SeqCst), 0, "the leg ended");
        client.close().await;

        // Close after the move while B holds the re-attach: the close goes to B.
        let world = two_brokers().await;
        let client = connect(&world, policy(5, 20)).await;
        let producer = open(&client, "persistent://public/default/rehome-close-open").await;
        send(&producer, b"on-a").await;
        let handle = producer.handle();
        world.owner.store(B, Ordering::SeqCst);
        world.hold_producers_on_b.store(true, Ordering::SeqCst);
        world.inject(A, &close_producer(handle.0, None));
        wait_for(|| !world.seen(B, "producer").is_empty()).await;
        let pending = producer.send(outgoing(b"never-attached"));
        let second_clone = producer.clone();
        tokio::time::timeout(HANG_GUARD, producer.close())
            .await
            .expect("close did not time out")
            .expect("close answered by B");
        assert_eq!(world.seen(B, "close-producer").len(), 1);
        assert_eq!(world.seen(A, "close-producer"), Vec::<Seen>::new());
        let outcome = tokio::time::timeout(HANG_GUARD, pending)
            .await
            .expect("the pending send resolves");
        assert!(outcome.is_err(), "a closed producer publishes nothing");
        assert!(second_clone.is_closed());
        assert!(client.shared().inner.lock().producer(handle).is_none());
        client.close().await;
    })
    .await;
}

/// A pool-less client (the moonpool twin of tokio's `from_socket` client) has no routing to
/// resolve an owner with: its leg looks the topic up on its own connection and re-attaches in
/// place, as before #935, minus the retry cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn socket_client_retries_in_place_without_routing() {
    in_local_set(async {
        let world = two_brokers().await;
        let engine = MoonpoolEngine::new(TokioProviders::new());
        let client = tokio::time::timeout(
            HANG_GUARD,
            Client::connect_plain(&engine, &addr(&world, A), ConnectionConfig::default()),
        )
        .await
        .expect("handshake did not time out")
        .expect("handshake ok")
        .with_operation_retry(policy(5, 20));
        let producer = open(&client, "persistent://public/default/rehome-socket").await;
        send(&producer, b"first").await;

        world.owner_rejects.store(3, Ordering::SeqCst);
        world.inject(A, &close_producer(producer.handle().0, None));
        wait_for(|| world.seen(A, "producer").len() == 5).await;
        send(&producer, b"after").await;
        assert_eq!(world.accepts[A].load(Ordering::SeqCst), 1, "no other dial");
        assert_eq!(world.accepts[B].load(Ordering::SeqCst), 0);
        assert_eq!(world.seen(A, "lookup").len(), 1 + 3, "one lookup per leg");
        assert_eq!(producer.state(), HandleState::Ready);
        client.close().await;
    })
    .await;
}

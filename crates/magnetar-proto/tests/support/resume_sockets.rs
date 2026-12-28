// SPDX-License-Identifier: Apache-2.0

//! Re-attach scenarios of a non-durable `Exclusive` consumer (issue #958, ADR-0167) for a whole
//! engine: its driver, supervisor and `Consumer` run against a broker on a loopback socket.
//!
//! `resume_broker.rs` covers the rules one by one on the state machine. These scenarios check that
//! an engine follows them end to end. Each returns what the broker was asked and what the
//! application read, in order, for the two engines to be compared.

// Each test binary includes this file as a private module.
#![allow(unreachable_pub)]

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use magnetar_proto::pb::base_command::Type;
use magnetar_proto::pb::command_subscribe::{InitialPosition, SubType};
use magnetar_proto::{
    ConnectionConfig, MessageId, SubscribeRequest, SupervisorConfig, decode_one, encode_command,
    encode_payload, pb,
};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

/// Bounds a hang; no scenario depends on it.
const HANG_GUARD: Duration = Duration::from_mins(1);

pub type Trace = Vec<String>;

/// The consumer of one engine, with the client that carries it.
pub trait Engine: Sized {
    /// Connect to `authority` (`host:port`) with a supervised client and subscribe.
    async fn subscribe(
        authority: &str,
        config: ConnectionConfig,
        request: SubscribeRequest,
    ) -> Self;
    async fn receive(&self) -> Bytes;
    async fn seek(&self, target: MessageId);
}

/// `(ledger, entry)`, signed as the broker compares them.
type Position = (i64, i64);

#[derive(Default)]
struct State {
    log: Vec<Position>,
    /// Index of the next entry to send.
    cursor: usize,
    /// Where a rewind goes back to.
    mark_delete: usize,
    permits: u32,
    consumer: Option<u64>,
    /// A seek keeps the cursor for the next subscribe.
    kept_by_seek: bool,
    /// Sessions of an older generation are cut.
    generation: u64,
    /// Frames the broker sends by itself.
    unsolicited: BytesMut,
    trace: Trace,
}

impl State {
    /// `PersistentTopic.getNonDurableSubscription` + `NonDurableCursorImpl`.
    fn attach(&mut self, start: Position, initial: InitialPosition) {
        if std::mem::take(&mut self.kept_by_seek) {
            return;
        }
        let latest = MessageId::LATEST.ledger_id.cast_signed();
        let after = if start.0 != latest && start.0 >= 0 && start.1 >= 0 {
            (start.0, start.1 - 1)
        } else {
            start
        };
        let past_the_end = self.log.last().is_none_or(|last| after > *last);
        self.cursor = if past_the_end && initial == InitialPosition::Latest {
            self.log.len()
        } else if past_the_end {
            0
        } else {
            self.log.partition_point(|position| *position <= after)
        };
        self.mark_delete = self.cursor;
    }

    fn detach(&mut self) {
        self.consumer = None;
        self.permits = 0;
    }

    fn answer(&mut self, command: pb::BaseCommand, out: &mut BytesMut) {
        let kind = command.r#type();
        if let Some(subscribe) = command.subscribe {
            let initial = subscribe.initial_position();
            let start = subscribe.start_message_id.unwrap_or_default();
            let start = (start.ledger_id.cast_signed(), start.entry_id.cast_signed());
            self.trace
                .push(format!("subscribe {}:{} {initial:?}", start.0, start.1));
            self.attach(start, initial);
            self.permits = 0;
            self.consumer = Some(subscribe.consumer_id);
            success(subscribe.request_id, out);
        } else if let Some(seek) = command.seek {
            let target = seek.message_id.expect("the scenarios seek to an id");
            let target = (
                target.ledger_id.cast_signed(),
                target.entry_id.cast_signed(),
            );
            self.trace.push(format!("seek {}:{}", target.0, target.1));
            self.cursor = self.log.partition_point(|position| *position < target);
            self.mark_delete = self.cursor;
            self.kept_by_seek = true;
            self.detach();
            success(seek.request_id, out);
        } else if let Some(flow) = command.flow {
            self.permits += flow.message_permits;
            // The broker reads and sends before it sees the next command.
            self.dispatch(out);
        } else if command.redeliver_unacknowledged_messages.is_some() {
            self.trace.push("redeliver".to_owned());
            self.cursor = self.mark_delete;
        } else if let Some(lookup) = command.lookup_topic {
            let response = pb::CommandLookupTopicResponse {
                response: Some(pb::command_lookup_topic_response::LookupType::Connect as i32),
                request_id: lookup.request_id,
                authoritative: Some(true),
                proxy_through_service_url: Some(false),
                ..Default::default()
            };
            send(Type::LookupResponse, out, |c| {
                c.lookup_topic_response = Some(response);
            });
        } else if kind == Type::Connect {
            send(Type::Connected, out, |c| {
                c.connected = Some(pb::CommandConnected {
                    server_version: "resume-sockets".to_owned(),
                    protocol_version: Some(21),
                    ..Default::default()
                });
            });
        } else if kind == Type::Ping {
            send(Type::Pong, out, |c| c.pong = Some(pb::CommandPong {}));
        }
    }

    fn dispatch(&mut self, out: &mut BytesMut) {
        let Some(consumer_id) = self.consumer else {
            return;
        };
        while self.permits > 0
            && let Some(position) = self.log.get(self.cursor)
        {
            let command = pb::BaseCommand {
                r#type: Type::Message as i32,
                message: Some(pb::CommandMessage {
                    consumer_id,
                    message_id: pb::MessageIdData {
                        ledger_id: position.0.cast_unsigned(),
                        entry_id: position.1.cast_unsigned(),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            };
            let metadata = pb::MessageMetadata {
                producer_name: "p".to_owned(),
                ..Default::default()
            };
            let payload = format!("{}:{}", position.0, position.1);
            encode_payload(out, &command, &metadata, payload.as_bytes()).expect("encode");
            self.cursor += 1;
            self.permits -= 1;
        }
    }
}

fn send(kind: Type, out: &mut BytesMut, fill: impl FnOnce(&mut pb::BaseCommand)) {
    let mut command = pb::BaseCommand {
        r#type: kind as i32,
        ..Default::default()
    };
    fill(&mut command);
    encode_command(out, &command).expect("encode");
}

fn success(request_id: u64, out: &mut BytesMut) {
    send(Type::Success, out, |command| {
        command.success = Some(pb::CommandSuccess {
            request_id,
            schema: None,
        });
    });
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Notify,
}

async fn serve(mut stream: TcpStream, shared: Arc<Shared>) {
    let generation = shared.state.lock().generation;
    let mut input = BytesMut::new();
    loop {
        // Registered before the state is read, so no change is missed.
        let mut changed = std::pin::pin!(shared.changed.notified());
        changed.as_mut().enable();
        let mut out = BytesMut::new();
        {
            let mut state = shared.state.lock();
            if state.generation != generation {
                return;
            }
            out.extend_from_slice(&std::mem::take(&mut state.unsolicited));
            loop {
                let mut rest = Bytes::copy_from_slice(&input);
                let Ok(frame) = decode_one(&mut rest) else {
                    break;
                };
                let _ = input.split_to(input.len() - rest.len());
                state.answer(frame.command, &mut out);
            }
            state.dispatch(&mut out);
        }
        if stream.write_all(&out).await.is_err() {
            return;
        }
        tokio::select! {
            read = stream.read_buf(&mut input) => {
                if !matches!(read, Ok(1..)) {
                    return;
                }
            }
            () = changed => {}
        }
    }
}

/// A consumer of `E` attached to its own broker.
struct Session<E> {
    shared: Arc<Shared>,
    consumer: E,
}

impl<E: Engine> Session<E> {
    async fn open(start: MessageId) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let authority = listener.local_addr().expect("local_addr").to_string();
        let shared = Arc::new(Shared::default());
        tokio::spawn({
            let shared = shared.clone();
            async move {
                while let Ok((stream, _)) = listener.accept().await {
                    tokio::spawn(serve(stream, shared.clone()));
                }
            }
        });
        let config = ConnectionConfig {
            supervisor: Some(SupervisorConfig {
                initial_backoff: Duration::from_millis(20),
                max_backoff: Duration::from_millis(200),
                ..SupervisorConfig::default()
            }),
            ..ConnectionConfig::default()
        };
        let request = SubscribeRequest {
            topic: "persistent://public/default/resume-engine".to_owned(),
            subscription: "reader".to_owned(),
            sub_type: SubType::Exclusive,
            durable: false,
            start_message_id: Some(start),
            receiver_queue_size: 16,
            ..SubscribeRequest::default()
        };
        let consumer = E::subscribe(&authority, config, request);
        let consumer = tokio::time::timeout(HANG_GUARD, consumer)
            .await
            .expect("subscribe in time");
        Self { shared, consumer }
    }

    /// Change the broker's state in one step the sessions see as a whole.
    fn broker(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.shared.state.lock());
        self.shared.changed.notify_waiters();
    }

    fn publish(&self, entries: std::ops::RangeInclusive<i64>) {
        self.broker(|state| state.log.extend(entries.map(|entry| (7, entry))));
    }

    /// Cut the connection, change the log before the client can be back, and wait until it is: what
    /// it had prefetched is gone by then, so the next read is what the broker sends.
    async fn cut(&self, change_log: impl FnOnce(&mut Vec<Position>)) {
        self.broker(|state| {
            state.generation += 1;
            state.detach();
            state.kept_by_seek = false;
            change_log(&mut state.log);
        });
        tokio::time::timeout(HANG_GUARD, async {
            while self.shared.state.lock().consumer.is_none() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("attached again in time");
    }

    async fn read(&self, count: usize) {
        for _ in 0..count {
            let payload = tokio::time::timeout(HANG_GUARD, self.consumer.receive())
                .await
                .expect("a message in time");
            let payload = String::from_utf8_lossy(&payload);
            self.broker(|state| state.trace.push(format!("read {payload}")));
        }
    }

    async fn seek(&self, target: MessageId) {
        tokio::time::timeout(HANG_GUARD, self.consumer.seek(target))
            .await
            .expect("seek in time");
    }

    /// The trace, once it equals `expected`.
    fn finish(self, expected: &[&str]) -> Trace {
        let trace = std::mem::take(&mut self.shared.state.lock().trace);
        assert_eq!(trace, expected);
        trace
    }
}

/// 1 and 2 are read, 3 is not, whether it was prefetched or not, and 4 and 5 are published during
/// the cut.
pub async fn reconnect<E: Engine>() -> Trace {
    let session = Session::<E>::open(MessageId::LATEST).await;
    session.publish(1..=3);
    session.read(2).await;
    session.cut(|log| log.extend([(7, 4), (7, 5)])).await;
    session.read(3).await;
    session.finish(&[
        "subscribe 9223372036854775807:9223372036854775807 Latest",
        "read 7:1",
        "read 7:2",
        "subscribe 7:2 Latest",
        "read 7:3",
        "read 7:4",
        "read 7:5",
    ])
}

/// `pulsar-admin topics unload`: the broker closes the consumer and the connection stays.
pub async fn unload<E: Engine>() -> Trace {
    let session = Session::<E>::open(MessageId::LATEST).await;
    session.publish(1..=2);
    session.read(2).await;
    session.broker(|state| {
        let consumer_id = state.consumer.expect("an attached consumer");
        state.detach();
        state.log.extend([(7, 3), (7, 4)]);
        send(Type::CloseConsumer, &mut state.unsolicited, |command| {
            command.close_consumer = Some(pb::CommandCloseConsumer {
                consumer_id,
                request_id: u64::MAX,
                ..Default::default()
            });
        });
    });
    session.read(2).await;
    session.finish(&[
        "subscribe 9223372036854775807:9223372036854775807 Latest",
        "read 7:1",
        "read 7:2",
        "subscribe 7:2 Latest",
        "read 7:3",
        "read 7:4",
    ])
}

/// What an awaited seek brings is sent once, so a cut after it repeats nothing.
pub async fn awaited_seek_then_reconnect<E: Engine>() -> Trace {
    let session = Session::<E>::open(MessageId::LATEST).await;
    session.publish(0..=2);
    session.read(3).await;
    session
        .seek(MessageId {
            ledger_id: 7,
            entry_id: 1,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        })
        .await;
    session.read(2).await;
    session.cut(|log| log.extend([(7, 3), (7, 4)])).await;
    session.read(2).await;
    session.finish(&[
        "subscribe 9223372036854775807:9223372036854775807 Latest",
        "read 7:0",
        "read 7:1",
        "read 7:2",
        "seek 7:1",
        "subscribe 7:0 Earliest",
        "read 7:1",
        "read 7:2",
        "subscribe 7:2 Earliest",
        "read 7:3",
        "read 7:4",
    ])
}

/// The topic comes back with lower ledger ids, as on another cluster.
pub async fn reconnect_to_older_ledgers<E: Engine>() -> Trace {
    let session = Session::<E>::open(MessageId::EARLIEST).await;
    session.publish(1..=2);
    session.read(2).await;
    session.cut(|log| *log = vec![(3, 0), (3, 1)]).await;
    session.read(2).await;
    session.finish(&[
        "subscribe -1:-1 Latest",
        "read 7:1",
        "read 7:2",
        "subscribe 7:2 Earliest",
        "read 3:0",
        "read 3:1",
    ])
}

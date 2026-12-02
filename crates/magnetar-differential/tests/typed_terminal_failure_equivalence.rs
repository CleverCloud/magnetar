// SPDX-License-Identifier: Apache-2.0

//! ADR-0024 layer (d) for issue #935 (ADR-0157): both engines surface a broker-terminal
//! producer or consumer as the same typed `ClientError::Terminated`, and the façade lifts it
//! to `PulsarError::Terminated`.
//!
//! The terminal failure is installed through the public proto entry points
//! (`Connection::fail_producer_with_terminal_failure` /
//! `fail_consumer_with_terminal_failure`) while the test holds the connection lock, so the
//! in-flight send (drained `OpOutcome::Terminal`), the memory-blocked send (the reserving
//! path) and every later send (the fast path) all observe it deterministically against the
//! shared scripted broker. The façade half runs `TypedProducer`, `PartitionedProducer`,
//! `send_with_interceptors`, the typed message builder, the wrapper consumers and the provided
//! `ProducerApi` / `ConsumerApi` methods inside the Moonpool coverage domain (ADR-0120,
//! ADR-0121).

#![allow(clippy::too_many_lines)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use magnetar::{
    ConsumerApi, HandleState, MoonpoolEngine, ProducerApi, PulsarClient, PulsarError,
    ReceiveBatchFut, ReceiveOptFut, TerminalFailure, TerminalFailureKind,
};
use magnetar_differential::HANG_GUARD;
use magnetar_differential::broker::ScriptedBroker;
use magnetar_proto::producer::OutgoingMessage;
use magnetar_proto::schema::BytesSchema;
use magnetar_proto::{
    Connection, ConnectionConfig, ConsumerHandle, CreateProducerRequest, MemoryLimitPolicy,
    ProducerHandle, SubscribeRequest, encode_command, pb,
};
use moonpool_core::TokioProviders;

/// A `ProducerApi` that keeps every provided method at its default.
struct Defaulted<P>(P);

/// A `ProducerApi` that reports its inner producer's typed failure but keeps the provided
/// `is_terminal` / `state` defaults.
struct TypedOnly<P>(P);

/// A `ConsumerApi` that keeps every provided method at its default.
struct DefaultedConsumer<C>(C);

macro_rules! delegate_producer_api {
    ($wrapper:ident { $($extra:tt)* }) => {
        impl<P: ProducerApi> ProducerApi for $wrapper<P> {
            type Error = P::Error;

            $($extra)*

            // Delegated: the provided default reads `is_connected`, which takes the connection
            // lock the scenario holds while it observes a detached producer.
            fn is_ready(&self) -> bool {
                ProducerApi::is_ready(&self.0)
            }

            fn send(
                &self,
                msg: magnetar::OutgoingMessage,
            ) -> Pin<Box<dyn Future<Output = Result<magnetar_proto::MessageId, Self::Error>> + Send + '_>> {
                ProducerApi::send(&self.0, msg)
            }

            fn flush(&self) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
                ProducerApi::flush(&self.0)
            }

            fn is_closed(&self) -> bool {
                ProducerApi::is_closed(&self.0)
            }

            fn is_connected(&self) -> bool {
                ProducerApi::is_connected(&self.0)
            }

            fn topic(&self) -> String {
                ProducerApi::topic(&self.0)
            }

            fn name(&self) -> String {
                ProducerApi::name(&self.0)
            }

            fn last_sequence_id(&self) -> i64 {
                ProducerApi::last_sequence_id(&self.0)
            }

            fn get_schema(
                &self,
                version: Option<bytes::Bytes>,
            ) -> Pin<Box<dyn Future<Output = Result<magnetar_proto::pb::Schema, Self::Error>> + Send + '_>> {
                ProducerApi::get_schema(&self.0, version)
            }

            fn stats(&self) -> magnetar_proto::producer::ProducerStats {
                ProducerApi::stats(&self.0)
            }

            fn send_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
                ProducerApi::send_latency_histogram(&self.0)
            }

            fn close_owned(self) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send>>
            where
                Self: Sized {
                ProducerApi::close_owned(self.0)
            }

            fn last_disconnected_timestamp(&self) -> Option<std::time::SystemTime> {
                ProducerApi::last_disconnected_timestamp(&self.0)
            }

            fn compression(&self) -> magnetar_proto::types::CompressionKind {
                ProducerApi::compression(&self.0)
            }

            fn last_sequence_id_published(&self) -> i64 {
                ProducerApi::last_sequence_id_published(&self.0)
            }

            fn pending_count(&self) -> usize {
                ProducerApi::pending_count(&self.0)
            }

            fn batch_len(&self) -> usize {
                ProducerApi::batch_len(&self.0)
            }

            fn batch_bytes(&self) -> usize {
                ProducerApi::batch_bytes(&self.0)
            }
        }
    };
}

delegate_producer_api!(Defaulted {});
delegate_producer_api!(TypedOnly {
    fn terminal_failure(&self) -> Option<TerminalFailure> {
        ProducerApi::terminal_failure(&self.0)
    }
});

impl<C: ConsumerApi> ConsumerApi for DefaultedConsumer<C> {
    type Error = C::Error;
    type Producer = C::Producer;

    fn receive(
        &self,
    ) -> Pin<
        Box<dyn Future<Output = Result<magnetar_proto::IncomingMessage, Self::Error>> + Send + '_>,
    > {
        ConsumerApi::receive(&self.0)
    }

    fn ack(
        &self,
        message_id: magnetar_proto::MessageId,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::ack(&self.0, message_id)
    }

    fn ack_cumulative(
        &self,
        message_id: magnetar_proto::MessageId,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::ack_cumulative(&self.0, message_id)
    }

    fn negative_ack(&self, message_id: magnetar_proto::MessageId) {
        ConsumerApi::negative_ack(&self.0, message_id);
    }

    fn last_message_id(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<magnetar_proto::MessageId, Self::Error>> + Send + '_>>
    {
        ConsumerApi::last_message_id(&self.0)
    }

    fn has_message_after(
        &self,
        cursor: magnetar_proto::MessageId,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Self::Error>> + Send + '_>> {
        ConsumerApi::has_message_after(&self.0, cursor)
    }

    fn get_schema(
        &self,
        version: Option<bytes::Bytes>,
    ) -> Pin<Box<dyn Future<Output = Result<magnetar_proto::pb::Schema, Self::Error>> + Send + '_>>
    {
        ConsumerApi::get_schema(&self.0, version)
    }

    fn topic(&self) -> String {
        ConsumerApi::topic(&self.0)
    }

    fn subscription(&self) -> String {
        ConsumerApi::subscription(&self.0)
    }

    fn name(&self) -> String {
        ConsumerApi::name(&self.0)
    }

    fn is_closed(&self) -> bool {
        ConsumerApi::is_closed(&self.0)
    }

    fn is_terminal(&self) -> bool {
        ConsumerApi::is_terminal(&self.0)
    }

    fn is_connected(&self) -> bool {
        ConsumerApi::is_connected(&self.0)
    }

    fn stats(&self) -> magnetar_proto::consumer::ConsumerStats {
        ConsumerApi::stats(&self.0)
    }

    fn receive_latency_histogram(&self) -> Option<hdrhistogram::Histogram<u64>> {
        ConsumerApi::receive_latency_histogram(&self.0)
    }

    fn is_active(&self) -> Option<bool> {
        ConsumerApi::is_active(&self.0)
    }

    fn next_active_change(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Self::Error>> + Send + '_>> {
        ConsumerApi::next_active_change(&self.0)
    }

    fn last_disconnected_timestamp(&self) -> Option<std::time::SystemTime> {
        ConsumerApi::last_disconnected_timestamp(&self.0)
    }

    fn redeliver_unacked(&self) {
        ConsumerApi::redeliver_unacked(&self.0);
    }

    fn negative_ack_with_delay(
        &self,
        message_id: magnetar_proto::MessageId,
        delay: std::time::Duration,
    ) {
        ConsumerApi::negative_ack_with_delay(&self.0, message_id, delay);
    }

    fn unsubscribe(
        &self,
        force: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::unsubscribe(&self.0, force)
    }

    fn seek_to_earliest(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::seek_to_earliest(&self.0)
    }

    fn seek_to_latest(&self) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::seek_to_latest(&self.0)
    }

    fn seek_to_message(
        &self,
        message_id: magnetar_proto::MessageId,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::seek_to_message(&self.0, message_id)
    }

    fn seek_to_timestamp(
        &self,
        publish_time_ms: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::seek_to_timestamp(&self.0, publish_time_ms)
    }

    fn pause(&self) {
        ConsumerApi::pause(&self.0);
    }

    fn resume(&self) {
        ConsumerApi::resume(&self.0);
    }

    fn available_in_queue(&self) -> usize {
        ConsumerApi::available_in_queue(&self.0)
    }

    fn available_permits(&self) -> u32 {
        ConsumerApi::available_permits(&self.0)
    }

    fn has_received_any_message(&self) -> bool {
        ConsumerApi::has_received_any_message(&self.0)
    }

    fn has_reached_end_of_topic(&self) -> bool {
        ConsumerApi::has_reached_end_of_topic(&self.0)
    }

    fn is_paused(&self) -> bool {
        ConsumerApi::is_paused(&self.0)
    }

    fn is_inactive(&self) -> bool {
        ConsumerApi::is_inactive(&self.0)
    }

    fn drain_dead_letter(&self) -> Vec<magnetar_proto::IncomingMessage> {
        ConsumerApi::drain_dead_letter(&self.0)
    }

    fn receive_with_timeout(&self, timeout: Duration) -> ReceiveOptFut<'_, Self> {
        ConsumerApi::receive_with_timeout(&self.0, timeout)
    }

    fn receive_batch(&self, max_messages: usize, max_wait: Duration) -> ReceiveBatchFut<'_, Self> {
        ConsumerApi::receive_batch(&self.0, max_messages, max_wait)
    }

    fn receive_batch_with_bytes_cap(
        &self,
        max_messages: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> ReceiveBatchFut<'_, Self> {
        ConsumerApi::receive_batch_with_bytes_cap(&self.0, max_messages, max_bytes, max_wait)
    }

    fn republish_dead_letters<'a>(
        &'a self,
        dlq_producer: &'a Self::Producer,
    ) -> Pin<Box<dyn Future<Output = Result<usize, Self::Error>> + Send + 'a>> {
        ConsumerApi::republish_dead_letters(&self.0, dlq_producer)
    }

    fn reconsume_later<'a>(
        &'a self,
        retry_producer: &'a Self::Producer,
        msg: magnetar_proto::IncomingMessage,
        delay: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
        ConsumerApi::reconsume_later(&self.0, retry_producer, msg, delay)
    }

    fn reconsume_later_with_properties<'a>(
        &'a self,
        retry_producer: &'a Self::Producer,
        msg: magnetar_proto::IncomingMessage,
        custom_properties: Vec<(String, String)>,
        delay: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
        ConsumerApi::reconsume_later_with_properties(
            &self.0,
            retry_producer,
            msg,
            custom_properties,
            delay,
        )
    }

    fn close_owned(self) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send>>
    where
        Self: Sized,
    {
        ConsumerApi::close_owned(self.0)
    }

    fn ack_grouped(&self, message_id: magnetar_proto::MessageId) {
        ConsumerApi::ack_grouped(&self.0, message_id);
    }

    fn ack_grouped_cumulative(&self, message_id: magnetar_proto::MessageId) {
        ConsumerApi::ack_grouped_cumulative(&self.0, message_id);
    }

    fn ack_with_txn(
        &self,
        message_id: magnetar_proto::MessageId,
        txn_id: magnetar_proto::TxnId,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::ack_with_txn(&self.0, message_id, txn_id)
    }

    fn ack_cumulative_with_txn(
        &self,
        message_id: magnetar_proto::MessageId,
        txn_id: magnetar_proto::TxnId,
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + '_>> {
        ConsumerApi::ack_cumulative_with_txn(&self.0, message_id, txn_id)
    }
}

const DELETED_CODE: i32 = pb::ServerError::TopicNotFound as i32;

fn terminated() -> TerminalFailure {
    TerminalFailure::new(
        TerminalFailureKind::TopicTerminated,
        pb::ServerError::TopicTerminatedError as i32,
        "topic terminated",
    )
}

fn fenced() -> TerminalFailure {
    TerminalFailure::new(
        TerminalFailureKind::ProducerFenced,
        pb::ServerError::ProducerFenced as i32,
        "producer fenced",
    )
}

fn deleted() -> TerminalFailure {
    TerminalFailure::new(
        TerminalFailureKind::TopicNotFound,
        DELETED_CODE,
        "topic deleted",
    )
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

fn outgoing_sized(len: usize) -> OutgoingMessage {
    OutgoingMessage {
        payload: Bytes::from(vec![0_u8; len]),
        metadata: pb::MessageMetadata::default(),
        uncompressed_size: len as u32,
        num_messages: 1,
        txn_id: None,
        source_message_id: None,
    }
}

/// One byte over the scripted brokers' 5 MiB `max_message_size`; chunking stays disabled.
const OVERSIZED: usize = 5 * 1024 * 1024 + 1;

/// A memory budget that holds a 2 MiB publish but not that plus an [`OVERSIZED`] one, under
/// `ProducerBlock`, so the oversized publish parks in the reserving path.
fn oversized_config() -> ConnectionConfig {
    ConnectionConfig {
        memory_limit_bytes: 6 * 1024 * 1024,
        memory_limit_policy: MemoryLimitPolicy::ProducerBlock,
        ..ConnectionConfig::default()
    }
}

/// Terminalize the one consumer subscribed to `topic` on this connection.
fn fail_consumer_on_topic(conn: &mut Connection, topic: &str, failure: TerminalFailure) {
    let handle = (0..64)
        .map(ConsumerHandle)
        .find(|handle| conn.consumer_topic(*handle) == Some(topic))
        .expect("a consumer subscribed to the topic");
    conn.fail_consumer_with_terminal_failure(handle, failure);
}

fn state_tags(states: &[(String, HandleState)]) -> Vec<String> {
    states.iter().map(|(_, state)| state_tag(state)).collect()
}

/// A memory budget that holds exactly one 11-byte publish, under `ProducerBlock`, so a
/// second publish parks in the reserving path.
fn blocking_config() -> ConnectionConfig {
    ConnectionConfig {
        memory_limit_bytes: 16,
        memory_limit_policy: MemoryLimitPolicy::ProducerBlock,
        ..ConnectionConfig::default()
    }
}

fn state_tag(state: &HandleState) -> String {
    match state {
        HandleState::Terminated(failure) => format!("terminated:{:?}", failure.kind),
        HandleState::Reattaching { .. } => "reattaching".to_owned(),
        other => format!("{other:?}"),
    }
}

fn tokio_kind<T>(result: &Result<T, magnetar_runtime_tokio::ClientError>) -> String {
    use magnetar_runtime_tokio::ClientError;
    match result {
        Ok(_) => "ok".to_owned(),
        Err(ClientError::Terminated(failure)) => format!("terminated:{:?}", failure.kind),
        Err(ClientError::Closed) => "closed".to_owned(),
        Err(ClientError::PeerClosed) => "peer-closed".to_owned(),
        Err(other) => format!("other:{other}"),
    }
}

fn moonpool_kind<T>(result: &Result<T, magnetar_runtime_moonpool::ClientError>) -> String {
    use magnetar_runtime_moonpool::ClientError;
    match result {
        Ok(_) => "ok".to_owned(),
        Err(ClientError::Terminated(failure)) => format!("terminated:{:?}", failure.kind),
        Err(ClientError::Closed) => "closed".to_owned(),
        Err(ClientError::PeerClosed) => "peer-closed".to_owned(),
        Err(other) => format!("other:{other}"),
    }
}

fn facade_kind<T>(result: &Result<T, PulsarError>) -> String {
    match result {
        Ok(_) => "ok".to_owned(),
        Err(PulsarError::Terminated(failure)) => format!("terminated:{:?}", failure.kind),
        Err(PulsarError::Other(_)) => "other".to_owned(),
        Err(PulsarError::Client(err)) => format!("client:{err}"),
        Err(other) => format!("unexpected:{other}"),
    }
}

/// A broker `CommandCloseProducer` for `handle`, fed straight into the client's state machine.
fn close_producer_frame(handle: ProducerHandle) -> BytesMut {
    let cmd = pb::BaseCommand {
        r#type: pb::base_command::Type::CloseProducer as i32,
        close_producer: Some(pb::CommandCloseProducer {
            producer_id: handle.0,
            request_id: 0,
            assigned_broker_service_url: None,
            assigned_broker_service_url_tls: None,
        }),
        ..Default::default()
    };
    let mut buf = BytesMut::new();
    encode_command(&mut buf, &cmd).expect("encode CommandCloseProducer");
    buf
}

fn producer_request(topic: &str) -> CreateProducerRequest {
    CreateProducerRequest {
        topic: topic.to_owned(),
        send_timeout: None,
        ..Default::default()
    }
}

fn subscribe_request(topic: &str) -> SubscribeRequest {
    SubscribeRequest {
        topic: topic.to_owned(),
        subscription: "typed-terminal-935".to_owned(),
        sub_type: pb::command_subscribe::SubType::Exclusive,
        ..Default::default()
    }
}

/// One engine's scenario: identical text on both engines, so a macro keeps the two legs in
/// lock-step while each binds its own concrete `Client`.
macro_rules! engine_scenario {
    ($client:expr, $kind:ident) => {{
        let client = $client;
        let mut out = Vec::new();
        let producer = client
            .open_producer(producer_request("persistent://public/default/typed-935-p"))
            .await
            .expect("open producer");
        out.push(state_tag(&producer.state()));
        // Held lock: the driver cannot drain the staged publish, and the second publish
        // finds the budget full and parks in the reserving path.
        let (staged, blocked) = {
            let mut conn = client.shared().inner.lock();
            let staged = producer.send(outgoing(b"staged-0123"));
            let blocked = producer.send(outgoing(b"blocked-0123"));
            conn.fail_producer_with_terminal_failure(producer.handle(), terminated());
            (staged, blocked)
        };
        out.push($kind(&staged.await));
        out.push($kind(&blocked.await));
        out.push($kind(&producer.send(outgoing(b"later")).await));
        out.push(format!(
            "{} {:?} {}",
            producer.is_terminal(),
            producer.terminal_failure().map(|f| f.kind),
            state_tag(&producer.state())
        ));

        let second = client
            .open_producer(producer_request("persistent://public/default/typed-935-q"))
            .await
            .expect("open second producer");
        let clone = second.clone();
        second.close().await.expect("user close");
        out.push($kind(&clone.send(outgoing(b"after-close")).await));
        out.push(format!(
            "{} {}",
            clone.is_terminal(),
            state_tag(&clone.state())
        ));

        let consumer = client
            .subscribe(subscribe_request("persistent://public/default/typed-935-c"))
            .await
            .expect("subscribe");
        client
            .shared()
            .inner
            .lock()
            .fail_consumer_with_terminal_failure(consumer.handle(), deleted());
        out.push($kind(&consumer.receive().await));
        out.push(format!(
            "{} {:?} {}",
            consumer.is_terminal(),
            consumer.terminal_failure().map(|f| f.kind),
            state_tag(&consumer.state())
        ));
        client.close().await;
        out
    }};
}

async fn tokio_engine() -> Vec<String> {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let client = magnetar_runtime_tokio::Client::connect(&broker.pulsar_url(), blocking_config())
        .await
        .expect("connect tokio");
    let out = engine_scenario!(client, tokio_kind);
    broker.shutdown().await;
    out
}

async fn moonpool_engine() -> Vec<String> {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let engine = magnetar_runtime_moonpool::MoonpoolEngine::new(TokioProviders::new());
    let client = magnetar_runtime_moonpool::Client::connect_plain(
        &engine,
        &broker.host_port(),
        blocking_config(),
    )
    .await
    .expect("connect moonpool");
    let out = engine_scenario!(client, moonpool_kind);
    broker.shutdown().await;
    out
}

/// Both engines type the drained in-flight send, the memory-blocked send and every later
/// send of a broker-terminal producer, and the receive of a broker-terminal consumer; a
/// user-closed clone reports `Closed`.
#[tokio::test(flavor = "current_thread")]
async fn engines_surface_the_same_typed_terminal_failure() {
    let tokio = tokio::time::timeout(HANG_GUARD, tokio_engine())
        .await
        .expect("tokio leg did not hang");
    let moonpool = tokio::time::timeout(HANG_GUARD, moonpool_engine())
        .await
        .expect("moonpool leg did not hang");
    assert_eq!(
        tokio, moonpool,
        "both engines type terminal failures identically"
    );
    assert_eq!(
        tokio,
        vec![
            "Ready".to_owned(),
            "terminated:TopicTerminated".to_owned(),
            "terminated:TopicTerminated".to_owned(),
            "terminated:TopicTerminated".to_owned(),
            "true Some(TopicTerminated) terminated:TopicTerminated".to_owned(),
            "closed".to_owned(),
            "false Closed".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "true Some(TopicNotFound) terminated:TopicNotFound".to_owned(),
        ]
    );
}

/// One engine's oversized-message scenario: the same rejection through the fast path and the
/// memory-reserving path.
macro_rules! oversized_scenario {
    ($client:expr, $kind:ident) => {{
        let client = $client;
        let producer = client
            .open_producer(producer_request(
                "persistent://public/default/typed-935-big",
            ))
            .await
            .expect("open producer");
        // Created back to back, before the driver runs: the first publish holds 2 MiB of the
        // budget, so the oversized one cannot reserve and parks in the reserving path.
        let fills = producer.send(outgoing_sized(2 * 1024 * 1024));
        let reserving = producer.send(outgoing_sized(OVERSIZED));
        let out = vec![
            $kind(&fills.await),
            $kind(&reserving.await),
            $kind(&producer.send(outgoing_sized(OVERSIZED)).await),
            state_tag(&producer.state()),
        ];
        client.close().await;
        out
    }};
}

async fn tokio_oversized() -> Vec<String> {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let client = magnetar_runtime_tokio::Client::connect(&broker.pulsar_url(), oversized_config())
        .await
        .expect("connect tokio");
    let out = oversized_scenario!(client, tokio_kind);
    broker.shutdown().await;
    out
}

async fn moonpool_oversized() -> Vec<String> {
    let broker = ScriptedBroker::bind().await.expect("broker bind");
    let engine = magnetar_runtime_moonpool::MoonpoolEngine::new(TokioProviders::new());
    let client = magnetar_runtime_moonpool::Client::connect_plain(
        &engine,
        &broker.host_port(),
        oversized_config(),
    )
    .await
    .expect("connect moonpool");
    let out = oversized_scenario!(client, moonpool_kind);
    broker.shutdown().await;
    out
}

/// One send-rejection mapping (issue #935): an oversized message is the same `Other` error
/// whether the send took the fast path or parked for memory first, on both engines, and the
/// producer stays usable.
#[tokio::test(flavor = "current_thread")]
async fn oversized_sends_map_identically_on_both_send_paths() {
    let tokio = tokio::time::timeout(HANG_GUARD, tokio_oversized())
        .await
        .expect("tokio leg did not hang");
    let moonpool = tokio::time::timeout(HANG_GUARD, moonpool_oversized())
        .await
        .expect("moonpool leg did not hang");
    assert_eq!(
        tokio, moonpool,
        "both engines map the rejection identically"
    );
    let too_large = format!(
        "other:other: send: message is too large ({OVERSIZED} bytes > {}) and chunking is disabled",
        OVERSIZED - 1
    );
    assert_eq!(
        tokio,
        vec![
            "ok".to_owned(),
            too_large.clone(),
            too_large,
            "Ready".to_owned()
        ],
        "the reserving path and the fast path agree"
    );
}

/// The façade half's broker: `CONNECT`, `PING`, `LOOKUP`, `PARTITIONED_METADATA` (never
/// partitioned), `PRODUCER`, `SEND`, `SUBSCRIBE` and the client's closes are answered; the
/// shared `ScriptedBroker` does not speak partition metadata, which the façade builders need.
async fn serve_facade(listener: tokio::net::TcpListener) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    while let Ok((mut stream, _)) = listener.accept().await {
        tokio::spawn(async move {
            let mut read_buf = BytesMut::with_capacity(64 * 1024);
            let mut out = BytesMut::with_capacity(64 * 1024);
            loop {
                loop {
                    let mut framed = read_buf.clone().freeze();
                    let before = framed.len();
                    let frame = match magnetar_proto::decode_one(&mut framed) {
                        Ok(frame) => frame,
                        Err(magnetar_proto::FrameError::Incomplete { .. }) => break,
                        Err(_) => return,
                    };
                    let consumed = before - framed.len();
                    let _ = read_buf.split_to(consumed);
                    answer_facade(&frame.command, &mut out);
                }
                if !out.is_empty() {
                    if stream.write_all(&out).await.is_err() {
                        return;
                    }
                    out.clear();
                }
                match stream.read_buf(&mut read_buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        });
    }
}

fn answer_facade(cmd: &pb::BaseCommand, out: &mut BytesMut) {
    use pb::base_command::Type;
    let reply = |ty: Type, f: &dyn Fn(&mut pb::BaseCommand)| {
        let mut command = pb::BaseCommand {
            r#type: ty as i32,
            ..Default::default()
        };
        f(&mut command);
        command
    };
    let success = |request_id: u64| {
        reply(Type::Success, &|c| {
            c.success = Some(pb::CommandSuccess {
                request_id,
                schema: None,
            });
        })
    };
    let answer = match Type::try_from(cmd.r#type) {
        Ok(Type::Connect) => reply(Type::Connected, &|c| {
            c.connected = Some(pb::CommandConnected {
                server_version: "magnetar-typed-terminal".to_owned(),
                protocol_version: Some(21),
                max_message_size: Some(5 * 1024 * 1024),
                feature_flags: Some(pb::FeatureFlags::default()),
            });
        }),
        Ok(Type::Ping) => reply(Type::Pong, &|c| c.pong = Some(pb::CommandPong {})),
        Ok(Type::Lookup) => {
            let Some(l) = &cmd.lookup_topic else { return };
            reply(Type::LookupResponse, &|c| {
                c.lookup_topic_response = Some(pb::CommandLookupTopicResponse {
                    broker_service_url: None,
                    broker_service_url_tls: None,
                    response: Some(pb::command_lookup_topic_response::LookupType::Connect as i32),
                    request_id: l.request_id,
                    authoritative: Some(true),
                    error: None,
                    message: None,
                    proxy_through_service_url: Some(false),
                });
            })
        }
        Ok(Type::PartitionedMetadata) => {
            let Some(m) = &cmd.partition_metadata else {
                return;
            };
            reply(Type::PartitionedMetadataResponse, &|c| {
                c.partition_metadata_response = Some(pb::CommandPartitionedTopicMetadataResponse {
                    partitions: Some(0),
                    request_id: m.request_id,
                    response: Some(
                        pb::command_partitioned_topic_metadata_response::LookupType::Success as i32,
                    ),
                    error: None,
                    message: None,
                });
            })
        }
        Ok(Type::Producer) => {
            let Some(p) = &cmd.producer else { return };
            reply(Type::ProducerSuccess, &|c| {
                c.producer_success = Some(pb::CommandProducerSuccess {
                    request_id: p.request_id,
                    producer_name: format!("typed-terminal-{}", p.producer_id),
                    last_sequence_id: Some(-1),
                    schema_version: None,
                    topic_epoch: None,
                    producer_ready: Some(true),
                });
            })
        }
        Ok(Type::Send) => {
            let Some(send) = &cmd.send else { return };
            reply(Type::SendReceipt, &|c| {
                c.send_receipt = Some(pb::CommandSendReceipt {
                    producer_id: send.producer_id,
                    sequence_id: send.sequence_id,
                    message_id: Some(pb::MessageIdData {
                        ledger_id: 3,
                        entry_id: send.sequence_id,
                        ..Default::default()
                    }),
                    highest_sequence_id: None,
                });
            })
        }
        Ok(Type::WatchTopicList) => {
            let Some(watch) = &cmd.watch_topic_list else {
                return;
            };
            let topics: &[&str] = if watch.topics_pattern.contains("solo") {
                &[PATTERN_SOLO]
            } else {
                &[PATTERN_A, PATTERN_B]
            };
            reply(Type::WatchTopicListSuccess, &|c| {
                c.watch_topic_list_success = Some(pb::CommandWatchTopicListSuccess {
                    request_id: watch.request_id,
                    watcher_id: watch.watcher_id,
                    topic: topics.iter().map(|t| (*t).to_owned()).collect(),
                    topics_hash: "typed-terminal-935".to_owned(),
                });
            })
        }
        Ok(Type::Subscribe) => match &cmd.subscribe {
            Some(s) => success(s.request_id),
            None => return,
        },
        Ok(Type::CloseProducer) => match &cmd.close_producer {
            Some(c) => success(c.request_id),
            None => return,
        },
        Ok(Type::CloseConsumer) => match &cmd.close_consumer {
            Some(c) => success(c.request_id),
            None => return,
        },
        _ => return,
    };
    let _ = encode_command(out, &answer);
}

const MULTI_A: &str = "persistent://public/default/typed-935-multi-a";
const MULTI_B: &str = "persistent://public/default/typed-935-multi-b";
const MULTI_SOLO: &str = "persistent://public/default/typed-935-multi-solo";
const PATTERN_A: &str = "persistent://public/default/typed-935-pattern-a";
const PATTERN_B: &str = "persistent://public/default/typed-935-pattern-b";
const PATTERN_SOLO: &str = "persistent://public/default/typed-935-pattern-solo";
const READER: &str = "persistent://public/default/typed-935-reader";
const TIMED_READER: &str = "persistent://public/default/typed-935-timed-reader";

async fn facade_broker() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("broker bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(serve_facade(listener));
    addr.to_string()
}

/// The façade half, shared by both engines.
macro_rules! facade_scenario {
    ($client:expr) => {{
        let client = $client;
        let shared = client.shared().clone();
        let mut out = Vec::new();

        let typed = client
            .typed_producer(
                "persistent://public/default/typed-935-t",
                Arc::new(BytesSchema),
            )
            .create()
            .await
            .expect("typed producer");
        let oversized = typed
            .send(&Bytes::from(vec![0_u8; 6 * 1024 * 1024]), None)
            .await;
        out.push(facade_kind(&oversized));
        shared
            .inner
            .lock()
            .fail_producer_with_terminal_failure(typed.inner().handle(), terminated());
        out.push(facade_kind(
            &typed.send(&Bytes::from_static(b"x"), None).await,
        ));
        out.push(format!(
            "{:?} {}",
            typed.terminal_failure().map(|f| f.kind),
            state_tag(&typed.state())
        ));

        let partitioned = client
            .partitioned_producer("persistent://public/default/typed-935-part")
            .create()
            .await
            .expect("partitioned producer");
        out.push(format!(
            "{} {:?}",
            partitioned.is_terminal(),
            partitioned.terminal_failure()
        ));
        for child in partitioned.child_producers() {
            shared
                .inner
                .lock()
                .fail_producer_with_terminal_failure(child.handle(), fenced());
        }
        let routed = partitioned
            .send(magnetar::OutgoingMessage::with_payload(&b"routed"[..]))
            .await;
        out.push(facade_kind(&routed));
        out.push(format!(
            "{} {:?} {:?}",
            partitioned.is_terminal(),
            partitioned.terminal_failure().map(|f| f.kind),
            partitioned
                .partition_states()
                .iter()
                .map(|(_, state)| state_tag(state))
                .collect::<Vec<_>>()
        ));

        let plain = client
            .producer("persistent://public/default/typed-935-plain")
            .create()
            .await
            .expect("plain producer");
        let defaulted = Defaulted(plain.clone());
        let typed_only = TypedOnly(plain.clone());
        out.push(state_tag(&ProducerApi::state(&defaulted)));
        {
            let mut conn = shared.inner.lock();
            conn.handle_bytes(Instant::now(), &close_producer_frame(plain.handle()))
                .expect("feed broker close");
            out.push(state_tag(&ProducerApi::state(&defaulted)));
            conn.fail_producer_with_terminal_failure(plain.handle(), terminated());
        }
        out.push(format!(
            "{} {} {:?}",
            ProducerApi::is_terminal(&defaulted),
            ProducerApi::is_terminal(&typed_only),
            ProducerApi::terminal_failure(&defaulted)
        ));
        out.push(state_tag(&ProducerApi::state(&defaulted)));
        out.push(state_tag(&ProducerApi::state(&typed_only)));

        let consumer = client
            .consumer("persistent://public/default/typed-935-consumer")
            .subscription("typed-terminal-935")
            .subscribe()
            .await
            .expect("subscribe");
        let defaulted_consumer = DefaultedConsumer(consumer.clone());
        out.push(format!(
            "{:?} {}",
            ConsumerApi::terminal_failure(&defaulted_consumer),
            state_tag(&ConsumerApi::state(&defaulted_consumer))
        ));
        shared
            .inner
            .lock()
            .fail_consumer_with_terminal_failure(consumer.handle(), deleted());
        out.push(format!(
            "{:?} {}",
            ConsumerApi::terminal_failure(&consumer).map(|f| f.kind),
            state_tag(&ConsumerApi::state(&consumer))
        ));

        // Wrapper consumers: per-child states, then the typed error of an all-terminal sweep
        // and of a lone terminal child.
        let multi = client
            .multi_topics_consumer()
            .topic(MULTI_A)
            .topic(MULTI_B)
            .subscription("typed-terminal-935-multi")
            .subscribe()
            .await
            .expect("multi-topics subscribe");
        out.push(format!("{:?}", state_tags(&multi.child_states())));
        fail_consumer_on_topic(&mut shared.inner.lock(), MULTI_A, deleted());
        out.push(format!("{:?}", state_tags(&multi.child_states())));
        fail_consumer_on_topic(&mut shared.inner.lock(), MULTI_B, deleted());
        out.push(facade_kind(&multi.receive().await));
        let lone = client
            .multi_topics_consumer()
            .topic(MULTI_SOLO)
            .subscription("typed-terminal-935-multi-solo")
            .subscribe()
            .await
            .expect("lone multi-topics subscribe");
        fail_consumer_on_topic(&mut shared.inner.lock(), MULTI_SOLO, deleted());
        out.push(facade_kind(&lone.receive().await));

        let pattern = client
            .pattern_consumer()
            .namespace("public/default")
            .pattern("persistent://public/default/typed-935-pattern-.*")
            .subscription("typed-terminal-935-pattern")
            .subscribe()
            .await
            .expect("pattern subscribe");
        out.push(format!("{:?}", state_tags(&pattern.child_states())));
        fail_consumer_on_topic(&mut shared.inner.lock(), PATTERN_A, deleted());
        fail_consumer_on_topic(&mut shared.inner.lock(), PATTERN_B, deleted());
        out.push(format!("{:?}", state_tags(&pattern.child_states())));
        out.push(facade_kind(&pattern.receive().await));
        let lone_pattern = client
            .pattern_consumer()
            .namespace("public/default")
            .pattern("persistent://public/default/typed-935-pattern-solo")
            .subscription("typed-terminal-935-pattern-solo")
            .subscribe()
            .await
            .expect("lone pattern subscribe");
        fail_consumer_on_topic(&mut shared.inner.lock(), PATTERN_SOLO, deleted());
        out.push(facade_kind(&lone_pattern.receive().await));

        // A reader whose consumer the broker terminally failed reads the typed failure.
        let reader = client.reader(READER).create().await.expect("reader");
        fail_consumer_on_topic(&mut shared.inner.lock(), READER, deleted());
        out.push(facade_kind(&reader.read_next().await));
        (client, out)
    }};
}

async fn tokio_facade() -> (Vec<String>, Vec<String>) {
    let addr = facade_broker().await;
    let client = PulsarClient::builder()
        .service_url(format!("pulsar://{addr}"))
        .established_reattach_limit(4)
        .build()
        .await
        .expect("connect tokio facade");
    let (client, mut common) = facade_scenario!(client);
    common.push(format!(
        "limit {:?}",
        client.shared().inner.lock().established_reattach_limit()
    ));
    // `send_with_interceptors` is the tokio façade's own send path.
    let shared = client.shared().clone();
    let mut extra = Vec::new();
    let fenced_producer = client
        .producer("persistent://public/default/typed-935-intercepted")
        .create()
        .await
        .expect("intercepted producer");
    shared
        .inner
        .lock()
        .fail_producer_with_terminal_failure(fenced_producer.handle(), fenced());
    let intercepted = magnetar::send_with_interceptors(
        &fenced_producer,
        magnetar::OutgoingMessage::default(),
        &[],
    )
    .await;
    extra.push(facade_kind(&intercepted));
    let closing = client
        .producer("persistent://public/default/typed-935-intercepted-closed")
        .create()
        .await
        .expect("closing producer");
    let clone = closing.clone();
    ProducerApi::close_owned(closing).await.expect("user close");
    let closed =
        magnetar::send_with_interceptors(&clone, magnetar::OutgoingMessage::default(), &[]).await;
    extra.push(facade_kind(&closed));

    // The tokio-only typed message builder and the receive paths that lift a tokio engine
    // error: `receive_with_interceptors`, and `TypedConsumer::receive` through `?`.
    let built = client
        .typed_producer(
            "persistent://public/default/typed-935-built",
            Arc::new(BytesSchema),
        )
        .create()
        .await
        .expect("typed producer");
    shared
        .inner
        .lock()
        .fail_producer_with_terminal_failure(built.inner().handle(), terminated());
    extra.push(facade_kind(
        &built.new_message().send(&Bytes::from_static(b"x")).await,
    ));
    let intercepted_consumer = client
        .consumer("persistent://public/default/typed-935-intercepted-consumer")
        .subscription("typed-terminal-935")
        .subscribe()
        .await
        .expect("intercepted consumer");
    shared
        .inner
        .lock()
        .fail_consumer_with_terminal_failure(intercepted_consumer.handle(), deleted());
    extra.push(facade_kind(
        &magnetar::receive_with_interceptors(&intercepted_consumer, &[]).await,
    ));
    let typed_consumer = client
        .typed_consumer(
            "persistent://public/default/typed-935-typed-consumer",
            Arc::new(BytesSchema),
        )
        .subscription("typed-terminal-935")
        .subscribe()
        .await
        .expect("typed consumer");
    shared
        .inner
        .lock()
        .fail_consumer_with_terminal_failure(typed_consumer.inner().handle(), deleted());
    extra.push(facade_kind(&typed_consumer.receive().await));
    // The tokio-only bounded reader read lifts the engine error the same way.
    let timed_reader = client
        .reader(TIMED_READER)
        .create()
        .await
        .expect("timed reader");
    fail_consumer_on_topic(&mut shared.inner.lock(), TIMED_READER, deleted());
    extra.push(facade_kind(
        &timed_reader
            .read_next_with_timeout(Duration::from_secs(30))
            .await,
    ));
    client.close().await;
    (common, extra)
}

async fn moonpool_facade() -> Vec<String> {
    let addr = facade_broker().await;
    let engine = magnetar_runtime_moonpool::MoonpoolEngine::new(TokioProviders::new());
    let runtime_client = magnetar_runtime_moonpool::Client::connect_plain(
        &engine,
        &addr,
        ConnectionConfig::default(),
    )
    .await
    .expect("connect moonpool runtime client");
    let client =
        PulsarClient::<MoonpoolEngine<TokioProviders>>::from_runtime_client(runtime_client)
            .with_established_reattach_limit(Some(4));
    let (client, mut out) = facade_scenario!(client);
    out.push(format!(
        "limit {:?}",
        client.shared().inner.lock().established_reattach_limit()
    ));
    client.close().await;
    out
}

/// The façade lifts a broker-terminal producer or consumer into `PulsarError::Terminated` on
/// every send and receive path (wrapper consumers and readers included), keeps an unrelated
/// rejection stringified, reports per-child states, applies the established re-attach limit on both
/// engines, and the provided trait methods derive the same states on both engines.
#[tokio::test(flavor = "current_thread")]
async fn facade_surfaces_the_same_typed_terminal_failure() {
    let (tokio, extra) = tokio::time::timeout(HANG_GUARD, tokio_facade())
        .await
        .expect("tokio facade leg did not hang");
    let moonpool = tokio::time::timeout(HANG_GUARD, moonpool_facade())
        .await
        .expect("moonpool facade leg did not hang");
    assert_eq!(
        tokio, moonpool,
        "both façades surface terminal failures identically"
    );
    assert_eq!(
        tokio,
        vec![
            "other".to_owned(),
            "terminated:TopicTerminated".to_owned(),
            "Some(TopicTerminated) terminated:TopicTerminated".to_owned(),
            "false None".to_owned(),
            "terminated:ProducerFenced".to_owned(),
            "true Some(ProducerFenced) [\"terminated:ProducerFenced\"]".to_owned(),
            "Ready".to_owned(),
            "reattaching".to_owned(),
            "false true None".to_owned(),
            "Closed".to_owned(),
            "terminated:TopicTerminated".to_owned(),
            "None Ready".to_owned(),
            "Some(TopicNotFound) terminated:TopicNotFound".to_owned(),
            "[\"Ready\", \"Ready\"]".to_owned(),
            "[\"terminated:TopicNotFound\", \"Ready\"]".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "[\"Ready\", \"Ready\"]".to_owned(),
            "[\"terminated:TopicNotFound\", \"terminated:TopicNotFound\"]".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "limit Some(4)".to_owned(),
        ]
    );
    assert_eq!(
        extra,
        vec![
            "terminated:ProducerFenced".to_owned(),
            "client:connection is closed".to_owned(),
            "terminated:TopicTerminated".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "terminated:TopicNotFound".to_owned(),
            "terminated:TopicNotFound".to_owned(),
        ]
    );
}

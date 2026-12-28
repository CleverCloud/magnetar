// SPDX-License-Identifier: Apache-2.0

//! A non-durable `Exclusive` consumer of the tokio engine resumes behind the last message handed to
//! the application (issue #958, ADR-0167) when its driver reconnects, when the topic is unloaded,
//! after an awaited seek and on another cluster.
//!
//! The scenarios and their broker are in `resume_sockets.rs`, which both engines share.

#[path = "../../magnetar-proto/tests/support/resume_sockets.rs"]
mod resume_sockets;

use bytes::Bytes;
use magnetar_proto::{ConnectionConfig, MessageId, SubscribeRequest};

/// The tokio engine.
struct Tokio {
    consumer: magnetar_runtime_tokio::Consumer,
    _client: magnetar_runtime_tokio::Client,
}

impl resume_sockets::Engine for Tokio {
    async fn subscribe(
        authority: &str,
        config: ConnectionConfig,
        request: SubscribeRequest,
    ) -> Self {
        let url = format!("pulsar://{authority}");
        let client = magnetar_runtime_tokio::Client::connect(&url, config)
            .await
            .expect("connect");
        Self {
            consumer: client.subscribe(request).await.expect("subscribe"),
            _client: client,
        }
    }

    async fn receive(&self) -> Bytes {
        self.consumer.receive().await.expect("receive").payload
    }

    async fn seek(&self, target: MessageId) {
        self.consumer.seek_to_message(target).await.expect("seek");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect() {
    resume_sockets::reconnect::<Tokio>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unload() {
    resume_sockets::unload::<Tokio>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn awaited_seek_then_reconnect() {
    resume_sockets::awaited_seek_then_reconnect::<Tokio>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_to_older_ledgers() {
    resume_sockets::reconnect_to_older_ledgers::<Tokio>().await;
}

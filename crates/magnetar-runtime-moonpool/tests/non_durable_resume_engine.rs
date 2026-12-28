// SPDX-License-Identifier: Apache-2.0

//! A non-durable `Exclusive` consumer of the moonpool engine resumes behind the last message handed
//! to the application (issue #958, ADR-0167) when its driver reconnects, when the topic is
//! unloaded, after an awaited seek and on another cluster.
//!
//! The scenarios and their broker are in `resume_sockets.rs`, which both engines share.

#[path = "../../magnetar-proto/tests/support/resume_sockets.rs"]
mod resume_sockets;

use bytes::Bytes;
use magnetar_proto::{ConnectionConfig, MessageId, SubscribeRequest};
use magnetar_runtime_moonpool::MoonpoolEngine;
use moonpool_core::TokioProviders;

/// The moonpool engine, on the host's sockets and clock.
struct Moonpool {
    consumer: magnetar_runtime_moonpool::Consumer<TokioProviders>,
    _client: magnetar_runtime_moonpool::Client<TokioProviders>,
}

impl resume_sockets::Engine for Moonpool {
    async fn subscribe(
        authority: &str,
        config: ConnectionConfig,
        request: SubscribeRequest,
    ) -> Self {
        let engine = MoonpoolEngine::new(TokioProviders::new());
        let client = magnetar_runtime_moonpool::Client::connect_plain_supervised(
            &engine, authority, config, None, None,
        )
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
    let local = tokio::task::LocalSet::new();
    local
        .run_until(resume_sockets::reconnect::<Moonpool>())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unload() {
    let local = tokio::task::LocalSet::new();
    local.run_until(resume_sockets::unload::<Moonpool>()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn awaited_seek_then_reconnect() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(resume_sockets::awaited_seek_then_reconnect::<Moonpool>())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_to_older_ledgers() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(resume_sockets::reconnect_to_older_ledgers::<Moonpool>())
        .await;
}

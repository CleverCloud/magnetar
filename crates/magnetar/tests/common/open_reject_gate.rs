// SPDX-License-Identifier: Apache-2.0

//! A loopback gate between a client and the real broker that forges a `CommandError` reply to the
//! producer opens and subscribes a test chooses, instead of forwarding them.
//!
//! The gate splices bytes both ways for every connection, so the handshake, lookups, sends and
//! deliveries reach the real broker unchanged. It parses every frame the client writes; for a
//! `CommandProducer` or a `CommandSubscribe` it asks the test's [`OpenRejectPredicate`]. When the
//! predicate returns a rejection, the gate swallows the command and writes a `CommandError`
//! correlated with the command's `request_id` straight back to the client. The real broker never
//! sees the command, so its state matches a broker that refused it.
//!
//! Extracted from `e2e_driver_mid_session_reject.rs` (issue #302 give-up, issue #343 first-open
//! retry) so the issue #935 established-reattach suites forge the same replies through the same
//! code.

use std::sync::Arc;

use bytes::BytesMut;
use magnetar::proto::pb::base_command::Type;
use magnetar::proto::{FrameError, decode_one, encode_command, pb};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex as AsyncMutex;

type BoxError = Box<dyn std::error::Error>;

/// The `CommandError` the gate forges: the server error code and its message.
pub type Rejection = (pb::ServerError, String);

/// Decides, for one client `CommandProducer` or `CommandSubscribe`, whether the gate rejects it.
/// `None` forwards the command to the broker. The gate never consults it for any other command.
pub type OpenRejectPredicate = Arc<dyn Fn(&pb::BaseCommand) -> Option<Rejection> + Send + Sync>;

/// The `request_id` of an open the gate may reject, or `None` for every other command.
fn open_request_id(command: &pb::BaseCommand) -> Option<u64> {
    match Type::try_from(command.r#type) {
        Ok(Type::Producer) => command.producer.as_ref().map(|p| p.request_id),
        Ok(Type::Subscribe) => command.subscribe.as_ref().map(|s| s.request_id),
        _ => None,
    }
}

/// Splice one client↔broker connection, forging the rejections `predicate` asks for.
///
/// The client writer is shared behind an async mutex so both directions can write to the client:
/// the broker→client copy forwards real broker frames, and the client→broker parser forges the
/// error for each open it swallows.
async fn splice(inbound: TcpStream, outbound: TcpStream, predicate: OpenRejectPredicate) {
    let (mut ri, wi) = inbound.into_split();
    let (mut ro, mut wo) = outbound.into_split();
    let wi = Arc::new(AsyncMutex::new(wi));

    let wi_b2c = Arc::clone(&wi);
    let b2c = async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match ro.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    let mut w = wi_b2c.lock().await;
                    if w.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                    let _ = w.flush().await;
                }
            }
        }
    };

    let c2b = async move {
        let mut read_buf = BytesMut::with_capacity(64 * 1024);
        let mut tmp = vec![0u8; 16 * 1024];
        loop {
            loop {
                let mut framed = read_buf.clone().freeze();
                let before = framed.len();
                let frame = match decode_one(&mut framed) {
                    Ok(f) => f,
                    Err(FrameError::Incomplete { .. }) => break,
                    Err(_) => return,
                };
                let consumed = before - framed.len();
                let raw = read_buf.split_to(consumed);
                let forged = open_request_id(&frame.command).and_then(|request_id| {
                    predicate(&frame.command).map(|(code, message)| pb::BaseCommand {
                        r#type: Type::Error as i32,
                        error: Some(pb::CommandError {
                            request_id,
                            error: code as i32,
                            message,
                        }),
                        ..Default::default()
                    })
                });
                if let Some(err) = forged {
                    let mut out = BytesMut::new();
                    if encode_command(&mut out, &err).is_err() {
                        return;
                    }
                    let mut w = wi.lock().await;
                    if w.write_all(&out).await.is_err() {
                        return;
                    }
                    let _ = w.flush().await;
                } else if wo.write_all(&raw).await.is_err() {
                    return;
                } else {
                    let _ = wo.flush().await;
                }
            }
            match ri.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(n) => read_buf.extend_from_slice(&tmp[..n]),
            }
        }
    };

    tokio::join!(c2b, b2c);
}

/// Bind a loopback gate in front of `broker_host:broker_port` that forges the rejections
/// `predicate` asks for (see the module documentation). Returns the gate `host:port` the client
/// should dial.
pub async fn spawn_open_reject_gate(
    broker_host: String,
    broker_port: u16,
    predicate: OpenRejectPredicate,
) -> Result<String, BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let gate_addr = listener.local_addr()?;
    tokio::spawn(async move {
        loop {
            let Ok((inbound, _peer)) = listener.accept().await else {
                return;
            };
            let host = broker_host.clone();
            let predicate = Arc::clone(&predicate);
            tokio::spawn(async move {
                let Ok(outbound) = TcpStream::connect((host.as_str(), broker_port)).await else {
                    return;
                };
                // Boxed: the two spliced directions make a large future.
                Box::pin(splice(inbound, outbound, predicate)).await;
            });
        }
    });
    Ok(format!("{}:{}", gate_addr.ip(), gate_addr.port()))
}

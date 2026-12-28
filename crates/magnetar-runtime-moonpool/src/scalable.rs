// SPDX-License-Identifier: Apache-2.0

//! Owned, bounded routes for scalable-topic control-plane events.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use moonpool_core::{Providers, TaskProvider};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::client::{ClientError, direct_broker_authority};
use crate::consumer::subscribe_manual_flow_on;
use crate::pool::ProxyConnectionPool;
use crate::{ConnectionShared, ScalableEvent, SleepProvider};

const MAX_ROUTE_EVENTS: usize = 64;
const MAX_AGGREGATE_EVENTS: usize = 256;
const MAX_RETIRED_ROUTES: usize = 256;
/// How many successfully propagated transaction outcomes the aggregate keeps, the
/// newest ones, evicting the oldest first. A repeated outcome for a transaction
/// still in this window is answered from its record instead of being propagated
/// again; the facade reports each transaction once and never asks about it again,
/// so the window only has to outlive a duplicate or a retry, not the aggregate.
const MAX_SETTLED_TRANSACTION_OUTCOMES: usize = 1024;
const DISCARD_POLICY_ERROR: &str = "scalable child used discard policy";

fn route_error_is_recoverable(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::ScalableRoute(
            ScalableRouteError::ConnectionReplaced | ScalableRouteError::Overflow { .. }
        )
    )
}

fn control_plane_error_is_terminal(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::PeerClosed
            | ClientError::Closed
            | ClientError::ScalableRoute(
                ScalableRouteError::ConnectionClosed | ScalableRouteError::Closed
            )
    )
}

fn validate_decompression_ceiling(
    message: &magnetar_proto::IncomingMessage,
    ceiling: usize,
) -> Result<(), StreamConsumerError> {
    let compressed = message
        .metadata
        .compression
        .and_then(|kind| magnetar_proto::pb::CompressionType::try_from(kind).ok())
        .is_some_and(|kind| kind != magnetar_proto::pb::CompressionType::None);
    if compressed {
        let size = message
            .metadata
            .uncompressed_size
            .map_or(message.payload.len(), |size| size as usize);
        if size > ceiling {
            return Err(StreamConsumerError::Failed(format!(
                "decompressed message size {size} exceeds configured ceiling {ceiling}"
            )));
        }
    }
    Ok(())
}

/// Whether a failed replacement of the live DAG watch ends the aggregate.
///
/// Only the terminal set of [`control_plane_error_is_terminal`] does: a lookup timeout, a
/// rejected replacement lookup, a replaced connection, a rejected assignment and a model
/// error are transient, so they resynchronize and re-resolve through the reconnect loop
/// like every other control-plane failure.
fn reopen_error_is_terminal(error: &StreamConsumerError) -> bool {
    matches!(error, StreamConsumerError::Client(client) if control_plane_error_is_terminal(client))
}

/// Whether the model refused a retained transaction authority because a resynchronization
/// retired it.
///
/// A resynchronization fences the aggregate and replaces its delivery epoch, so every authority
/// admitted before it is refused: as `InvalidAggregatePhase` in the fenced `ResyncRequired`
/// phase, and as `StaleAcknowledgementAuthority` once the aggregate reconnected. Such an
/// authority has nothing left to settle, which is not a failure of the transaction outcome.
/// Any other phase, a closing aggregate's included, is a failure.
fn authority_is_retired(error: &magnetar_proto::StreamConsumerModelError) -> bool {
    matches!(
        error,
        magnetar_proto::StreamConsumerModelError::StaleAcknowledgementAuthority
            | magnetar_proto::StreamConsumerModelError::InvalidAggregatePhase {
                phase: magnetar_proto::AggregatePhase::ResyncRequired,
            }
    )
}

/// Complete runtime configuration for one assignment-driven aggregate.
#[derive(Debug, Clone)]
pub struct StreamConsumerOptions {
    /// Requested scalable parent topic.
    pub topic: String,
    /// Subscription shared by all children.
    pub subscription: String,
    /// Stable aggregate consumer name.
    pub consumer_name: String,
    /// Broker schema metadata copied to every child.
    pub schema: magnetar_proto::pb::Schema,
    /// One aggregate receive budget.
    pub receiver_budget: magnetar_proto::ReceiverBudget,
    /// Per-child decompressed payload ceiling.
    pub max_uncompressed_message_size: usize,
    /// Parent-before-child ordering contract.
    pub ordering_mode: magnetar_proto::OrderingMode,
}

/// One raw delivery reserved from the aggregate queue.
#[derive(Debug)]
pub struct StreamConsumerMessage {
    /// Ordinary child message.
    pub message: magnetar_proto::IncomingMessage,
    /// Process-local acknowledgement authority.
    pub token: magnetar_proto::DeliveryToken,
}

/// One source-qualified component that failed after admission.
#[derive(Debug)]
pub struct StreamAckFailure {
    /// Component position.
    pub position: magnetar_proto::StreamMessageId,
    /// Secret-free runtime diagnostic.
    pub message: String,
}

impl StreamAckFailure {
    fn from_error(
        position: magnetar_proto::StreamMessageId,
        error: &impl std::fmt::Display,
    ) -> Self {
        Self {
            position,
            message: error.to_string(),
        }
    }
}

/// Runtime aggregate operation failure.
#[derive(Debug, thiserror::Error)]
pub enum StreamConsumerError {
    /// Authoritative model rejected the operation.
    #[error(transparent)]
    Model(#[from] magnetar_proto::StreamConsumerModelError),
    /// Ordinary child or control-plane operation failed.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// Some fan-out components confirmed and others failed.
    #[error("aggregate acknowledgement partially failed")]
    PartialAcknowledgement {
        /// Durable components.
        confirmed: Vec<magnetar_proto::StreamMessageId>,
        /// Failed components.
        failed: Vec<StreamAckFailure>,
    },
    /// Aggregate is locally closed.
    #[error("stream consumer is closed")]
    Closed,
    /// Background aggregate work failed.
    #[error("stream consumer failed: {0}")]
    Failed(String),
}

/// Owned aggregate lifecycle event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamConsumerEvent {
    /// A full assignment became authoritative.
    AssignmentApplied {
        /// Validated layout epoch.
        layout_epoch: u64,
        /// Assigned sources in deterministic order.
        sources: Vec<magnetar_proto::SegmentSource>,
    },
    /// One child changed lifecycle phase.
    SegmentPhaseChanged {
        /// Child source.
        source: magnetar_proto::SegmentSource,
        /// Current phase.
        phase: magnetar_proto::SegmentPhase,
    },
    /// Strict ancestry cannot currently be proved.
    OrderingUnprovable {
        /// Blocked descendant.
        segment_id: magnetar_proto::SegmentId,
        /// Unknown ancestors.
        ancestors: Vec<magnetar_proto::SegmentId>,
    },
    /// Authority was fenced pending a fresh controller baseline.
    ResyncRequired {
        /// Secret-free reason.
        reason: String,
    },
    /// A transaction participant reached a final outcome.
    TransactionOutcome {
        /// Pulsar transaction id.
        txn_id: magnetar_proto::TxnId,
        /// Confirmed or unknown result.
        outcome: magnetar_proto::TransactionAcknowledgementOutcome,
    },
    /// Aggregate cleanup completed locally.
    Closed,
}

/// Frozen ordinary-consumer settings applied to every assigned segment.
#[derive(Debug, Clone)]
pub struct SegmentConsumerOptions {
    /// Subscription shared by all children.
    pub subscription: String,
    /// Stable aggregate name; the segment id is appended for each child.
    pub consumer_name: String,
    /// Broker schema metadata copied to every child subscribe.
    pub schema: magnetar_proto::pb::Schema,
    /// Per-child decompressed payload ceiling.
    pub max_uncompressed_message_size: usize,
}

/// Narrow owned capability used after the public [`crate::Client`] borrow ends.
#[derive(Clone)]
pub struct SegmentSubscriber<P: Providers> {
    bootstrap: Arc<ConnectionShared>,
    pool: Arc<ProxyConnectionPool<P>>,
    operation_timeout: std::time::Duration,
    sleep_provider: Arc<SleepProvider>,
}

impl<P: Providers> std::fmt::Debug for SegmentSubscriber<P> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SegmentSubscriber")
            .field("bootstrap", &self.bootstrap)
            .field("pool", &self.pool)
            .field("operation_timeout", &self.operation_timeout)
            .finish_non_exhaustive()
    }
}

impl<P: Providers + Send + Sync> SegmentSubscriber<P> {
    pub(crate) fn new(
        bootstrap: Arc<ConnectionShared>,
        pool: Arc<ProxyConnectionPool<P>>,
        operation_timeout: std::time::Duration,
        sleep_provider: Arc<SleepProvider>,
    ) -> Self {
        Self {
            bootstrap,
            pool,
            operation_timeout,
            sleep_provider,
        }
    }

    /// Spawn aggregate control work through the configured Moonpool provider.
    /// Dropping the opaque handle detaches; shutdown is cooperative through
    /// aggregate state and `Notify`, matching the connection driver.
    pub fn spawn_task<F>(&self, name: &'static str, future: F) -> ScalableTaskHandle<P>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.spawn_task_with_completion(name, future, || {})
    }

    fn spawn_task_with_completion<F, C>(
        &self,
        name: &'static str,
        future: F,
        on_complete: C,
    ) -> ScalableTaskHandle<P>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
        C: FnOnce() + Send + 'static,
    {
        let completed = Arc::new(AtomicBool::new(false));
        let completion = TaskCompletion::new(completed.clone(), on_complete);
        let join = self.pool.task_provider().spawn_task(name, async move {
            future.await;
            drop(completion);
        });
        ScalableTaskHandle { join, completed }
    }

    /// Provider-native sleep used by ownership retry loops.
    pub async fn sleep(&self, duration: std::time::Duration) -> Result<(), ClientError> {
        (self.sleep_provider)(duration)
            .await
            .map_err(|error| ClientError::Other(format!("scalable retry sleep failed: {error}")))
    }

    /// Open a complete assignment-driven aggregate from this owned capability.
    pub async fn subscribe_stream_consumer(
        &self,
        options: StreamConsumerOptions,
    ) -> Result<StreamConsumer<P>, StreamConsumerError> {
        StreamConsumer::open(self.clone(), options).await
    }

    async fn add_subscription_to_txn(
        &self,
        txn_id: magnetar_proto::TxnId,
        topic: String,
        subscription: String,
    ) -> Result<(), ClientError> {
        self.bootstrap.fail_if_no_driver()?;
        let sleep = (self.sleep_provider)(self.operation_timeout);
        let mut deadline = std::pin::pin!(async move {
            let _ = sleep.await;
        });
        let request_id = {
            let mut conn = self.bootstrap.inner.lock();
            conn.add_subscription_to_txn(txn_id, subscription, topic)
        };
        self.bootstrap.driver_waker.notify_one();
        let request = crate::client::RequestFut::cancellable(self.bootstrap.clone(), request_id);
        let outcome =
            crate::client::await_txn_outcome(request, deadline.as_mut(), "add_subscription_to_txn")
                .await?;
        match outcome {
            magnetar_proto::OpOutcome::AddSubscriptionToTxn { result, .. } => result
                .map_err(|error| ClientError::Other(format!("add_subscription_to_txn: {error}"))),
            magnetar_proto::OpOutcome::Terminal { .. } => Err(ClientError::PeerClosed),
            magnetar_proto::OpOutcome::Error { code, message, .. } => {
                Err(ClientError::Broker { code, message })
            }
            other => Err(ClientError::Other(format!(
                "unexpected add_subscription_to_txn outcome: {other:?}"
            ))),
        }
    }

    /// Open and exclusively claim a DAG-watch session before its command can
    /// leave the bootstrap connection.
    pub async fn open_dag_session(&self, topic: &str) -> Result<DagSession, ClientError> {
        self.bootstrap.fail_if_no_driver()?;
        let (session_id, route) = {
            let mut conn = self.bootstrap.inner.lock();
            let session_id = conn
                .open_scalable_topic_session(topic, true)
                .map_err(|error| ClientError::Other(error.to_string()))?;
            let session_epoch = conn.session_epoch();
            let key = ScalableRouteKey::dag(
                session_id,
                magnetar_proto::ControllerIncarnation(session_epoch),
            );
            let route = self.bootstrap.scalable_routes.claim_at_epoch(
                self.bootstrap.clone(),
                key,
                session_epoch,
            );
            (session_id, route)
        };
        self.bootstrap.driver_waker.notify_one();
        let pending = PendingDagSession::new(self.bootstrap.clone(), session_id, route);

        let initial = match self
            .next_with_timeout(pending.route(), "scalable DAG lookup")
            .await
        {
            Ok(event) => event,
            Err(error) => return Err(error),
        };
        match initial {
            ScalableEvent::LookupResolved {
                resolved_topic_name,
                controller_broker_url,
                controller_broker_url_tls,
                snapshot,
                ..
            } => Ok(DagSession {
                shared: self.bootstrap.clone(),
                route: pending.into_route(),
                session_id,
                requested_topic: topic.to_owned(),
                resolved_topic_name,
                controller_broker_url,
                controller_broker_url_tls,
                snapshot,
                closed: false,
            }),
            ScalableEvent::DagWatchClosed { reason, .. } => Err(ClientError::Other(
                reason.unwrap_or("scalable DAG watch closed before baseline".to_owned()),
            )),
            other => Err(ClientError::Other(format!(
                "unexpected scalable DAG baseline event: {other:?}"
            ))),
        }
    }

    /// Open the retained DAG watch and controller registration, then align
    /// their authoritative epochs. Missing controller authority reuses the
    /// authenticated direct bootstrap; invalid published authority fails.
    pub async fn open_control_plane(
        &self,
        topic: &str,
        subscription: &str,
        consumer_name: &str,
    ) -> Result<(DagSession, ControllerSession), ClientError> {
        let operation = async {
            let mut dag = self.open_dag_session(topic).await?;
            let mut controller = self
                .open_controller_session(&dag, subscription, consumer_name)
                .await?;
            Self::align_control_plane(&mut dag, &mut controller).await?;
            Ok((dag, controller))
        };
        let timeout = (self.sleep_provider)(self.operation_timeout);
        let mut operation = std::pin::pin!(operation);
        let mut timeout = std::pin::pin!(timeout);
        moonpool_core::select! {
            biased;
            result = &mut operation => result,
            _ = &mut timeout => Err(ClientError::ControllerUnavailable),
        }
    }

    async fn align_control_plane(
        dag: &mut DagSession,
        controller: &mut ControllerSession,
    ) -> Result<(), ClientError> {
        loop {
            let dag_epoch = dag.snapshot().epoch();
            let assignment_epoch = controller.assignment().layout_epoch();
            if dag_epoch == assignment_epoch {
                return Ok(());
            }
            if dag_epoch < assignment_epoch {
                if let ScalableEvent::DagWatchClosed { reason, .. } = dag.next().await? {
                    return Err(ClientError::Other(reason.unwrap_or_else(|| {
                        "scalable DAG watch closed while aligning control-plane epochs".to_owned()
                    })));
                }
            } else {
                controller.next_assignment().await?;
            }
        }
    }

    /// Register on the directly-addressed controller selected by the DAG.
    pub async fn open_controller_session(
        &self,
        dag: &DagSession,
        subscription: &str,
        consumer_name: &str,
    ) -> Result<ControllerSession, ClientError> {
        let consumer_id = self.bootstrap.allocate_scalable_consumer_id()?;
        self.open_controller_session_with_id(dag, subscription, consumer_name, consumer_id)
            .await
    }

    /// Replace a fenced controller connection while retaining the logical wire
    /// consumer id and registration identity. The local incarnation always
    /// advances from the originating client capability, even if the controller
    /// moved to another pooled broker connection. Successful handoff retires
    /// only the old local authority; logical unsubscribe is reserved for
    /// terminal close or a failed/cancelled owned replacement. Aggregate retries
    /// retain cleanup ownership without unregistering between attempts.
    pub async fn reopen_controller_session(
        &self,
        dag: &DagSession,
        mut previous: ControllerSession,
    ) -> Result<ControllerSession, ClientError> {
        self.handoff_controller_session(dag, &mut previous).await
    }

    async fn handoff_controller_session(
        &self,
        dag: &DagSession,
        previous: &mut ControllerSession,
    ) -> Result<ControllerSession, ClientError> {
        let registration_topic = dag
            .resolved_topic_name
            .as_deref()
            .unwrap_or(&dag.requested_topic);
        if previous.registration_topic != registration_topic {
            return Err(ClientError::ControllerRoutingUnsupported {
                reason: "replacement controller changed the scalable registration topic",
            });
        }
        let consumer_id = previous.consumer_id;
        let subscription = previous.subscription.clone();
        let consumer_name = previous.consumer_name.clone();
        previous.route.close();
        let mut replacement = self
            .open_controller_attempt(
                dag,
                &subscription,
                &consumer_name,
                consumer_id,
                Some(previous),
            )
            .await?;
        previous.detach();
        for candidate in core::mem::take(&mut previous.cleanup_candidates) {
            if !Arc::ptr_eq(&candidate.shared, &replacement.shared) {
                replacement.remember_candidate(candidate);
            }
        }
        Ok(replacement)
    }

    async fn open_controller_session_with_id(
        &self,
        dag: &DagSession,
        subscription: &str,
        consumer_name: &str,
        consumer_id: u64,
    ) -> Result<ControllerSession, ClientError> {
        self.open_controller_attempt(dag, subscription, consumer_name, consumer_id, None)
            .await
    }

    async fn open_controller_attempt(
        &self,
        dag: &DagSession,
        subscription: &str,
        consumer_name: &str,
        consumer_id: u64,
        mut owner: Option<&mut ControllerSession>,
    ) -> Result<ControllerSession, ClientError> {
        if self.pool.bootstrap_uses_proxy_target() {
            return Err(ClientError::ControllerRoutingUnsupported {
                reason: "proxy-any-broker controller registration is not defined by M1",
            });
        }
        let controller_url = if self.pool.uses_tls() {
            dag.controller_broker_url_tls.as_deref()
        } else {
            dag.controller_broker_url.as_deref()
        };
        let shared = match controller_url {
            Some(controller_url) => self.resolve_direct_url(controller_url).await?,
            // M1 uses the configured service connection until leader election publishes a URL.
            None => self.bootstrap.clone(),
        };
        shared.fail_if_no_driver()?;
        let incarnation = self.bootstrap.allocate_controller_incarnation()?;
        let registration_topic = dag
            .resolved_topic_name
            .as_deref()
            .unwrap_or(&dag.requested_topic)
            .to_owned();
        let route = {
            let mut conn = shared.inner.lock();
            let session_epoch = conn.session_epoch();
            let route = shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(consumer_id, incarnation),
                session_epoch,
            );
            if let Err(error) = conn.scalable_topic_subscribe(
                &registration_topic,
                subscription,
                consumer_name,
                consumer_id,
                magnetar_proto::ScalableConsumerType::Stream,
                incarnation,
            ) {
                route.close();
                return Err(ClientError::Other(error.to_string()));
            }
            route
        };
        if let Some(owner) = owner.as_deref_mut() {
            owner.remember_candidate(ControllerRegistration {
                shared: shared.clone(),
                consumer_id,
                incarnation,
            });
        }
        shared.driver_waker.notify_one();
        let mut pending =
            PendingControllerSession::new(shared.clone(), route, consumer_id, incarnation);

        let baseline = self
            .controller_baseline_with_timeout(pending.route(), incarnation)
            .await;
        let baseline = match baseline {
            Ok(baseline) => baseline,
            Err(error) => {
                if owner.is_some() {
                    pending.retain_cleanup();
                }
                return Err(error);
            }
        };
        Ok(ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared,
            route: pending.into_route(),
            consumer_id,
            incarnation,
            assignment: baseline,
            registration_topic,
            subscription: subscription.to_owned(),
            consumer_name: consumer_name.to_owned(),
        })
    }

    /// Open a paused, zero-queue child against its validated DAG placement.
    /// Whole segments use Exclusive; bucket assignments use sticky Key_Shared
    /// with GA entry-bucket dispatch. Only aggregate FLOW grants permits.
    pub async fn open_segment_consumer(
        &self,
        source: &magnetar_proto::SegmentSource,
        descriptor: &magnetar_proto::SegmentDescriptor,
        options: &SegmentConsumerOptions,
        bucket_ranges: &[magnetar_proto::KeyRange],
    ) -> Result<crate::Consumer<P>, ClientError> {
        if descriptor.segment_id != source.segment_id()
            || descriptor.key_range != source.key_range()
        {
            return Err(ClientError::Other(
                "assigned segment source does not match its DAG descriptor".to_owned(),
            ));
        }
        let broker_url = if self.pool.uses_tls() {
            descriptor.broker_url_tls.as_deref()
        } else {
            descriptor.broker_url.as_deref()
        }
        .ok_or(ClientError::ControllerUnavailable)?;
        let shared = self.resolve_direct_url(broker_url).await?;
        let request = magnetar_proto::SubscribeRequest {
            topic: source.topic().to_owned(),
            subscription: options.subscription.clone(),
            sub_type: if bucket_ranges.is_empty() {
                magnetar_proto::pb::command_subscribe::SubType::Exclusive
            } else {
                magnetar_proto::pb::command_subscribe::SubType::KeyShared
            },
            key_shared: (!bucket_ranges.is_empty()).then(|| magnetar_proto::KeySharedConfig {
                mode: magnetar_proto::pb::KeySharedMode::Sticky,
                sticky_hash_ranges: bucket_ranges
                    .iter()
                    .map(|range| (range.start() as i32, range.end() as i32))
                    .collect(),
                allow_out_of_order_delivery: false,
            }),
            entry_bucket_dispatch: !bucket_ranges.is_empty(),
            receiver_queue_size: 0,
            defer_payload_processing: true,
            max_uncompressed_message_size: options.max_uncompressed_message_size,
            consumer_name: Some(format!(
                "{}-seg-{}",
                options.consumer_name,
                source.segment_id().0
            )),
            schema: Some(options.schema.clone()),
            ..Default::default()
        };
        subscribe_manual_flow_on(
            shared,
            request,
            self.operation_timeout,
            self.sleep_provider.clone(),
        )
        .await
    }

    async fn resolve_direct_url(
        &self,
        broker_url: &str,
    ) -> Result<Arc<ConnectionShared>, ClientError> {
        if !self.pool.scalable_url_allowed(broker_url) {
            return Err(ClientError::ScalableAuthorityRejected);
        }
        let expected_tls = self.pool.uses_tls();
        match (
            expected_tls,
            magnetar_proto::broker_endpoint_scheme(broker_url),
        ) {
            (false, Some(magnetar_proto::BrokerEndpointScheme::PulsarTls))
            | (true, Some(magnetar_proto::BrokerEndpointScheme::Pulsar))
            | (_, None) => {
                return Err(ClientError::ControllerRoutingUnsupported {
                    reason: "broker authority scheme does not match the bootstrap transport",
                });
            }
            _ => {}
        }
        let physical = direct_broker_authority(broker_url, self.pool.schemeless_default_port())?;
        if physical == self.pool.bootstrap_addr() {
            return Ok(self.bootstrap.clone());
        }
        Ok(crate::pool::get_or_open(self.pool.clone(), broker_url, &physical, None, 0).await?)
    }

    async fn next_with_timeout(
        &self,
        route: &ScalableRoute,
        operation: &'static str,
    ) -> Result<ScalableEvent, ClientError> {
        let next = route.next();
        let sleep = (self.sleep_provider)(self.operation_timeout);
        let mut next = std::pin::pin!(next);
        let mut sleep = std::pin::pin!(sleep);
        moonpool_core::select! {
            biased;
            result = &mut next => result.map_err(ClientError::from),
            _ = &mut sleep => Err(ClientError::Other(format!(
                "{operation} exceeded operation_timeout"
            ))),
        }
    }

    async fn controller_baseline_with_timeout(
        &self,
        route: &ScalableRoute,
        incarnation: magnetar_proto::ControllerIncarnation,
    ) -> Result<magnetar_proto::ConsumerAssignment, ClientError> {
        let baseline = async {
            loop {
                match route.next().await? {
                    ScalableEvent::ConsumerAssigned {
                        incarnation: event_incarnation,
                        assignment,
                        ..
                    } if event_incarnation == incarnation => return Ok(assignment),
                    ScalableEvent::ConsumerRejected {
                        incarnation: event_incarnation,
                        reason,
                        ..
                    } if event_incarnation == incarnation => {
                        return Err(ClientError::ScalableAssignmentRejected { reason });
                    }
                    _ => {}
                }
            }
        };
        let sleep = (self.sleep_provider)(self.operation_timeout);
        let mut baseline = std::pin::pin!(baseline);
        let mut sleep = std::pin::pin!(sleep);
        moonpool_core::select! {
            biased;
            result = &mut baseline => result,
            _ = &mut sleep => Err(ClientError::Other(
                "scalable controller subscribe exceeded operation_timeout".to_owned(),
            )),
        }
    }
}

struct PendingDagSession {
    shared: Arc<ConnectionShared>,
    route: Option<ScalableRoute>,
    session_id: u64,
    active: bool,
}

impl PendingDagSession {
    fn new(shared: Arc<ConnectionShared>, session_id: u64, route: ScalableRoute) -> Self {
        Self {
            shared,
            route: Some(route),
            session_id,
            active: true,
        }
    }

    fn route(&self) -> &ScalableRoute {
        self.route
            .as_ref()
            .expect("pending DAG route must exist until committed")
    }

    fn into_route(mut self) -> ScalableRoute {
        self.active = false;
        self.route
            .take()
            .expect("pending DAG route must exist when committed")
    }
}

impl Drop for PendingDagSession {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some(route) = &self.route {
            route.close();
        }
        self.shared
            .inner
            .lock()
            .close_scalable_topic_session(self.session_id);
        self.shared.driver_waker.notify_one();
    }
}

struct PendingControllerSession {
    shared: Arc<ConnectionShared>,
    route: Option<ScalableRoute>,
    consumer_id: u64,
    incarnation: magnetar_proto::ControllerIncarnation,
    active: bool,
}

impl PendingControllerSession {
    fn new(
        shared: Arc<ConnectionShared>,
        route: ScalableRoute,
        consumer_id: u64,
        incarnation: magnetar_proto::ControllerIncarnation,
    ) -> Self {
        Self {
            shared,
            route: Some(route),
            consumer_id,
            incarnation,
            active: true,
        }
    }

    fn route(&self) -> &ScalableRoute {
        self.route
            .as_ref()
            .expect("pending controller route must exist until committed")
    }

    fn retain_cleanup(&mut self) {
        self.route().close();
        self.shared
            .inner
            .lock()
            .invalidate_scalable_consumer_registration(self.consumer_id, self.incarnation);
        self.active = false;
    }

    fn into_route(mut self) -> ScalableRoute {
        self.active = false;
        self.route
            .take()
            .expect("pending controller route must exist when committed")
    }
}

impl Drop for PendingControllerSession {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Some(route) = &self.route {
            route.close();
        }
        self.shared
            .inner
            .lock()
            .remove_scalable_consumer_registration(self.consumer_id, self.incarnation);
        self.shared.driver_waker.notify_one();
    }
}

#[derive(Clone)]
struct ChildRuntime<P: Providers> {
    source: magnetar_proto::SegmentSource,
    generation: magnetar_proto::ChildGeneration,
    consumer: crate::Consumer<P>,
}

#[derive(Debug)]
enum QueuedDelivery {
    Fresh {
        reservation: magnetar_proto::BudgetReservationId,
        message_id_data: magnetar_proto::pb::MessageIdData,
    },
    Restored {
        token: magnetar_proto::DeliveryToken,
    },
}

#[derive(Debug)]
struct QueuedMessage {
    source: magnetar_proto::SegmentSource,
    generation: magnetar_proto::ChildGeneration,
    message: magnetar_proto::IncomingMessage,
    delivery: QueuedDelivery,
}

#[derive(Debug, Clone)]
struct ControllerRegistration {
    shared: Arc<ConnectionShared>,
    consumer_id: u64,
    incarnation: magnetar_proto::ControllerIncarnation,
}

impl ControllerRegistration {
    fn from_session(controller: &ControllerSession) -> Self {
        Self {
            shared: controller.shared.clone(),
            consumer_id: controller.consumer_id,
            incarnation: controller.incarnation,
        }
    }

    fn close(&self) {
        self.shared
            .inner
            .lock()
            .remove_scalable_consumer_registration(self.consumer_id, self.incarnation);
        self.shared.driver_waker.notify_one();
    }
}

#[derive(Debug, Clone)]
enum TransactionRegistration {
    Pending,
    Registered,
    Failed(String),
}

#[derive(Debug)]
struct TransactionOutcomeCompletion {
    outcome: magnetar_proto::TransactionAcknowledgementOutcome,
    state: Mutex<TransactionOutcomeState>,
    work: Mutex<Option<TransactionOutcomeWork>>,
    notify: Notify,
}

#[derive(Debug, Default)]
struct TransactionOutcomeState {
    result: Option<Result<(), String>>,
    running: bool,
}

#[derive(Debug)]
struct TransactionOutcomeWork {
    actions: VecDeque<magnetar_proto::StreamConsumerAction>,
    completions: VecDeque<(magnetar_proto::SegmentId, magnetar_proto::ChildGeneration)>,
}

impl TransactionOutcomeCompletion {
    fn new(outcome: magnetar_proto::TransactionAcknowledgementOutcome) -> Self {
        Self {
            outcome,
            state: Mutex::new(TransactionOutcomeState::default()),
            work: Mutex::new(None),
            notify: Notify::new(),
        }
    }

    fn try_start(&self) -> bool {
        let mut state = self.state.lock();
        if matches!(state.result, Some(Ok(()))) || state.running {
            return false;
        }
        state.result = None;
        state.running = true;
        true
    }

    fn finish(&self, result: Result<(), String>) {
        let mut state = self.state.lock();
        if state.result.is_none() {
            state.result = Some(result);
        }
        state.running = false;
        drop(state);
        self.notify.notify_waiters();
    }

    async fn wait(&self) -> Result<(), String> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(result) = self.state.lock().result.clone() {
                return result;
            }
            notified.await;
        }
    }
}

type CloseResult = Arc<Mutex<Option<Result<(), StreamConsumerError>>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggregateCloseState {
    Open,
    Fenced,
    Closing,
    Closed,
}

impl AggregateCloseState {
    const fn is_closing(self) -> bool {
        !matches!(self, Self::Open)
    }
}

enum ControlUpdate {
    Wake,
    Dag(Result<ScalableEvent, ClientError>),
    Assignment(Result<magnetar_proto::ConsumerAssignment, ClientError>),
    IdleFlowCheck,
}

#[cfg(test)]
#[derive(Debug, Default)]
struct ControlParkHook {
    reached: Notify,
    release: Notify,
}

#[cfg(test)]
#[derive(Debug, Default)]
struct TransactionOutcomeParkHook {
    reached: Notify,
    release: Notify,
}

struct AggregateState<P: Providers> {
    model: magnetar_proto::StreamConsumerModel,
    receive: magnetar_proto::StreamReceiveState,
    children: BTreeMap<magnetar_proto::SegmentId, ChildRuntime<P>>,
    flow_reservations: BTreeMap<
        (magnetar_proto::SegmentId, magnetar_proto::ChildGeneration),
        magnetar_proto::BudgetReservationId,
    >,
    dispatch_permit_debt:
        BTreeMap<(magnetar_proto::SegmentId, magnetar_proto::ChildGeneration), DispatchPermitDebt>,
    queue: VecDeque<QueuedMessage>,
    events: VecDeque<StreamConsumerEvent>,
    pending_transactions:
        BTreeMap<magnetar_proto::TxnId, Vec<magnetar_proto::TransactionAcknowledgementAuthority>>,
    transaction_registrations:
        BTreeMap<(magnetar_proto::TxnId, magnetar_proto::SegmentSource), TransactionRegistration>,
    transaction_outcomes: BTreeMap<magnetar_proto::TxnId, Arc<TransactionOutcomeCompletion>>,
    /// Transactions of `transaction_outcomes` whose propagation succeeded, oldest
    /// first. At most `MAX_SETTLED_TRANSACTION_OUTCOMES` records outlive their
    /// success.
    settled_transaction_outcomes: VecDeque<magnetar_proto::TxnId>,
    controller_registration: Option<ControllerRegistration>,
    terminal_error: Option<String>,
    reconnect_requested: bool,
    open_tasks: usize,
    close_state: AggregateCloseState,
    close_error: Option<String>,
    tasks: Vec<ScalableTaskHandle<P>>,
}

impl<P: Providers> AggregateState<P> {
    fn new(
        model: magnetar_proto::StreamConsumerModel,
        controller_registration: ControllerRegistration,
    ) -> Self {
        Self {
            model,
            receive: magnetar_proto::StreamReceiveState::default(),
            children: BTreeMap::new(),
            flow_reservations: BTreeMap::new(),
            dispatch_permit_debt: BTreeMap::new(),
            queue: VecDeque::new(),
            events: VecDeque::new(),
            pending_transactions: BTreeMap::new(),
            transaction_registrations: BTreeMap::new(),
            transaction_outcomes: BTreeMap::new(),
            settled_transaction_outcomes: VecDeque::new(),
            controller_registration: Some(controller_registration),
            terminal_error: None,
            reconnect_requested: false,
            open_tasks: 0,
            close_state: AggregateCloseState::Open,
            close_error: None,
            tasks: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct DispatchPermitDebt {
    session_epoch: u64,
    permits: u32,
}

struct AcknowledgementCancellation<'a, P: Providers> {
    inner: Weak<StreamConsumerInner<P>>,
    authority: &'a magnetar_proto::AcknowledgementAuthority,
    armed: bool,
}

/// The work a settled acknowledgement leaves behind, boxed so a dropped caller
/// can hand it to an owned task.
type SettledWork = Pin<Box<dyn Future<Output = Result<(), StreamConsumerError>> + Send>>;

/// Drives settled work inline with its caller, so the non-cancelled path behaves
/// as if the caller ran it directly. Dropping the caller before the work finishes
/// moves the unfinished future onto an owned, tracked task instead of cancelling
/// it: the model has already committed the settlement, so its follow-up actions
/// (`CloseChild`, `GrantFlow`, ...) must still run to completion. A failure the
/// vanished caller cannot receive requests a resynchronization.
struct ContinueOnDrop<P: Providers> {
    inner: Arc<StreamConsumerInner<P>>,
    work: Option<SettledWork>,
}

impl<P: Providers + Send + Sync + 'static> Future for ContinueOnDrop<P> {
    type Output = Result<(), StreamConsumerError>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let work = self
            .work
            .as_mut()
            .expect("settled work is polled until it completes");
        let result = std::task::ready!(work.as_mut().poll(context));
        self.work = None;
        Poll::Ready(result)
    }
}

impl<P: Providers + Send + Sync + 'static> Drop for ContinueOnDrop<P> {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            let inner = self.inner.clone();
            self.inner.spawn_action_work(async move {
                if let Err(error) = work.await {
                    inner.request_resync(error.to_string());
                }
            });
        }
    }
}

struct SeekCancellation<P: Providers> {
    inner: Weak<StreamConsumerInner<P>>,
    armed: bool,
}

impl<P: Providers + Send + Sync + 'static> SeekCancellation<P> {
    fn new(inner: &Arc<StreamConsumerInner<P>>) -> Self {
        Self {
            inner: Arc::downgrade(inner),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<P: Providers + Send + Sync + 'static> Drop for SeekCancellation<P> {
    fn drop(&mut self) {
        if self.armed
            && let Some(inner) = self.inner.upgrade()
        {
            inner.request_resync("aggregate seek was cancelled".to_owned());
        }
    }
}

impl<'a, P: Providers + Send + Sync + 'static> AcknowledgementCancellation<'a, P> {
    fn new(
        inner: &Arc<StreamConsumerInner<P>>,
        authority: &'a magnetar_proto::AcknowledgementAuthority,
    ) -> Self {
        Self {
            inner: Arc::downgrade(inner),
            authority,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<P: Providers + Send + Sync + 'static> Drop for AcknowledgementCancellation<'_, P> {
    fn drop(&mut self) {
        if self.armed
            && let Some(inner) = self.inner.upgrade()
        {
            let actions = inner
                .state
                .lock()
                .model
                .cancel_acknowledgement(self.authority);
            if let Ok(actions) = actions {
                inner.spawn_actions(actions);
            }
        }
    }
}

struct TransactionAcknowledgementCancellation<P: Providers> {
    inner: Weak<StreamConsumerInner<P>>,
    authority: Option<magnetar_proto::TransactionAcknowledgementAuthority>,
}

impl<P: Providers + Send + Sync + 'static> TransactionAcknowledgementCancellation<P> {
    fn new(
        inner: &Arc<StreamConsumerInner<P>>,
        authority: magnetar_proto::TransactionAcknowledgementAuthority,
    ) -> Self {
        Self {
            inner: Arc::downgrade(inner),
            authority: Some(authority),
        }
    }

    fn authority(
        &self,
    ) -> Result<&magnetar_proto::TransactionAcknowledgementAuthority, StreamConsumerError> {
        self.authority
            .as_ref()
            .ok_or_else(|| StreamConsumerError::Failed("transaction authority is disarmed".into()))
    }

    fn disarm(&mut self) {
        self.authority = None;
    }

    fn take(
        &mut self,
    ) -> Result<magnetar_proto::TransactionAcknowledgementAuthority, StreamConsumerError> {
        self.authority
            .take()
            .ok_or_else(|| StreamConsumerError::Failed("transaction authority is disarmed".into()))
    }
}

impl<P: Providers + Send + Sync + 'static> Drop for TransactionAcknowledgementCancellation<P> {
    fn drop(&mut self) {
        if let (Some(authority), Some(inner)) = (self.authority.as_ref(), self.inner.upgrade()) {
            let actions = inner
                .state
                .lock()
                .model
                .cancel_transactional_acknowledgement(authority);
            if let Ok(actions) = actions {
                inner.spawn_actions(actions);
            }
        }
    }
}

struct TransactionRegistrationCancellation<P: Providers> {
    inner: Weak<StreamConsumerInner<P>>,
    key: (magnetar_proto::TxnId, magnetar_proto::SegmentSource),
    armed: bool,
}

impl<P: Providers + Send + Sync + 'static> TransactionRegistrationCancellation<P> {
    fn new(
        inner: &Arc<StreamConsumerInner<P>>,
        key: (magnetar_proto::TxnId, magnetar_proto::SegmentSource),
    ) -> Self {
        Self {
            inner: Arc::downgrade(inner),
            key,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<P: Providers + Send + Sync + 'static> Drop for TransactionRegistrationCancellation<P> {
    fn drop(&mut self) {
        if self.armed
            && let Some(inner) = self.inner.upgrade()
        {
            let mut state = inner.state.lock();
            state.transaction_registrations.remove(&self.key);
            drop(state);
            inner.notify.notify_waiters();
        }
    }
}

struct StreamConsumerInner<P: Providers> {
    subscriber: SegmentSubscriber<P>,
    child_options: SegmentConsumerOptions,
    topic: String,
    subscription: String,
    state: Mutex<AggregateState<P>>,
    notify: Notify,
    #[cfg(test)]
    control_park_hook: Option<Arc<ControlParkHook>>,
    #[cfg(test)]
    transaction_outcome_park_hook: Option<Arc<TransactionOutcomeParkHook>>,
}

impl<P: Providers> std::fmt::Debug for StreamConsumerInner<P> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamConsumerInner")
            .field("topic", &self.topic)
            .field("subscription", &self.subscription)
            .field("consumer_name", &self.child_options.consumer_name)
            .finish_non_exhaustive()
    }
}

/// Provider-native aggregate over assigned ordinary child consumers.
pub struct StreamConsumer<P: Providers + Send + Sync + 'static> {
    inner: Arc<StreamConsumerInner<P>>,
}

impl<P: Providers + Send + Sync + 'static> std::fmt::Debug for StreamConsumer<P> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamConsumer")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<P: Providers + Send + Sync + 'static> StreamConsumer<P> {
    async fn open(
        subscriber: SegmentSubscriber<P>,
        options: StreamConsumerOptions,
    ) -> Result<Self, StreamConsumerError> {
        let (dag, controller) = subscriber
            .open_control_plane(
                &options.topic,
                &options.subscription,
                &options.consumer_name,
            )
            .await?;
        let topic = controller.registration_topic().to_owned();
        let consumer_id = controller.consumer_id();
        let incarnation = controller.incarnation();
        let assignment = controller.assignment().clone();
        let mut model = magnetar_proto::StreamConsumerModel::new(
            topic.clone(),
            magnetar_proto::ConsumerInstanceId(consumer_id),
            incarnation,
            options.ordering_mode,
            dag.snapshot().clone(),
            options.receiver_budget,
        )?;
        let actions = model.apply_control_plane(dag.snapshot().clone(), assignment.clone())?;
        let inner = Arc::new(StreamConsumerInner {
            subscriber,
            child_options: SegmentConsumerOptions {
                subscription: options.subscription.clone(),
                consumer_name: options.consumer_name.clone(),
                schema: options.schema,
                max_uncompressed_message_size: options.max_uncompressed_message_size,
            },
            topic,
            subscription: options.subscription,
            state: Mutex::new(AggregateState::new(
                model,
                ControllerRegistration::from_session(&controller),
            )),
            notify: Notify::new(),
            #[cfg(test)]
            control_park_hook: None,
            #[cfg(test)]
            transaction_outcome_park_hook: None,
        });
        inner.push_assignment_event(&assignment);
        inner.execute_actions(actions).await?;
        inner.spawn_control_task(dag, controller);
        Ok(Self { inner })
    }

    /// Await and atomically reserve one aggregate delivery.
    pub async fn receive(&self) -> Result<StreamConsumerMessage, StreamConsumerError> {
        let mut messages = self.inner.reserve_batch(1, usize::MAX).await?;
        messages.pop().ok_or(StreamConsumerError::Closed)
    }

    /// Restore cancelled schema/decode preparation to its original local order.
    pub fn restore_deliveries(
        &self,
        messages: Vec<StreamConsumerMessage>,
    ) -> Result<(), StreamConsumerError> {
        self.inner.restore_deliveries(messages)
    }

    /// Fence and resynchronize when a facade cancellation races authority
    /// invalidation and the original delivery can no longer be requeued.
    pub fn delivery_restoration_failed(&self, error: &StreamConsumerError) {
        self.inner
            .request_resync(format!("delivery restoration failed: {error}"));
    }

    /// Await the first message up to `max_wait`, then atomically reserve a
    /// count/byte-bounded batch.
    pub async fn receive_batch(
        &self,
        max_messages: usize,
        max_bytes: usize,
        max_wait: std::time::Duration,
    ) -> Result<Vec<StreamConsumerMessage>, StreamConsumerError> {
        if max_messages == 0 || max_bytes == 0 {
            return Ok(Vec::new());
        }
        let reserve = self.inner.reserve_batch(max_messages, max_bytes);
        let sleep = (self.inner.subscriber.sleep_provider)(max_wait);
        let mut reserve = std::pin::pin!(reserve);
        let mut sleep = std::pin::pin!(sleep);
        moonpool_core::select! {
            biased;
            result = &mut reserve => result,
            _ = &mut sleep => Ok(Vec::new()),
        }
    }

    /// Resolve one individual live delivery after broker confirmation.
    pub async fn acknowledge(
        &self,
        token: &magnetar_proto::DeliveryToken,
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_individual_acknowledgement(token)?;
        self.inner.execute_acknowledgement(transition).await
    }

    /// Cumulatively acknowledge every represented segment position.
    pub async fn acknowledge_cumulative(
        &self,
        token: &magnetar_proto::DeliveryToken,
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_cumulative_acknowledgement(token)?;
        self.inner.execute_acknowledgement(transition).await
    }

    /// Acknowledge a restored current position vector.
    pub async fn acknowledge_positions(
        &self,
        positions: &magnetar_proto::PositionVector,
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_position_acknowledgement(positions)?;
        self.inner.execute_acknowledgement(transition).await
    }

    /// Validate every token before issuing grouped child acknowledgements.
    pub async fn acknowledge_batch(
        &self,
        tokens: &[&magnetar_proto::DeliveryToken],
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_batch_acknowledgement(tokens)?;
        self.inner.execute_acknowledgement(transition).await
    }

    /// Fire-and-forget negative acknowledgement after model validation.
    pub fn negative_acknowledge(
        &self,
        token: &magnetar_proto::DeliveryToken,
    ) -> Result<(), StreamConsumerError> {
        let source = token.stream_message_id().source().clone();
        let message_id = token
            .stream_message_id()
            .ordinary_message_id_data()
            .map_err(magnetar_proto::StreamConsumerModelError::from)?;
        let (consumer, actions) = {
            let mut state = self.inner.state.lock();
            let generation = state
                .model
                .child_generation(&source)
                .ok_or(magnetar_proto::StreamConsumerModelError::StaleDeliveryToken)?;
            let consumer = state
                .children
                .get(&source.segment_id())
                .filter(|child| child.source == source && child.generation == generation)
                .map(|child| child.consumer.clone())
                .ok_or(magnetar_proto::StreamConsumerModelError::StaleDeliveryToken)?;
            let actions = state.model.resolve_delivery(token)?;
            (consumer, actions)
        };
        consumer.negative_ack_message_id_data(message_id);
        self.inner.spawn_actions(actions);
        Ok(())
    }

    /// Admit one individual transactional acknowledgement.
    pub async fn acknowledge_in_transaction(
        &self,
        token: &magnetar_proto::DeliveryToken,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_individual_transactional_acknowledgement(token)?;
        self.inner
            .execute_transactional_acknowledgement(transition, txn_id)
            .await
    }

    /// Admit a cumulative transactional position acknowledgement.
    pub async fn acknowledge_cumulative_in_transaction(
        &self,
        token: &magnetar_proto::DeliveryToken,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_cumulative_transactional_acknowledgement(token)?;
        self.inner
            .execute_transactional_acknowledgement(transition, txn_id)
            .await
    }

    /// Admit a restored transactional position acknowledgement.
    pub async fn acknowledge_positions_in_transaction(
        &self,
        positions: &magnetar_proto::PositionVector,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), StreamConsumerError> {
        let transition = self
            .inner
            .state
            .lock()
            .model
            .admit_position_transactional_acknowledgement(positions)?;
        self.inner
            .execute_transactional_acknowledgement(transition, txn_id)
            .await
    }

    /// Propagate a coordinator outcome to every retained authority.
    pub async fn transaction_outcome(
        &self,
        txn_id: magnetar_proto::TxnId,
        outcome: magnetar_proto::TransactionAcknowledgementOutcome,
    ) -> Result<(), StreamConsumerError> {
        self.inner.transaction_outcome(txn_id, outcome).await
    }

    /// Current delivered-position snapshot.
    #[must_use]
    pub fn delivered_position(&self) -> magnetar_proto::PositionVector {
        self.inner.state.lock().model.delivered_position().clone()
    }

    /// Current aggregate status.
    #[must_use]
    pub fn status(&self) -> magnetar_proto::StreamConsumerStatusSnapshot {
        self.inner.state.lock().model.status()
    }

    /// Resolve schema metadata through the exact child route.
    pub async fn get_schema(
        &self,
        source: &magnetar_proto::SegmentSource,
        version: Option<bytes::Bytes>,
    ) -> Result<magnetar_proto::pb::Schema, StreamConsumerError> {
        let consumer = self.inner.child_consumer(source, None)?;
        Ok(consumer.get_schema(version).await?)
    }

    /// Apply an all-current-leaves aggregate seek.
    pub async fn seek_positions(
        &self,
        positions: &magnetar_proto::PositionVector,
    ) -> Result<(), StreamConsumerError> {
        let actions = {
            let mut state = self.inner.state.lock();
            let actions = state.model.begin_seek(positions)?;
            for action in &actions {
                if let magnetar_proto::StreamConsumerAction::SeekChild {
                    source,
                    child_generation,
                    ..
                } = action
                {
                    let key = (source.segment_id(), *child_generation);
                    state.flow_reservations.remove(&key);
                    state.dispatch_permit_debt.remove(&key);
                }
            }
            actions
        };
        let mut cancellation = SeekCancellation::new(&self.inner);
        let result = self.inner.execute_actions(actions).await;
        cancellation.disarm();
        if let Err(error) = &result {
            self.inner.request_resync(error.to_string());
        }
        result
    }

    /// Await one owned aggregate event.
    pub async fn next_event(&self) -> Result<Option<StreamConsumerEvent>, StreamConsumerError> {
        self.inner.next_event().await
    }

    /// Globally close and join every owned task. Cleanup survives cancellation
    /// of this caller and remains shared with concurrent close calls.
    pub async fn close(&self) -> Result<(), StreamConsumerError> {
        self.inner.close().await
    }

    /// Synchronous final-guard fencing.
    pub fn close_best_effort(&self) {
        self.inner.close_best_effort();
    }
}

impl<P: Providers + Send + Sync + 'static> Drop for StreamConsumer<P> {
    fn drop(&mut self) {
        self.inner.close_best_effort();
    }
}

impl<P: Providers + Send + Sync + 'static> StreamConsumerInner<P> {
    fn track_task(state: &mut AggregateState<P>, handle: ScalableTaskHandle<P>) {
        state.tasks.retain(|task| !task.is_finished());
        if !handle.is_finished() {
            state.tasks.push(handle);
        }
    }

    fn reap_completed_tasks(&self) {
        self.state.lock().tasks.retain(|task| !task.is_finished());
    }

    fn push_event(&self, event: StreamConsumerEvent) {
        let mut state = self.state.lock();
        let excess = state
            .events
            .len()
            .saturating_add(1)
            .saturating_sub(MAX_AGGREGATE_EVENTS);
        state.events.drain(..excess);
        state.events.push_back(event);
        drop(state);
        self.notify.notify_waiters();
    }

    fn push_assignment_event(&self, assignment: &magnetar_proto::ConsumerAssignment) {
        self.push_event(StreamConsumerEvent::AssignmentApplied {
            layout_epoch: assignment.layout_epoch(),
            sources: assignment
                .segments()
                .iter()
                .map(magnetar_proto::AssignedSegment::source)
                .collect(),
        });
    }

    fn push_phase_event(&self, source: &magnetar_proto::SegmentSource) {
        let phase = self
            .state
            .lock()
            .model
            .segment_phase(source.segment_id())
            .cloned();
        let phases = phase.into_iter();
        for phase in phases {
            if let magnetar_proto::SegmentPhase::OpenBlocked(
                magnetar_proto::FlowBlock::OrderingUnprovable(ancestors),
            ) = &phase
            {
                self.push_event(StreamConsumerEvent::OrderingUnprovable {
                    segment_id: source.segment_id(),
                    ancestors: ancestors.clone(),
                });
            }
            self.push_event(StreamConsumerEvent::SegmentPhaseChanged {
                source: source.clone(),
                phase,
            });
        }
    }

    fn child_consumer(
        &self,
        source: &magnetar_proto::SegmentSource,
        generation: Option<magnetar_proto::ChildGeneration>,
    ) -> Result<crate::Consumer<P>, StreamConsumerError> {
        let unavailable = magnetar_proto::StreamConsumerModelError::PositionSourceUnavailable {
            segment_source: source.clone(),
        };
        self.state
            .lock()
            .children
            .get(&source.segment_id())
            .filter(|child| {
                child.source == *source && generation.is_none_or(|value| value == child.generation)
            })
            .map(|child| child.consumer.clone())
            .ok_or(StreamConsumerError::Model(unavailable))
    }

    fn child_open_is_current(
        &self,
        source: &magnetar_proto::SegmentSource,
        controller_incarnation: magnetar_proto::ControllerIncarnation,
        child_generation: magnetar_proto::ChildGeneration,
    ) -> bool {
        let state = self.state.lock();
        Self::child_open_is_current_state(&state, source, controller_incarnation, child_generation)
    }

    fn child_open_is_current_state(
        state: &AggregateState<P>,
        source: &magnetar_proto::SegmentSource,
        controller_incarnation: magnetar_proto::ControllerIncarnation,
        child_generation: magnetar_proto::ChildGeneration,
    ) -> bool {
        !state.close_state.is_closing()
            && state.model.controller_incarnation() == controller_incarnation
            && state.model.accepts_child_result(source, child_generation)
            && state.model.segment_phase(source.segment_id())
                == Some(&magnetar_proto::SegmentPhase::Opening)
    }

    fn spawn_control_task(self: &Arc<Self>, dag: DagSession, controller: ControllerSession) {
        let mut state = self.state.lock();
        // Called only while opening, before the public handle can close the aggregate.
        let inner = self.clone();
        let completion_inner = Arc::downgrade(self);
        let handle = self.subscriber.spawn_task_with_completion(
            "scalable-control",
            async move {
                inner.control_loop(dag, controller).await;
            },
            move || {
                if let Some(inner) = completion_inner.upgrade() {
                    inner.notify.notify_waiters();
                }
            },
        );
        Self::track_task(&mut state, handle);
    }

    fn spawn_open_task(
        self: &Arc<Self>,
        source: magnetar_proto::SegmentSource,
        controller_incarnation: magnetar_proto::ControllerIncarnation,
        child_generation: magnetar_proto::ChildGeneration,
    ) {
        let mut state = self.state.lock();
        if !state.close_state.is_closing()
            && state.model.controller_incarnation() == controller_incarnation
            && state.model.accepts_child_result(&source, child_generation)
        {
            let inner = self.clone();
            let completion_inner = Arc::downgrade(self);
            let handle = self.subscriber.spawn_task_with_completion(
                "scalable-open",
                async move {
                    if let Err(error) = inner
                        .open_child(source, controller_incarnation, child_generation)
                        .await
                    {
                        inner.handle_background_error(error.to_string());
                    }
                },
                move || {
                    if let Some(inner) = completion_inner.upgrade() {
                        let mut state = inner.state.lock();
                        state.open_tasks = state.open_tasks.saturating_sub(1);
                        drop(state);
                        inner.notify.notify_waiters();
                    }
                },
            );
            state.open_tasks = state.open_tasks.saturating_add(1);
            Self::track_task(&mut state, handle);
        }
    }

    fn spawn_child_task(
        self: &Arc<Self>,
        source: magnetar_proto::SegmentSource,
        generation: magnetar_proto::ChildGeneration,
        consumer: crate::Consumer<P>,
    ) {
        let mut state = self.state.lock();
        if !state.close_state.is_closing() {
            let inner = self.clone();
            let completion_inner = Arc::downgrade(self);
            let handle = self.subscriber.spawn_task_with_completion(
                "scalable-child",
                async move {
                    inner.child_loop(source, generation, consumer).await;
                },
                move || {
                    if let Some(inner) = completion_inner.upgrade() {
                        inner.notify.notify_waiters();
                    }
                },
            );
            Self::track_task(&mut state, handle);
        }
    }

    fn spawn_actions(self: &Arc<Self>, actions: Vec<magnetar_proto::StreamConsumerAction>) {
        if actions.is_empty() {
            return;
        }
        let inner = self.clone();
        self.spawn_action_work(async move {
            inner.execute_actions_or_resync(actions).await;
        });
    }

    /// Run `work` on a tracked task that the aggregate's close joins; a close
    /// already in progress closes every child itself, so nothing is spawned.
    fn spawn_action_work<F>(self: &Arc<Self>, work: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut state = self.state.lock();
        if !state.close_state.is_closing() {
            let completion_inner = Arc::downgrade(self);
            let handle =
                self.subscriber
                    .spawn_task_with_completion("scalable-actions", work, move || {
                        if let Some(inner) = completion_inner.upgrade() {
                            inner.notify.notify_waiters();
                        }
                    });
            Self::track_task(&mut state, handle);
        }
    }

    /// Execute what a committed settlement left to do: offer the acknowledged
    /// `components` for completion, then run `actions`. The caller's future drives
    /// it inline; if that future is dropped first, the rest finishes on an owned
    /// task instead of being lost.
    async fn execute_settled(
        self: &Arc<Self>,
        components: Vec<magnetar_proto::AcknowledgementComponent>,
        actions: Vec<magnetar_proto::StreamConsumerAction>,
    ) -> Result<(), StreamConsumerError> {
        let inner = self.clone();
        ContinueOnDrop {
            inner: self.clone(),
            work: Some(Box::pin(async move {
                inner.try_complete_components(&components).await;
                inner.execute_actions(actions).await
            })),
        }
        .await
    }

    async fn execute_actions_or_resync(
        self: &Arc<Self>,
        actions: Vec<magnetar_proto::StreamConsumerAction>,
    ) {
        if let Err(error) = self.execute_actions(actions).await {
            self.request_resync(error.to_string());
        }
    }

    fn handle_background_error(self: &Arc<Self>, error: String) {
        let closing = {
            let mut state = self.state.lock();
            let closing = state.close_state.is_closing();
            state.close_error = state
                .close_error
                .take()
                .or(closing.then_some(error.clone()));
            closing
        };
        self.notify.notify_waiters();
        if !closing {
            self.request_resync(error);
        }
    }

    fn fail_closed(&self, reason: String) {
        let should_fence = {
            let mut state = self.state.lock();
            let should_fence = !state.close_state.is_closing();
            state.close_error = state
                .close_error
                .take()
                .or((!should_fence).then_some(reason.clone()));
            if should_fence {
                state.terminal_error = Some(reason.clone());
            }
            should_fence
        };
        if should_fence {
            self.push_event(StreamConsumerEvent::ResyncRequired { reason });
            self.close_best_effort();
        }
        self.notify.notify_waiters();
    }

    async fn open_child(
        self: &Arc<Self>,
        source: magnetar_proto::SegmentSource,
        controller_incarnation: magnetar_proto::ControllerIncarnation,
        child_generation: magnetar_proto::ChildGeneration,
    ) -> Result<(), StreamConsumerError> {
        let descriptor = self
            .state
            .lock()
            .model
            .dag()
            .segment(source.segment_id())
            .expect("model-generated child source exists in its DAG")
            .clone();
        let bucket_ranges = self
            .state
            .lock()
            .model
            .assignment()
            .and_then(|assignment| {
                assignment
                    .segments()
                    .iter()
                    .find(|segment| segment.source() == source)
            })
            .map_or_else(Vec::new, |segment| segment.bucket_ranges().to_vec());
        loop {
            if !self.child_open_is_current(&source, controller_incarnation, child_generation) {
                return self
                    .finish_cancelled_open(source, child_generation, None)
                    .await;
            }
            match self
                .subscriber
                .open_segment_consumer(&source, &descriptor, &self.child_options, &bucket_ranges)
                .await
            {
                Ok(consumer) => {
                    let actions = {
                        let mut state = self.state.lock();
                        if Self::child_open_is_current_state(
                            &state,
                            &source,
                            controller_incarnation,
                            child_generation,
                        ) {
                            let actions = state
                                .model
                                .child_opened(source.segment_id(), child_generation)?;
                            state.children.insert(
                                source.segment_id(),
                                ChildRuntime {
                                    source: source.clone(),
                                    generation: child_generation,
                                    consumer: consumer.clone(),
                                },
                            );
                            Some(actions)
                        } else {
                            None
                        }
                    };
                    let Some(actions) = actions else {
                        return self
                            .finish_cancelled_open(source, child_generation, Some(consumer))
                            .await;
                    };
                    self.spawn_child_task(source.clone(), child_generation, consumer);
                    self.push_phase_event(&source);
                    return self.execute_actions(actions).await;
                }
                Err(ClientError::Broker { code, .. })
                    if code == magnetar_proto::pb::ServerError::ConsumerBusy as i32 =>
                {
                    let current = {
                        let mut state = self.state.lock();
                        if Self::child_open_is_current_state(
                            &state,
                            &source,
                            controller_incarnation,
                            child_generation,
                        ) {
                            state
                                .model
                                .child_open_busy(source.segment_id(), child_generation)?;
                            true
                        } else {
                            false
                        }
                    };
                    if !current {
                        return self
                            .finish_cancelled_open(source, child_generation, None)
                            .await;
                    }
                    self.subscriber
                        .sleep(std::time::Duration::from_millis(100))
                        .await?;
                }
                Err(error) => {
                    if self.child_open_is_current(&source, controller_incarnation, child_generation)
                    {
                        return Err(error.into());
                    }
                    return self
                        .finish_cancelled_open(source, child_generation, None)
                        .await;
                }
            }
        }
    }

    async fn finish_cancelled_open(
        self: &Arc<Self>,
        source: magnetar_proto::SegmentSource,
        child_generation: magnetar_proto::ChildGeneration,
        consumer: Option<crate::Consumer<P>>,
    ) -> Result<(), StreamConsumerError> {
        let mut close_error = None;
        if let Some(consumer) = consumer {
            let retry = consumer.clone();
            if let Err(error) = consumer.close().await {
                retry.force_close_best_effort();
                close_error = Some(StreamConsumerError::Client(error));
            }
        }
        let closed = {
            let mut state = self.state.lock();
            if state.model.accepts_child_result(&source, child_generation) {
                state
                    .model
                    .child_closed(source.segment_id(), child_generation)
            } else {
                Ok(Vec::new())
            }
        };
        let result = self.execute_actions(closed?).await;
        match close_error {
            Some(error) if result.is_ok() => Err(error),
            _ => result,
        }
    }

    async fn execute_actions(
        self: &Arc<Self>,
        actions: Vec<magnetar_proto::StreamConsumerAction>,
    ) -> Result<(), StreamConsumerError> {
        let mut staged_seeks = BTreeMap::new();
        for action in &actions {
            if let magnetar_proto::StreamConsumerAction::SeekChild {
                source,
                child_generation,
                stream_message_id,
                ..
            } = action
            {
                let staged = (|| {
                    let consumer = self.child_consumer(source, Some(*child_generation))?;
                    let message_id = stream_message_id
                        .ordinary_message_id_data()
                        .map_err(magnetar_proto::StreamConsumerModelError::from)?;
                    let seek = consumer.stage_seek_to_message_id_data(message_id);
                    Ok::<_, StreamConsumerError>((consumer, seek))
                })();
                staged_seeks.insert((source.segment_id(), *child_generation), staged);
            }
        }
        let mut actions: VecDeque<_> = actions.into();
        let mut execution_error = None;
        while let Some(action) = actions.pop_front() {
            match action {
                magnetar_proto::StreamConsumerAction::OpenChild {
                    source,
                    controller_incarnation,
                    child_generation,
                    ..
                } => {
                    self.spawn_open_task(source, controller_incarnation, child_generation);
                }
                magnetar_proto::StreamConsumerAction::CancelOpen {
                    source,
                    child_generation,
                    ..
                } => {
                    if let Ok(next) = self
                        .state
                        .lock()
                        .model
                        .child_closed(source.segment_id(), child_generation)
                    {
                        actions.extend(next);
                    }
                }
                magnetar_proto::StreamConsumerAction::StopFlow { source, .. } => {
                    self.push_phase_event(&source);
                }
                magnetar_proto::StreamConsumerAction::GrantFlow {
                    source,
                    child_generation,
                    reservation,
                    ..
                } => {
                    {
                        let mut state = self.state.lock();
                        let key = (source.segment_id(), child_generation);
                        let accepts_flow = !matches!(
                            state.model.segment_phase(source.segment_id()),
                            Some(
                                magnetar_proto::SegmentPhase::Closing
                                    | magnetar_proto::SegmentPhase::Failed
                            )
                        );
                        let consumer = state
                            .children
                            .get(&source.segment_id())
                            .filter(|child| accepts_flow && child.generation == child_generation)
                            .map(|child| child.consumer.clone());
                        if let Some(consumer) = consumer {
                            state.flow_reservations.insert(key, reservation);
                            let debt = state
                                .dispatch_permit_debt
                                .remove(&key)
                                .map(|debt| (debt.session_epoch, debt.permits));
                            consumer.flow_for_aggregate_with_debt(1, debt);
                        }
                    }
                    self.push_phase_event(&source);
                }
                magnetar_proto::StreamConsumerAction::CloseChild {
                    source,
                    child_generation,
                    ..
                } => {
                    let child = {
                        let mut state = self.state.lock();
                        state
                            .flow_reservations
                            .remove(&(source.segment_id(), child_generation));
                        state
                            .dispatch_permit_debt
                            .remove(&(source.segment_id(), child_generation));
                        state
                            .receive
                            .remove_child(source.segment_id(), child_generation);
                        state
                            .children
                            .get(&source.segment_id())
                            .filter(|child| child.generation == child_generation)
                            .cloned()
                    };
                    if let Some(child) = child {
                        let retry = child.consumer.clone();
                        if let Err(error) = child.consumer.close().await {
                            retry.force_close_best_effort();
                            execution_error = Some(StreamConsumerError::Client(error));
                        }
                    }
                    let closed = {
                        let mut state = self.state.lock();
                        if state
                            .children
                            .get(&source.segment_id())
                            .is_some_and(|child| child.generation == child_generation)
                        {
                            state.children.remove(&source.segment_id());
                        }
                        state
                            .model
                            .child_closed(source.segment_id(), child_generation)
                    };
                    if let Ok(next) = closed {
                        actions.extend(next);
                    }
                }
                magnetar_proto::StreamConsumerAction::SeekChild {
                    source,
                    child_generation,
                    ..
                } => {
                    let staged = staged_seeks
                        .remove(&(source.segment_id(), child_generation))
                        .expect("every model-generated seek was staged before execution");
                    let result = match staged {
                        Ok((consumer, seek)) => consumer
                            .complete_staged_seek(seek)
                            .await
                            .map_err(StreamConsumerError::from),
                        Err(error) => Err(error),
                    };
                    match result {
                        Ok(()) => {
                            let completed = self
                                .state
                                .lock()
                                .model
                                .seek_completed(source.segment_id(), child_generation);
                            match completed {
                                Ok(next) => actions.extend(next),
                                Err(error) => {
                                    let next = self.seek_failed_actions()?;
                                    self.spawn_actions(next);
                                    actions.clear();
                                    execution_error = Some(error.into());
                                }
                            }
                        }
                        Err(error) => {
                            let next = self.seek_failed_actions()?;
                            self.spawn_actions(next);
                            actions.clear();
                            execution_error = Some(error);
                        }
                    }
                }
            }
        }
        match execution_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn child_loop(
        self: Arc<Self>,
        source: magnetar_proto::SegmentSource,
        generation: magnetar_proto::ChildGeneration,
        consumer: crate::Consumer<P>,
    ) {
        loop {
            let shutdown = self.notify.notified();
            tokio::pin!(shutdown);
            shutdown.as_mut().enable();
            let should_stop = {
                let state = self.state.lock();
                state.close_state.is_closing() || state.reconnect_requested
            };
            if should_stop {
                return;
            }
            let receive = consumer.receive_deferred_until_end();
            let mut receive = std::pin::pin!(receive);
            let result = moonpool_core::select! {
                biased;
                () = &mut shutdown => continue,
                result = &mut receive => result,
            };
            let current = {
                let state = self.state.lock();
                !state.close_state.is_closing()
                    && !state.reconnect_requested
                    && state
                        .children
                        .get(&source.segment_id())
                        .is_some_and(|child| {
                            child.source == source && child.generation == generation
                        })
                    && !matches!(
                        state.model.segment_phase(source.segment_id()),
                        Some(
                            magnetar_proto::SegmentPhase::Closing
                                | magnetar_proto::SegmentPhase::Failed
                        )
                    )
            };
            if !current {
                return;
            }
            match result {
                Ok(Some((session_epoch, message))) => {
                    if let Err(error) = self
                        .message_arrived(
                            source.clone(),
                            generation,
                            session_epoch,
                            &consumer,
                            message,
                        )
                        .await
                    {
                        self.request_resync(error.to_string());
                        return;
                    }
                }
                Ok(None) => {
                    let actions = {
                        let mut state = self.state.lock();
                        let state = &mut *state;
                        // The end of the topic leaves nothing more to arrive, so the
                        // chunk chains the child still holds open are abandoned
                        // with their budget instead of pinning the segment.
                        state
                            .receive
                            .observe_terminal(&mut state.model, source.segment_id(), generation)
                            .unwrap_or_default()
                    };
                    if let Err(error) = self.execute_actions(actions).await {
                        self.request_resync(error.to_string());
                    }
                    self.try_complete(source.segment_id(), generation).await;
                    return;
                }
                Err(error) => {
                    self.request_resync(error.to_string());
                    return;
                }
            }
        }
    }

    async fn message_arrived(
        self: &Arc<Self>,
        source: magnetar_proto::SegmentSource,
        generation: magnetar_proto::ChildGeneration,
        session_epoch: u64,
        consumer: &crate::Consumer<P>,
        message: magnetar_proto::DeferredIncomingMessage,
    ) -> Result<(), StreamConsumerError> {
        let accepted = {
            let mut state = self.state.lock();
            let reservation = state
                .flow_reservations
                .remove(&(source.segment_id(), generation))
                .ok_or_else(|| {
                    StreamConsumerError::Failed(
                        "segment delivered without an aggregate FLOW reservation".to_owned(),
                    )
                })?;
            let state = &mut *state;
            state.receive.accept_entry(
                &mut state.model,
                source.segment_id(),
                generation,
                reservation,
                message,
            )
        };
        let acceptance = match accepted {
            Ok(acceptance) => acceptance,
            // Only a chunk chain reserves budget while an entry is accepted. A
            // chain that cannot fit the budget even alone cannot be assembled
            // after a resynchronization either: the broker replays the same
            // unacknowledged first chunk against the same budget. Fail the
            // consumer with the budget error instead of looping on resyncs; the
            // caller's `request_resync` then finds the aggregate closing.
            Err(
                error @ magnetar_proto::StreamConsumerModelError::Budget(
                    magnetar_proto::BudgetError::MessageTooLargeForBudget { .. },
                ),
            ) => {
                self.fail_closed(error.to_string());
                return Err(error.into());
            }
            Err(error) => return Err(error.into()),
        };
        let mut complete = match acceptance {
            magnetar_proto::StreamEntryAcceptance::Buffered { actions } => {
                self.execute_actions(actions).await?;
                return Ok(());
            }
            magnetar_proto::StreamEntryAcceptance::Complete(complete) => complete,
        };

        let message = complete.message_mut();
        validate_decompression_ceiling(message, self.child_options.max_uncompressed_message_size)?;
        let transform_bytes = complete.transform_reservation_bytes()?;
        let mut work = Vec::new();
        if transform_bytes > 0 {
            work.push(self.state.lock().model.reserve_decompression(
                source.segment_id(),
                generation,
                transform_bytes,
            )?);
        }

        // Scalable children are opened with the default `Fail` crypto policy.
        match consumer.post_process_deferred(complete.message_mut()) {
            crate::consumer::PostProcessOutcome::Fail(error) => return Err(error.into()),
            crate::consumer::PostProcessOutcome::Discard => {
                return Err(StreamConsumerError::Failed(DISCARD_POLICY_ERROR.to_owned()));
            }
            crate::consumer::PostProcessOutcome::Deliver => {}
        }

        let actions = {
            let mut state = self.state.lock();
            let state = &mut *state;
            let transition = state.receive.finalize_entry(
                &mut state.model,
                source.segment_id(),
                generation,
                complete,
                &work,
            )?;
            for queued in transition.messages {
                state.queue.push_back(QueuedMessage {
                    source: source.clone(),
                    generation,
                    message: queued.message,
                    delivery: QueuedDelivery::Fresh {
                        reservation: queued.reservation,
                        message_id_data: queued.message_id_data,
                    },
                });
            }
            if transition.permit_debt > 0 {
                state.dispatch_permit_debt.insert(
                    (source.segment_id(), generation),
                    DispatchPermitDebt {
                        session_epoch,
                        permits: transition.permit_debt,
                    },
                );
            }
            transition.actions
        };
        self.notify.notify_waiters();
        self.execute_actions(actions).await?;
        Ok(())
    }

    async fn reserve_batch(
        &self,
        max_messages: usize,
        max_bytes: usize,
    ) -> Result<Vec<StreamConsumerMessage>, StreamConsumerError> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let result = {
                let mut state = self.state.lock();
                if !state.queue.is_empty() {
                    let mut count = 0usize;
                    let mut bytes = 0usize;
                    for queued in &state.queue {
                        if count == max_messages {
                            break;
                        }
                        let next = bytes.saturating_add(queued.message.payload.len());
                        if count > 0 && next > max_bytes {
                            break;
                        }
                        count += 1;
                        bytes = next;
                    }
                    let mut staged = state.model.clone();
                    let mut fresh_tokens = VecDeque::new();
                    for queued in state.queue.iter().take(count) {
                        if let QueuedDelivery::Fresh {
                            reservation,
                            message_id_data,
                        } = &queued.delivery
                        {
                            let stream_message_id =
                                magnetar_proto::StreamMessageId::from_message_id_data(
                                    queued.source.clone(),
                                    message_id_data,
                                )
                                .map_err(magnetar_proto::StreamConsumerModelError::from)?;
                            fresh_tokens.push_back(staged.issue_delivery(
                                queued.source.segment_id(),
                                queued.generation,
                                stream_message_id,
                                *reservation,
                            )?);
                        }
                    }
                    state.model = staged;
                    let messages = state
                        .queue
                        .drain(..count)
                        .map(|queued| {
                            let token = match queued.delivery {
                                QueuedDelivery::Fresh { .. } => fresh_tokens
                                    .pop_front()
                                    .expect("every fresh queue entry issued one token"),
                                QueuedDelivery::Restored { token } => token,
                            };
                            StreamConsumerMessage {
                                message: queued.message,
                                token,
                            }
                        })
                        .collect();
                    Some(Ok(messages))
                } else if let Some(error) = &state.terminal_error {
                    Some(Err(StreamConsumerError::Failed(error.clone())))
                } else if state.close_state.is_closing() {
                    Some(Err(StreamConsumerError::Closed))
                } else {
                    None
                }
            };
            if let Some(result) = result {
                return result;
            }
            notified.await;
        }
    }

    fn restore_deliveries(
        &self,
        messages: Vec<StreamConsumerMessage>,
    ) -> Result<(), StreamConsumerError> {
        let mut state = self.state.lock();
        if state.close_state.is_closing() {
            return Err(StreamConsumerError::Closed);
        }
        let mut restored = Vec::with_capacity(messages.len());
        for message in messages {
            let source = message.token.stream_message_id().source().clone();
            let generation = state.model.validate_delivery_restoration(&message.token)?;
            let sequence = message.token.dequeue_sequence();
            restored.push((
                sequence,
                QueuedMessage {
                    source,
                    generation,
                    message: message.message,
                    delivery: QueuedDelivery::Restored {
                        token: message.token,
                    },
                },
            ));
        }
        restored.sort_by_key(|(sequence, _)| *sequence);
        for (sequence, queued) in restored {
            let index = state
                .queue
                .iter()
                .position(|existing| match &existing.delivery {
                    QueuedDelivery::Fresh { .. } => true,
                    QueuedDelivery::Restored { token } => token.dequeue_sequence() > sequence,
                })
                .unwrap_or(state.queue.len());
            state.queue.insert(index, queued);
        }
        drop(state);
        self.notify.notify_waiters();
        Ok(())
    }

    async fn execute_acknowledgement(
        self: &Arc<Self>,
        transition: magnetar_proto::AcknowledgementTransition,
    ) -> Result<(), StreamConsumerError> {
        let mut cancellation = AcknowledgementCancellation::new(self, &transition.authority);
        let mut confirmed_sources = BTreeSet::new();
        let mut confirmed = Vec::new();
        let mut failed = Vec::new();
        for component in &transition.components {
            let positions = component_positions(component)?;
            let message_id_data = component
                .message_id_data()
                .map_err(magnetar_proto::StreamConsumerModelError::from)?;
            let result =
                match self.child_consumer(component.source(), Some(component.child_generation())) {
                    Ok(consumer) => {
                        let ack_type = if component.cumulative() {
                            magnetar_proto::pb::command_ack::AckType::Cumulative
                        } else {
                            magnetar_proto::pb::command_ack::AckType::Individual
                        };
                        consumer
                            .ack_stream_component(
                                component.message_ids().to_vec(),
                                message_id_data,
                                ack_type,
                                None,
                            )
                            .await
                    }
                    Err(error) => {
                        failed.extend(
                            positions
                                .into_iter()
                                .map(|position| StreamAckFailure::from_error(position, &error)),
                        );
                        continue;
                    }
                };
            match result {
                Ok(()) => {
                    confirmed_sources.insert(component.source().clone());
                    confirmed.extend(positions);
                }
                Err(error) => {
                    failed.extend(
                        positions
                            .into_iter()
                            .map(|position| StreamAckFailure::from_error(position, &error)),
                    );
                }
            }
        }
        let actions = self
            .state
            .lock()
            .model
            .settle_acknowledgement(&transition.authority, &confirmed_sources)?;
        cancellation.disarm();
        self.execute_settled(transition.components, actions).await?;
        if failed.is_empty() {
            Ok(())
        } else {
            Err(StreamConsumerError::PartialAcknowledgement { confirmed, failed })
        }
    }

    async fn execute_transactional_acknowledgement(
        self: &Arc<Self>,
        transition: magnetar_proto::TransactionAcknowledgementTransition,
        txn_id: magnetar_proto::TxnId,
    ) -> Result<(), StreamConsumerError> {
        let magnetar_proto::TransactionAcknowledgementTransition {
            authority,
            components,
        } = transition;
        let mut cancellation = TransactionAcknowledgementCancellation::new(self, authority);
        for component in &components {
            if let Err(error) = self
                .ensure_transaction_registration(txn_id, component.source().clone())
                .await
            {
                let actions = {
                    let mut state = self.state.lock();
                    if state.close_state.is_closing() {
                        Vec::new()
                    } else {
                        state
                            .model
                            .cancel_transactional_acknowledgement(cancellation.authority()?)?
                    }
                };
                cancellation.disarm();
                self.execute_settled(Vec::new(), actions).await?;
                return Err(error);
            }
            let consumer =
                self.child_consumer(component.source(), Some(component.child_generation()))?;
            let message_id_data = component
                .message_id_data()
                .map_err(magnetar_proto::StreamConsumerModelError::from)?;
            let ack_type = if component.cumulative() {
                magnetar_proto::pb::command_ack::AckType::Cumulative
            } else {
                magnetar_proto::pb::command_ack::AckType::Individual
            };
            let result = consumer
                .ack_stream_component(
                    component.message_ids().to_vec(),
                    message_id_data,
                    ack_type,
                    Some(txn_id),
                )
                .await;
            if let Err(error) = result {
                let actions = {
                    let mut state = self.state.lock();
                    if state.close_state.is_closing() {
                        Vec::new()
                    } else {
                        state
                            .model
                            .cancel_transactional_acknowledgement(cancellation.authority()?)?
                    }
                };
                cancellation.disarm();
                self.execute_settled(Vec::new(), actions).await?;
                return Err(error.into());
            }
        }
        let actions = {
            let mut state = self.state.lock();
            if state.close_state.is_closing() {
                cancellation.disarm();
                Some(Vec::new())
            } else {
                state
                    .pending_transactions
                    .entry(txn_id)
                    .or_default()
                    .push(cancellation.take()?);
                None
            }
        };
        if let Some(actions) = actions {
            self.execute_actions(actions).await?;
            return Err(StreamConsumerError::Closed);
        }
        Ok(())
    }

    async fn ensure_transaction_registration(
        self: &Arc<Self>,
        txn_id: magnetar_proto::TxnId,
        source: magnetar_proto::SegmentSource,
    ) -> Result<(), StreamConsumerError> {
        let key = (txn_id, source.clone());
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let leader = {
                let mut state = self.state.lock();
                if state.close_state.is_closing() {
                    return Err(StreamConsumerError::Closed);
                }
                match state.transaction_registrations.get(&key) {
                    Some(TransactionRegistration::Registered) => return Ok(()),
                    Some(TransactionRegistration::Failed(error)) => {
                        return Err(StreamConsumerError::Failed(error.clone()));
                    }
                    Some(TransactionRegistration::Pending) => false,
                    None => {
                        state
                            .transaction_registrations
                            .insert(key.clone(), TransactionRegistration::Pending);
                        true
                    }
                }
            };
            if !leader {
                notified.await;
                continue;
            }
            let mut cancellation = TransactionRegistrationCancellation::new(self, key.clone());
            let result = self
                .subscriber
                .add_subscription_to_txn(
                    txn_id,
                    source.topic().to_owned(),
                    self.subscription.clone(),
                )
                .await;
            let mut state = self.state.lock();
            if state.close_state.is_closing() {
                state.transaction_registrations.remove(&key);
                cancellation.disarm();
                drop(state);
                self.notify.notify_waiters();
                return Err(StreamConsumerError::Closed);
            }
            state.transaction_registrations.insert(
                key.clone(),
                match &result {
                    Ok(()) => TransactionRegistration::Registered,
                    Err(error) => TransactionRegistration::Failed(error.to_string()),
                },
            );
            cancellation.disarm();
            drop(state);
            self.notify.notify_waiters();
            return result.map_err(Into::into);
        }
    }

    async fn transaction_outcome(
        self: &Arc<Self>,
        txn_id: magnetar_proto::TxnId,
        outcome: magnetar_proto::TransactionAcknowledgementOutcome,
    ) -> Result<(), StreamConsumerError> {
        let completion = {
            let mut state = self.state.lock();
            if state.close_state.is_closing() {
                return Err(StreamConsumerError::Closed);
            }
            let completion = match state.transaction_outcomes.get(&txn_id) {
                Some(completion) if completion.outcome == outcome => completion.clone(),
                Some(completion) => {
                    return Err(StreamConsumerError::Failed(format!(
                        "transaction {txn_id:?} outcome changed from {:?} to {outcome:?}",
                        completion.outcome
                    )));
                }
                None => {
                    let completion = Arc::new(TransactionOutcomeCompletion::new(outcome));
                    state
                        .transaction_outcomes
                        .insert(txn_id, completion.clone());
                    completion
                }
            };
            if completion.try_start() {
                let inner = self.clone();
                let task_completion = completion.clone();
                let dropped_completion = completion.clone();
                let completion_inner = Arc::downgrade(self);
                let handle = self.subscriber.spawn_task_with_completion(
                    "scalable-transaction-outcome",
                    async move {
                        let result = inner
                            .propagate_transaction_outcome(txn_id, outcome, &task_completion)
                            .await;
                        if result.is_ok() {
                            inner.retire_settled_transaction_outcome(txn_id);
                        }
                        task_completion.finish(result.map_err(|error| error.to_string()));
                    },
                    move || {
                        dropped_completion.finish(Err(
                            "transaction outcome propagation was interrupted".to_owned(),
                        ));
                        if let Some(inner) = completion_inner.upgrade() {
                            inner.notify.notify_waiters();
                        }
                    },
                );
                Self::track_task(&mut state, handle);
            }
            completion
        };
        completion.wait().await.map_err(StreamConsumerError::Failed)
    }

    /// Notes that the propagation of `txn_id` succeeded and drops the oldest
    /// settled records beyond `MAX_SETTLED_TRANSACTION_OUTCOMES`. A record that
    /// failed stays until it is retried: its checkpoint is what a retry resumes.
    fn retire_settled_transaction_outcome(&self, txn_id: magnetar_proto::TxnId) {
        let mut state = self.state.lock();
        state.settled_transaction_outcomes.push_back(txn_id);
        if state.settled_transaction_outcomes.len() > MAX_SETTLED_TRANSACTION_OUTCOMES
            && let Some(oldest) = state.settled_transaction_outcomes.pop_front()
        {
            state.transaction_outcomes.remove(&oldest);
        }
    }

    async fn propagate_transaction_outcome(
        self: &Arc<Self>,
        txn_id: magnetar_proto::TxnId,
        outcome: magnetar_proto::TransactionAcknowledgementOutcome,
        completion: &TransactionOutcomeCompletion,
    ) -> Result<(), StreamConsumerError> {
        let work_installed = completion.work.lock().is_some();
        if !work_installed {
            let (work, consumers) = {
                let mut state = self.state.lock();
                state
                    .transaction_registrations
                    .retain(|(registered_txn, _), _| *registered_txn != txn_id);
                let authorities = state
                    .pending_transactions
                    .remove(&txn_id)
                    .unwrap_or_default();
                let actions =
                    if outcome == magnetar_proto::TransactionAcknowledgementOutcome::Unknown {
                        state.pending_transactions.clear();
                        state.transaction_registrations.clear();
                        state.reconnect_requested = true;
                        // The fence closes every child, so the queued
                        // deliveries are bound to generations that can never
                        // be issued again: reset them as `request_resync` does.
                        state.queue.clear();
                        state.receive = magnetar_proto::StreamReceiveState::default();
                        state.dispatch_permit_debt.clear();
                        state.model.require_resync()?
                    } else {
                        let mut actions = Vec::new();
                        for authority in authorities {
                            let settled = state
                                .model
                                .settle_transactional_acknowledgement(&authority, outcome);
                            // The list outlives a resynchronization, so a retired
                            // authority can sit ahead of live ones: skip it and
                            // keep settling the rest.
                            if matches!(&settled, Err(error) if authority_is_retired(error)) {
                                continue;
                            }
                            actions.extend(settled?);
                        }
                        actions
                    };
                let completions = state
                    .children
                    .values()
                    .map(|child| (child.source.segment_id(), child.generation))
                    .collect::<Vec<_>>();
                let consumers = state
                    .children
                    .values()
                    .map(|child| child.consumer.clone())
                    .collect::<Vec<_>>();
                (
                    TransactionOutcomeWork {
                        actions: actions.into(),
                        completions: completions.into(),
                    },
                    consumers,
                )
            };
            let committed = outcome == magnetar_proto::TransactionAcknowledgementOutcome::Committed;
            for consumer in consumers {
                consumer.settle_transactional_acks(txn_id, committed);
            }
            *completion.work.lock() = Some(work);
            if outcome == magnetar_proto::TransactionAcknowledgementOutcome::Unknown {
                self.push_event(StreamConsumerEvent::ResyncRequired {
                    reason: "transaction acknowledgement outcome is unknown".to_owned(),
                });
            }
        }
        #[cfg(test)]
        if let Some(hook) = self.transaction_outcome_park_hook.clone() {
            hook.reached.notify_one();
            hook.release.notified().await;
        }
        loop {
            let action = completion
                .work
                .lock()
                .as_ref()
                .and_then(|work| work.actions.front().cloned());
            let Some(action) = action else { break };
            self.execute_actions(vec![action]).await?;
            completion
                .work
                .lock()
                .as_mut()
                .expect("transaction outcome work remains installed")
                .actions
                .pop_front();
        }
        if outcome != magnetar_proto::TransactionAcknowledgementOutcome::Unknown {
            loop {
                let component = completion
                    .work
                    .lock()
                    .as_ref()
                    .and_then(|work| work.completions.front().copied());
                let Some((segment_id, generation)) = component else {
                    break;
                };
                self.try_complete(segment_id, generation).await;
                completion
                    .work
                    .lock()
                    .as_mut()
                    .expect("transaction outcome work remains installed")
                    .completions
                    .pop_front();
            }
        }
        self.push_event(StreamConsumerEvent::TransactionOutcome { txn_id, outcome });
        Ok(())
    }

    async fn try_complete_components(
        self: &Arc<Self>,
        components: &[magnetar_proto::AcknowledgementComponent],
    ) {
        for component in components {
            self.try_complete(
                component.source().segment_id(),
                component.child_generation(),
            )
            .await;
        }
    }

    async fn try_complete(
        self: &Arc<Self>,
        segment_id: magnetar_proto::SegmentId,
        generation: magnetar_proto::ChildGeneration,
    ) {
        let actions = {
            let mut state = self.state.lock();
            match state.model.complete_segment(segment_id, generation) {
                Ok(actions) => Some(actions),
                Err(
                    magnetar_proto::StreamConsumerModelError::SegmentNotComplete { .. }
                    | magnetar_proto::StreamConsumerModelError::InvalidAggregatePhase { .. }
                    | magnetar_proto::StreamConsumerModelError::UnknownChild { .. }
                    | magnetar_proto::StreamConsumerModelError::StaleChildGeneration { .. },
                ) => None,
                Err(error) => {
                    state.terminal_error = Some(error.to_string());
                    None
                }
            }
        };
        self.notify.notify_waiters();
        if let Some(actions) = actions {
            self.execute_actions_or_resync(actions).await;
        }
    }

    fn request_resync(self: &Arc<Self>, reason: String) {
        let actions = {
            let mut state = self.state.lock();
            if state.close_state.is_closing() {
                return;
            }
            state.reconnect_requested = true;
            state.queue.clear();
            state.receive = magnetar_proto::StreamReceiveState::default();
            state.dispatch_permit_debt.clear();
            match state.model.require_resync() {
                Ok(actions) => actions,
                Err(error) => {
                    state.terminal_error = Some(error.to_string());
                    Vec::new()
                }
            }
        };
        self.push_event(StreamConsumerEvent::ResyncRequired { reason });
        self.notify.notify_waiters();
        self.spawn_actions(actions);
    }

    fn seek_failed_actions(
        &self,
    ) -> Result<Vec<magnetar_proto::StreamConsumerAction>, StreamConsumerError> {
        let actions = {
            let mut state = self.state.lock();
            state.reconnect_requested = true;
            state.queue.clear();
            state.receive = magnetar_proto::StreamReceiveState::default();
            state.dispatch_permit_debt.clear();
            state.model.seek_failed()?
        };
        self.notify.notify_waiters();
        Ok(actions)
    }

    async fn apply_aligned_control_plane(
        self: &Arc<Self>,
        dag: &DagSession,
        controller: &ControllerSession,
    ) -> Result<(), StreamConsumerError> {
        let snapshot = dag.snapshot().clone();
        let assignment = controller.assignment().clone();
        if snapshot.epoch() != assignment.layout_epoch() {
            return Ok(());
        }
        let (actions, assignment_changed) = {
            let mut state = self.state.lock();
            let assignment_changed = state.model.assignment() != Some(&assignment);
            let actions = state.model.apply_control_plane_for(
                controller.incarnation(),
                snapshot,
                assignment.clone(),
            )?;
            (actions, assignment_changed)
        };
        if assignment_changed {
            self.push_assignment_event(&assignment);
        }
        self.execute_actions(actions).await
    }

    /// Re-resolve the closed DAG watch and align it with the controller assignment.
    ///
    /// The alignment waits for the broker to push the epoch the other side is missing, so it
    /// races the aggregate's close like the alignment of `reconnect_control_plane`: close
    /// removes the controller registration, so no assignment push can ever complete that wait.
    /// `Ok(None)` means the aggregate began closing while the alignment waited: the replacement
    /// is dropped, which releases it, and the caller ends the control task.
    async fn reopen_dag_watch(
        self: &Arc<Self>,
        controller: &mut ControllerSession,
    ) -> Result<Option<DagSession>, StreamConsumerError> {
        let mut replacement = self.subscriber.open_dag_session(&self.topic).await?;
        let aligned = {
            let alignment =
                SegmentSubscriber::<P>::align_control_plane(&mut replacement, controller);
            let mut alignment = std::pin::pin!(alignment);
            let closing = self.wait_for_close();
            let mut closing = std::pin::pin!(closing);
            moonpool_core::select! {
                biased;
                () = &mut closing => return Ok(None),
                result = &mut alignment => result,
            }
        };
        aligned?;
        self.apply_aligned_control_plane(&replacement, controller)
            .await?;
        Ok(Some(replacement))
    }

    async fn control_loop(self: Arc<Self>, mut dag: DagSession, mut controller: ControllerSession) {
        loop {
            self.reap_completed_tasks();
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().close_state.is_closing() {
                break;
            }
            let (reconnect_requested, children_fenced) = {
                let state = self.state.lock();
                (
                    state.reconnect_requested,
                    state.open_tasks == 0 && state.children.is_empty(),
                )
            };
            if reconnect_requested && !children_fenced {
                notified.await;
                continue;
            }
            if reconnect_requested {
                match self.reconnect_control_plane(dag, controller).await {
                    Some((new_dag, new_controller)) => {
                        dag = new_dag;
                        controller = new_controller;
                        continue;
                    }
                    None => return,
                }
            }
            #[cfg(test)]
            if let Some(hook) = &self.control_park_hook {
                hook.reached.notify_one();
                hook.release.notified().await;
            }
            let update = {
                let dag_next = dag.next();
                let assignment_next = controller.next_assignment();
                let idle_flow_check = self.idle_flow_check_wait();
                let mut dag_next = std::pin::pin!(dag_next);
                let mut assignment_next = std::pin::pin!(assignment_next);
                let mut idle_flow_check = std::pin::pin!(idle_flow_check);
                moonpool_core::select! {
                    biased;
                    () = &mut notified => ControlUpdate::Wake,
                    result = &mut dag_next => ControlUpdate::Dag(result),
                    result = &mut assignment_next => ControlUpdate::Assignment(result),
                    () = &mut idle_flow_check => ControlUpdate::IdleFlowCheck,
                }
            };
            match update {
                ControlUpdate::Dag(Ok(
                    ScalableEvent::DagUpdated { .. } | ScalableEvent::LookupResolved { .. },
                ))
                | ControlUpdate::Assignment(Ok(_)) => {
                    if let Err(error) = self.apply_aligned_control_plane(&dag, &controller).await {
                        self.request_resync(error.to_string());
                    }
                }
                ControlUpdate::Dag(Ok(ScalableEvent::DagWatchClosed { reason, .. })) => {
                    self.push_event(StreamConsumerEvent::ResyncRequired {
                        reason: reason.unwrap_or_else(|| "scalable DAG watch closed".to_owned()),
                    });
                    match self.reopen_dag_watch(&mut controller).await {
                        Ok(Some(replacement)) => {
                            let previous = core::mem::replace(&mut dag, replacement);
                            previous.close();
                            self.push_assignment_event(controller.assignment());
                        }
                        Ok(None) => break,
                        Err(error) if reopen_error_is_terminal(&error) => {
                            self.fail_closed(error.to_string());
                            break;
                        }
                        Err(error) => self.request_resync(error.to_string()),
                    }
                }
                ControlUpdate::IdleFlowCheck => self.reclaim_idle_flow(),
                ControlUpdate::Wake | ControlUpdate::Dag(Ok(_)) => {}
                ControlUpdate::Dag(Err(error)) | ControlUpdate::Assignment(Err(error)) => {
                    if route_error_is_recoverable(&error) {
                        self.request_resync(error.to_string());
                    } else {
                        self.fail_closed(error.to_string());
                        break;
                    }
                }
            }
        }
        controller.close();
        dag.close();
    }

    /// Sleep until the model next wants its idle FLOW permits checked, or
    /// forever when it never will (ADR-0164). Both the instant and the sleep
    /// come from the providers, so a simulation replays the same checks.
    fn idle_flow_check_wait(&self) -> impl Future<Output = ()> + use<P> {
        let now = self.subscriber.bootstrap.now_instant();
        let wait = self
            .state
            .lock()
            .model
            .next_idle_flow_check(now)
            .map(|at| at.saturating_duration_since(now));
        let subscriber = self.subscriber.clone();
        async move {
            match wait {
                // A failed provider sleep wakes the loop early; the model
                // only acts on a permit that has really been idle long enough.
                Some(wait) => drop(subscriber.sleep(wait).await),
                None => std::future::pending().await,
            }
        }
    }

    /// Reclaim an idle FLOW permit for a sibling that waits for budget, or
    /// serve the segment a sibling still opening held back for one delay, and
    /// run what the model starts for it (ADR-0164). A model error is terminal,
    /// as on every other arbitration.
    fn reclaim_idle_flow(self: &Arc<Self>) {
        let now = self.subscriber.bootstrap.now_instant();
        let (actions, failed) = {
            let mut state = self.state.lock();
            match state.model.reclaim_idle_flow(now) {
                Ok(actions) => (actions, false),
                Err(error) => {
                    state.terminal_error = Some(error.to_string());
                    (Vec::new(), true)
                }
            }
        };
        if failed {
            self.notify.notify_waiters();
        }
        // `StopFlow` / `CloseChild` reclaim an idle permit for a sibling waiting
        // for budget; `GrantFlow` serves a segment that a sibling still opening
        // held back for one delay.
        for action in &actions {
            tracing::debug!(topic = %self.topic, ?action, "acting on an idle FLOW check");
        }
        self.spawn_actions(actions);
    }

    async fn wait_for_close(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.lock().close_state.is_closing() {
                return;
            }
            notified.await;
        }
    }

    async fn retry_control_plane_error(&self, error: ClientError) -> bool {
        if control_plane_error_is_terminal(&error) {
            self.fail_closed(error.to_string());
            return false;
        }
        let reason = match error {
            ClientError::ScalableAssignmentRejected { reason } => reason,
            error => error.to_string(),
        };
        self.push_event(StreamConsumerEvent::ResyncRequired { reason });
        if let Err(error) = self
            .subscriber
            .sleep(std::time::Duration::from_millis(100))
            .await
        {
            self.fail_closed(error.to_string());
            return false;
        }
        true
    }

    async fn reconnect_control_plane(
        self: &Arc<Self>,
        dag: DagSession,
        mut previous: ControllerSession,
    ) -> Option<(DagSession, ControllerSession)> {
        previous.route.close();
        dag.close();
        loop {
            if self.state.lock().close_state.is_closing() {
                return None;
            }
            let mut opened_dag = match self.subscriber.open_dag_session(&self.topic).await {
                Ok(dag) => dag,
                Err(error) => {
                    if !self.retry_control_plane_error(error).await {
                        return None;
                    }
                    continue;
                }
            };
            match self
                .subscriber
                .handoff_controller_session(&opened_dag, &mut previous)
                .await
            {
                Ok(mut controller) => {
                    let aligned = {
                        let alignment = SegmentSubscriber::<P>::align_control_plane(
                            &mut opened_dag,
                            &mut controller,
                        );
                        let mut alignment = std::pin::pin!(alignment);
                        let closing = self.wait_for_close();
                        let mut closing = std::pin::pin!(closing);
                        moonpool_core::select! {
                            biased;
                            () = &mut closing => return None,
                            result = &mut alignment => result,
                        }
                    };
                    if let Err(error) = aligned {
                        previous = controller;
                        previous.route.close();
                        opened_dag.close();
                        if !self.retry_control_plane_error(error).await {
                            return None;
                        }
                        continue;
                    }
                    let incarnation = controller.incarnation();
                    let assignment = controller.assignment().clone();
                    let transition = {
                        let mut state = self.state.lock();
                        let transition = state.model.apply_reconnect_baseline(
                            incarnation,
                            opened_dag.snapshot().clone(),
                            assignment.clone(),
                        );
                        if transition.is_ok() {
                            state.controller_registration =
                                Some(ControllerRegistration::from_session(&controller));
                            state.reconnect_requested = false;
                        }
                        transition
                    };
                    let actions = match transition {
                        Ok(actions) => actions,
                        Err(error) => {
                            controller.close();
                            opened_dag.close();
                            self.fail_closed(error.to_string());
                            return None;
                        }
                    };
                    self.push_assignment_event(&assignment);
                    if let Err(error) = self.execute_actions(actions).await {
                        previous = controller;
                        previous.route.close();
                        self.request_resync(error.to_string());
                        continue;
                    }
                    return Some((opened_dag, controller));
                }
                Err(error) => {
                    opened_dag.close();
                    if !self.retry_control_plane_error(error).await {
                        return None;
                    }
                }
            }
        }
    }

    async fn next_event(&self) -> Result<Option<StreamConsumerEvent>, StreamConsumerError> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let ready = {
                let mut state = self.state.lock();
                if let Some(event) = state.events.pop_front() {
                    Some(Ok(Some(event)))
                } else if state.close_state == AggregateCloseState::Closed {
                    Some(Ok(None))
                } else {
                    state
                        .terminal_error
                        .as_ref()
                        .map(|error| Err(StreamConsumerError::Failed(error.clone())))
                }
            };
            if let Some(result) = ready {
                return result;
            }
            notified.await;
        }
    }

    async fn close(self: &Arc<Self>) -> Result<(), StreamConsumerError> {
        let mut owned_result: Option<CloseResult> = None;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock();
                if state.close_state == AggregateCloseState::Closed {
                    if let Some(result) = owned_result
                        .as_ref()
                        .and_then(|result| result.lock().take())
                    {
                        return result;
                    }
                    return match &state.close_error {
                        Some(error) => Err(StreamConsumerError::Failed(error.clone())),
                        None => Ok(()),
                    };
                }
                if state.close_state != AggregateCloseState::Closing {
                    let actions = if state.close_state == AggregateCloseState::Fenced {
                        Vec::new()
                    } else {
                        state.model.close()?
                    };
                    state.close_state = AggregateCloseState::Closing;
                    state.queue.clear();
                    state.receive = magnetar_proto::StreamReceiveState::default();
                    state.flow_reservations.clear();
                    state.dispatch_permit_debt.clear();
                    state.pending_transactions.clear();
                    state.transaction_registrations.clear();
                    state.transaction_outcomes.clear();
                    state.settled_transaction_outcomes.clear();
                    let cancelled_opens: Vec<_> = actions
                        .into_iter()
                        .filter_map(|action| match action {
                            magnetar_proto::StreamConsumerAction::CancelOpen {
                                source,
                                child_generation,
                                ..
                            } => Some((source.segment_id(), child_generation)),
                            _ => None,
                        })
                        .collect();
                    let children = core::mem::take(&mut state.children);
                    let registration = state.controller_registration.take();
                    let tasks = core::mem::take(&mut state.tasks);
                    let result = Arc::new(Mutex::new(None));
                    owned_result = Some(result.clone());
                    let inner = self.clone();
                    let completion_inner = Arc::downgrade(self);
                    let handle = self.subscriber.spawn_task_with_completion(
                        "scalable-close",
                        async move {
                            inner
                                .finish_close(
                                    children,
                                    registration,
                                    tasks,
                                    cancelled_opens,
                                    result,
                                )
                                .await;
                        },
                        move || {
                            if let Some(inner) = completion_inner.upgrade() {
                                inner.notify.notify_waiters();
                            }
                        },
                    );
                    Self::track_task(&mut state, handle);
                }
            }
            notified.await;
        }
    }

    async fn finish_close(
        self: &Arc<Self>,
        children: BTreeMap<magnetar_proto::SegmentId, ChildRuntime<P>>,
        registration: Option<ControllerRegistration>,
        tasks: Vec<ScalableTaskHandle<P>>,
        cancelled_opens: Vec<(magnetar_proto::SegmentId, magnetar_proto::ChildGeneration)>,
        result: CloseResult,
    ) {
        if let Some(registration) = registration {
            registration.close();
        }
        self.notify.notify_waiters();
        let mut first_error = None;
        for (segment_id, child) in children {
            let generation = child.generation;
            if !child.consumer.is_closed() {
                let retry = child.consumer.clone();
                if let Err(error) = child.consumer.close().await {
                    retry.force_close_best_effort();
                    if first_error.is_none() {
                        first_error = Some(StreamConsumerError::Client(error));
                    }
                }
            }
            let _ = self.state.lock().model.child_closed(segment_id, generation);
        }
        for task in tasks {
            let _ = task.join().await;
        }
        for (segment_id, generation) in cancelled_opens {
            let _ = self.state.lock().model.child_closed(segment_id, generation);
        }
        {
            let mut state = self.state.lock();
            if first_error.is_none()
                && let Some(error) = &state.close_error
            {
                first_error = Some(StreamConsumerError::Failed(error.clone()));
            }
            if let Some(error) = &first_error {
                state.close_error = Some(error.to_string());
            }
            *result.lock() = Some(match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            });
            state.close_state = AggregateCloseState::Closed;
            state.events.push_back(StreamConsumerEvent::Closed);
        }
    }

    fn close_best_effort(&self) {
        let (children, registration) = {
            let mut state = self.state.lock();
            if state.close_state.is_closing() {
                return;
            }
            let _ = state.model.close();
            state.close_state = AggregateCloseState::Fenced;
            state.queue.clear();
            state.receive = magnetar_proto::StreamReceiveState::default();
            state.flow_reservations.clear();
            state.dispatch_permit_debt.clear();
            state.pending_transactions.clear();
            state.transaction_registrations.clear();
            state.transaction_outcomes.clear();
            state.settled_transaction_outcomes.clear();
            (
                state
                    .children
                    .values()
                    .map(|child| child.consumer.clone())
                    .collect::<Vec<_>>(),
                state.controller_registration.clone(),
            )
        };
        if let Some(registration) = registration {
            registration.close();
        }
        for child in children {
            child.close_best_effort();
        }
        self.notify.notify_waiters();
    }
}

fn component_positions(
    component: &magnetar_proto::AcknowledgementComponent,
) -> Result<Vec<magnetar_proto::StreamMessageId>, StreamConsumerError> {
    component
        .message_id_data()
        .map_err(magnetar_proto::StreamConsumerModelError::from)?
        .iter()
        .map(|message_id| {
            magnetar_proto::StreamMessageId::from_message_id_data(
                component.source().clone(),
                message_id,
            )
            .map_err(magnetar_proto::StreamConsumerModelError::from)
            .map_err(StreamConsumerError::from)
        })
        .collect()
}

struct TaskCompletion<C: FnOnce()> {
    completed: Arc<AtomicBool>,
    on_complete: Option<C>,
}

impl<C: FnOnce()> TaskCompletion<C> {
    fn new(completed: Arc<AtomicBool>, on_complete: C) -> Self {
        Self {
            completed,
            on_complete: Some(on_complete),
        }
    }
}

impl<C: FnOnce()> Drop for TaskCompletion<C> {
    fn drop(&mut self) {
        self.completed.store(true, AtomicOrdering::Release);
        if let Some(on_complete) = self.on_complete.take() {
            on_complete();
        }
    }
}

/// Joinable provider-native aggregate task.
pub struct ScalableTaskHandle<P: Providers> {
    join: <<P as Providers>::Task as TaskProvider>::JoinHandle,
    completed: Arc<AtomicBool>,
}

impl<P: Providers> std::fmt::Debug for ScalableTaskHandle<P> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ScalableTaskHandle")
            .finish_non_exhaustive()
    }
}

impl<P: Providers> ScalableTaskHandle<P> {
    fn is_finished(&self) -> bool {
        self.completed.load(AtomicOrdering::Acquire)
    }

    /// Await provider-confirmed task termination. Aggregate close first
    /// signals cooperative shutdown, then joins every owned task through this
    /// operation.
    pub async fn join(self) -> Result<(), ClientError> {
        self.join
            .await
            .map_err(|error| ClientError::Other(format!("scalable task failed: {error}")))
    }
}

/// Exclusively-owned DAG route and its latest validated snapshot.
#[derive(Debug)]
pub struct DagSession {
    shared: Arc<ConnectionShared>,
    route: ScalableRoute,
    session_id: u64,
    requested_topic: String,
    resolved_topic_name: Option<String>,
    controller_broker_url: Option<String>,
    controller_broker_url_tls: Option<String>,
    snapshot: magnetar_proto::DagSnapshot,
    closed: bool,
}

impl DagSession {
    /// Client-allocated watch id.
    #[must_use]
    pub const fn session_id(&self) -> u64 {
        self.session_id
    }

    /// Canonical parent identity returned by the broker.
    #[must_use]
    pub fn resolved_topic_name(&self) -> Option<&str> {
        self.resolved_topic_name.as_deref()
    }

    /// Latest atomically validated DAG.
    #[must_use]
    pub const fn snapshot(&self) -> &magnetar_proto::DagSnapshot {
        &self.snapshot
    }

    /// Await and apply the next DAG event from this route.
    pub async fn next(&mut self) -> Result<ScalableEvent, ClientError> {
        let event = self.route.next().await?;
        match &event {
            ScalableEvent::DagUpdated { snapshot, .. } => self.snapshot = snapshot.clone(),
            ScalableEvent::DagWatchClosed { .. } => self.closed = true,
            _ => {}
        }
        Ok(event)
    }

    /// Close the watch locally and stage the protocol close command.
    pub fn close(mut self) {
        self.close_inner();
    }

    fn close_inner(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.route.close();
        self.shared
            .inner
            .lock()
            .close_scalable_topic_session(self.session_id);
        self.shared.driver_waker.notify_one();
    }
}

impl Drop for DagSession {
    fn drop(&mut self) {
        self.close_inner();
    }
}

/// Exclusively-owned controller registration route.
#[derive(Debug)]
pub struct ControllerSession {
    shared: Arc<ConnectionShared>,
    route: ScalableRoute,
    consumer_id: u64,
    incarnation: magnetar_proto::ControllerIncarnation,
    assignment: magnetar_proto::ConsumerAssignment,
    registration_topic: String,
    subscription: String,
    consumer_name: String,
    leave_on_drop: bool,
    cleanup_candidates: Vec<ControllerRegistration>,
}

impl ControllerSession {
    fn remember_candidate(&mut self, candidate: ControllerRegistration) {
        if let Some(existing) = self
            .cleanup_candidates
            .iter_mut()
            .find(|existing| Arc::ptr_eq(&existing.shared, &candidate.shared))
        {
            *existing = candidate;
        } else {
            self.cleanup_candidates.push(candidate);
        }
    }

    fn detach(&mut self) {
        self.route.close();
        self.shared
            .inner
            .lock()
            .detach_scalable_consumer_registration(self.consumer_id, self.incarnation);
        self.leave_on_drop = false;
    }

    /// Runtime-owned wire consumer id.
    #[must_use]
    pub const fn consumer_id(&self) -> u64 {
        self.consumer_id
    }

    /// Local controller-connection incarnation.
    #[must_use]
    pub const fn incarnation(&self) -> magnetar_proto::ControllerIncarnation {
        self.incarnation
    }

    /// Latest authoritative full assignment.
    #[must_use]
    pub const fn assignment(&self) -> &magnetar_proto::ConsumerAssignment {
        &self.assignment
    }

    /// Canonical parent topic retained across controller reconnects.
    #[must_use]
    pub fn registration_topic(&self) -> &str {
        &self.registration_topic
    }

    /// Stable subscription retained across controller reconnects.
    #[must_use]
    pub fn subscription(&self) -> &str {
        &self.subscription
    }

    /// Stable consumer name retained across controller reconnects.
    #[must_use]
    pub fn consumer_name(&self) -> &str {
        &self.consumer_name
    }

    /// Await the next accepted full assignment. Exact duplicates and stale
    /// incarnations are filtered by the proto session and typed route.
    pub async fn next_assignment(
        &mut self,
    ) -> Result<magnetar_proto::ConsumerAssignment, ClientError> {
        loop {
            match self.route.next().await? {
                ScalableEvent::AssignmentChanged {
                    incarnation,
                    assignment,
                    ..
                } if incarnation == self.incarnation => {
                    self.assignment = assignment.clone();
                    return Ok(assignment);
                }
                ScalableEvent::ConsumerRejected {
                    incarnation,
                    reason,
                    ..
                } if incarnation == self.incarnation => {
                    return Err(ClientError::ScalableAssignmentRejected { reason });
                }
                _ => {}
            }
        }
    }

    /// Fence the local route and queue the broker registration unsubscribe.
    pub fn close(&self) {
        self.route.close();
        self.shared
            .inner
            .lock()
            .remove_scalable_consumer_registration(self.consumer_id, self.incarnation);
        self.shared.driver_waker.notify_one();
        for candidate in &self.cleanup_candidates {
            candidate.close();
        }
    }
}

impl Drop for ControllerSession {
    fn drop(&mut self) {
        if self.leave_on_drop {
            self.close();
        }
    }
}

/// Scalable control-plane event family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScalableRouteFamily {
    /// Topic-layout lookup and DAG updates.
    Dag,
    /// Controller assignment registration and updates.
    Consumer,
}

/// Typed single-owner route key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScalableRouteKey {
    family: ScalableRouteFamily,
    id: u64,
    incarnation: magnetar_proto::ControllerIncarnation,
}

impl ScalableRouteKey {
    /// Route one DAG-watch session.
    #[must_use]
    pub const fn dag(session_id: u64, incarnation: magnetar_proto::ControllerIncarnation) -> Self {
        Self {
            family: ScalableRouteFamily::Dag,
            id: session_id,
            incarnation,
        }
    }

    /// Route one scalable-consumer registration.
    #[must_use]
    pub const fn consumer(
        consumer_id: u64,
        incarnation: magnetar_proto::ControllerIncarnation,
    ) -> Self {
        Self {
            family: ScalableRouteFamily::Consumer,
            id: consumer_id,
            incarnation,
        }
    }

    /// Event family.
    #[must_use]
    pub const fn family(self) -> ScalableRouteFamily {
        self.family
    }

    /// Session or consumer id.
    #[must_use]
    pub const fn id(self) -> u64 {
        self.id
    }

    /// Local controller-connection incarnation.
    #[must_use]
    pub const fn incarnation(self) -> magnetar_proto::ControllerIncarnation {
        self.incarnation
    }
}

/// Failure of an owned scalable route.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScalableRouteError {
    /// The bounded route overflowed and the owner must resynchronize.
    #[error("scalable route overflowed its {capacity}-event bound")]
    Overflow {
        /// Fixed route capacity.
        capacity: usize,
    },
    /// The physical connection was replaced; old-incarnation events are fenced.
    #[error("scalable route belongs to a replaced connection")]
    ConnectionReplaced,
    /// The physical connection terminated permanently.
    #[error("scalable route connection closed")]
    ConnectionClosed,
    /// The route was explicitly closed.
    #[error("scalable route closed")]
    Closed,
}

#[derive(Debug, Default)]
struct RouteState {
    events: VecDeque<ScalableEvent>,
    terminal: Option<ScalableRouteError>,
}

#[derive(Debug, Default)]
struct Route {
    state: Mutex<RouteState>,
    notify: Notify,
}

impl Route {
    fn publish(&self, event: ScalableEvent) {
        let mut state = self.state.lock();
        if state.terminal.is_some() {
            return;
        }
        if state.events.len() == MAX_ROUTE_EVENTS {
            state.events.clear();
            state.terminal = Some(ScalableRouteError::Overflow {
                capacity: MAX_ROUTE_EVENTS,
            });
        } else {
            state.events.push_back(event);
        }
        drop(state);
        self.notify.notify_waiters();
    }

    fn terminate(&self, error: ScalableRouteError) {
        let mut state = self.state.lock();
        if state.terminal.is_none() {
            state.terminal = Some(error);
        }
        drop(state);
        self.notify.notify_waiters();
    }
}

#[derive(Debug, Default)]
struct RegistryState {
    routes: HashMap<ScalableRouteKey, Arc<Route>>,
    active: HashMap<(ScalableRouteFamily, u64), ScalableRouteKey>,
    retired: VecDeque<ScalableRouteKey>,
}

/// Per-connection registry used by the driver to enforce one event owner.
#[derive(Debug, Default)]
pub(crate) struct ScalableRouteRegistry {
    state: Mutex<RegistryState>,
}

impl ScalableRouteRegistry {
    pub(crate) fn claim_at_epoch(
        self: &Arc<Self>,
        shared: Arc<ConnectionShared>,
        key: ScalableRouteKey,
        session_epoch: u64,
    ) -> ScalableRoute {
        let mut state = self.state.lock();
        let logical = (key.family, key.id);
        debug_assert!(!state.active.contains_key(&logical));
        let route = Arc::new(Route::default());
        // The inserts are side effects, so they run in every build profile;
        // only the "no previous owner" check is debug-only.
        let previous_active = state.active.insert(logical, key);
        debug_assert!(previous_active.is_none());
        let previous_route = state.routes.insert(key, route.clone());
        debug_assert!(previous_route.is_none());
        ScalableRoute {
            key,
            session_epoch,
            route,
            registry: Arc::downgrade(self),
            shared,
        }
    }

    pub(crate) fn publish(&self, event: ScalableEvent) -> Option<ScalableEvent> {
        let Some((family, id, incarnation)) = event_route(&event) else {
            return Some(event);
        };
        let route = {
            let state = self.state.lock();
            let active_key = state.active.get(&(family, id)).copied();
            if let Some(key) = active_key {
                incarnation
                    .is_none_or(|value| value == key.incarnation)
                    .then(|| state.routes.get(&key).cloned())
                    .flatten()
            } else {
                let retired = state
                    .retired
                    .iter()
                    .rev()
                    .any(|key| key.family == family && key.id == id);
                if retired {
                    return None;
                }
                return Some(event);
            }
        };
        if let Some(route) = route {
            route.publish(event);
        }
        None
    }

    pub(crate) fn notify_waiters(&self) {
        let routes: Vec<Arc<Route>> = self.state.lock().routes.values().cloned().collect();
        for route in routes {
            route.notify.notify_waiters();
        }
    }

    pub(crate) fn close_all(&self) {
        let routes: Vec<Arc<Route>> = self.state.lock().routes.values().cloned().collect();
        for route in routes {
            route.terminate(ScalableRouteError::ConnectionClosed);
        }
    }

    fn retire(&self, key: ScalableRouteKey, route: &Arc<Route>) {
        let mut state = self.state.lock();
        if state
            .routes
            .get(&key)
            .is_some_and(|current| Arc::ptr_eq(current, route))
        {
            state.routes.remove(&key);
            let logical = (key.family, key.id);
            if state.active.get(&logical) == Some(&key) {
                state.active.remove(&logical);
            }
            if let Some(position) = state
                .retired
                .iter()
                .position(|retired| retired.family == key.family && retired.id == key.id)
            {
                state.retired.remove(position);
                state.retired.push_back(key);
            } else {
                if state.retired.len() == MAX_RETIRED_ROUTES {
                    state.retired.pop_front();
                }
                state.retired.push_back(key);
            }
        }
    }
}

/// Single-owner, cancellation-safe scalable event route.
#[derive(Debug)]
pub struct ScalableRoute {
    key: ScalableRouteKey,
    session_epoch: u64,
    route: Arc<Route>,
    registry: Weak<ScalableRouteRegistry>,
    shared: Arc<ConnectionShared>,
}

impl ScalableRoute {
    /// Drain one already-buffered event without waiting.
    pub fn poll(&self) -> Result<Option<ScalableEvent>, ScalableRouteError> {
        // A reset may race an event already queued on this route. Fence the
        // physical session before exposing any buffered control-plane data.
        self.check_connection()?;
        let mut state = self.route.state.lock();
        if let Some(event) = state.events.pop_front() {
            drop(state);
            self.check_connection()?;
            return Ok(Some(event));
        }
        if let Some(error) = state.terminal.clone() {
            return Err(error);
        }
        Ok(None)
    }

    /// Await the next event. The waiter is armed before state is inspected, so
    /// a publish racing the empty check cannot strand this future.
    pub async fn next(&self) -> Result<ScalableEvent, ScalableRouteError> {
        loop {
            let notified = self.route.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(event) = self.poll()? {
                return Ok(event);
            }
            notified.await;
        }
    }

    /// Explicitly terminate and unregister this route.
    pub fn close(&self) {
        self.route.terminate(ScalableRouteError::Closed);
        if let Some(registry) = self.registry.upgrade() {
            registry.retire(self.key, &self.route);
        }
    }

    fn check_connection(&self) -> Result<(), ScalableRouteError> {
        let conn = self.shared.inner.lock();
        if conn.session_epoch() != self.session_epoch {
            return Err(ScalableRouteError::ConnectionReplaced);
        }
        if conn.is_closed() && self.shared.is_no_driver() {
            return Err(ScalableRouteError::ConnectionClosed);
        }
        Ok(())
    }
}

impl Drop for ScalableRoute {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.retire(self.key, &self.route);
        }
    }
}

fn event_route(
    event: &ScalableEvent,
) -> Option<(
    ScalableRouteFamily,
    u64,
    Option<magnetar_proto::ControllerIncarnation>,
)> {
    match event {
        ScalableEvent::LookupResolved { session_id, .. }
        | ScalableEvent::DagUpdated { session_id, .. }
        | ScalableEvent::DagChangedDuringConsume { session_id, .. }
        | ScalableEvent::DagWatchClosed { session_id, .. } => {
            Some((ScalableRouteFamily::Dag, *session_id, None))
        }
        ScalableEvent::ConsumerAssigned {
            consumer_id,
            incarnation,
            ..
        }
        | ScalableEvent::AssignmentChanged {
            consumer_id,
            incarnation,
            ..
        }
        | ScalableEvent::ConsumerRejected {
            consumer_id,
            incarnation,
            ..
        } => Some((
            ScalableRouteFamily::Consumer,
            *consumer_id,
            Some(*incarnation),
        )),
        ScalableEvent::TopicsChanged { .. }
        | ScalableEvent::TopicsWatchClosed { .. }
        | ScalableEvent::TcAssignmentsChanged { .. }
        | ScalableEvent::TcAssignmentsWatchClosed { .. } => None,
    }
}

#[cfg(test)]
mod tests {

    use bytes::BufMut as _;
    use prost::Message as _;

    use super::*;

    #[test]
    fn scalable_preflight_exempts_stamped_none_and_checks_compressed_fallback_size() {
        let raw = deferred_message(
            1,
            magnetar_proto::pb::MessageMetadata {
                compression: Some(magnetar_proto::pb::CompressionType::None as i32),
                ..Default::default()
            },
            bytes::Bytes::from(vec![0; 16]),
            1,
        );
        assert!(validate_decompression_ceiling(&raw.message, 1).is_ok());

        let compressed = deferred_message(
            2,
            magnetar_proto::pb::MessageMetadata {
                compression: Some(magnetar_proto::pb::CompressionType::Zstd as i32),
                uncompressed_size: None,
                ..Default::default()
            },
            bytes::Bytes::from(vec![0; 16]),
            1,
        );
        assert!(matches!(
            validate_decompression_ceiling(&compressed.message, 1),
            Err(StreamConsumerError::Failed(message)) if message.contains("size 16")
        ));
    }

    fn encode(command: &magnetar_proto::pb::BaseCommand) -> bytes::BytesMut {
        let mut bytes = bytes::BytesMut::new();
        magnetar_proto::encode_command(&mut bytes, command).expect("encode command");
        bytes
    }

    fn deferred_message(
        entry_id: u64,
        metadata: magnetar_proto::pb::MessageMetadata,
        payload: bytes::Bytes,
        dispatch_permits: u32,
    ) -> magnetar_proto::DeferredIncomingMessage {
        let message_id_data = magnetar_proto::pb::MessageIdData {
            ledger_id: 1,
            entry_id,
            partition: Some(-1),
            batch_index: None,
            ack_set: vec![3, 5],
            batch_size: None,
            first_chunk_message_id: None,
        };
        magnetar_proto::DeferredIncomingMessage {
            message: magnetar_proto::IncomingMessage {
                message_id: magnetar_proto::MessageId::from_pb(&message_id_data),
                metadata: Arc::new(metadata),
                single_metadata: None,
                payload,
                redelivery_count: 0,
                broker_entry_metadata: None,
                arrived_at: std::time::Instant::now(),
            },
            message_id_data,
            ack_set: Vec::new(),
            dispatch_permits,
        }
    }

    fn batch_payload(payloads: &[&[u8]]) -> bytes::Bytes {
        let mut bytes = bytes::BytesMut::new();
        for payload in payloads {
            let metadata = magnetar_proto::pb::SingleMessageMetadata {
                payload_size: i32::try_from(payload.len()).expect("test payload fits i32"),
                ..Default::default()
            }
            .encode_to_vec();
            bytes.put_u32(u32::try_from(metadata.len()).expect("metadata fits u32"));
            bytes.extend_from_slice(&metadata);
            bytes.extend_from_slice(payload);
        }
        bytes.freeze()
    }

    fn zlib(payload: &[u8]) -> bytes::Bytes {
        magnetar_proto::compress::compress(magnetar_proto::types::CompressionKind::Zlib, payload)
            .expect("compress test payload")
    }

    fn connect_shared(shared: &Arc<ConnectionShared>) {
        let mut conn = shared.inner.lock();
        conn.begin_handshake().expect("begin handshake");
        let _ = conn.poll_transmit();
        let connected = encode(&magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Connected as i32,
            connected: Some(magnetar_proto::pb::CommandConnected {
                server_version: "test".to_owned(),
                protocol_version: Some(magnetar_proto::SUPPORTED_PROTOCOL_VERSION),
                max_message_size: Some(5 * 1024 * 1024),
                feature_flags: Some(magnetar_proto::pb::FeatureFlags {
                    supports_scalable_topics: Some(true),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        });
        conn.handle_bytes(std::time::Instant::now(), &connected)
            .expect("connected");
        while conn.poll_event().is_some() {}
        drop(conn);
    }

    fn connected_shared() -> Arc<ConnectionShared> {
        let shared = shared();
        connect_shared(&shared);
        shared
    }

    fn admitted_unsubscribe() -> (
        Arc<ConnectionShared>,
        magnetar_proto::ConsumerHandle,
        magnetar_proto::consumer::ConsumerUnsubscribeAdmission,
    ) {
        let shared = connected_shared();
        let admission = {
            let mut connection = shared.inner.lock();
            let handle = connection.subscribe(magnetar_proto::SubscribeRequest {
                topic: "persistent://public/default/unsubscribe-guard".to_owned(),
                subscription: "workers".to_owned(),
                ..Default::default()
            });
            let admission = connection
                .unsubscribe(handle, false)
                .expect("unsubscribe admitted");
            (handle, admission)
        };
        (shared, admission.0, admission.1)
    }

    #[test]
    fn stale_unsubscribe_response_does_not_settle_replacement_operation() {
        let (shared, handle, admission) = admitted_unsubscribe();
        let mut connection = shared.inner.lock();
        let replacement = Arc::new(Mutex::new(
            magnetar_proto::consumer::ConsumerUnsubscribeOperation::new(magnetar_proto::RequestId(
                admission.request_id.0 + 1,
            )),
        ));
        connection
            .consumer(handle)
            .expect("consumer slot")
            .state
            .lock()
            .terminal_operation =
            magnetar_proto::consumer::ConsumerTerminalOperation::UnsubscribePending {
                operation: replacement.clone(),
            };
        let error = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Error as i32,
            error: Some(magnetar_proto::pb::CommandError {
                request_id: admission.request_id.0,
                error: magnetar_proto::pb::ServerError::MetadataError as i32,
                message: "stale unsubscribe".to_owned(),
            }),
            ..Default::default()
        };
        connection
            .handle_bytes(std::time::Instant::now(), &encode(&error))
            .expect("handle stale response");
        assert_eq!(admission.operation.lock().completion(), None);
        assert_eq!(replacement.lock().completion(), None);
        assert!(matches!(
            connection
                .consumer(handle)
                .expect("consumer retained")
                .state
                .lock()
                .terminal_operation,
            magnetar_proto::consumer::ConsumerTerminalOperation::UnsubscribePending { .. }
        ));
        assert!(!connection.has_pending_request_for_test(admission.request_id));
    }

    #[test]
    fn unsubscribe_completion_is_not_replaced_by_late_broker_response() {
        let (shared, handle, admission) = admitted_unsubscribe();
        assert!(
            admission
                .operation
                .lock()
                .complete_for_test(magnetar_proto::consumer::ConsumerUnsubscribeCompletion::Success)
                .is_empty()
        );
        let error = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Error as i32,
            error: Some(magnetar_proto::pb::CommandError {
                request_id: admission.request_id.0,
                error: magnetar_proto::pb::ServerError::MetadataError as i32,
                message: "late rejection".to_owned(),
            }),
            ..Default::default()
        };
        let mut connection = shared.inner.lock();
        connection
            .handle_bytes(std::time::Instant::now(), &encode(&error))
            .expect("handle broker response");
        assert_eq!(
            admission.operation.lock().completion(),
            Some(magnetar_proto::consumer::ConsumerUnsubscribeCompletion::Success)
        );
        assert!(matches!(
            connection
                .consumer(handle)
                .expect("consumer retained")
                .state
                .lock()
                .terminal_operation,
            magnetar_proto::consumer::ConsumerTerminalOperation::Open
        ));
    }

    fn control_plane_fixture_at(
        epoch: u64,
    ) -> (
        magnetar_proto::DagSnapshot,
        magnetar_proto::ConsumerAssignment,
    ) {
        let parent = "topic://public/default/scaled";
        let segment_topic = magnetar_proto::canonical_segment_topic(
            parent,
            magnetar_proto::KeyRange::FULL,
            magnetar_proto::SegmentId(1),
        )
        .expect("canonical segment topic");
        let dag = magnetar_proto::pb::ScalableTopicDag {
            epoch,
            segments: vec![magnetar_proto::pb::SegmentInfoProto {
                entry_bucket_splits: Vec::new(),
                segment_id: 1,
                hash_start: 0,
                hash_end: 65_535,
                state: magnetar_proto::pb::SegmentState::Active as i32,
                parent_ids: Vec::new(),
                child_ids: Vec::new(),
                created_at_epoch: 0,
                sealed_at_epoch: None,
                created_at_ms: 0,
                sealed_at_ms: None,
                legacy_topic_name: None,
            }],
            segment_brokers: vec![magnetar_proto::pb::SegmentBrokerAddress {
                segment_id: 1,
                broker_url: "pulsar://allowed.example:6650".to_owned(),
                broker_url_tls: None,
            }],
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
        };
        let snapshot = magnetar_proto::DagSnapshot::try_from_pb(&dag).expect("valid DAG");
        let assignment = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: epoch,
                segments: vec![magnetar_proto::pb::ScalableAssignedSegment {
                    bucket_ranges: Vec::new(),
                    segment_id: 1,
                    hash_start: 0,
                    hash_end: 65_535,
                    segment_topic,
                }],
            },
            parent,
        )
        .expect("valid assignment");
        (snapshot, assignment)
    }

    fn control_plane_fixture() -> (
        magnetar_proto::DagSnapshot,
        magnetar_proto::ConsumerAssignment,
    ) {
        control_plane_fixture_at(1)
    }

    fn sealed_parent_fixture() -> (
        magnetar_proto::DagSnapshot,
        magnetar_proto::ConsumerAssignment,
    ) {
        let parent = "topic://public/default/scaled";
        let segment = |segment_id, hash_start, hash_end, state, parents, children, sealed| {
            magnetar_proto::pb::SegmentInfoProto {
                entry_bucket_splits: Vec::new(),
                segment_id,
                hash_start,
                hash_end,
                state: state as i32,
                parent_ids: parents,
                child_ids: children,
                created_at_epoch: if segment_id == 1 { 0 } else { 2 },
                sealed_at_epoch: sealed,
                created_at_ms: 0,
                sealed_at_ms: sealed.map(|_| 0),
                legacy_topic_name: None,
            }
        };
        let dag = magnetar_proto::DagSnapshot::try_from_pb(&magnetar_proto::pb::ScalableTopicDag {
            epoch: 2,
            segments: vec![
                segment(
                    1,
                    0,
                    65_535,
                    magnetar_proto::pb::SegmentState::Sealed,
                    Vec::new(),
                    vec![2, 3],
                    Some(2),
                ),
                segment(
                    2,
                    0,
                    32_767,
                    magnetar_proto::pb::SegmentState::Active,
                    vec![1],
                    Vec::new(),
                    None,
                ),
                segment(
                    3,
                    32_768,
                    65_535,
                    magnetar_proto::pb::SegmentState::Active,
                    vec![1],
                    Vec::new(),
                    None,
                ),
            ],
            segment_brokers: (1..=3)
                .map(|segment_id| magnetar_proto::pb::SegmentBrokerAddress {
                    segment_id,
                    broker_url: "pulsar://allowed.example:6650".to_owned(),
                    broker_url_tls: None,
                })
                .collect(),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
        })
        .expect("valid sealed-parent DAG");
        let assignment = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: 2,
                segments: vec![magnetar_proto::pb::ScalableAssignedSegment {
                    bucket_ranges: Vec::new(),
                    segment_id: 1,
                    hash_start: 0,
                    hash_end: 65_535,
                    segment_topic: magnetar_proto::canonical_segment_topic(
                        parent,
                        magnetar_proto::KeyRange::FULL,
                        magnetar_proto::SegmentId(1),
                    )
                    .expect("canonical parent segment topic"),
                }],
            },
            parent,
        )
        .expect("valid sealed-parent assignment");
        (dag, assignment)
    }

    fn shared() -> Arc<ConnectionShared> {
        ConnectionShared::new(magnetar_proto::ConnectionConfig::default())
    }

    fn claim_dag(shared: &Arc<ConnectionShared>, session_id: u64) -> ScalableRoute {
        let epoch = shared.inner.lock().session_epoch();
        shared.scalable_routes.claim_at_epoch(
            shared.clone(),
            ScalableRouteKey::dag(session_id, magnetar_proto::ControllerIncarnation(epoch)),
            epoch,
        )
    }

    fn subscriber_with_allow_list() -> SegmentSubscriber<moonpool_core::TokioProviders> {
        let bootstrap = shared();
        let config = magnetar_proto::ConnectionConfig {
            redirect_url_allow_list: Some(magnetar_proto::RedirectUrlAllowList::Exact(vec![
                "pulsar://allowed.example:6650".to_owned(),
                "pulsar+ssl://allowed.example:6651".to_owned(),
            ])),
            ..Default::default()
        };
        let pool = ProxyConnectionPool::new(crate::pool::ConnectionFactory {
            addr: "allowed.example:6650".to_owned(),
            bootstrap_config: config,
            operation_retry: Arc::new(Mutex::new(magnetar_proto::OperationRetryConfig::default())),
            established_reattach_limit: Arc::new(Mutex::new(None)),
            handle_ids: Arc::new(magnetar_proto::HandleIdAllocator::new()),
            memory_limit: bootstrap.memory_limit.clone(),
            providers: moonpool_core::TokioProviders::new(),
            tls_config: None,
            service_url_provider: None,
            dns_resolver: None,
            schemeless_default_port: 6650,
            routing: Arc::default(),
        });
        SegmentSubscriber::new(
            bootstrap,
            pool,
            std::time::Duration::from_secs(1),
            crate::tokio_sleep_provider(),
        )
    }

    fn aggregate_inner_with_two_messages() -> Arc<StreamConsumerInner<moonpool_core::TokioProviders>>
    {
        let subscriber = subscriber_with_allow_list();
        let (snapshot, assignment) = control_plane_fixture();
        let source = assignment.segments()[0].source();
        let mut model = magnetar_proto::StreamConsumerModel::new(
            "topic://public/default/scaled".to_owned(),
            magnetar_proto::ConsumerInstanceId(42),
            magnetar_proto::ControllerIncarnation(1),
            magnetar_proto::OrderingMode::Strict,
            snapshot.clone(),
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024).expect("valid budget"),
        )
        .expect("aggregate model");
        let actions = model
            .apply_control_plane(snapshot, assignment)
            .expect("initial assignment");
        let generation = actions
            .iter()
            .find_map(|action| match action {
                magnetar_proto::StreamConsumerAction::OpenChild {
                    child_generation, ..
                } => Some(*child_generation),
                _ => None,
            })
            .expect("child open action");
        let mut actions = model
            .child_opened(source.segment_id(), generation)
            .expect("child opened");
        let mut queue = VecDeque::new();
        for entry_id in 1..=2 {
            let reservation = actions
                .iter()
                .find_map(|action| match action {
                    magnetar_proto::StreamConsumerAction::GrantFlow { reservation, .. } => {
                        Some(*reservation)
                    }
                    _ => None,
                })
                .expect("flow grant");
            let message = magnetar_proto::IncomingMessage {
                message_id: magnetar_proto::MessageId {
                    ledger_id: 1,
                    entry_id,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                },
                metadata: Arc::new(magnetar_proto::pb::MessageMetadata::default()),
                single_metadata: None,
                payload: bytes::Bytes::from_static(b"data"),
                redelivery_count: 0,
                broker_entry_metadata: None,
                arrived_at: std::time::Instant::now(),
            };
            let transition = model
                .message_arrived(
                    source.segment_id(),
                    generation,
                    reservation,
                    message.retained_bytes(),
                )
                .expect("message retained");
            let message_id_data = message.message_id.to_pb();
            queue.push_back(QueuedMessage {
                source: source.clone(),
                generation,
                message,
                delivery: QueuedDelivery::Fresh {
                    reservation: transition.retained,
                    message_id_data,
                },
            });
            actions = transition.actions;
        }
        Arc::new(StreamConsumerInner {
            subscriber,
            child_options: SegmentConsumerOptions {
                subscription: "workers".to_owned(),
                consumer_name: "worker-a".to_owned(),
                schema: magnetar_proto::pb::Schema::default(),

                max_uncompressed_message_size: magnetar_proto::MAX_FRAME_SIZE,
            },
            topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            state: Mutex::new(AggregateState {
                model,
                receive: magnetar_proto::StreamReceiveState::default(),
                children: BTreeMap::new(),
                flow_reservations: BTreeMap::new(),
                dispatch_permit_debt: BTreeMap::new(),
                queue,
                events: VecDeque::new(),
                pending_transactions: BTreeMap::new(),
                transaction_registrations: BTreeMap::new(),
                transaction_outcomes: BTreeMap::new(),
                settled_transaction_outcomes: VecDeque::new(),
                controller_registration: None,
                terminal_error: None,
                reconnect_requested: false,
                open_tasks: 0,
                close_state: AggregateCloseState::Open,
                close_error: None,
                tasks: Vec::new(),
            }),
            notify: Notify::new(),
            control_park_hook: None,
            transaction_outcome_park_hook: None,
        })
    }

    fn empty_aggregate_inner() -> Arc<StreamConsumerInner<moonpool_core::TokioProviders>> {
        let subscriber = subscriber_with_allow_list();
        let (snapshot, assignment) = control_plane_fixture();
        let mut model = magnetar_proto::StreamConsumerModel::new(
            "topic://public/default/scaled".to_owned(),
            magnetar_proto::ConsumerInstanceId(42),
            magnetar_proto::ControllerIncarnation(1),
            magnetar_proto::OrderingMode::BrokerManaged,
            snapshot.clone(),
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024).expect("valid budget"),
        )
        .expect("aggregate model");
        model
            .apply_control_plane(snapshot, assignment)
            .expect("initial control plane");
        Arc::new(StreamConsumerInner {
            subscriber,
            child_options: SegmentConsumerOptions {
                subscription: "workers".to_owned(),
                consumer_name: "worker-a".to_owned(),
                schema: magnetar_proto::pb::Schema::default(),

                max_uncompressed_message_size: magnetar_proto::MAX_FRAME_SIZE,
            },
            topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            state: Mutex::new(AggregateState {
                model,
                receive: magnetar_proto::StreamReceiveState::default(),
                children: BTreeMap::new(),
                flow_reservations: BTreeMap::new(),
                dispatch_permit_debt: BTreeMap::new(),
                queue: VecDeque::new(),
                events: VecDeque::new(),
                pending_transactions: BTreeMap::new(),
                transaction_registrations: BTreeMap::new(),
                transaction_outcomes: BTreeMap::new(),
                settled_transaction_outcomes: VecDeque::new(),
                controller_registration: None,
                terminal_error: None,
                reconnect_requested: false,
                open_tasks: 0,
                close_state: AggregateCloseState::Open,
                close_error: None,
                tasks: Vec::new(),
            }),
            notify: Notify::new(),
            control_park_hook: None,
            transaction_outcome_park_hook: None,
        })
    }

    async fn next_staged_command(
        shared: &Arc<ConnectionShared>,
    ) -> magnetar_proto::pb::BaseCommand {
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let mut staged = shared.inner.lock().poll_transmit();
                if !staged.is_empty() {
                    let command =
                        magnetar_proto::decode_one(&mut staged).expect("decode staged command");
                    assert!(staged.is_empty(), "one command was expected");
                    return command.command;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("command is staged before the bounded timeout")
    }

    fn send_broker_error(
        shared: &Arc<ConnectionShared>,
        request_id: u64,
        error_code: magnetar_proto::pb::ServerError,
        message: &str,
    ) {
        let error = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Error as i32,
            error: Some(magnetar_proto::pb::CommandError {
                request_id,
                error: error_code as i32,
                message: message.to_owned(),
            }),
            ..Default::default()
        };
        shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &encode(&error))
            .expect("inject broker error");
        shared.event_waker.notify_waiters();
    }

    #[tokio::test]
    async fn withdrawn_child_open_ignores_busy_and_other_broker_errors() {
        for error_code in [
            magnetar_proto::pb::ServerError::ConsumerBusy,
            magnetar_proto::pb::ServerError::MetadataError,
        ] {
            let inner = empty_aggregate_inner();
            let shared = inner.subscriber.bootstrap.clone();
            connect_shared(&shared);
            let (source, incarnation, generation) = {
                let state = inner.state.lock();
                let source = state
                    .model
                    .assignment()
                    .expect("initial assignment")
                    .segments()[0]
                    .source();
                (
                    source.clone(),
                    state.model.controller_incarnation(),
                    state
                        .model
                        .child_generation(&source)
                        .expect("initial child generation"),
                )
            };

            let mut opening = Box::pin(inner.open_child(source, incarnation, generation));
            std::future::poll_fn(|context| {
                assert!(std::future::Future::poll(opening.as_mut(), context).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let subscribe = next_staged_command(&shared)
                .await
                .subscribe
                .expect("opening stages Subscribe");
            let actions = inner
                .state
                .lock()
                .model
                .require_resync()
                .expect("withdraw pending child open");
            assert!(matches!(
                actions.as_slice(),
                [magnetar_proto::StreamConsumerAction::CancelOpen { .. }]
            ));

            send_broker_error(
                &shared,
                subscribe.request_id,
                error_code,
                "injected broker error",
            );
            tokio::time::timeout(std::time::Duration::from_secs(1), opening)
                .await
                .expect("stale open result is finalized")
                .expect("withdrawn open does not propagate a stale broker error");
            let state = inner.state.lock();
            assert_eq!(
                state.model.phase(),
                magnetar_proto::AggregatePhase::ResyncRequired
            );
            assert!(state.children.is_empty());
        }
    }

    #[tokio::test]
    async fn closing_during_child_open_reports_compensating_close_failure() {
        let inner = empty_aggregate_inner();
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let (source, incarnation, generation) = {
            let state = inner.state.lock();
            let source = state
                .model
                .assignment()
                .expect("initial assignment")
                .segments()[0]
                .source();
            (
                source.clone(),
                state.model.controller_incarnation(),
                state
                    .model
                    .child_generation(&source)
                    .expect("initial child generation"),
            )
        };
        inner.spawn_open_task(source, incarnation, generation);
        let subscribe = next_staged_command(&shared)
            .await
            .subscribe
            .expect("opening stages Subscribe");

        let mut closing = Box::pin(inner.close());
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(closing.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(inner.state.lock().close_state, AggregateCloseState::Closing);
        assert_eq!(inner.state.lock().open_tasks, 1);

        let success = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: subscribe.request_id,
                schema: None,
            }),
            ..Default::default()
        };
        shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &encode(&success))
            .expect("complete staged Subscribe");
        shared.event_waker.notify_waiters();

        let close = next_staged_command(&shared)
            .await
            .close_consumer
            .expect("cancelled consumer stages compensating Close");
        send_broker_error(
            &shared,
            close.request_id,
            magnetar_proto::pb::ServerError::MetadataError,
            "close failed",
        );
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), closing)
            .await
            .expect("aggregate close joins the cancelled open task");
        assert!(
            matches!(
                result,
                Err(StreamConsumerError::Failed(ref message)) if message.contains("close failed")
            ),
            "unexpected aggregate close result: {result:?}"
        );
        let state = inner.state.lock();
        assert_eq!(state.close_state, AggregateCloseState::Closed);
        assert!(
            state
                .close_error
                .as_deref()
                .is_some_and(|error| error.contains("close failed"))
        );
        assert!(state.children.is_empty());
    }

    fn attached_child_consumer(
        source: &magnetar_proto::SegmentSource,
        max_uncompressed_message_size: usize,
    ) -> (
        crate::Consumer<moonpool_core::TokioProviders>,
        Arc<ConnectionShared>,
    ) {
        let shared = connected_shared();
        let (handle, slot) = {
            let mut conn = shared.inner.lock();
            let request_id = conn.peek_next_request_id_for_test();
            let handle = conn.subscribe(magnetar_proto::SubscribeRequest {
                topic: source.topic().to_owned(),
                subscription: "workers".to_owned(),
                receiver_queue_size: 0,
                max_uncompressed_message_size,
                ..Default::default()
            });
            let slot = conn.consumer(handle).expect("child slot").clone();
            let _ = conn.poll_transmit();
            let success = magnetar_proto::pb::BaseCommand {
                r#type: magnetar_proto::pb::base_command::Type::Success as i32,
                success: Some(magnetar_proto::pb::CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            };
            conn.handle_bytes(std::time::Instant::now(), &encode(&success))
                .expect("establish child");
            assert!(conn.consume_initial_consumer_subscribe_completion(handle));
            while conn.poll_event().is_some() {}
            (handle, slot)
        };
        (
            crate::Consumer::<moonpool_core::TokioProviders>::assemble(
                shared.clone(),
                handle,
                slot,
                None,
                crate::tokio_sleep_provider(),
            ),
            shared,
        )
    }

    fn aggregate_inner_with_child_from(
        snapshot: magnetar_proto::DagSnapshot,
        assignment: magnetar_proto::ConsumerAssignment,
    ) -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        Arc<ConnectionShared>,
    ) {
        aggregate_inner_with_child_from_ordered(
            snapshot,
            assignment,
            magnetar_proto::OrderingMode::BrokerManaged,
        )
    }

    fn aggregate_inner_with_child_from_ordered(
        snapshot: magnetar_proto::DagSnapshot,
        assignment: magnetar_proto::ConsumerAssignment,
        ordering_mode: magnetar_proto::OrderingMode,
    ) -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        Arc<ConnectionShared>,
    ) {
        aggregate_inner_with_child_from_ordered_limits(
            snapshot,
            assignment,
            ordering_mode,
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024).expect("valid budget"),
            magnetar_proto::MAX_FRAME_SIZE,
        )
    }

    fn aggregate_inner_with_child_from_ordered_limits(
        snapshot: magnetar_proto::DagSnapshot,
        assignment: magnetar_proto::ConsumerAssignment,
        ordering_mode: magnetar_proto::OrderingMode,
        receiver_budget: magnetar_proto::ReceiverBudget,
        max_uncompressed_message_size: usize,
    ) -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        Arc<ConnectionShared>,
    ) {
        let subscriber = subscriber_with_allow_list();
        let source = assignment.segments()[0].source();
        let segment_id = source.segment_id();
        let mut model = magnetar_proto::StreamConsumerModel::new(
            "topic://public/default/scaled".to_owned(),
            magnetar_proto::ConsumerInstanceId(42),
            magnetar_proto::ControllerIncarnation(1),
            ordering_mode,
            snapshot.clone(),
            receiver_budget,
        )
        .expect("aggregate model");
        let open = model
            .apply_control_plane(snapshot, assignment)
            .expect("initial control plane");
        let generation = open
            .iter()
            .find_map(|action| match action {
                magnetar_proto::StreamConsumerAction::OpenChild {
                    child_generation, ..
                } => Some(*child_generation),
                _ => None,
            })
            .expect("child generation");
        let flow = model
            .child_opened(source.segment_id(), generation)
            .expect("child opened");
        let reservation = flow
            .iter()
            .find_map(|action| match action {
                magnetar_proto::StreamConsumerAction::GrantFlow { reservation, .. } => {
                    Some(*reservation)
                }
                _ => None,
            })
            .expect("flow reservation");

        let (child, child_shared) = attached_child_consumer(&source, max_uncompressed_message_size);
        let inner = Arc::new(StreamConsumerInner {
            subscriber,
            child_options: SegmentConsumerOptions {
                subscription: "workers".to_owned(),
                consumer_name: "worker-a".to_owned(),
                schema: magnetar_proto::pb::Schema::default(),

                max_uncompressed_message_size,
            },
            topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            state: Mutex::new(AggregateState {
                model,
                receive: magnetar_proto::StreamReceiveState::default(),
                children: BTreeMap::from([(
                    source.segment_id(),
                    ChildRuntime {
                        source,
                        generation,
                        consumer: child,
                    },
                )]),
                flow_reservations: BTreeMap::from([((segment_id, generation), reservation)]),
                dispatch_permit_debt: BTreeMap::new(),
                queue: VecDeque::new(),
                events: VecDeque::new(),
                pending_transactions: BTreeMap::new(),
                transaction_registrations: BTreeMap::new(),
                transaction_outcomes: BTreeMap::new(),
                settled_transaction_outcomes: VecDeque::new(),
                controller_registration: None,
                terminal_error: None,
                reconnect_requested: false,
                open_tasks: 0,
                close_state: AggregateCloseState::Open,
                close_error: None,
                tasks: Vec::new(),
            }),
            notify: Notify::new(),
            control_park_hook: None,
            transaction_outcome_park_hook: None,
        });
        (inner, child_shared)
    }

    fn aggregate_inner_with_child() -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        Arc<ConnectionShared>,
    ) {
        let (snapshot, assignment) = control_plane_fixture();
        aggregate_inner_with_child_from(snapshot, assignment)
    }

    fn aggregate_inner_with_child_limits(
        receiver_budget: magnetar_proto::ReceiverBudget,
        max_uncompressed_message_size: usize,
    ) -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        Arc<ConnectionShared>,
    ) {
        let (snapshot, assignment) = control_plane_fixture();
        aggregate_inner_with_child_from_ordered_limits(
            snapshot,
            assignment,
            magnetar_proto::OrderingMode::BrokerManaged,
            receiver_budget,
            max_uncompressed_message_size,
        )
    }

    #[test]
    fn claimed_event_has_exactly_one_owner() {
        let shared = shared();
        let route = claim_dag(&shared, 7);
        let event = ScalableEvent::DagWatchClosed {
            session_id: 7,
            reason: None,
        };
        assert!(shared.scalable_routes.publish(event).is_none());
        assert!(matches!(
            route.poll().expect("route open"),
            Some(ScalableEvent::DagWatchClosed { session_id: 7, .. })
        ));
    }

    #[test]
    fn unclaimed_event_stays_on_raw_path() {
        let shared = shared();
        let event = ScalableEvent::DagWatchClosed {
            session_id: 8,
            reason: None,
        };
        assert!(matches!(
            shared.scalable_routes.publish(event),
            Some(ScalableEvent::DagWatchClosed { session_id: 8, .. })
        ));
    }

    #[test]
    fn old_controller_incarnation_is_fenced() {
        let shared = shared();
        let epoch = shared.inner.lock().session_epoch();
        let route = shared.scalable_routes.claim_at_epoch(
            shared.clone(),
            ScalableRouteKey::consumer(9, magnetar_proto::ControllerIncarnation(2)),
            epoch,
        );
        let stale = ScalableEvent::ConsumerRejected {
            consumer_id: 9,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            reason: "stale".to_owned(),
        };
        assert!(shared.scalable_routes.publish(stale).is_none());
        assert!(route.poll().expect("route open").is_none());
    }

    #[test]
    fn buffered_event_is_fenced_after_connection_replacement() {
        let shared = shared();
        let route = claim_dag(&shared, 8);
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: 8,
                    reason: None,
                })
                .is_none()
        );
        shared.inner.lock().reset();

        assert!(matches!(
            route.poll(),
            Err(ScalableRouteError::ConnectionReplaced)
        ));
    }

    #[tokio::test]
    async fn restored_delivery_precedes_later_fresh_delivery() {
        let consumer = StreamConsumer {
            inner: aggregate_inner_with_two_messages(),
        };
        let first = consumer.receive().await.expect("first delivery");
        let second = consumer.receive().await.expect("second delivery");
        assert_eq!(first.message.message_id.entry_id, 1);
        assert_eq!(second.message.message_id.entry_id, 2);

        consumer
            .restore_deliveries(vec![second, first])
            .expect("restore cancelled deliveries in reverse order");

        let restored_first = consumer.receive().await.expect("first restored delivery");
        let restored_second = consumer.receive().await.expect("second restored delivery");
        assert_eq!(restored_first.message.message_id.entry_id, 1);
        assert_eq!(restored_first.token.dequeue_sequence().0, 0);
        assert_eq!(restored_second.message.message_id.entry_id, 2);
        assert_eq!(restored_second.token.dequeue_sequence().0, 1);

        let closing = StreamConsumer {
            inner: aggregate_inner_with_two_messages(),
        };
        let rejected = closing.receive().await.expect("delivery before close");
        closing.inner.state.lock().close_state = AggregateCloseState::Closing;
        assert!(matches!(
            closing.restore_deliveries(vec![rejected]),
            Err(StreamConsumerError::Closed)
        ));
        assert_eq!(closing.inner.state.lock().queue.len(), 1);

        let failed = StreamConsumer {
            inner: empty_aggregate_inner(),
        };
        failed.inner.state.lock().terminal_error = Some("retained receive failure".to_owned());
        assert!(matches!(
            failed.receive().await,
            Err(StreamConsumerError::Failed(message)) if message == "retained receive failure"
        ));
    }

    #[tokio::test]
    async fn delivery_without_flow_reservation_fails_without_queue_mutation() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        inner.state.lock().flow_reservations.clear();
        let session_epoch = child_shared.inner.lock().session_epoch();
        assert!(matches!(
            inner
                .message_arrived(
                    child.source.clone(),
                    child.generation,
                    session_epoch,
                    &child.consumer,
                    deferred_message(
                        7,
                        magnetar_proto::pb::MessageMetadata::default(),
                        bytes::Bytes::from_static(b"missing-flow"),
                        1,
                    ),
                )
                .await,
            Err(StreamConsumerError::Failed(message))
                if message.contains("without an aggregate FLOW reservation")
        ));
        assert!(inner.state.lock().queue.is_empty());
    }

    #[tokio::test]
    async fn discard_policy_on_attached_child_fails_before_queueing() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("attached child")
            .clone();
        // Ordinary subscriptions can select Discard; scalable opening selects
        // Fail. Exercise the aggregate's defensive response to a changed slot.
        child_shared
            .inner
            .lock()
            .consumer(child.consumer.handle())
            .expect("child slot")
            .state
            .lock()
            .crypto_failure_action = magnetar_proto::CryptoFailureAction::Discard;
        let session_epoch = child_shared.inner.lock().session_epoch();
        let result = inner
            .message_arrived(
                child.source,
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    7,
                    magnetar_proto::pb::MessageMetadata {
                        encryption_keys: vec![magnetar_proto::pb::EncryptionKeys::default()],
                        ..Default::default()
                    },
                    bytes::Bytes::from_static(b"ciphertext"),
                    1,
                ),
            )
            .await;
        assert!(matches!(
            result,
            Err(StreamConsumerError::Failed(message)) if message == DISCARD_POLICY_ERROR
        ));
        assert!(inner.state.lock().queue.is_empty());
    }

    #[tokio::test]
    async fn failed_delivery_restoration_requests_resynchronization() {
        let inner = empty_aggregate_inner();
        let consumer = StreamConsumer {
            inner: inner.clone(),
        };

        consumer.delivery_restoration_failed(&StreamConsumerError::Failed(
            "stale cancellation authority".to_owned(),
        ));

        let state = inner.state.lock();
        assert_eq!(
            state.model.phase(),
            magnetar_proto::AggregatePhase::ResyncRequired
        );
        assert!(state.reconnect_requested);
        assert!(matches!(
            state.events.back(),
            Some(StreamConsumerEvent::ResyncRequired { reason })
                if reason.contains("delivery restoration failed")
        ));
        let event_count = state.events.len();
        drop(state);

        inner.state.lock().close_state = AggregateCloseState::Closing;
        inner.request_resync("ignored after close".to_owned());

        let state = inner.state.lock();
        assert_eq!(state.events.len(), event_count);
        assert_eq!(
            state.model.phase(),
            magnetar_proto::AggregatePhase::ResyncRequired
        );
        assert!(state.reconnect_requested);
    }

    #[test]
    fn resync_generation_exhaustion_records_terminal_error() {
        let inner = empty_aggregate_inner();
        let generation = inner.state.lock().model.generation();
        inner
            .state
            .lock()
            .model
            .set_delivery_epoch_for_test(magnetar_proto::DeliveryEpoch(u64::MAX));

        inner.request_resync("generation boundary".to_owned());

        let state = inner.state.lock();
        assert_eq!(
            state.terminal_error.as_deref(),
            Some("stream-consumer generation exhausted")
        );
        assert_eq!(state.model.phase(), magnetar_proto::AggregatePhase::Open);
        assert_eq!(state.model.generation(), generation);
        assert!(state.reconnect_requested);
        assert!(matches!(
            state.events.back(),
            Some(StreamConsumerEvent::ResyncRequired { reason }) if reason == "generation boundary"
        ));
    }

    #[tokio::test]
    async fn closing_aggregate_rejects_new_child_work() {
        let (inner, _child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("attached child")
            .clone();
        let stop_flow = magnetar_proto::StreamConsumerAction::StopFlow {
            source: child.source.clone(),
            controller_incarnation: magnetar_proto::ControllerIncarnation(1),
            child_generation: child.generation,
        };
        inner.state.lock().close_state = AggregateCloseState::Closing;

        inner.spawn_open_task(
            child.source.clone(),
            magnetar_proto::ControllerIncarnation(1),
            child.generation,
        );
        inner.spawn_child_task(child.source, child.generation, child.consumer);
        inner.spawn_actions(vec![stop_flow]);

        let state = inner.state.lock();
        assert_eq!(state.open_tasks, 0);
        assert!(state.tasks.is_empty());
        assert_eq!(state.children.len(), 1);
    }

    #[tokio::test]
    async fn parked_route_is_woken_after_connection_replacement() {
        let shared = shared();
        let route = claim_dag(&shared, 18);
        let mut next = Box::pin(route.next());
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(next.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;

        shared.inner.lock().reset();
        crate::driver::notify_scalable_connection_replaced(&shared);

        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), next)
                .await
                .expect("replacement wake must resolve the parked route"),
            Err(ScalableRouteError::ConnectionReplaced)
        ));
    }

    #[tokio::test]
    async fn cancelled_dag_setup_closes_staged_protocol_session() {
        let subscriber = subscriber_with_allow_list();
        connect_shared(&subscriber.bootstrap);
        let mut open = Box::pin(subscriber.open_dag_session("topic://public/default/scaled"));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(open.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        assert!(subscriber.bootstrap.inner.lock().dag_snapshot(1).is_some());

        drop(open);

        assert!(subscriber.bootstrap.inner.lock().dag_snapshot(1).is_none());
    }

    #[tokio::test]
    async fn dag_delta_before_baseline_is_rejected() {
        let subscriber = subscriber_with_allow_list();
        connect_shared(&subscriber.bootstrap);
        let mut open = Box::pin(subscriber.open_dag_session("topic://public/default/scaled"));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(open.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        let (snapshot, _) = control_plane_fixture_at(2);
        assert!(
            subscriber
                .bootstrap
                .scalable_routes
                .publish(ScalableEvent::DagUpdated {
                    session_id: 1,
                    delta: magnetar_proto::DagDelta {
                        epoch: 2,
                        added: Vec::new(),
                        removed: Vec::new(),
                        split_events: Vec::new(),
                        merge_events: Vec::new(),
                    },
                    snapshot,
                })
                .is_none()
        );

        assert!(matches!(
            open.await,
            Err(ClientError::Other(message))
                if message.contains("unexpected scalable DAG baseline event")
        ));
        assert!(subscriber.bootstrap.inner.lock().dag_snapshot(1).is_none());
    }

    #[tokio::test]
    async fn cancelled_controller_setup_removes_protocol_registration() {
        let subscriber = subscriber_with_allow_list();
        connect_shared(&subscriber.bootstrap);
        let (snapshot, _) = control_plane_fixture();
        let dag = DagSession {
            shared: subscriber.bootstrap.clone(),
            route: claim_dag(&subscriber.bootstrap, 41),
            session_id: 41,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let consumer_id = 73;
        let mut open = Box::pin(subscriber.open_controller_session_with_id(
            &dag,
            "workers",
            "worker-a",
            consumer_id,
        ));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(open.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;

        drop(open);

        assert!(
            !subscriber
                .bootstrap
                .inner
                .lock()
                .remove_scalable_consumer_registration(
                    consumer_id,
                    magnetar_proto::ControllerIncarnation(1),
                )
        );
    }

    fn settled_controller_session(
        shared: &Arc<ConnectionShared>,
        incarnation: magnetar_proto::ControllerIncarnation,
    ) -> ControllerSession {
        let assignment = control_plane_fixture().1;
        {
            let mut conn = shared.inner.lock();
            let request = conn
                .scalable_topic_subscribe(
                    "topic://public/default/scaled",
                    "workers",
                    "worker-a",
                    42,
                    magnetar_proto::ScalableConsumerType::Stream,
                    incarnation,
                )
                .expect("admit controller registration");
            let _ = conn.poll_transmit();
            conn.handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse
                        as i32,
                    scalable_topic_subscribe_response: Some(
                        magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                            request_id: request.0,
                            assignment: Some(assignment.to_pb()),
                            error: None,
                            message: None,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .expect("settle controller registration");
            while conn.poll_event().is_some() {}
        }
        let epoch = shared.inner.lock().session_epoch();
        ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: shared.clone(),
            route: shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(42, incarnation),
                epoch,
            ),
            consumer_id: 42,
            incarnation,
            assignment,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        }
    }

    #[tokio::test]
    async fn controller_retry_preserves_member_until_terminal_close() {
        let subscriber = subscriber_with_allow_list();
        let shared = subscriber.bootstrap.clone();
        connect_shared(&shared);
        let mut previous =
            settled_controller_session(&shared, magnetar_proto::ControllerIncarnation(0));
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 41),
            session_id: 41,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        for incarnation in 1..=2 {
            let mut retry = Box::pin(subscriber.handoff_controller_session(&dag, &mut previous));
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(retry.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let mut bytes = shared.inner.lock().poll_transmit();
            let subscribe = magnetar_proto::decode_one(&mut bytes)
                .expect("retry subscribe")
                .command
                .scalable_topic_subscribe
                .expect("subscribe body");
            assert!(bytes.is_empty());
            {
                let mut conn = shared.inner.lock();
                conn.handle_bytes(
                    std::time::Instant::now(),
                    &encode(&magnetar_proto::pb::BaseCommand {
                        r#type:
                            magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse
                                as i32,
                        scalable_topic_subscribe_response: Some(
                            magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                                request_id: subscribe.request_id,
                                assignment: None,
                                error: Some(
                                    magnetar_proto::pb::ServerError::AuthorizationError as i32,
                                ),
                                message: Some("reconnect authorization failed".to_owned()),
                            },
                        ),
                        ..Default::default()
                    }),
                )
                .expect("failed retry response");
                while conn.poll_event().is_some() {}
            }
            assert!(
                shared
                    .scalable_routes
                    .publish(ScalableEvent::ConsumerRejected {
                        consumer_id: 42,
                        incarnation: magnetar_proto::ControllerIncarnation(incarnation),
                        reason: "reconnect authorization failed".to_owned(),
                    })
                    .is_none()
            );
            assert!(matches!(
                retry.await,
                Err(ClientError::ScalableAssignmentRejected { .. })
            ));
            assert!(
                shared.inner.lock().poll_transmit().is_empty(),
                "a failed owned retry must not unregister the logical member"
            );
            assert!(
                shared
                    .inner
                    .lock()
                    .scalable_consumer_assignment(42)
                    .is_none()
            );
            assert_eq!(previous.cleanup_candidates.len(), 1);
            assert_eq!(
                previous.cleanup_candidates[0].incarnation,
                magnetar_proto::ControllerIncarnation(incarnation)
            );
        }
        previous.close();
        drop(previous);
        let mut bytes = shared.inner.lock().poll_transmit();
        assert_eq!(
            magnetar_proto::decode_one(&mut bytes)
                .expect("terminal leave after failed retries")
                .command
                .r#type,
            magnetar_proto::pb::base_command::Type::ScalableTopicUnsubscribe as i32
        );
        assert!(
            bytes.is_empty(),
            "terminal leave remains singleflight after retry failures"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn controller_handoff_retains_other_connection_cleanup_after_failure_or_timeout() {
        for timeout in [false, true] {
            let subscriber = subscriber_with_allow_list();
            let original = subscriber.bootstrap.clone();
            connect_shared(&original);
            let mut previous =
                settled_controller_session(&original, magnetar_proto::ControllerIncarnation(0));
            let mut other_subscriber = subscriber_with_allow_list();
            other_subscriber.operation_timeout = std::time::Duration::from_secs(1);
            let other = other_subscriber.bootstrap.clone();
            connect_shared(&other);
            let dag = DagSession {
                shared: original.clone(),
                route: claim_dag(&original, 41),
                session_id: 41,
                requested_topic: "topic://public/default/scaled".to_owned(),
                resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
                controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
                controller_broker_url_tls: None,
                snapshot: control_plane_fixture().0,
                closed: true,
            };
            let mut attempt =
                Box::pin(other_subscriber.handoff_controller_session(&dag, &mut previous));
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(attempt.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let request = magnetar_proto::decode_one(&mut other.inner.lock().poll_transmit())
                .expect("other connection admission")
                .command
                .scalable_topic_subscribe
                .expect("subscribe");
            if timeout {
                tokio::time::advance(std::time::Duration::from_secs(1)).await;
                assert!(attempt.await.is_err());
            } else {
                other.inner.lock().handle_bytes(std::time::Instant::now(), &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse as i32,
                    scalable_topic_subscribe_response: Some(magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                        request_id: request.request_id, assignment: None,
                        error: Some(magnetar_proto::pb::ServerError::AuthorizationError as i32), message: Some("authorization rejected before registration".to_owned()),
                    }), ..Default::default()
                })).expect("other connection rejection");
                while other.inner.lock().poll_event().is_some() {}
                assert!(
                    other
                        .scalable_routes
                        .publish(ScalableEvent::ConsumerRejected {
                            consumer_id: 42,
                            incarnation: magnetar_proto::ControllerIncarnation(1),
                            reason: "authorization rejected before registration".to_owned(),
                        })
                        .is_none()
                );
                assert!(matches!(
                    attempt.await,
                    Err(ClientError::ScalableAssignmentRejected { .. })
                ));
            }
            assert!(
                original
                    .inner
                    .lock()
                    .scalable_consumer_assignment(42)
                    .is_some(),
                "an unsuccessful new connection must retain the original cleanup owner"
            );
            assert!(original.inner.lock().poll_transmit().is_empty());
            assert!(
                other.inner.lock().poll_transmit().is_empty(),
                "retry must not leave the logical member"
            );
            assert_eq!(previous.cleanup_candidates.len(), 1);
            let mut resumed = Box::pin(subscriber.handoff_controller_session(&dag, &mut previous));
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(resumed.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let resumed_request =
                magnetar_proto::decode_one(&mut original.inner.lock().poll_transmit())
                    .expect("resumed admission")
                    .command
                    .scalable_topic_subscribe
                    .expect("subscribe");
            original
                .inner
                .lock()
                .handle_bytes(
                    std::time::Instant::now(),
                    &encode(&magnetar_proto::pb::BaseCommand {
                        r#type:
                            magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse
                                as i32,
                        scalable_topic_subscribe_response: Some(
                            magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                                request_id: resumed_request.request_id,
                                assignment: Some(control_plane_fixture().1.to_pb()),
                                error: None,
                                message: None,
                            },
                        ),
                        ..Default::default()
                    }),
                )
                .expect("resumed response");
            while original.inner.lock().poll_event().is_some() {}
            assert!(
                original
                    .scalable_routes
                    .publish(ScalableEvent::ConsumerAssigned {
                        consumer_id: 42,
                        incarnation: magnetar_proto::ControllerIncarnation(1),
                        assignment: control_plane_fixture().1,
                    })
                    .is_none()
            );
            let replacement = resumed
                .await
                .expect("confirmed handoff after unsuccessful other connection");
            drop(previous);
            assert_eq!(replacement.cleanup_candidates.len(), 1);
            assert!(Arc::ptr_eq(
                &replacement.cleanup_candidates[0].shared,
                &other
            ));
            assert!(original.inner.lock().poll_transmit().is_empty());
            assert!(other.inner.lock().poll_transmit().is_empty());
            replacement.close();
            drop(replacement);
            let mut original_leave = original.inner.lock().poll_transmit();
            assert_eq!(
                magnetar_proto::decode_one(&mut original_leave)
                    .expect("terminal current leave")
                    .command
                    .scalable_topic_unsubscribe
                    .expect("leave")
                    .consumer_id,
                42
            );
            assert!(original_leave.is_empty());
            if timeout {
                assert!(
                    other.inner.lock().poll_transmit().is_empty(),
                    "terminal leave must follow the unresolved other subscribe"
                );
                other.inner.lock().handle_bytes(std::time::Instant::now(), &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse as i32,
                    scalable_topic_subscribe_response: Some(magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                        request_id: request.request_id, assignment: Some(control_plane_fixture().1.to_pb()), error: None, message: None,
                    }), ..Default::default()
                })).expect("late success after resumed member closes");
                assert!(
                    other.inner.lock().poll_event().is_none(),
                    "late authority must not resurrect after terminal close"
                );
            }
            let mut other_leave = other.inner.lock().poll_transmit();
            assert_eq!(
                magnetar_proto::decode_one(&mut other_leave)
                    .expect("terminal retained other connection leave")
                    .command
                    .scalable_topic_unsubscribe
                    .expect("leave")
                    .consumer_id,
                42
            );
            assert!(other_leave.is_empty());
            assert!(
                original
                    .inner
                    .lock()
                    .scalable_consumer_assignment(42)
                    .is_none()
            );
            assert!(
                other
                    .inner
                    .lock()
                    .scalable_consumer_assignment(42)
                    .is_none()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn control_plane_open_uses_one_deadline_across_lookup_and_registration() {
        let subscriber = subscriber_with_allow_list();
        let shared = subscriber.bootstrap.clone();
        connect_shared(&shared);
        let started = tokio::time::Instant::now();
        let mut open = Box::pin(subscriber.open_control_plane(
            "topic://public/default/scaled",
            "workers",
            "worker-a",
        ));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(open.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = magnetar_proto::decode_one(&mut bytes)
            .expect("initial lookup")
            .command
            .scalable_topic_lookup
            .expect("lookup body");
        assert!(bytes.is_empty());
        tokio::time::advance(std::time::Duration::from_millis(600)).await;
        let snapshot = control_plane_fixture().0;
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup.session_id,
                    resolved_topic_name: Some(lookup.topic),
                    controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
                    controller_broker_url_tls: None,
                    segments: snapshot.segments(),
                    epoch: 1,
                    snapshot,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(open.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let subscribe = magnetar_proto::decode_one(&mut bytes)
            .expect("registration after lookup")
            .command
            .scalable_topic_subscribe
            .expect("registration body");
        assert!(bytes.is_empty());
        tokio::time::advance(std::time::Duration::from_millis(400)).await;
        assert!(matches!(
            open.await,
            Err(ClientError::ControllerUnavailable)
        ));
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(1));
        assert!(
            shared
                .inner
                .lock()
                .dag_snapshot(lookup.session_id)
                .is_none()
        );
        assert!(
            shared
                .inner
                .lock()
                .scalable_consumer_assignment(subscribe.consumer_id)
                .is_none()
        );
        assert!(shared.scalable_routes.state.lock().routes.is_empty());
        let mut bytes = shared.inner.lock().poll_transmit();
        let close = magnetar_proto::decode_one(&mut bytes)
            .expect("deadline closes only DAG immediately")
            .command
            .scalable_topic_close
            .expect("DAG close body");
        assert_eq!(close.session_id, lookup.session_id);
        assert!(
            bytes.is_empty(),
            "leave waits for the admitted subscribe response"
        );
        let late_response = encode(&magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse as i32,
            scalable_topic_subscribe_response: Some(
                magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                    request_id: subscribe.request_id,
                    assignment: Some(control_plane_fixture().1.to_pb()),
                    error: None,
                    message: None,
                },
            ),
            ..Default::default()
        });
        shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &late_response)
            .expect("late successful registration response");
        let mut bytes = shared.inner.lock().poll_transmit();
        let leave = magnetar_proto::decode_one(&mut bytes)
            .expect("leave after late response")
            .command
            .scalable_topic_unsubscribe
            .expect("leave body");
        assert_eq!(leave.consumer_id, subscribe.consumer_id);
        assert!(bytes.is_empty());
        assert!(
            shared
                .inner
                .lock()
                .scalable_consumer_assignment(subscribe.consumer_id)
                .is_none()
        );
        assert!(shared.scalable_routes.state.lock().routes.is_empty());
        shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &late_response)
            .expect("duplicate late response is ignored");
        assert!(shared.inner.lock().poll_transmit().is_empty());
        assert!(shared.scalable_routes.state.lock().routes.is_empty());
    }

    #[tokio::test]
    async fn terminal_connection_during_reconnect_epoch_alignment_fails_closed() {
        let inner = empty_aggregate_inner();
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let previous =
            settled_controller_session(&shared, magnetar_proto::ControllerIncarnation(0));
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 41),
            session_id: 41,
            requested_topic: inner.topic.clone(),
            resolved_topic_name: Some(inner.topic.clone()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        let mut reconnect = Box::pin(inner.reconnect_control_plane(dag, previous));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement lookup")
            .command
            .scalable_topic_lookup
            .expect("lookup body");
        assert!(bytes.is_empty());
        let snapshot = control_plane_fixture_at(2).0;
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup.session_id,
                    resolved_topic_name: Some(inner.topic.clone()),
                    controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
                    controller_broker_url_tls: None,
                    segments: snapshot.segments(),
                    epoch: 2,
                    snapshot,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let subscribe = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement registration")
            .command
            .scalable_topic_subscribe
            .expect("registration body");
        assert!(bytes.is_empty());
        shared
            .inner
            .lock()
            .handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse
                        as i32,
                    scalable_topic_subscribe_response: Some(
                        magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                            request_id: subscribe.request_id,
                            assignment: Some(control_plane_fixture().1.to_pb()),
                            error: None,
                            message: None,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .expect("successful older-epoch assignment");
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::ConsumerAssigned {
                    consumer_id: subscribe.consumer_id,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    assignment: control_plane_fixture().1,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(inner.state.lock().model.status().layout_epoch(), 1);
        assert!(
            shared.inner.lock().poll_transmit().is_empty(),
            "alignment must not issue another open"
        );
        shared
            .inner
            .lock()
            .fail_all_pending("terminal during epoch alignment");
        shared.mark_no_driver();
        shared.scalable_routes.close_all();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), reconnect)
                .await
                .expect("terminal alignment resolves")
                .is_none()
        );
        assert!(inner.state.lock().terminal_error.is_some());
        assert!(matches!(
            inner.state.lock().model.phase(),
            magnetar_proto::AggregatePhase::Closing | magnetar_proto::AggregatePhase::Closed
        ));
        assert!(shared.scalable_routes.state.lock().routes.is_empty());
        let mut bytes = shared.inner.lock().poll_transmit();
        let close = magnetar_proto::decode_one(&mut bytes)
            .expect("terminal DAG cleanup")
            .command
            .scalable_topic_close
            .expect("DAG close body");
        assert_eq!(close.session_id, lookup.session_id);
        let leave = magnetar_proto::decode_one(&mut bytes)
            .expect("terminal registration cleanup")
            .command
            .scalable_topic_unsubscribe
            .expect("leave body");
        assert_eq!(leave.consumer_id, subscribe.consumer_id);
        assert!(
            bytes.is_empty(),
            "only the two exact cleanups, no Lookup or Subscribe replay"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_during_reconnect_backoff_prevents_control_plane_retry() {
        use std::task::Poll;

        use magnetar_proto::{AggregatePhase, ControllerIncarnation};

        let inner = empty_aggregate_inner();
        let consumer = StreamConsumer {
            inner: Arc::clone(&inner),
        };
        let shared = Arc::clone(&inner.subscriber.bootstrap);
        connect_shared(&shared);
        let previous = settled_controller_session(&shared, ControllerIncarnation(0));
        let dag = DagSession {
            shared: Arc::clone(&shared),
            route: claim_dag(&shared, 41),
            session_id: 41,
            requested_topic: ToOwned::to_owned(&inner.topic),
            resolved_topic_name: Some(ToOwned::to_owned(&inner.topic)),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        let mut reconnect = Box::pin(inner.reconnect_control_plane(dag, previous));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement lookup")
            .command
            .scalable_topic_lookup
            .expect("lookup body");
        assert!(bytes.is_empty());
        shared
            .inner
            .lock()
            .handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicUpdate as i32,
                    scalable_topic_update: Some(magnetar_proto::pb::CommandScalableTopicUpdate {
                        session_id: lookup.session_id,
                        error: Some(magnetar_proto::pb::ServerError::ServiceNotReady as i32),
                        message: Some("replacement lookup temporarily unavailable".to_owned()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .expect("correlated recoverable lookup rejection");
        crate::driver::drain_scalable_events_for_test(&shared);
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(matches!(consumer.next_event().await,
            Ok(Some(StreamConsumerEvent::ResyncRequired { reason }))
            if reason.contains("replacement lookup temporarily unavailable")));
        let leave_request = {
            let mut conn = shared.inner.lock();
            assert!(conn.poll_transmit().is_empty());
            assert!(conn.scalable_consumer_assignment(42).is_some());
            conn.peek_next_request_id_for_test()
        };
        let mut close = Box::pin(consumer.close());
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(close.as_mut(), cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(matches!(
            consumer.status().phase(),
            AggregatePhase::Closing | AggregatePhase::Closed
        ));
        tokio::time::advance(std::time::Duration::from_millis(100)).await;
        std::future::poll_fn(|cx| {
            assert!(matches!(
                std::future::Future::poll(reconnect.as_mut(), cx),
                Poll::Ready(None)
            ));
            Poll::Ready(())
        })
        .await;
        close.await.expect("aggregate close");
        let mut bytes = shared.inner.lock().poll_transmit();
        let leave = magnetar_proto::decode_one(&mut bytes)
            .expect("terminal controller leave")
            .command
            .scalable_topic_unsubscribe
            .expect("leave body");
        assert_eq!((leave.consumer_id, leave.request_id), (42, leave_request));
        assert!(
            bytes.is_empty(),
            "close must not issue a retry Lookup or Subscribe"
        );
        {
            let conn = shared.inner.lock();
            assert!(conn.scalable_consumer_assignment(42).is_none());
        }
        assert!(shared.scalable_routes.state.lock().routes.is_empty());
        let status = consumer.status();
        assert_eq!(status.phase(), AggregatePhase::Closed);
        assert_eq!(status.receiver_budget_used(), 0);
    }

    fn complete_controller_assignment(
        shared: &Arc<ConnectionShared>,
        request_id: u64,
        assignment: magnetar_proto::pb::ScalableConsumerAssignment,
    ) {
        use magnetar_proto::pb::base_command::Type;
        use magnetar_proto::pb::{BaseCommand, CommandScalableTopicSubscribeResponse};
        let response = encode(&BaseCommand {
            r#type: Type::ScalableTopicSubscribeResponse as i32,
            scalable_topic_subscribe_response: Some(CommandScalableTopicSubscribeResponse {
                request_id,
                assignment: Some(assignment),
                error: None,
                message: None,
            }),
            ..Default::default()
        });
        shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &response)
            .expect("valid correlated controller response");
        crate::driver::drain_scalable_events_for_test(shared);
    }

    fn assert_control_plane_released(
        shared: &Arc<ConnectionShared>,
        consumer_id: u64,
        session_id: u64,
    ) {
        let mut bytes = shared.inner.lock().poll_transmit();
        let leave = magnetar_proto::decode_one(&mut bytes)
            .expect("terminal registration leave")
            .command
            .scalable_topic_unsubscribe
            .expect("leave body");
        assert_eq!(leave.consumer_id, consumer_id);
        let close = magnetar_proto::decode_one(&mut bytes)
            .expect("terminal DAG close")
            .command
            .scalable_topic_close
            .expect("close body");
        assert_eq!(close.session_id, session_id);
        assert!(
            bytes.is_empty(),
            "only exact leave and DAG close; no child or control-plane replay"
        );
        let conn = shared.inner.lock();
        assert!(conn.dag_snapshot(session_id).is_none());
        assert!(conn.scalable_consumer_assignment(consumer_id).is_none());
        assert!(shared.scalable_routes.state.lock().routes.is_empty());
    }

    #[tokio::test]
    async fn aggregate_open_rejects_noncanonical_resolved_parent_and_releases_sessions() {
        use magnetar_proto::{
            self as proto, ReceiverBudget, SegmentTopicError, StreamConsumerModelError,
        };
        use proto::pb::ScalableConsumerAssignment;
        let subscriber = subscriber_with_allow_list();
        let shared = Arc::clone(&subscriber.bootstrap);
        let routes = &shared.scalable_routes;
        connect_shared(&shared);
        let parent = "persistent://public/default/scaled";
        let mut open = Box::pin(subscriber.subscribe_stream_consumer(StreamConsumerOptions {
            topic: parent.to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
            schema: proto::pb::Schema::default(),
            receiver_budget: ReceiverBudget::bytes(16 * 1024 * 1024).expect("budget"),
            max_uncompressed_message_size: magnetar_proto::MAX_FRAME_SIZE,
            ordering_mode: proto::OrderingMode::BrokerManaged,
        }));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(open.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = proto::decode_one(&mut bytes)
            .expect("lookup")
            .command
            .scalable_topic_lookup
            .expect("lookup body");
        assert_eq!(lookup.topic, parent);
        assert!(bytes.is_empty());
        let snapshot = control_plane_fixture().0;
        assert!(
            routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup.session_id,
                    resolved_topic_name: Some(parent.to_owned()),
                    controller_broker_url: None,
                    controller_broker_url_tls: None,
                    epoch: snapshot.epoch(),
                    segments: snapshot.segments(),
                    snapshot,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(open.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let subscribe = proto::decode_one(&mut bytes)
            .expect("subscribe")
            .command
            .scalable_topic_subscribe
            .expect("subscribe body");
        assert_eq!(subscribe.topic, parent);
        assert!(bytes.is_empty());
        complete_controller_assignment(
            &shared,
            subscribe.request_id,
            ScalableConsumerAssignment {
                layout_epoch: 1,
                segments: Vec::new(),
            },
        );
        assert!(
            matches!(tokio::time::timeout(std::time::Duration::from_secs(1), open).await.expect("open resolves"),
            Err(StreamConsumerError::Model(StreamConsumerModelError::SegmentTopic(SegmentTopicError::InvalidParent { topic }))) if topic == parent)
        );
        assert_control_plane_released(&shared, subscribe.consumer_id, lookup.session_id);
    }

    #[tokio::test]
    async fn reconnect_rejects_assignment_for_a_segment_absent_from_its_dag() {
        use magnetar_proto::{self as proto, AttachmentError, SegmentId};
        let inner = empty_aggregate_inner();
        let shared = Arc::clone(&inner.subscriber.bootstrap);
        let routes = &shared.scalable_routes;
        connect_shared(&shared);
        let incarnation = shared
            .allocate_controller_incarnation()
            .expect("initial incarnation");
        assert_eq!(
            incarnation,
            inner.state.lock().model.controller_incarnation()
        );
        let previous = settled_controller_session(&shared, incarnation);
        let actions = inner
            .state
            .lock()
            .model
            .require_resync()
            .expect("fence initial baseline");
        inner
            .execute_actions(actions)
            .await
            .expect("settle cancelled initial open");
        let dag = DagSession {
            shared: Arc::clone(&shared),
            route: claim_dag(&shared, 41),
            session_id: 41,
            requested_topic: ToOwned::to_owned(&inner.topic),
            resolved_topic_name: Some(ToOwned::to_owned(&inner.topic)),
            controller_broker_url: None,
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        let mut reconnect = Box::pin(inner.reconnect_control_plane(dag, previous));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = proto::decode_one(&mut bytes)
            .expect("replacement lookup")
            .command
            .scalable_topic_lookup
            .expect("lookup body");
        assert!(bytes.is_empty());
        let snapshot = control_plane_fixture().0;
        assert!(
            routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup.session_id,
                    resolved_topic_name: Some(ToOwned::to_owned(&inner.topic)),
                    controller_broker_url: None,
                    controller_broker_url_tls: None,
                    epoch: snapshot.epoch(),
                    segments: snapshot.segments(),
                    snapshot,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let subscribe = proto::decode_one(&mut bytes)
            .expect("replacement subscribe")
            .command
            .scalable_topic_subscribe
            .expect("subscribe body");
        assert_eq!(subscribe.consumer_id, 42);
        assert!(bytes.is_empty());
        let mut assignment = control_plane_fixture().1.to_pb();
        assignment.segments[0].segment_id = 99;
        assignment.segments[0].segment_topic =
            proto::canonical_segment_topic(&inner.topic, proto::KeyRange::FULL, SegmentId(99))
                .expect("canonical attachment");
        complete_controller_assignment(&shared, subscribe.request_id, assignment);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), reconnect)
                .await
                .expect("rejection resolves")
                .is_none()
        );
        let expected = AttachmentError::UnknownSegment {
            segment_id: SegmentId(99),
        }
        .to_string();
        let state = inner.state.lock();
        assert_eq!(state.terminal_error.as_deref(), Some(expected.as_str()));
        assert_eq!(state.model.controller_incarnation(), incarnation);
        assert_eq!(state.model.status().receiver_budget_used(), 0);
        assert!(state.children.is_empty());
        drop(state);
        assert_control_plane_released(&shared, subscribe.consumer_id, lookup.session_id);
    }

    #[tokio::test]
    async fn aggregate_reconnect_retains_membership_while_reopening_control_plane() {
        let inner = empty_aggregate_inner();
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let previous =
            settled_controller_session(&shared, magnetar_proto::ControllerIncarnation(0));
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 41),
            session_id: 41,
            requested_topic: inner.topic.clone(),
            resolved_topic_name: Some(inner.topic.clone()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        let mut reconnect = Box::pin(inner.reconnect_control_plane(dag, previous));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement lookup")
            .command;
        assert_eq!(
            lookup.r#type,
            magnetar_proto::pb::base_command::Type::ScalableTopicLookup as i32,
            "aggregate resynchronization must not unregister its logical member"
        );
        assert!(bytes.is_empty());
        let lookup = lookup.scalable_topic_lookup.expect("lookup body");
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup.session_id,
                    resolved_topic_name: Some(inner.topic.clone()),
                    controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
                    controller_broker_url_tls: None,
                    snapshot: control_plane_fixture().0,
                    segments: control_plane_fixture().0.segments(),
                    epoch: 1,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let subscribe = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement subscribe")
            .command;
        assert_eq!(
            subscribe.r#type,
            magnetar_proto::pb::base_command::Type::ScalableTopicSubscribe as i32
        );
        assert_eq!(
            subscribe
                .scalable_topic_subscribe
                .expect("subscribe body")
                .consumer_id,
            42
        );
        assert!(
            bytes.is_empty(),
            "no terminal leave between lookup and replacement subscribe"
        );
        drop(reconnect);
    }

    #[tokio::test]
    async fn rejected_child_close_during_reconnect_requests_another_baseline() {
        // Exercise the defensive reconnect callback directly with an attached
        // child. The production control loop normally fences children first.
        let (inner, child_shared) = aggregate_inner_with_child();
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let incarnation = shared
            .allocate_controller_incarnation()
            .expect("initial incarnation");
        assert_eq!(
            incarnation,
            inner.state.lock().model.controller_incarnation()
        );
        let previous = settled_controller_session(&shared, incarnation);
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 41),
            session_id: 41,
            requested_topic: inner.topic.clone(),
            resolved_topic_name: Some(inner.topic.clone()),
            controller_broker_url: None,
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        let mut reconnect = Box::pin(inner.reconnect_control_plane(dag, previous));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let lookup = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement lookup")
            .command
            .scalable_topic_lookup
            .expect("lookup body");
        assert!(bytes.is_empty());
        let snapshot = control_plane_fixture().0;
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup.session_id,
                    resolved_topic_name: Some(inner.topic.clone()),
                    controller_broker_url: None,
                    controller_broker_url_tls: None,
                    epoch: snapshot.epoch(),
                    segments: snapshot.segments(),
                    snapshot,
                })
                .is_none()
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let subscribe = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement subscribe")
            .command
            .scalable_topic_subscribe
            .expect("subscribe body");
        assert!(bytes.is_empty());
        complete_controller_assignment(
            &shared,
            subscribe.request_id,
            control_plane_fixture().1.to_pb(),
        );
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        reject_pending_child_close(&child_shared);
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reconnect.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = shared.inner.lock().poll_transmit();
        let mut commands = Vec::new();
        while !bytes.is_empty() {
            commands.push(
                magnetar_proto::decode_one(&mut bytes)
                    .expect("control-plane command after rejected child close")
                    .command,
            );
        }
        assert!(
            commands
                .iter()
                .any(|command| command.scalable_topic_lookup.is_some()),
            "expected retry lookup among {commands:?}"
        );
        let state = inner.state.lock();
        assert!(state.reconnect_requested);
        assert!(state.children.is_empty());
        assert!(state.events.iter().any(|event| matches!(
            event,
            StreamConsumerEvent::ResyncRequired { reason } if reason.contains("close failed")
        )));
    }

    #[tokio::test]
    async fn controller_handoff_fences_old_owners_on_same_and_different_connections() {
        for same_connection in [true, false] {
            let old_shared = subscriber_with_allow_list().bootstrap;
            connect_shared(&old_shared);
            let mut previous =
                settled_controller_session(&old_shared, magnetar_proto::ControllerIncarnation(0));
            let stale_owner = ControllerRegistration::from_session(&previous);
            previous.route.close();
            let new_shared = if same_connection {
                old_shared.clone()
            } else {
                let shared = subscriber_with_allow_list().bootstrap;
                connect_shared(&shared);
                shared
            };
            let replacement =
                settled_controller_session(&new_shared, magnetar_proto::ControllerIncarnation(1));
            previous.detach();
            drop(previous);
            stale_owner.close();
            assert!(
                old_shared.inner.lock().poll_transmit().is_empty(),
                "retired owners cannot unregister the resumed member"
            );
            assert!(
                new_shared
                    .inner
                    .lock()
                    .scalable_consumer_assignment(42)
                    .is_some()
            );
            if !same_connection {
                assert!(
                    old_shared
                        .inner
                        .lock()
                        .scalable_consumer_assignment(42)
                        .is_none()
                );
            }
            replacement.close();
            drop(replacement);
            let mut bytes = new_shared.inner.lock().poll_transmit();
            let frame = magnetar_proto::decode_one(&mut bytes).expect("terminal leave");
            assert_eq!(
                frame.command.r#type,
                magnetar_proto::pb::base_command::Type::ScalableTopicUnsubscribe as i32
            );
            assert_eq!(
                frame
                    .command
                    .scalable_topic_unsubscribe
                    .expect("terminal leave body")
                    .consumer_id,
                42
            );
            assert!(bytes.is_empty(), "terminal cleanup is idempotent");
        }
    }

    #[tokio::test]
    async fn failed_or_cancelled_controller_reopen_preserves_terminal_cleanup() {
        let subscriber = subscriber_with_allow_list();
        connect_shared(&subscriber.bootstrap);
        let previous = settled_controller_session(
            &subscriber.bootstrap,
            magnetar_proto::ControllerIncarnation(0),
        );
        let dag = DagSession {
            shared: subscriber.bootstrap.clone(),
            route: claim_dag(&subscriber.bootstrap, 41),
            session_id: 41,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: control_plane_fixture().0,
            closed: true,
        };
        let mut reopen = Box::pin(subscriber.reopen_controller_session(&dag, previous));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reopen.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let mut bytes = subscriber.bootstrap.inner.lock().poll_transmit();
        let subscribe = magnetar_proto::decode_one(&mut bytes)
            .expect("replacement subscribe")
            .command
            .scalable_topic_subscribe
            .expect("replacement body");
        assert!(bytes.is_empty());
        drop(reopen);
        assert!(
            subscriber.bootstrap.inner.lock().poll_transmit().is_empty(),
            "leave must wait for the cancelled subscribe response"
        );
        {
            let mut conn = subscriber.bootstrap.inner.lock();
            conn.handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse
                        as i32,
                    scalable_topic_subscribe_response: Some(
                        magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                            request_id: subscribe.request_id,
                            assignment: Some(control_plane_fixture().1.to_pb()),
                            error: None,
                            message: None,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .expect("settle cancelled replacement");
            let mut bytes = conn.poll_transmit();
            assert_eq!(
                magnetar_proto::decode_one(&mut bytes)
                    .expect("deferred terminal leave")
                    .command
                    .r#type,
                magnetar_proto::pb::base_command::Type::ScalableTopicUnsubscribe as i32
            );
            assert!(bytes.is_empty());
            assert!(conn.scalable_consumer_assignment(42).is_none());
        }
        let previous = settled_controller_session(
            &subscriber.bootstrap,
            magnetar_proto::ControllerIncarnation(2),
        );
        let mut wrong_topic = dag;
        wrong_topic.resolved_topic_name = Some("topic://public/default/other".to_owned());
        assert!(matches!(
            subscriber
                .reopen_controller_session(&wrong_topic, previous)
                .await,
            Err(ClientError::ControllerRoutingUnsupported { .. })
        ));
        let mut bytes = subscriber.bootstrap.inner.lock().poll_transmit();
        assert_eq!(
            magnetar_proto::decode_one(&mut bytes)
                .expect("failed replacement terminal leave")
                .command
                .r#type,
            magnetar_proto::pb::base_command::Type::ScalableTopicUnsubscribe as i32
        );
        assert!(
            bytes.is_empty(),
            "failed replacement creates no new subscription"
        );
        assert!(
            subscriber
                .bootstrap
                .inner
                .lock()
                .scalable_consumer_assignment(42)
                .is_none()
        );
    }

    #[tokio::test]
    async fn controller_reopen_keeps_identity_and_advances_incarnation() {
        let subscriber = subscriber_with_allow_list();
        connect_shared(&subscriber.bootstrap);
        let (snapshot, assignment) = control_plane_fixture();
        let assignment_two = control_plane_fixture_at(2).1;
        let dag = DagSession {
            shared: subscriber.bootstrap.clone(),
            route: claim_dag(&subscriber.bootstrap, 41),
            session_id: 41,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let previous = settled_controller_session(
            &subscriber.bootstrap,
            magnetar_proto::ControllerIncarnation(0),
        );
        let stale_owner = ControllerRegistration::from_session(&previous);
        let task_subscriber = subscriber.clone();
        let task = tokio::spawn(async move {
            task_subscriber
                .reopen_controller_session(&dag, previous)
                .await
        });
        tokio::task::yield_now().await;

        let subscribe = {
            let mut transmit = subscriber.bootstrap.inner.lock().poll_transmit();
            let command = magnetar_proto::decode_one(&mut transmit)
                .expect("controller subscribe frame")
                .command;
            assert_eq!(
                command.r#type,
                magnetar_proto::pb::base_command::Type::ScalableTopicSubscribe as i32,
                "reconnect must not stage terminal unsubscribe before subscribe"
            );
            command
                .scalable_topic_subscribe
                .expect("controller subscribe payload")
        };
        assert_eq!(subscribe.consumer_id, 42);
        assert_eq!(subscribe.subscription, "workers");
        assert_eq!(subscribe.consumer_name, "worker-a");
        {
            let mut conn = subscriber.bootstrap.inner.lock();
            conn.handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ScalableTopicSubscribeResponse
                        as i32,
                    scalable_topic_subscribe_response: Some(
                        magnetar_proto::pb::CommandScalableTopicSubscribeResponse {
                            request_id: subscribe.request_id,
                            assignment: Some(assignment.to_pb()),
                            error: None,
                            message: None,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .expect("settle replacement protocol registration");
            while conn.poll_event().is_some() {}
        }
        assert!(
            subscriber
                .bootstrap
                .scalable_routes
                .publish(ScalableEvent::AssignmentChanged {
                    consumer_id: 42,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    assignment: assignment_two.clone(),
                    delta: magnetar_proto::AssignmentDelta {
                        layout_epoch: 2,
                        gained: Vec::new(),
                        lost: Vec::new(),
                    },
                })
                .is_none()
        );
        assert!(
            subscriber
                .bootstrap
                .scalable_routes
                .publish(ScalableEvent::ConsumerAssigned {
                    consumer_id: 42,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    assignment,
                })
                .is_none()
        );
        let mut reopened = task.await.expect("task").expect("reopened controller");
        stale_owner.close();
        assert!(
            subscriber.bootstrap.inner.lock().poll_transmit().is_empty(),
            "old incarnation cannot leave the new registration"
        );
        assert!(
            subscriber
                .bootstrap
                .inner
                .lock()
                .scalable_consumer_assignment(42)
                .is_some()
        );
        assert_eq!(reopened.consumer_id(), 42);
        assert_eq!(
            reopened.incarnation(),
            magnetar_proto::ControllerIncarnation(1)
        );
        assert_eq!(
            reopened.registration_topic(),
            "topic://public/default/scaled"
        );
        assert!(
            subscriber
                .bootstrap
                .scalable_routes
                .publish(ScalableEvent::ConsumerAssigned {
                    consumer_id: 42,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    assignment: reopened.assignment().clone(),
                })
                .is_none()
        );
        assert!(
            subscriber
                .bootstrap
                .scalable_routes
                .publish(ScalableEvent::AssignmentChanged {
                    consumer_id: 42,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    assignment: assignment_two,
                    delta: magnetar_proto::AssignmentDelta {
                        layout_epoch: 2,
                        gained: Vec::new(),
                        lost: Vec::new(),
                    },
                })
                .is_none()
        );
        assert_eq!(
            reopened
                .next_assignment()
                .await
                .expect("post-baseline assignment")
                .layout_epoch(),
            2
        );
    }

    #[tokio::test]
    async fn aggregate_defers_control_plane_until_epochs_match() {
        let inner = empty_aggregate_inner();
        let (snapshot, assignment) = control_plane_fixture_at(2);
        let shared = inner.subscriber.bootstrap.clone();
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 51),
            session_id: 51,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let epoch = shared.inner.lock().session_epoch();
        let mut controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: shared.clone(),
            route: shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(42, magnetar_proto::ControllerIncarnation(1)),
                epoch,
            ),
            consumer_id: 42,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment: control_plane_fixture_at(1).1,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };

        inner
            .apply_aligned_control_plane(&dag, &controller)
            .await
            .expect("mismatch is deferred");
        {
            let state = inner.state.lock();
            assert_eq!(state.model.dag().epoch(), 1);
            assert!(!state.reconnect_requested);
            assert!(state.events.is_empty());
        }

        controller.assignment = assignment.clone();
        controller.incarnation = magnetar_proto::ControllerIncarnation(2);
        assert!(matches!(
            inner.apply_aligned_control_plane(&dag, &controller).await,
            Err(StreamConsumerError::Model(
                magnetar_proto::StreamConsumerModelError::Assignment(
                    magnetar_proto::AssignmentError::IncarnationMismatch { .. }
                )
            ))
        ));
        {
            let state = inner.state.lock();
            assert_eq!(state.model.dag().epoch(), 1);
            assert!(state.events.is_empty());
            assert!(state.children.is_empty());
        }

        controller.incarnation = magnetar_proto::ControllerIncarnation(1);
        controller.assignment = assignment;
        inner
            .apply_aligned_control_plane(&dag, &controller)
            .await
            .expect("aligned pair applies");
        let state = inner.state.lock();
        assert_eq!(state.model.dag().epoch(), 2);
        assert!(!state.reconnect_requested);
        assert!(matches!(
            state.events.back(),
            Some(StreamConsumerEvent::AssignmentApplied {
                layout_epoch: 2,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn baseline_alignment_waits_for_whichever_epoch_lags() {
        let (snapshot_one, assignment_one) = control_plane_fixture_at(1);
        let (snapshot_two, assignment_two) = control_plane_fixture_at(2);

        let first_shared = shared();
        let mut dag = DagSession {
            shared: first_shared.clone(),
            route: claim_dag(&first_shared, 61),
            session_id: 61,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: snapshot_one.clone(),
            closed: true,
        };
        let session_epoch = first_shared.inner.lock().session_epoch();
        let mut controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: first_shared.clone(),
            route: first_shared.scalable_routes.claim_at_epoch(
                first_shared.clone(),
                ScalableRouteKey::consumer(62, magnetar_proto::ControllerIncarnation(1)),
                session_epoch,
            ),
            consumer_id: 62,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment: assignment_two.clone(),
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };
        assert!(
            first_shared
                .scalable_routes
                .publish(ScalableEvent::DagUpdated {
                    session_id: 61,
                    delta: magnetar_proto::DagDelta {
                        epoch: 2,
                        added: Vec::new(),
                        removed: Vec::new(),
                        split_events: Vec::new(),
                        merge_events: Vec::new(),
                    },
                    snapshot: snapshot_two.clone(),
                })
                .is_none()
        );
        SegmentSubscriber::<moonpool_core::TokioProviders>::align_control_plane(
            &mut dag,
            &mut controller,
        )
        .await
        .expect("DAG catches up");
        assert_eq!(dag.snapshot().epoch(), 2);

        let second_shared = shared();
        let mut dag = DagSession {
            shared: second_shared.clone(),
            route: claim_dag(&second_shared, 71),
            session_id: 71,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: snapshot_two,
            closed: true,
        };
        let session_epoch = second_shared.inner.lock().session_epoch();
        let mut controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: second_shared.clone(),
            route: second_shared.scalable_routes.claim_at_epoch(
                second_shared.clone(),
                ScalableRouteKey::consumer(72, magnetar_proto::ControllerIncarnation(1)),
                session_epoch,
            ),
            consumer_id: 72,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment: assignment_one,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };
        assert!(
            second_shared
                .scalable_routes
                .publish(ScalableEvent::AssignmentChanged {
                    consumer_id: 72,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    assignment: assignment_two,
                    delta: magnetar_proto::AssignmentDelta {
                        layout_epoch: 2,
                        gained: Vec::new(),
                        lost: Vec::new(),
                    },
                })
                .is_none()
        );
        SegmentSubscriber::<moonpool_core::TokioProviders>::align_control_plane(
            &mut dag,
            &mut controller,
        )
        .await
        .expect("assignment catches up");
        assert_eq!(controller.assignment().layout_epoch(), 2);

        let closed_shared = shared();
        let mut dag = DagSession {
            shared: closed_shared.clone(),
            route: claim_dag(&closed_shared, 81),
            session_id: 81,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot: snapshot_one,
            closed: true,
        };
        let session_epoch = closed_shared.inner.lock().session_epoch();
        let mut controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: closed_shared.clone(),
            route: closed_shared.scalable_routes.claim_at_epoch(
                closed_shared.clone(),
                ScalableRouteKey::consumer(82, magnetar_proto::ControllerIncarnation(1)),
                session_epoch,
            ),
            consumer_id: 82,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment: control_plane_fixture_at(2).1,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };
        assert!(
            closed_shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: 81,
                    reason: Some("closed while catching up".to_owned()),
                })
                .is_none()
        );
        assert!(matches!(
            SegmentSubscriber::<moonpool_core::TokioProviders>::align_control_plane(
                &mut dag,
                &mut controller,
            )
            .await,
            Err(ClientError::Other(message)) if message == "closed while catching up"
        ));
        assert!(
            closed_shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: 81,
                    reason: None,
                })
                .is_none()
        );
        assert!(matches!(
            SegmentSubscriber::<moonpool_core::TokioProviders>::align_control_plane(
                &mut dag,
                &mut controller,
            )
            .await,
            Err(ClientError::Other(message))
                if message == "scalable DAG watch closed while aligning control-plane epochs"
        ));

        let mut retry_inner = empty_aggregate_inner();
        Arc::get_mut(&mut retry_inner)
            .expect("fixture has one aggregate owner")
            .subscriber
            .sleep_provider =
            Arc::new(|_| Box::pin(async { Err(moonpool_core::TimeError::Shutdown) }));
        assert!(
            !retry_inner
                .retry_control_plane_error(ClientError::Other("retryable failure".to_owned()))
                .await
        );
        let state = retry_inner.state.lock();
        assert!(state.close_state.is_closing());
        assert!(
            state
                .terminal_error
                .as_deref()
                .is_some_and(|error| error.contains("scalable retry sleep failed"))
        );
        assert!(matches!(
            state.events.back(),
            Some(StreamConsumerEvent::ResyncRequired { reason })
                if reason.contains("scalable retry sleep failed")
        ));
    }

    #[tokio::test]
    async fn control_loop_retains_close_notification_while_parking() {
        let mut inner = empty_aggregate_inner();
        let hook = Arc::new(ControlParkHook::default());
        Arc::get_mut(&mut inner)
            .expect("fixture has one aggregate owner")
            .control_park_hook = Some(hook.clone());
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let (snapshot, assignment) = control_plane_fixture();
        let epoch = shared.inner.lock().session_epoch();
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 81),
            session_id: 81,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: shared.clone(),
            route: shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(42, magnetar_proto::ControllerIncarnation(1)),
                epoch,
            ),
            consumer_id: 42,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };
        let task_inner = inner.clone();
        let task = tokio::spawn(async move {
            task_inner.control_loop(dag, controller).await;
        });
        tokio::time::timeout(std::time::Duration::from_secs(1), hook.reached.notified())
            .await
            .expect("control loop reaches the post-check parking window");

        inner.state.lock().close_state = AggregateCloseState::Closing;
        inner.notify.notify_waiters();
        hook.release.notify_one();

        tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("armed close notification releases control loop")
            .expect("control task");
    }

    fn staged_dag_lookup_session(shared: &Arc<ConnectionShared>) -> Option<u64> {
        let mut staged = shared.inner.lock().poll_transmit();
        while !staged.is_empty() {
            let command = magnetar_proto::decode_one(&mut staged)
                .expect("decode staged command")
                .command;
            if let Some(lookup) = command.scalable_topic_lookup {
                return Some(lookup.session_id);
            }
        }
        None
    }

    #[tokio::test]
    async fn control_loop_retries_a_non_terminal_dag_reopen_failure() {
        let inner = empty_aggregate_inner();
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let (snapshot, assignment) = control_plane_fixture();
        let epoch = shared.inner.lock().session_epoch();
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 81),
            session_id: 81,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: shared.clone(),
            route: shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(42, magnetar_proto::ControllerIncarnation(1)),
                epoch,
            ),
            consumer_id: 42,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };
        let task_inner = inner.clone();
        let task = tokio::spawn(async move {
            task_inner.control_loop(dag, controller).await;
        });

        // The broker closes the live DAG watch, so the runtime re-resolves it.
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: 81,
                    reason: Some("DAG watch moved".to_owned()),
                })
                .is_none()
        );
        let first_lookup = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if let Some(session_id) = staged_dag_lookup_session(&shared) {
                    return session_id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the closed DAG watch is re-resolved");

        // The replacement lookup is rejected before its baseline: a transient
        // failure that the reconnect path retries, not a terminal closure.
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: first_lookup,
                    reason: Some("service not ready".to_owned()),
                })
                .is_none()
        );
        let second_lookup = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if let Some(session_id) = staged_dag_lookup_session(&shared) {
                    return Some(session_id);
                }
                if inner.state.lock().close_state.is_closing() {
                    return None;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .ok()
        .flatten();

        let (close_state, terminal_error) = {
            let state = inner.state.lock();
            (state.close_state, state.terminal_error.clone())
        };
        task.abort();
        let _ = task.await;
        assert_eq!(
            close_state,
            AggregateCloseState::Open,
            "a rejected replacement lookup must not fence the aggregate \
             (terminal_error={terminal_error:?})"
        );
        assert_eq!(terminal_error, None);
        assert!(
            second_lookup.is_some_and(|session_id| session_id != first_lookup),
            "the rejected replacement lookup is retried with a further lookup"
        );
    }

    /// Park a spawned (so `close` joins it) control task inside the epoch alignment of a
    /// replacement DAG watch: the live watch closes, the replacement baseline is at layout
    /// epoch 2 and the controller assignment stays at layout epoch 1, so the alignment waits for
    /// an assignment push that nothing sends.
    async fn aggregate_parked_in_dag_reopen_alignment()
    -> Arc<StreamConsumerInner<moonpool_core::TokioProviders>> {
        let inner = empty_aggregate_inner();
        let shared = inner.subscriber.bootstrap.clone();
        connect_shared(&shared);
        let (snapshot, assignment) = control_plane_fixture();
        let epoch = shared.inner.lock().session_epoch();
        let dag = DagSession {
            shared: shared.clone(),
            route: claim_dag(&shared, 81),
            session_id: 81,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let controller = ControllerSession {
            leave_on_drop: true,
            cleanup_candidates: Vec::new(),
            shared: shared.clone(),
            route: shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(42, magnetar_proto::ControllerIncarnation(1)),
                epoch,
            ),
            consumer_id: 42,
            incarnation: magnetar_proto::ControllerIncarnation(1),
            assignment,
            registration_topic: "topic://public/default/scaled".to_owned(),
            subscription: "workers".to_owned(),
            consumer_name: "worker-a".to_owned(),
        };
        inner.spawn_control_task(dag, controller);

        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: 81,
                    reason: Some("DAG watch moved".to_owned()),
                })
                .is_none()
        );
        let lookup = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if let Some(session_id) = staged_dag_lookup_session(&shared) {
                    return session_id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the closed DAG watch is re-resolved");
        let replacement = control_plane_fixture_at(2).0;
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::LookupResolved {
                    session_id: lookup,
                    resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
                    controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
                    controller_broker_url_tls: None,
                    segments: replacement.segments(),
                    epoch: 2,
                    snapshot: replacement,
                })
                .is_none()
        );
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        inner
    }

    #[tokio::test]
    async fn close_is_not_blocked_by_the_epoch_alignment_of_a_replacement_dag_watch() {
        let inner = aggregate_parked_in_dag_reopen_alignment().await;

        // Half the fixture's one-second `operation_timeout`: close must interrupt the alignment,
        // not merely outlast its deadline.
        let closed =
            tokio::time::timeout(std::time::Duration::from_millis(500), inner.close()).await;

        assert!(
            closed.is_ok(),
            "close() must interrupt the replacement DAG watch's epoch alignment: the \
             control task is parked on an assignment push that nothing can send, and close \
             joins it"
        );
        closed.expect("close finished").expect("close succeeds");
    }

    #[tokio::test]
    async fn dropping_the_aggregate_releases_a_replacement_dag_watch_alignment() {
        let inner = aggregate_parked_in_dag_reopen_alignment().await;

        inner.close_best_effort();
        let tasks = core::mem::take(&mut inner.state.lock().tasks);
        // Half the fixture's one-second `operation_timeout`, as in the close test above.
        let released = tokio::time::timeout(std::time::Duration::from_millis(500), async {
            for task in tasks {
                let _ = task.join().await;
            }
        })
        .await;

        assert!(
            released.is_ok(),
            "a fenced aggregate must not keep its control task parked in the epoch alignment \
             of a replacement DAG watch, holding the DAG session and the controller route"
        );
    }

    #[tokio::test]
    async fn cancel_open_without_runtime_child_completes_model_cleanup() {
        let inner = empty_aggregate_inner();
        let actions = inner
            .state
            .lock()
            .model
            .require_resync()
            .expect("begin resync");
        assert!(matches!(
            actions.as_slice(),
            [magnetar_proto::StreamConsumerAction::CancelOpen { .. }]
        ));

        inner
            .execute_actions(actions)
            .await
            .expect("cancelled open is finalized without a runtime child");

        assert!(
            inner
                .state
                .lock()
                .model
                .segment_phase(magnetar_proto::SegmentId(1))
                .is_none()
        );
    }

    fn reject_pending_child_close(child_shared: &Arc<ConnectionShared>) {
        let close_request_id = {
            let mut staged = child_shared.inner.lock().poll_transmit();
            let mut request_id = None;
            while !staged.is_empty() {
                let command = magnetar_proto::decode_one(&mut staged)
                    .expect("decode child close")
                    .command;
                if let Some(close) = command.close_consumer {
                    request_id = Some(close.request_id);
                }
            }
            request_id.expect("confirmation-bearing child close")
        };
        let error = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Error as i32,
            error: Some(magnetar_proto::pb::CommandError {
                request_id: close_request_id,
                error: magnetar_proto::pb::ServerError::MetadataError as i32,
                message: "close failed".to_owned(),
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &encode(&error))
            .expect("reject child close");
    }

    #[tokio::test]
    async fn rejected_child_close_releases_model_ownership_and_retries_wire_close() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let actions = inner
            .state
            .lock()
            .model
            .require_resync()
            .expect("begin resync");
        let mut operation = Box::pin(inner.execute_actions(actions));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(operation.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        reject_pending_child_close(&child_shared);

        assert!(matches!(
            operation.await,
            Err(StreamConsumerError::Client(ClientError::Broker { code, .. }))
                if code == magnetar_proto::pb::ServerError::MetadataError as i32
        ));
        {
            let state = inner.state.lock();
            assert!(state.children.is_empty());
            assert!(
                state
                    .model
                    .segment_phase(magnetar_proto::SegmentId(1))
                    .is_none()
            );
        }
        let mut staged = child_shared.inner.lock().poll_transmit();
        assert!(
            magnetar_proto::decode_one(&mut staged)
                .expect("forced best-effort retry")
                .command
                .close_consumer
                .is_some()
        );
    }

    #[tokio::test]
    async fn rejected_child_close_requests_resync_from_shared_action_handler() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let actions = inner
            .state
            .lock()
            .model
            .require_resync()
            .expect("begin resync");
        let mut operation = Box::pin(inner.execute_actions_or_resync(actions));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(operation.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        reject_pending_child_close(&child_shared);
        operation.await;
        let state = inner.state.lock();
        assert!(state.reconnect_requested);
        assert!(state.children.is_empty());
        assert!(
            state
                .model
                .segment_phase(magnetar_proto::SegmentId(1))
                .is_none()
        );
        assert!(state.events.iter().any(|event| matches!(
            event,
            StreamConsumerEvent::ResyncRequired { reason } if reason.contains("close failed")
        )));
    }

    #[tokio::test]
    async fn completed_parent_records_corrupted_descendant_counter_exhaustion() {
        let (snapshot, parent_assignment) = sealed_parent_fixture();
        let (inner, _) = aggregate_inner_with_child_from_ordered(
            snapshot,
            parent_assignment.clone(),
            magnetar_proto::OrderingMode::Strict,
        );
        let parent = inner.state.lock().children[&magnetar_proto::SegmentId(1)].clone();
        let assigned = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: parent_assignment.layout_epoch(),
                segments: vec![
                    magnetar_proto::pb::ScalableAssignedSegment {
                        bucket_ranges: Vec::new(),
                        segment_id: 1,
                        hash_start: 0,
                        hash_end: 65_535,
                        segment_topic: parent.source.topic().to_owned(),
                    },
                    magnetar_proto::pb::ScalableAssignedSegment {
                        bucket_ranges: Vec::new(),
                        segment_id: 2,
                        hash_start: 0,
                        hash_end: 32_767,
                        segment_topic: magnetar_proto::canonical_segment_topic(
                            "topic://public/default/scaled",
                            magnetar_proto::KeyRange::new(0, 32_767).expect("child range"),
                            magnetar_proto::SegmentId(2),
                        )
                        .expect("canonical child topic"),
                    },
                ],
            },
            "topic://public/default/scaled",
        )
        .expect("parent and descendant assignment");
        {
            let mut state = inner.state.lock();
            let actions = state
                .model
                .apply_assignment(assigned)
                .expect("assign descendant");
            let generation = actions
                .iter()
                .find_map(|action| match action {
                    magnetar_proto::StreamConsumerAction::OpenChild {
                        source,
                        child_generation,
                        ..
                    } if source.segment_id() == magnetar_proto::SegmentId(2) => {
                        Some(*child_generation)
                    }
                    _ => None,
                })
                .expect("descendant opens");
            assert_eq!(
                state
                    .model
                    .child_opened(magnetar_proto::SegmentId(2), generation)
                    .expect("attach blocked descendant"),
                [] as [magnetar_proto::StreamConsumerAction; 0]
            );
            state
                .model
                .set_pre_terminal_reservations_for_test(
                    magnetar_proto::SegmentId(2),
                    generation,
                    usize::MAX,
                )
                .expect("inject corrupted counter boundary");
            state
                .model
                .observe_terminal(parent.source.segment_id(), parent.generation)
                .expect("parent terminal");
        }
        inner
            .try_complete(parent.source.segment_id(), parent.generation)
            .await;
        let state = inner.state.lock();
        assert_eq!(
            state.terminal_error.as_deref(),
            Some("segment 2 pre-terminal reservation counter exhausted")
        );
        assert_eq!(
            state.model.segment_phase(magnetar_proto::SegmentId(2)),
            Some(&magnetar_proto::SegmentPhase::OpenBlocked(
                magnetar_proto::FlowBlock::Budget
            ))
        );
        assert_eq!(
            state.model.child_generation(&parent.source),
            Some(parent.generation)
        );
        assert!(!state.children.contains_key(&magnetar_proto::SegmentId(2)));
    }

    /// The phase of a strict-ordering descendant after its parent's broker
    /// consumer reports the end of the topic and the child loop handles it,
    /// with or without chunk zero of a two-chunk message buffered on the parent.
    async fn descendant_phase_after_parent_end_of_topic(
        buffer_chunk_zero: bool,
    ) -> Option<magnetar_proto::SegmentPhase> {
        let (snapshot, parent_assignment) = sealed_parent_fixture();
        let (inner, child_shared) = aggregate_inner_with_child_from_ordered(
            snapshot,
            parent_assignment.clone(),
            magnetar_proto::OrderingMode::Strict,
        );
        let parent = inner.state.lock().children[&magnetar_proto::SegmentId(1)].clone();
        let assigned = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: parent_assignment.layout_epoch(),
                segments: vec![
                    magnetar_proto::pb::ScalableAssignedSegment {
                        bucket_ranges: Vec::new(),
                        segment_id: 1,
                        hash_start: 0,
                        hash_end: 65_535,
                        segment_topic: parent.source.topic().to_owned(),
                    },
                    magnetar_proto::pb::ScalableAssignedSegment {
                        bucket_ranges: Vec::new(),
                        segment_id: 2,
                        hash_start: 0,
                        hash_end: 32_767,
                        segment_topic: magnetar_proto::canonical_segment_topic(
                            "topic://public/default/scaled",
                            magnetar_proto::KeyRange::new(0, 32_767).expect("child range"),
                            magnetar_proto::SegmentId(2),
                        )
                        .expect("canonical child topic"),
                    },
                ],
            },
            "topic://public/default/scaled",
        )
        .expect("parent and descendant assignment");
        {
            let mut state = inner.state.lock();
            let actions = state
                .model
                .apply_assignment(assigned)
                .expect("assign descendant");
            let generation = actions
                .iter()
                .find_map(|action| match action {
                    magnetar_proto::StreamConsumerAction::OpenChild {
                        source,
                        child_generation,
                        ..
                    } if source.segment_id() == magnetar_proto::SegmentId(2) => {
                        Some(*child_generation)
                    }
                    _ => None,
                })
                .expect("descendant opens");
            state
                .model
                .child_opened(magnetar_proto::SegmentId(2), generation)
                .expect("attach blocked descendant");
        }
        if buffer_chunk_zero {
            let session_epoch = child_shared.inner.lock().session_epoch();
            inner
                .message_arrived(
                    parent.source.clone(),
                    parent.generation,
                    session_epoch,
                    &parent.consumer,
                    deferred_message(
                        10,
                        magnetar_proto::pb::MessageMetadata {
                            uuid: Some("never-finished".to_owned()),
                            num_chunks_from_msg: Some(2),
                            chunk_id: Some(0),
                            total_chunk_msg_size: Some(4),
                            ..Default::default()
                        },
                        bytes::Bytes::from_static(b"ab"),
                        1,
                    ),
                )
                .await
                .expect("buffer chunk zero");
        }
        child_shared
            .inner
            .lock()
            .handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::ReachedEndOfTopic as i32,
                    reached_end_of_topic: Some(magnetar_proto::pb::CommandReachedEndOfTopic {
                        consumer_id: parent.consumer.handle().0,
                    }),
                    ..Default::default()
                }),
            )
            .expect("parent reaches the end of the topic");
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            inner.clone().child_loop(
                parent.source.clone(),
                parent.generation,
                parent.consumer.clone(),
            ),
        )
        .await
        .expect("the parent's child loop ends at the end of the topic");
        let state = inner.state.lock();
        assert!(state.terminal_error.is_none(), "{:?}", state.terminal_error);
        assert!(!state.reconnect_requested, "the aggregate resynchronized");
        state
            .model
            .segment_phase(magnetar_proto::SegmentId(2))
            .cloned()
    }

    #[tokio::test]
    async fn incomplete_chunk_chain_does_not_block_descendants_of_a_terminal_parent() {
        // Control: with no chunk buffered the terminal parent completes and the
        // descendant, no longer waiting on its predecessor, is granted FLOW.
        assert_eq!(
            descendant_phase_after_parent_end_of_topic(false).await,
            Some(magnetar_proto::SegmentPhase::Flowing)
        );
        // Chunk zero of a message whose last chunk never arrives is not
        // resolvable by the application and the broker sends nothing more after
        // the end of the topic, so it must not keep the parent from completing.
        assert_eq!(
            descendant_phase_after_parent_end_of_topic(true).await,
            Some(magnetar_proto::SegmentPhase::Flowing),
            "a terminal parent whose last chunk chain never finished must still complete"
        );
    }

    #[tokio::test]
    async fn final_ack_completes_sealed_parent_before_deferred_close_confirmation() {
        let (snapshot, assignment) = sealed_parent_fixture();
        let (inner, child_shared) = aggregate_inner_with_child_from(snapshot, assignment.clone());
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("sealed parent child")
            .clone();
        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    71,
                    magnetar_proto::pb::MessageMetadata::default(),
                    bytes::Bytes::from_static(b"terminal"),
                    1,
                ),
            )
            .await
            .expect("retain sealed-parent delivery");
        let message = inner
            .reserve_batch(1, usize::MAX)
            .await
            .expect("reserve sealed-parent delivery")
            .pop()
            .expect("one sealed-parent delivery");
        let empty = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: assignment.layout_epoch(),
                segments: Vec::new(),
            },
            "topic://public/default/scaled",
        )
        .expect("empty rebalance assignment");
        let stop = inner
            .state
            .lock()
            .model
            .apply_assignment(empty)
            .expect("sealed parent loses ownership while delivery is live");
        inner.execute_actions(stop).await.expect("stop parent flow");
        assert_eq!(
            inner
                .state
                .lock()
                .model
                .apply_assignment(assignment)
                .expect("sealed parent regains ownership while draining"),
            [] as [magnetar_proto::StreamConsumerAction; 0]
        );
        {
            let mut state = inner.state.lock();
            assert_eq!(state.model.pending_ownership(), vec![child.source.clone()]);
            assert_eq!(
                state
                    .model
                    .observe_terminal(child.source.segment_id(), child.generation)
                    .expect("sealed parent terminal with live acknowledgement"),
                [] as [magnetar_proto::StreamConsumerAction; 0]
            );
        }
        let _ = child_shared.inner.lock().poll_transmit();

        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let mut acknowledgement = Box::pin(consumer.acknowledge(&message.token));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(acknowledgement.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        let ack = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode terminal acknowledgement")
            .command
            .ack
            .expect("CommandAck");
        let ack_response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::AckResponse as i32,
            ack_response: Some(magnetar_proto::pb::CommandAckResponse {
                consumer_id: ack.consumer_id,
                request_id: ack.request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&ack_response))
            .expect("confirm terminal acknowledgement");
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(acknowledgement.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        let close = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode sealed-parent close")
            .command
            .close_consumer
            .expect("CommandCloseConsumer");
        let close_response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close.request_id,
                schema: None,
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&close_response))
            .expect("confirm sealed-parent close");
        acknowledgement
            .await
            .expect("terminal acknowledgement settles");

        let state = inner.state.lock();
        assert!(state.children.is_empty());
        assert_eq!(
            state.model.pending_ownership(),
            [] as [magnetar_proto::SegmentSource; 0]
        );
        assert!(
            state
                .model
                .segment_phase(child.source.segment_id())
                .is_none()
        );
        assert_eq!(state.open_tasks, 0, "completed sealed parent never reopens");
    }

    /// A caller that gives up on `acknowledge` while the drained parent's
    /// `CommandCloseConsumer` is in flight must not strand the model's
    /// post-settlement actions: the child still leaves `children` and the model.
    #[tokio::test]
    async fn dropped_acknowledgement_still_finishes_the_drained_child_close() {
        let (snapshot, assignment) = sealed_parent_fixture();
        let (inner, child_shared) = aggregate_inner_with_child_from(snapshot, assignment.clone());
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("sealed parent child")
            .clone();
        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    71,
                    magnetar_proto::pb::MessageMetadata::default(),
                    bytes::Bytes::from_static(b"terminal"),
                    1,
                ),
            )
            .await
            .expect("retain sealed-parent delivery");
        let message = inner
            .reserve_batch(1, usize::MAX)
            .await
            .expect("reserve sealed-parent delivery")
            .pop()
            .expect("one sealed-parent delivery");
        let empty = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: assignment.layout_epoch(),
                segments: Vec::new(),
            },
            "topic://public/default/scaled",
        )
        .expect("empty rebalance assignment");
        let stop = inner
            .state
            .lock()
            .model
            .apply_assignment(empty)
            .expect("sealed parent loses ownership while delivery is live");
        inner.execute_actions(stop).await.expect("stop parent flow");
        assert_eq!(
            inner
                .state
                .lock()
                .model
                .apply_assignment(assignment)
                .expect("sealed parent regains ownership while draining"),
            [] as [magnetar_proto::StreamConsumerAction; 0]
        );
        {
            let mut state = inner.state.lock();
            assert_eq!(state.model.pending_ownership(), vec![child.source.clone()]);
            assert_eq!(
                state
                    .model
                    .observe_terminal(child.source.segment_id(), child.generation)
                    .expect("sealed parent terminal with live acknowledgement"),
                [] as [magnetar_proto::StreamConsumerAction; 0]
            );
        }
        let _ = child_shared.inner.lock().poll_transmit();

        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let mut acknowledgement = Box::pin(consumer.acknowledge(&message.token));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(acknowledgement.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        let ack = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode terminal acknowledgement")
            .command
            .ack
            .expect("CommandAck");
        let ack_response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::AckResponse as i32,
            ack_response: Some(magnetar_proto::pb::CommandAckResponse {
                consumer_id: ack.consumer_id,
                request_id: ack.request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&ack_response))
            .expect("confirm terminal acknowledgement");
        // The caller's last poll: the broker confirmed the acknowledgement and the
        // settled actions are now closing the drained parent.
        std::future::poll_fn(|context| {
            let _ = std::future::Future::poll(acknowledgement.as_mut(), context);
            std::task::Poll::Ready(())
        })
        .await;
        // Whoever executes the settled actions stages the close; the budget keeps a
        // missing close from hanging the test.
        let mut close_request_id = None;
        for _ in 0..64 {
            let mut transmitted = child_shared.inner.lock().poll_transmit();
            while !transmitted.is_empty() {
                let frame = magnetar_proto::decode_one(&mut transmitted)
                    .expect("decode transmitted sealed-parent frame");
                if let Some(close) = frame.command.close_consumer {
                    close_request_id = Some(close.request_id);
                }
            }
            if close_request_id.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let close_request_id =
            close_request_id.expect("the settled actions close the drained sealed parent");
        // The application times out and walks away while the close is in flight.
        drop(acknowledgement);
        let close_response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&close_response))
            .expect("confirm sealed-parent close");
        for _ in 0..64 {
            if inner.state.lock().children.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }

        let state = inner.state.lock();
        assert!(
            state.children.is_empty(),
            "the confirmed close of a drained parent removes its runtime child even when the acknowledgement future was dropped"
        );
        assert_eq!(
            state.model.segment_phase(child.source.segment_id()),
            None,
            "the model finishes the drained parent's close even when the acknowledgement future was dropped"
        );
        assert_eq!(
            state.model.pending_ownership(),
            [] as [magnetar_proto::SegmentSource; 0]
        );
    }

    /// The owned task that finishes a dropped acknowledgement has no caller left to
    /// receive a failure of the drained parent's close, so it requests a
    /// resynchronization instead of dropping the error.
    #[tokio::test]
    async fn dropped_acknowledgement_resyncs_when_the_drained_child_close_fails() {
        let (snapshot, assignment) = sealed_parent_fixture();
        let (inner, child_shared) = aggregate_inner_with_child_from(snapshot, assignment.clone());
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("sealed parent child")
            .clone();
        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    71,
                    magnetar_proto::pb::MessageMetadata::default(),
                    bytes::Bytes::from_static(b"terminal"),
                    1,
                ),
            )
            .await
            .expect("retain sealed-parent delivery");
        let message = inner
            .reserve_batch(1, usize::MAX)
            .await
            .expect("reserve sealed-parent delivery")
            .pop()
            .expect("one sealed-parent delivery");
        let empty = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: assignment.layout_epoch(),
                segments: Vec::new(),
            },
            "topic://public/default/scaled",
        )
        .expect("empty rebalance assignment");
        let stop = inner
            .state
            .lock()
            .model
            .apply_assignment(empty)
            .expect("sealed parent loses ownership while delivery is live");
        inner.execute_actions(stop).await.expect("stop parent flow");
        let _ = child_shared.inner.lock().poll_transmit();

        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let mut acknowledgement = Box::pin(consumer.acknowledge(&message.token));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(acknowledgement.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        let ack = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode terminal acknowledgement")
            .command
            .ack
            .expect("CommandAck");
        let ack_response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::AckResponse as i32,
            ack_response: Some(magnetar_proto::pb::CommandAckResponse {
                consumer_id: ack.consumer_id,
                request_id: ack.request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&ack_response))
            .expect("confirm terminal acknowledgement");
        // The caller's last poll stages the close, then the caller walks away.
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(acknowledgement.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        drop(acknowledgement);
        reject_pending_child_close(&child_shared);
        for _ in 0..64 {
            if inner.state.lock().reconnect_requested {
                break;
            }
            tokio::task::yield_now().await;
        }

        let state = inner.state.lock();
        assert!(
            state.reconnect_requested,
            "a close failure nobody can receive requests a resynchronization"
        );
        assert!(state.children.is_empty());
        assert!(
            state
                .model
                .segment_phase(child.source.segment_id())
                .is_none()
        );
        assert!(state.events.iter().any(|event| matches!(
            event,
            StreamConsumerEvent::ResyncRequired { reason } if reason.contains("close failed")
        )));
    }

    #[tokio::test]
    async fn compressed_batch_is_transformed_atomically_and_repays_dispatch_debt() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let plain = batch_payload(&[b"first", b"second"]);
        let message = deferred_message(
            8,
            magnetar_proto::pb::MessageMetadata {
                compression: Some(magnetar_proto::pb::CompressionType::Zlib as i32),
                uncompressed_size: Some(u32::try_from(plain.len()).expect("batch fits u32")),
                num_messages_in_batch: Some(2),
                ..Default::default()
            },
            zlib(&plain),
            2,
        );

        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                message,
            )
            .await
            .expect("process compressed batch");
        let messages = inner
            .reserve_batch(2, usize::MAX)
            .await
            .expect("reserve expanded batch");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].message.payload, b"first".as_slice());
        assert_eq!(messages[1].message.payload, b"second".as_slice());
        for (index, message) in messages.iter().enumerate() {
            let ordinary = message
                .token
                .stream_message_id()
                .ordinary_message_id_data()
                .expect("canonical batch id");
            assert_eq!(ordinary.batch_index, Some(index as i32));
            assert_eq!(ordinary.batch_size, Some(2));
            assert_eq!(ordinary.ack_set, vec![3]);
        }

        let mut outbound = child_shared.inner.lock().poll_transmit();
        let mut permits = Vec::new();
        while !outbound.is_empty() {
            let command = magnetar_proto::decode_one(&mut outbound)
                .expect("decode aggregate flow")
                .command;
            if let Some(flow) = command.flow {
                permits.push(flow.message_permits);
            }
        }
        assert_eq!(permits, vec![2]);
    }

    #[tokio::test]
    async fn configured_ceiling_and_receiver_budget_bound_real_scaled_delivery() {
        const CEILING: usize = 8 * 1024 * 1024;
        let payload = vec![0x5a; 6 * 1024 * 1024];
        let compressed = magnetar_proto::compress::compress(
            magnetar_proto::types::CompressionKind::Zstd,
            &payload,
        )
        .expect("compress scalable payload");
        let receiver_budget =
            magnetar_proto::ReceiverBudget::bytes(32 * 1024 * 1024).expect("valid receiver budget");
        let (inner, child_shared) = aggregate_inner_with_child_limits(receiver_budget, CEILING);
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let message = deferred_message(
            77,
            magnetar_proto::pb::MessageMetadata {
                compression: Some(magnetar_proto::pb::CompressionType::Zstd as i32),
                uncompressed_size: Some(u32::try_from(payload.len()).expect("fits wire field")),
                ..Default::default()
            },
            compressed,
            1,
        );
        let epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                epoch,
                &child.consumer,
                message,
            )
            .await
            .expect("configured child accepts a 6 MiB payload");
        let messages = inner
            .reserve_batch(1, usize::MAX)
            .await
            .expect("reserve scaled delivery");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message.payload.as_ref(), payload);
        assert!(
            inner.state.lock().model.status().receiver_budget_used()
                <= receiver_budget.data_limit()
        );
        drop(messages);
        let refill = next_staged_command(&child_shared).await;
        assert_eq!(
            refill
                .flow
                .expect("successful transformed delivery refills child FLOW")
                .message_permits,
            1
        );
        close_scaled_child(&inner, &child_shared).await;

        let receiver_budget = magnetar_proto::ReceiverBudget::bytes(14 * 1024 * 1024)
            .expect("valid smaller receiver budget");
        let (inner, child_shared) = aggregate_inner_with_child_limits(receiver_budget, CEILING);
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let compressed = magnetar_proto::compress::compress(
            magnetar_proto::types::CompressionKind::Zstd,
            &payload,
        )
        .expect("compress scalable payload");
        let message = deferred_message(
            78,
            magnetar_proto::pb::MessageMetadata {
                compression: Some(magnetar_proto::pb::CompressionType::Zstd as i32),
                uncompressed_size: Some(u32::try_from(payload.len()).expect("fits wire field")),
                ..Default::default()
            },
            compressed,
            1,
        );
        let epoch = child_shared.inner.lock().session_epoch();
        let result = inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                epoch,
                &child.consumer,
                message,
            )
            .await;
        assert!(
            matches!(
                &result,
                Err(StreamConsumerError::Model(
                    magnetar_proto::StreamConsumerModelError::Budget(
                        magnetar_proto::BudgetError::MessageTooLargeForBudget {
                            required: 14_942_209,
                            limit: 14_614_528,
                        }
                    )
                ))
            ),
            "unexpected aggregate-budget result: {result:?}"
        );
        assert!(inner.state.lock().queue.is_empty());
        resync_and_confirm_child(&inner, &child_shared).await;
    }

    async fn close_scaled_child(
        inner: &Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        shared: &Arc<ConnectionShared>,
    ) {
        let close_inner = inner.clone();
        let close_task = tokio::spawn(async move { close_inner.close().await });
        let close = next_staged_command(shared)
            .await
            .close_consumer
            .expect("close child command");
        let success = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close.request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        shared
            .inner
            .lock()
            .handle_bytes(shared.now_instant(), &encode(&success))
            .expect("confirm child close");
        shared.event_waker.notify_waiters();
        tokio::time::timeout(std::time::Duration::from_secs(1), close_task)
            .await
            .expect("scaled child close completes")
            .expect("close task joins")
            .expect("scaled aggregate closes");
        assert_eq!(inner.state.lock().model.status().receiver_budget_used(), 0);
        assert!(inner.state.lock().flow_reservations.is_empty());
    }

    async fn resync_and_confirm_child(
        inner: &Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        shared: &Arc<ConnectionShared>,
    ) {
        inner.request_resync("receiver budget rejected decode workspace".to_owned());
        let close = next_staged_command(shared)
            .await
            .close_consumer
            .expect("resync closes the child");
        let success = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close.request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        shared
            .inner
            .lock()
            .handle_bytes(shared.now_instant(), &encode(&success))
            .expect("confirm resync child close");
        shared.event_waker.notify_waiters();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                inner.reap_completed_tasks();
                let complete = {
                    let state = inner.state.lock();
                    let complete = state.children.is_empty() && state.flow_reservations.is_empty();
                    if complete {
                        assert_eq!(state.model.status().receiver_budget_used(), 0);
                    }
                    complete
                };
                if complete {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("resync child cleanup releases aggregate reservation");
    }

    #[tokio::test]
    async fn partial_batch_delivers_selected_members_with_exact_ids_and_debt() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let mut message = deferred_message(
            9,
            magnetar_proto::pb::MessageMetadata {
                num_messages_in_batch: Some(3),
                ..Default::default()
            },
            batch_payload(&[b"first", b"omitted", b"third"]),
            2,
        );
        message.ack_set = vec![0b101];

        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                message,
            )
            .await
            .expect("process partial batch");
        let messages = inner
            .reserve_batch(3, usize::MAX)
            .await
            .expect("reserve selected members");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].message.payload, b"first".as_slice());
        assert_eq!(messages[1].message.payload, b"third".as_slice());
        for (message, batch_index) in messages.iter().zip([0, 2]) {
            let ordinary = message
                .token
                .stream_message_id()
                .ordinary_message_id_data()
                .expect("canonical partial-batch id");
            assert_eq!(ordinary.batch_index, Some(batch_index));
            assert_eq!(ordinary.batch_size, Some(3));
            assert_eq!(ordinary.ack_set, vec![0b101]);
        }
        let mut outbound = child_shared.inner.lock().poll_transmit();
        let mut permits = Vec::new();
        while !outbound.is_empty() {
            if let Some(flow) = magnetar_proto::decode_one(&mut outbound)
                .expect("decode aggregate flow")
                .command
                .flow
            {
                permits.push(flow.message_permits);
            }
        }
        assert_eq!(permits, vec![2]);
    }

    #[test]
    fn reconnect_drops_old_session_batch_debt_from_fresh_flow() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .consumer
            .clone();
        let old_epoch = child_shared.inner.lock().session_epoch();
        child_shared.inner.lock().reset();

        child.flow_for_aggregate_with_debt(1, Some((old_epoch, 3)));

        let command = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode post-reconnect flow")
            .command
            .flow
            .expect("CommandFlow");
        assert_eq!(command.message_permits, 1);
    }

    #[tokio::test]
    async fn chunk_continuation_reassembles_and_retains_first_chunk_id() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let chunk_metadata = |chunk_id| magnetar_proto::pb::MessageMetadata {
            uuid: Some("aggregate-chunk".to_owned()),
            num_chunks_from_msg: Some(2),
            chunk_id: Some(chunk_id),
            total_chunk_msg_size: Some(4),
            ..Default::default()
        };

        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(10, chunk_metadata(0), bytes::Bytes::from_static(b"ab"), 1),
            )
            .await
            .expect("buffer first chunk");
        let _ = child_shared.inner.lock().poll_transmit();
        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(11, chunk_metadata(1), bytes::Bytes::from_static(b"cd"), 1),
            )
            .await
            .expect("complete chunk chain");
        let messages = inner
            .reserve_batch(1, usize::MAX)
            .await
            .expect("reserve reassembled message");
        assert_eq!(messages[0].message.payload, b"abcd".as_slice());
        let ordinary = messages[0]
            .token
            .stream_message_id()
            .ordinary_message_id_data()
            .expect("canonical chunk id");
        assert_eq!(ordinary.entry_id, 11);
        assert_eq!(
            ordinary
                .first_chunk_message_id
                .as_deref()
                .map(|first| first.entry_id),
            Some(10)
        );
    }

    #[tokio::test]
    async fn complete_entry_between_chunks_is_delivered_without_breaking_the_chain() {
        // Chunks of one logical message may be interleaved with entries of other
        // producers on the same segment. The entry that is not part of the live
        // chunk chain must be delivered as it is, and the chain must still
        // complete. Before ADR-0131 the complete entry was rejected with
        // `FlowPurposeMismatch` because the child held a chunk-continuation
        // permit, `child_loop` turned that into `request_resync`, and nothing was
        // acknowledged, so the broker replayed the same interleaving.
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let chunk_metadata = |chunk_id| magnetar_proto::pb::MessageMetadata {
            uuid: Some("interleaved-chunk".to_owned()),
            num_chunks_from_msg: Some(2),
            chunk_id: Some(chunk_id),
            total_chunk_msg_size: Some(4),
            ..Default::default()
        };

        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(10, chunk_metadata(0), bytes::Bytes::from_static(b"ab"), 1),
            )
            .await
            .expect("buffer first chunk");
        let _ = child_shared.inner.lock().poll_transmit();

        let session_epoch = child_shared.inner.lock().session_epoch();
        let plain = inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    11,
                    magnetar_proto::pb::MessageMetadata::default(),
                    bytes::Bytes::from_static(b"plain"),
                    1,
                ),
            )
            .await;
        assert!(
            plain.is_ok(),
            "a complete entry between two chunks must not be fatal to the aggregate: {plain:?}"
        );
        let _ = child_shared.inner.lock().poll_transmit();

        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(12, chunk_metadata(1), bytes::Bytes::from_static(b"cd"), 1),
            )
            .await
            .expect("complete the chunk chain after the interleaved entry");
        let messages = inner
            .reserve_batch(2, usize::MAX)
            .await
            .expect("reserve both messages");
        let mut payloads: Vec<_> = messages
            .iter()
            .map(|message| message.message.payload.to_vec())
            .collect();
        payloads.sort();
        assert_eq!(payloads, vec![b"abcd".to_vec(), b"plain".to_vec()]);
    }

    #[tokio::test]
    async fn first_chunk_of_another_message_between_chunks_keeps_both_chains() {
        // Two producers may chunk at the same time on one segment, so the first
        // chunk of a second message can arrive between two chunks of the first.
        // Before ADR-0131 it was rejected with `InvalidChunkFrame("chunk
        // continuation does not match its reserved chain")`, which resynchronized
        // the aggregate and replayed the same interleaving after every reconnect.
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let chunk_metadata = |uuid: &str, chunk_id| magnetar_proto::pb::MessageMetadata {
            uuid: Some(uuid.to_owned()),
            num_chunks_from_msg: Some(2),
            chunk_id: Some(chunk_id),
            total_chunk_msg_size: Some(4),
            ..Default::default()
        };

        let session_epoch = child_shared.inner.lock().session_epoch();
        inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    10,
                    chunk_metadata("chain-a", 0),
                    bytes::Bytes::from_static(b"ab"),
                    1,
                ),
            )
            .await
            .expect("buffer first chunk of the first message");
        let _ = child_shared.inner.lock().poll_transmit();

        let session_epoch = child_shared.inner.lock().session_epoch();
        let other = inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    11,
                    chunk_metadata("chain-b", 0),
                    bytes::Bytes::from_static(b"wx"),
                    1,
                ),
            )
            .await;
        assert!(
            other.is_ok(),
            "the first chunk of another message must not be fatal to the aggregate: {other:?}"
        );
        let _ = child_shared.inner.lock().poll_transmit();

        for (entry_id, uuid, payload) in [
            (12, "chain-a", b"cd".as_slice()),
            (13, "chain-b", b"yz".as_slice()),
        ] {
            let session_epoch = child_shared.inner.lock().session_epoch();
            inner
                .message_arrived(
                    child.source.clone(),
                    child.generation,
                    session_epoch,
                    &child.consumer,
                    deferred_message(
                        entry_id,
                        chunk_metadata(uuid, 1),
                        bytes::Bytes::copy_from_slice(payload),
                        1,
                    ),
                )
                .await
                .expect("complete one of the interleaved chunk chains");
            let _ = child_shared.inner.lock().poll_transmit();
        }
        let messages = inner
            .reserve_batch(2, usize::MAX)
            .await
            .expect("reserve both reassembled messages");
        let mut payloads: Vec<_> = messages
            .iter()
            .map(|message| message.message.payload.to_vec())
            .collect();
        payloads.sort();
        assert_eq!(payloads, vec![b"abcd".to_vec(), b"wxyz".to_vec()]);
    }

    #[tokio::test]
    async fn chunk_chain_beyond_the_budget_fails_the_consumer_instead_of_resynchronizing() {
        // A 3.5 MiB announced message needs its assembly and one more frame
        // permit at once. At the default 16 MiB budget that is 8.5 MiB against
        // the 8,322,936 bytes any single retained object may hold, so no
        // resynchronization can ever assemble it: the broker replays the same
        // unacknowledged first chunk against the same budget. The consumer must
        // fail with the budget error instead of requesting that resync forever.
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("child")
            .clone();
        let session_epoch = child_shared.inner.lock().session_epoch();
        let error = inner
            .message_arrived(
                child.source.clone(),
                child.generation,
                session_epoch,
                &child.consumer,
                deferred_message(
                    10,
                    magnetar_proto::pb::MessageMetadata {
                        uuid: Some("unassemblable".to_owned()),
                        num_chunks_from_msg: Some(2),
                        chunk_id: Some(0),
                        total_chunk_msg_size: Some(3_670_016),
                        ..Default::default()
                    },
                    bytes::Bytes::from_static(b"ab"),
                    1,
                ),
            )
            .await
            .expect_err("the chain cannot be assembled within the budget");
        assert!(matches!(
            error,
            StreamConsumerError::Model(magnetar_proto::StreamConsumerModelError::Budget(
                magnetar_proto::BudgetError::MessageTooLargeForBudget { .. }
            ))
        ));

        // `child_loop` answers a `message_arrived` error with `request_resync`;
        // the failed aggregate is already closing, so it schedules nothing.
        inner.request_resync(error.to_string());
        {
            let state = inner.state.lock();
            assert!(state.close_state.is_closing());
            assert!(
                !state.reconnect_requested,
                "a structural budget failure must not schedule a reconnect"
            );
            assert!(
                state
                    .terminal_error
                    .as_deref()
                    .is_some_and(|reason| reason.contains("data budget is")),
                "unexpected terminal error: {:?}",
                state.terminal_error
            );
        }
        match inner.reserve_batch(1, usize::MAX).await {
            Err(StreamConsumerError::Failed(reason)) => {
                assert!(reason.contains("data budget is"), "{reason}");
            }
            other => panic!("receive must report the budget failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancelled_aggregate_seek_requests_resynchronization() {
        let (inner, _child_shared) = aggregate_inner_with_child();
        let source = inner
            .state
            .lock()
            .model
            .assignment()
            .expect("assignment")
            .segments()[0]
            .source();
        let vector =
            magnetar_proto::PositionVector::new(1, [(source, magnetar_proto::MessageId::EARLIEST)])
                .expect("seek vector");
        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let mut seek = Box::pin(consumer.seek_positions(&vector));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(seek.as_mut(), &mut context).is_pending());

        drop(seek);

        let state = inner.state.lock();
        assert_eq!(
            state.model.phase(),
            magnetar_proto::AggregatePhase::ResyncRequired
        );
        assert!(state.reconnect_requested);
        assert!(matches!(
            state.events.back(),
            Some(StreamConsumerEvent::ResyncRequired { reason })
                if reason == "aggregate seek was cancelled"
        ));
    }

    #[tokio::test]
    async fn execute_actions_arms_all_seek_children_before_first_wait() {
        let (inner, first_shared) = aggregate_inner_with_child();
        let (first_source, generation, controller_incarnation) = {
            let state = inner.state.lock();
            let child = state.children.values().next().expect("first child");
            (
                child.source.clone(),
                child.generation,
                state.model.controller_incarnation(),
            )
        };
        let second_source = magnetar_proto::SegmentSource::new(
            magnetar_proto::SegmentId(2),
            magnetar_proto::canonical_segment_topic(
                "topic://public/default/scaled",
                magnetar_proto::KeyRange::FULL,
                magnetar_proto::SegmentId(2),
            )
            .expect("second segment topic"),
        )
        .expect("second source");
        let (second_consumer, second_shared) =
            attached_child_consumer(&second_source, magnetar_proto::MAX_FRAME_SIZE);
        inner.state.lock().children.insert(
            second_source.segment_id(),
            ChildRuntime {
                source: second_source.clone(),
                generation,
                consumer: second_consumer,
            },
        );
        let target = |source: magnetar_proto::SegmentSource, entry_id| {
            magnetar_proto::StreamMessageId::new(
                source,
                magnetar_proto::MessageId {
                    ledger_id: 3,
                    entry_id,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                },
            )
            .expect("seek target")
        };
        let actions = vec![
            magnetar_proto::StreamConsumerAction::SeekChild {
                source: first_source.clone(),
                controller_incarnation,
                child_generation: generation,
                stream_message_id: target(first_source, 5),
            },
            magnetar_proto::StreamConsumerAction::SeekChild {
                source: second_source.clone(),
                controller_incarnation,
                child_generation: generation,
                stream_message_id: target(second_source, 6),
            },
        ];
        let mut operation = Box::pin(inner.execute_actions(actions));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(operation.as_mut(), &mut context).is_pending());

        for shared in [first_shared, second_shared] {
            let mut bytes = shared.inner.lock().poll_transmit();
            let mut seeks = 0;
            while !bytes.is_empty() {
                if magnetar_proto::decode_one(&mut bytes)
                    .expect("decode staged seek")
                    .command
                    .seek
                    .is_some()
                {
                    seeks += 1;
                }
            }
            assert_eq!(seeks, 1);
        }
        drop(operation);

        let (missing_inner, _) = aggregate_inner_with_child();
        let missing_source = missing_inner
            .state
            .lock()
            .model
            .assignment()
            .expect("missing-child assignment")
            .segments()[0]
            .source();
        let vector = magnetar_proto::PositionVector::new(
            1,
            [(missing_source.clone(), magnetar_proto::MessageId::EARLIEST)],
        )
        .expect("missing-child seek vector");
        let actions = {
            let mut state = missing_inner.state.lock();
            let actions = state
                .model
                .begin_seek(&vector)
                .expect("begin missing-child seek");
            state.children.clear();
            actions
        };
        assert!(matches!(
            missing_inner.execute_actions(actions).await,
            Err(StreamConsumerError::Model(
                magnetar_proto::StreamConsumerModelError::PositionSourceUnavailable {
                    segment_source,
                }
            )) if segment_source == missing_source
        ));
        let state = missing_inner.state.lock();
        assert_eq!(
            state.model.phase(),
            magnetar_proto::AggregatePhase::ResyncRequired
        );
        assert!(state.reconnect_requested);
    }

    fn success(request_id: u64) -> bytes::BytesMut {
        encode(&magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        })
    }

    /// An aggregate with two attached children and one `SeekChild` action for
    /// each, for the paths that abandon a seek the broker will still answer.
    fn aggregate_inner_with_two_seek_children() -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        Vec<magnetar_proto::StreamConsumerAction>,
        [Arc<ConnectionShared>; 2],
    ) {
        let (inner, first_shared) = aggregate_inner_with_child();
        let (first_source, generation, controller_incarnation) = {
            let state = inner.state.lock();
            let child = state.children.values().next().expect("first child");
            (
                child.source.clone(),
                child.generation,
                state.model.controller_incarnation(),
            )
        };
        let second_source = magnetar_proto::SegmentSource::new(
            magnetar_proto::SegmentId(2),
            magnetar_proto::canonical_segment_topic(
                "topic://public/default/scaled",
                magnetar_proto::KeyRange::FULL,
                magnetar_proto::SegmentId(2),
            )
            .expect("second segment topic"),
        )
        .expect("second source");
        let (second_consumer, second_shared) =
            attached_child_consumer(&second_source, magnetar_proto::MAX_FRAME_SIZE);
        inner.state.lock().children.insert(
            second_source.segment_id(),
            ChildRuntime {
                source: second_source.clone(),
                generation,
                consumer: second_consumer,
            },
        );
        let target = |source: magnetar_proto::SegmentSource, entry_id| {
            magnetar_proto::StreamMessageId::new(
                source,
                magnetar_proto::MessageId {
                    ledger_id: 3,
                    entry_id,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                },
            )
            .expect("seek target")
        };
        let actions = vec![
            magnetar_proto::StreamConsumerAction::SeekChild {
                source: first_source.clone(),
                controller_incarnation,
                child_generation: generation,
                stream_message_id: target(first_source, 5),
            },
            magnetar_proto::StreamConsumerAction::SeekChild {
                source: second_source.clone(),
                controller_incarnation,
                child_generation: generation,
                stream_message_id: target(second_source, 6),
            },
        ];
        (inner, actions, [first_shared, second_shared])
    }

    /// The `request_id` of the one `CommandSeek` staged on this connection.
    fn staged_seek_request_id(shared: &Arc<ConnectionShared>) -> u64 {
        let mut bytes = shared.inner.lock().poll_transmit();
        let mut request_id = None;
        while !bytes.is_empty() {
            if let Some(seek) = magnetar_proto::decode_one(&mut bytes)
                .expect("decode staged seek")
                .command
                .seek
            {
                assert!(
                    request_id.replace(seek.request_id).is_none(),
                    "one seek is staged per child"
                );
            }
        }
        request_id.expect("a CommandSeek is staged")
    }

    /// Whether the connection still holds an unclaimed outcome for the request.
    fn retains_request_outcome(shared: &Arc<ConnectionShared>, request_id: u64) -> bool {
        shared
            .inner
            .lock()
            .take_outcome(magnetar_proto::PendingOpKey::Request(
                magnetar_proto::RequestId(request_id),
            ))
            .is_some()
    }

    #[tokio::test]
    async fn failed_aggregate_seek_leaves_no_outcome_for_abandoned_sibling_seeks() {
        // Both seeks are on the wire before either is awaited. The first one is
        // rejected, so `execute_actions` returns without ever awaiting the
        // second: the broker's late reply to it must not be kept for a caller
        // that no longer exists.
        let (inner, actions, [first_shared, second_shared]) =
            aggregate_inner_with_two_seek_children();
        let mut operation = Box::pin(inner.execute_actions(actions));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(operation.as_mut(), &mut context).is_pending());
        let first_request_id = staged_seek_request_id(&first_shared);
        let second_request_id = staged_seek_request_id(&second_shared);

        first_shared
            .inner
            .lock()
            .handle_bytes(
                std::time::Instant::now(),
                &encode(&magnetar_proto::pb::BaseCommand {
                    r#type: magnetar_proto::pb::base_command::Type::Error as i32,
                    error: Some(magnetar_proto::pb::CommandError {
                        request_id: first_request_id,
                        error: magnetar_proto::pb::ServerError::MetadataError as i32,
                        message: "seek failed".to_owned(),
                    }),
                    ..Default::default()
                }),
            )
            .expect("reject the first seek");
        let result = std::future::Future::poll(operation.as_mut(), &mut context);
        assert!(
            matches!(&result, std::task::Poll::Ready(Err(_))),
            "a rejected seek fails the action list, got {result:?}"
        );
        drop(operation);

        second_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &success(second_request_id))
            .expect("late reply to the abandoned seek");
        assert!(
            !retains_request_outcome(&second_shared, second_request_id),
            "the abandoned sibling seek's late reply left an outcome nobody will take"
        );
    }

    #[tokio::test]
    async fn cancelled_aggregate_seek_leaves_no_outcome_for_its_staged_seeks() {
        // Dropping the action list after both seeks were staged abandons the
        // awaited one and the one never awaited alike; the broker still answers
        // both.
        let (inner, actions, [first_shared, second_shared]) =
            aggregate_inner_with_two_seek_children();
        let mut operation = Box::pin(inner.execute_actions(actions));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(operation.as_mut(), &mut context).is_pending());
        let first_request_id = staged_seek_request_id(&first_shared);
        let second_request_id = staged_seek_request_id(&second_shared);
        drop(operation);

        first_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &success(first_request_id))
            .expect("late reply to the awaited seek");
        second_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &success(second_request_id))
            .expect("late reply to the never-awaited seek");
        let awaited = retains_request_outcome(&first_shared, first_request_id);
        let staged = retains_request_outcome(&second_shared, second_request_id);
        assert!(
            !awaited && !staged,
            "late replies left outcomes nobody will take (awaited seek: {awaited}, never-awaited seek: {staged})"
        );
    }

    /// The consumer slot of the child the aggregate holds for `segment`.
    fn child_consumer_slot(
        inner: &StreamConsumerInner<moonpool_core::TokioProviders>,
        shared: &Arc<ConnectionShared>,
        segment: magnetar_proto::SegmentId,
    ) -> Arc<magnetar_proto::ConsumerSlot> {
        let handle = inner
            .state
            .lock()
            .children
            .get(&segment)
            .expect("child runtime")
            .consumer
            .handle();
        shared
            .inner
            .lock()
            .consumer(handle)
            .expect("child consumer slot")
            .clone()
    }

    /// Whether a `CommandSubscribe` is among the frames staged on `shared`.
    fn stages_subscribe(shared: &Arc<ConnectionShared>) -> bool {
        let mut bytes = shared.inner.lock().poll_transmit();
        let mut subscribed = false;
        while !bytes.is_empty() {
            subscribed |= magnetar_proto::decode_one(&mut bytes)
                .expect("decode staged frame")
                .command
                .subscribe
                .is_some();
        }
        subscribed
    }

    #[tokio::test]
    async fn dropped_aggregate_seek_hands_its_awaited_request_to_the_connection() {
        // `execute_actions` stages both seeks, then awaits the first. Dropped
        // there, the awaited seek belongs to the abandon guard (ADR-0133): the
        // connection keeps its request, retagged, and re-attaches the consumer
        // the broker dropped when the `Success` lands. Only the seek never
        // awaited is cancelled. Were the staged seek's own cancellation still
        // armed for the awaited one, it would remove the retagged request and
        // the `Success` would re-attach nothing.
        let (inner, actions, [first_shared, second_shared]) =
            aggregate_inner_with_two_seek_children();
        let mut operation = Box::pin(inner.execute_actions(actions));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(operation.as_mut(), &mut context).is_pending());
        let first_request_id = staged_seek_request_id(&first_shared);
        let second_request_id = staged_seek_request_id(&second_shared);
        drop(operation);

        let awaited_pending = first_shared
            .inner
            .lock()
            .has_pending_request_for_test(magnetar_proto::RequestId(first_request_id));
        let staged_pending = second_shared
            .inner
            .lock()
            .has_pending_request_for_test(magnetar_proto::RequestId(second_request_id));
        first_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &success(first_request_id))
            .expect("late reply to the awaited seek");
        second_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &success(second_request_id))
            .expect("late reply to the never-awaited seek");
        let awaited_resubscribed = stages_subscribe(&first_shared);
        let staged_resubscribed = stages_subscribe(&second_shared);
        assert!(
            awaited_pending && awaited_resubscribed,
            "awaited seek retagged (pending: {awaited_pending}) and re-attached on Success \
             (resubscribed: {awaited_resubscribed})"
        );
        assert!(
            !staged_pending && !staged_resubscribed,
            "never-awaited seek cancelled (pending: {staged_pending}) and its Success ignored \
             (resubscribed: {staged_resubscribed})"
        );
    }

    #[tokio::test]
    async fn dropped_aggregate_seek_leaves_a_rejected_awaited_seek_to_the_connection() {
        // The same drop, answered with a rejection: the connection must still
        // own the awaited seek's request, so its `Error` runs the rejected-seek
        // recovery, which thaws the consumer `begin_seek` froze. The seek never
        // awaited was cancelled and its rejection finds no request.
        let (inner, actions, [first_shared, second_shared]) =
            aggregate_inner_with_two_seek_children();
        let first_segment = match &actions[0] {
            magnetar_proto::StreamConsumerAction::SeekChild { source, .. } => source.segment_id(),
            other => panic!("the first action seeks the first child, got {other:?}"),
        };
        let first_slot = child_consumer_slot(&inner, &first_shared, first_segment);
        let mut operation = Box::pin(inner.execute_actions(actions));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(operation.as_mut(), &mut context).is_pending());
        let first_request_id = staged_seek_request_id(&first_shared);
        let second_request_id = staged_seek_request_id(&second_shared);
        drop(operation);

        let staged_pending = second_shared
            .inner
            .lock()
            .has_pending_request_for_test(magnetar_proto::RequestId(second_request_id));
        let reject = |request_id| {
            encode(&magnetar_proto::pb::BaseCommand {
                r#type: magnetar_proto::pb::base_command::Type::Error as i32,
                error: Some(magnetar_proto::pb::CommandError {
                    request_id,
                    error: magnetar_proto::pb::ServerError::MetadataError as i32,
                    message: "seek failed".to_owned(),
                }),
                ..Default::default()
            })
        };
        first_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &reject(first_request_id))
            .expect("late rejection of the awaited seek");
        second_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &reject(second_request_id))
            .expect("late rejection of the never-awaited seek");
        // `seek_acked` hands back the seek still pending on the consumer: none
        // once the rejection was recovered.
        let still_frozen = first_slot.state.lock().seek_acked();
        assert_eq!(
            still_frozen, None,
            "the awaited seek's rejection must thaw its consumer"
        );
        assert!(
            !staged_pending,
            "the never-awaited seek's request must have been cancelled"
        );
        assert!(
            !retains_request_outcome(&first_shared, first_request_id)
                && !retains_request_outcome(&second_shared, second_request_id),
            "late rejections left outcomes nobody will take"
        );
    }

    #[tokio::test]
    async fn failed_aggregate_seek_closes_children_before_requesting_resync() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let source = inner
            .state
            .lock()
            .model
            .assignment()
            .expect("assignment")
            .segments()[0]
            .source();
        let vector = magnetar_proto::PositionVector::new(
            1,
            [(
                source,
                magnetar_proto::MessageId {
                    ledger_id: 3,
                    entry_id: 5,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                },
            )],
        )
        .expect("seek vector");
        let actions = inner
            .state
            .lock()
            .model
            .begin_seek(&vector)
            .expect("begin seek");
        let task_inner = inner.clone();
        let task = tokio::spawn(async move {
            let result = task_inner.execute_actions(actions).await;
            if let Err(error) = &result {
                task_inner.request_resync(error.to_string());
            }
            result
        });
        tokio::task::yield_now().await;

        let seek_request_id = {
            let mut staged = child_shared.inner.lock().poll_transmit();
            let mut request_id = None;
            while !staged.is_empty() {
                let command = magnetar_proto::decode_one(&mut staged)
                    .expect("decode seek frame")
                    .command;
                if let Some(seek) = command.seek {
                    request_id = Some(seek.request_id);
                }
            }
            request_id.expect("seek command")
        };
        let error = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Error as i32,
            error: Some(magnetar_proto::pb::CommandError {
                request_id: seek_request_id,
                error: magnetar_proto::pb::ServerError::MetadataError as i32,
                message: "seek failed".to_owned(),
            }),
            ..Default::default()
        };
        let frame = encode(&error);
        child_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &frame)
            .expect("reject seek");
        tokio::task::yield_now().await;
        assert!(
            inner.state.lock().reconnect_requested,
            "seek failure fences child loops before close confirmation"
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("failed seek returns while owned teardown retains the child close");
        assert_eq!(inner.state.lock().children.len(), 1);

        let close_request_id = {
            let mut staged = child_shared.inner.lock().poll_transmit();
            let mut request_id = None;
            while !staged.is_empty() {
                let command = magnetar_proto::decode_one(&mut staged)
                    .expect("decode cleanup frame")
                    .command;
                if let Some(close) = command.close_consumer {
                    request_id = Some(close.request_id);
                }
            }
            request_id.expect("confirmation-bearing child close")
        };
        let success = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        let frame = encode(&success);
        child_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &frame)
            .expect("confirm child close");
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), task)
                .await
                .expect("seek cleanup completes")
                .expect("seek task"),
            Err(StreamConsumerError::Client(ClientError::Broker {
                code,
                message,
            })) if code == magnetar_proto::pb::ServerError::MetadataError as i32
                 && message == "seek failed"
        ));
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !inner.state.lock().children.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("owned seek teardown completes");

        let state = inner.state.lock();
        assert_eq!(
            state.model.phase(),
            magnetar_proto::AggregatePhase::ResyncRequired
        );
        assert_eq!(state.model.status().pending_ownership(), []);
        assert!(state.children.is_empty());
        assert!(state.flow_reservations.is_empty());
        assert!(state.reconnect_requested);
        assert!(matches!(
            state.events.back(),
            Some(StreamConsumerEvent::ResyncRequired { .. })
        ));
    }

    #[tokio::test]
    async fn scalable_task_handle_joins_owned_work() {
        let subscriber = subscriber_with_allow_list();
        let handle = subscriber.spawn_task("scalable-test", async {});
        handle.join().await.expect("task joins");
    }

    #[tokio::test]
    async fn completed_aggregate_tasks_are_reaped_when_tracking_new_work() {
        let inner = empty_aggregate_inner();
        let completed = inner.subscriber.spawn_task("completed", async {});
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !completed.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first task completes");
        inner.state.lock().tasks.push(completed);

        let gate = Arc::new(Notify::new());
        let task_gate = gate.clone();
        let pending = inner.subscriber.spawn_task("pending", async move {
            task_gate.notified().await;
        });
        {
            let mut state = inner.state.lock();
            StreamConsumerInner::track_task(&mut state, pending);
            assert_eq!(state.tasks.len(), 1);
        }

        gate.notify_one();
        let tasks = core::mem::take(&mut inner.state.lock().tasks);
        for task in tasks {
            task.join().await.expect("tracked task joins");
        }
    }

    #[test]
    fn transaction_outcome_admission_is_singleflight_and_retryable() {
        let completion = TransactionOutcomeCompletion::new(
            magnetar_proto::TransactionAcknowledgementOutcome::Committed,
        );
        assert!(completion.try_start());
        assert!(!completion.try_start(), "one worker owns propagation");

        completion.finish(Err("retryable failure".to_owned()));
        assert!(completion.try_start(), "a failed worker may be retried");
        completion.finish(Ok(()));
        assert!(!completion.try_start(), "success is terminal");

        let state = completion.state.lock();
        assert!(matches!(state.result, Some(Ok(()))));
        assert!(!state.running);
    }

    #[tokio::test]
    async fn settled_transaction_outcomes_are_not_retained_until_the_aggregate_closes() {
        // The facade reports each transaction's outcome once and then forgets
        // the transaction, so a long-lived consumer must not keep one
        // completion record per transaction it ever took part in. A second
        // round of distinct transactions must not grow what the first round
        // left behind: evicting a record once its result was delivered, or
        // keeping a bounded window no wider than one round, satisfies it.
        const ROUND: u64 = 4_096;
        let inner = empty_aggregate_inner();
        let mut retained = Vec::new();
        for start in [0, ROUND] {
            for sequence in start..start + ROUND {
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    inner.transaction_outcome(
                        magnetar_proto::TxnId::new(sequence, 1),
                        magnetar_proto::TransactionAcknowledgementOutcome::Committed,
                    ),
                )
                .await
                .expect("outcome propagation finishes")
                .expect("outcome propagation succeeds");
            }
            retained.push(inner.state.lock().transaction_outcomes.len());
        }

        let (after_first, after_second) = (retained[0], retained[1]);
        assert!(
            after_second <= after_first,
            "settled transaction outcomes grow with the transaction count: {after_first} \
             retained after {ROUND} transactions, {after_second} after {}",
            2 * ROUND
        );
    }

    #[tokio::test]
    async fn settled_transaction_outcomes_keep_the_newest_window_and_evict_the_oldest() {
        // The record of a settled transaction answers a repeated outcome for it,
        // so the aggregate keeps the newest records and drops the oldest first,
        // and a record that is still in the window is not propagated again.
        let inner = empty_aggregate_inner();
        let window = MAX_SETTLED_TRANSACTION_OUTCOMES as u64;
        for sequence in 0..window + 3 {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                inner.transaction_outcome(
                    magnetar_proto::TxnId::new(sequence, 1),
                    magnetar_proto::TransactionAcknowledgementOutcome::Committed,
                ),
            )
            .await
            .expect("outcome propagation finishes")
            .expect("outcome propagation succeeds");
        }
        let retained = || {
            inner
                .state
                .lock()
                .transaction_outcomes
                .keys()
                .map(|txn_id| txn_id.most_sig_bits)
                .collect::<Vec<_>>()
        };
        assert_eq!(retained(), (3..window + 3).collect::<Vec<_>>());
        assert_eq!(
            inner.state.lock().settled_transaction_outcomes.len(),
            MAX_SETTLED_TRANSACTION_OUTCOMES
        );

        // A repeat of a retained transaction is answered from its record: the
        // window neither grows nor moves.
        inner
            .transaction_outcome(
                magnetar_proto::TxnId::new(window + 2, 1),
                magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            )
            .await
            .expect("repeated outcome is answered from its record");
        assert_eq!(retained(), (3..window + 3).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_failed_transaction_outcome_propagation_keeps_its_record_for_the_retry() {
        // An unknown outcome resynchronizes the aggregate, which closes its child; the broker
        // rejects that close, so the propagation fails. The record is what a retry resumes, so it
        // stays, and it does not join the window of settled records that are evicted oldest first.
        let (inner, child_shared) = aggregate_inner_with_child();
        let txn_id = magnetar_proto::TxnId::new(0x5e, 0x77);
        let mut outcome = Box::pin(inner.transaction_outcome(
            txn_id,
            magnetar_proto::TransactionAcknowledgementOutcome::Unknown,
        ));
        std::future::poll_fn(|context| {
            assert!(
                std::future::Future::poll(outcome.as_mut(), context).is_pending(),
                "the propagation waits for the child close"
            );
            std::task::Poll::Ready(())
        })
        .await;
        let mut close_request_id = None;
        for _ in 0..1024 {
            let mut staged = child_shared.inner.lock().poll_transmit();
            while !staged.is_empty() {
                let command = magnetar_proto::decode_one(&mut staged)
                    .expect("decode child frame")
                    .command;
                if let Some(close) = command.close_consumer {
                    close_request_id = Some(close.request_id);
                }
            }
            if close_request_id.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let close_request_id = close_request_id.expect("the resynchronization closes the child");
        let error = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Error as i32,
            error: Some(magnetar_proto::pb::CommandError {
                request_id: close_request_id,
                error: magnetar_proto::pb::ServerError::MetadataError as i32,
                message: "close failed".to_owned(),
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &encode(&error))
            .expect("reject the child close");

        let result = tokio::time::timeout(std::time::Duration::from_secs(5), outcome)
            .await
            .expect("outcome propagation finishes");
        assert!(
            result.is_err(),
            "a rejected child close fails the propagation: {result:?}"
        );
        let state = inner.state.lock();
        assert!(
            state.transaction_outcomes.contains_key(&txn_id),
            "a failed propagation keeps its record for the retry"
        );
        assert!(
            !state.settled_transaction_outcomes.contains(&txn_id),
            "a failed propagation is not a settled one"
        );
    }

    #[tokio::test]
    async fn transaction_outcome_continues_after_waiter_cancellation() {
        let mut inner = empty_aggregate_inner();
        let hook = Arc::new(TransactionOutcomeParkHook::default());
        Arc::get_mut(&mut inner)
            .expect("fixture has one aggregate owner")
            .transaction_outcome_park_hook = Some(hook.clone());
        let txn_id = magnetar_proto::TxnId::new(17, 23);
        let waiter_inner = inner.clone();
        let waiter = tokio::spawn(async move {
            waiter_inner
                .transaction_outcome(
                    txn_id,
                    magnetar_proto::TransactionAcknowledgementOutcome::Committed,
                )
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(1), hook.reached.notified())
            .await
            .expect("outcome worker reaches participant propagation");
        assert!(
            inner
                .state
                .lock()
                .tasks
                .iter()
                .any(|task| !task.is_finished()),
            "outcome work is tracked before it can race aggregate close"
        );
        waiter.abort();
        assert!(waiter.await.expect_err("waiter cancelled").is_cancelled());
        hook.release.notify_one();

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            inner.transaction_outcome(
                txn_id,
                magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            ),
        )
        .await
        .expect("retry observes owned outcome task")
        .expect("outcome propagation completes");
        let state = inner.state.lock();
        assert!(matches!(
            state
                .transaction_outcomes
                .get(&txn_id)
                .expect("tracked outcome")
                .state
                .lock()
                .result
                .clone(),
            Some(Ok(()))
        ));
        assert_eq!(
            state
                .events
                .iter()
                .filter(|event| matches!(event, StreamConsumerEvent::TransactionOutcome { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn unknown_transaction_outcome_discards_stale_queued_deliveries() {
        // An unknown outcome fences the model and closes every child, so each
        // delivery still queued for those children is bound to a generation
        // that can never be issued again. The queue must be reset exactly as
        // `request_resync` resets it; otherwise the first stale `Fresh` entry
        // makes every `receive` fail and hides the deliveries queued behind it.
        let inner = aggregate_inner_with_two_messages();
        assert_eq!(inner.state.lock().queue.len(), 2);

        inner
            .transaction_outcome(
                magnetar_proto::TxnId::new(7, 11),
                magnetar_proto::TransactionAcknowledgementOutcome::Unknown,
            )
            .await
            .expect("unknown outcome propagation");

        // After the reset a receive waits for the resynchronized children; it
        // must not complete with an error raised by the stale queue head.
        match tokio::time::timeout(
            std::time::Duration::from_millis(200),
            inner.reserve_batch(1, usize::MAX),
        )
        .await
        {
            Err(_elapsed) => {}
            Ok(Err(error)) => panic!(
                "receive must wait for the resynchronized children, but it failed on a stale \
                 queued delivery: {error:?}"
            ),
            Ok(Ok(messages)) => panic!(
                "receive must not hand out {} delivery(ies) bound to a closed child generation",
                messages.len()
            ),
        }
        assert_eq!(
            inner.state.lock().queue.len(),
            0,
            "an unknown outcome must discard the deliveries queued for the closed children"
        );
    }

    #[tokio::test]
    async fn transaction_outcome_completes_while_the_aggregate_is_fenced() {
        // A commit that lands between a resynchronization and the replacement
        // baseline finds the aggregate fenced, so every retained authority is
        // refused by the model. The outcome must still be reported once: a
        // fenced authority has nothing left to settle and is not a failure.
        let inner = aggregate_inner_with_two_messages();
        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let txn_id = magnetar_proto::TxnId::new(7, 11);

        let first = consumer.receive().await.expect("first delivery");
        {
            let mut state = inner.state.lock();
            let fenced = state
                .model
                .admit_individual_transactional_acknowledgement(&first.token)
                .expect("acknowledgement is admitted at the current epoch")
                .authority;
            state
                .pending_transactions
                .entry(txn_id)
                .or_default()
                .push(fenced);
        }
        inner.request_resync("test resynchronization".to_owned());
        let tasks = core::mem::take(&mut inner.state.lock().tasks);
        for task in tasks {
            task.join().await.expect("resynchronization close joins");
        }
        assert_eq!(
            inner.state.lock().model.phase(),
            magnetar_proto::AggregatePhase::ResyncRequired
        );

        let result = inner
            .transaction_outcome(
                txn_id,
                magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            )
            .await;
        let reported = inner
            .state
            .lock()
            .events
            .iter()
            .filter(|event| matches!(event, StreamConsumerEvent::TransactionOutcome { .. }))
            .count();
        assert_eq!(
            reported, 1,
            "the commit of a fenced authority must be reported (result: {result:?})"
        );
        result.expect("a fenced authority must not fail the commit propagation");
    }

    #[tokio::test]
    async fn transaction_outcome_after_the_model_began_closing_is_not_reported() {
        // Only a resynchronization retires an authority. The aggregate's own
        // close() empties the per-transaction list in the step that moves the
        // model to Closing, so this state is built by hand: the model is
        // Closing and an authority is still listed. The skip must refuse it
        // rather than treat every aggregate phase as retired.
        let inner = aggregate_inner_with_two_messages();
        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let txn_id = magnetar_proto::TxnId::new(7, 11);

        let first = consumer.receive().await.expect("first delivery");
        {
            let mut state = inner.state.lock();
            let authority = state
                .model
                .admit_individual_transactional_acknowledgement(&first.token)
                .expect("acknowledgement is admitted at the current epoch")
                .authority;
            state
                .pending_transactions
                .entry(txn_id)
                .or_default()
                .push(authority);
            state.model.close().expect("the model begins closing");
            assert_eq!(state.model.phase(), magnetar_proto::AggregatePhase::Closing);
        }

        let result = inner
            .transaction_outcome(
                txn_id,
                magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            )
            .await;
        let reported = inner
            .state
            .lock()
            .events
            .iter()
            .filter(|event| matches!(event, StreamConsumerEvent::TransactionOutcome { .. }))
            .count();
        assert_eq!(
            reported, 0,
            "a closing aggregate must not report the commit as settled (result: {result:?})"
        );
        assert!(
            matches!(&result, Err(StreamConsumerError::Failed(message)) if message.contains("Closing")),
            "the closing phase must fail the commit propagation, got {result:?}"
        );
    }

    #[tokio::test]
    async fn transaction_outcome_settles_live_authorities_behind_a_stale_one() {
        // A resynchronization between two acknowledgements of one transaction
        // retires the first authority (its delivery epoch is gone) but leaves
        // it in the runtime's per-transaction list, ahead of the authority
        // admitted after the reconnect. Propagating the commit must skip the
        // fenced authority and still settle the live one; it must not drop the
        // whole list and stop at the first stale entry.
        let inner = aggregate_inner_with_two_messages();
        let consumer = StreamConsumer {
            inner: inner.clone(),
        };
        let txn_id = magnetar_proto::TxnId::new(7, 11);

        let first = consumer.receive().await.expect("first delivery");
        {
            let mut state = inner.state.lock();
            let retired = state
                .model
                .admit_individual_transactional_acknowledgement(&first.token)
                .expect("first acknowledgement is admitted at the current epoch")
                .authority;
            state
                .pending_transactions
                .entry(txn_id)
                .or_default()
                .push(retired);
        }

        // Resynchronize: the model fences every authority and the close task
        // confirms the child, as a broker-side child failure would.
        inner.request_resync("test resynchronization".to_owned());
        let tasks = core::mem::take(&mut inner.state.lock().tasks);
        for task in tasks {
            task.join().await.expect("resynchronization close joins");
        }

        // Reconnect: a replacement incarnation reopens the child and delivers
        // a message of the new delivery epoch.
        let (snapshot, assignment) = control_plane_fixture();
        let source = assignment.segments()[0].source();
        {
            let mut state = inner.state.lock();
            let open = state
                .model
                .apply_reconnect_baseline(
                    magnetar_proto::ControllerIncarnation(2),
                    snapshot,
                    assignment,
                )
                .expect("replacement baseline");
            let generation = open
                .iter()
                .find_map(|action| match action {
                    magnetar_proto::StreamConsumerAction::OpenChild {
                        child_generation, ..
                    } => Some(*child_generation),
                    _ => None,
                })
                .expect("replacement child open action");
            let flow = state
                .model
                .child_opened(source.segment_id(), generation)
                .expect("replacement child opened");
            let reservation = flow
                .iter()
                .find_map(|action| match action {
                    magnetar_proto::StreamConsumerAction::GrantFlow { reservation, .. } => {
                        Some(*reservation)
                    }
                    _ => None,
                })
                .expect("replacement flow grant");
            let message = magnetar_proto::IncomingMessage {
                message_id: magnetar_proto::MessageId {
                    ledger_id: 1,
                    entry_id: 3,
                    partition: -1,
                    batch_index: -1,
                    batch_size: 0,
                },
                metadata: Arc::new(magnetar_proto::pb::MessageMetadata::default()),
                single_metadata: None,
                payload: bytes::Bytes::from_static(b"data"),
                redelivery_count: 0,
                broker_entry_metadata: None,
                arrived_at: std::time::Instant::now(),
            };
            let transition = state
                .model
                .message_arrived(
                    source.segment_id(),
                    generation,
                    reservation,
                    message.retained_bytes(),
                )
                .expect("replacement message retained");
            let message_id_data = message.message_id.to_pb();
            state.queue.push_back(QueuedMessage {
                source: source.clone(),
                generation,
                message,
                delivery: QueuedDelivery::Fresh {
                    reservation: transition.retained,
                    message_id_data,
                },
            });
        }
        let second = consumer.receive().await.expect("replacement delivery");
        {
            let mut state = inner.state.lock();
            let live = state
                .model
                .admit_individual_transactional_acknowledgement(&second.token)
                .expect("replacement acknowledgement is admitted at the new epoch")
                .authority;
            state
                .pending_transactions
                .entry(txn_id)
                .or_default()
                .push(live);
        }

        // The application commits; the retry is what the facade would not do,
        // so a lost authority cannot be recovered by it.
        let committed = magnetar_proto::TransactionAcknowledgementOutcome::Committed;
        let first_result = inner.transaction_outcome(txn_id, committed).await;
        let retry_result = inner.transaction_outcome(txn_id, committed).await;

        // Committing settles the live authority and so resolves its delivery
        // lease: the replacement token is gone, not still pending.
        let probe = inner
            .state
            .lock()
            .model
            .clone()
            .admit_individual_transactional_acknowledgement(&second.token);
        assert!(
            matches!(
                probe,
                Err(magnetar_proto::StreamConsumerModelError::StaleDeliveryToken)
            ),
            "the live authority behind a stale one must be settled by the commit \
             (first call: {first_result:?}, retry: {retry_result:?}), but the replacement \
             delivery is still held: {probe:?}"
        );
        first_result.expect("a stale authority must not fail the commit propagation");
        retry_result.expect("a retry after propagation succeeds");
    }

    #[tokio::test]
    async fn transaction_outcome_controls_child_timeout_tracking() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let child = inner
            .state
            .lock()
            .children
            .values()
            .next()
            .expect("attached child")
            .consumer
            .clone();
        let message_id = magnetar_proto::MessageId {
            ledger_id: 31,
            entry_id: 41,
            partition: -1,
            batch_index: -1,
            batch_size: 0,
        };
        {
            let mut tracker = magnetar_proto::trackers::UnackedMessageTracker::new(
                child.handle(),
                std::time::Duration::from_secs(30),
            );
            tracker.add(message_id, std::time::Instant::now());
            child_shared
                .inner
                .lock()
                .consumer(child.handle())
                .expect("attached child")
                .state
                .lock()
                .unacked_tracker = Some(tracker);
        }
        let aborted = magnetar_proto::TxnId::new(19, 29);
        let ack_child = child.clone();
        let ack = tokio::spawn(async move {
            ack_child
                .ack_stream_component(
                    vec![message_id],
                    vec![message_id.to_pb()],
                    magnetar_proto::pb::command_ack::AckType::Individual,
                    Some(aborted),
                )
                .await
        });
        tokio::task::yield_now().await;
        let command = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode transactional acknowledgement")
            .command
            .ack
            .expect("CommandAck");
        let response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::AckResponse as i32,
            ack_response: Some(magnetar_proto::pb::CommandAckResponse {
                consumer_id: command.consumer_id,
                txnid_least_bits: command.txnid_least_bits,
                txnid_most_bits: command.txnid_most_bits,
                error: None,
                message: None,
                request_id: command.request_id,
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&response))
            .expect("accept transactional acknowledgement");
        ack.await.expect("ack task").expect("ack accepted");
        assert!(
            child.unacked_deadline_for_test().is_some(),
            "uncommitted delivery remains tracked"
        );

        inner
            .transaction_outcome(
                aborted,
                magnetar_proto::TransactionAcknowledgementOutcome::Aborted,
            )
            .await
            .expect("abort propagation");
        assert!(
            child.unacked_deadline_for_test().is_some(),
            "uncommitted delivery remains tracked"
        );

        let abort_deadline = child.unacked_deadline_for_test().expect("abort timeout");
        {
            let slot = child_shared
                .inner
                .lock()
                .consumer(child.handle())
                .expect("child slot")
                .to_owned();
            let mut state = slot.state.lock();
            let tracker = state.unacked_tracker.as_mut().expect("timeout tracker");
            assert_eq!(
                tracker.poll(abort_deadline),
                vec![magnetar_proto::trackers::UnackedAction::RedeliverExpired {
                    handle: child.handle(),
                    message_ids: vec![message_id],
                }],
                "abort preserves exact message redelivery"
            );
            tracker.add(message_id, abort_deadline);
        }

        let committed = magnetar_proto::TxnId::new(20, 30);
        let ack_child = child.clone();
        let ack = tokio::spawn(async move {
            ack_child
                .ack_stream_component(
                    vec![message_id],
                    vec![message_id.to_pb()],
                    magnetar_proto::pb::command_ack::AckType::Individual,
                    Some(committed),
                )
                .await
        });
        tokio::task::yield_now().await;
        let command = magnetar_proto::decode_one(&mut child_shared.inner.lock().poll_transmit())
            .expect("decode committed acknowledgement")
            .command
            .ack
            .expect("CommandAck");
        let response = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::AckResponse as i32,
            ack_response: Some(magnetar_proto::pb::CommandAckResponse {
                consumer_id: command.consumer_id,
                txnid_least_bits: command.txnid_least_bits,
                txnid_most_bits: command.txnid_most_bits,
                error: None,
                message: None,
                request_id: command.request_id,
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&response))
            .expect("accept committed acknowledgement");
        ack.await.expect("ack task").expect("ack accepted");
        assert!(
            child.unacked_deadline_for_test().is_some(),
            "uncommitted delivery remains tracked"
        );

        inner
            .transaction_outcome(
                committed,
                magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            )
            .await
            .expect("commit propagation");
        let commit_deadline = child
            .unacked_deadline_for_test()
            .expect("retained timer bucket");
        let slot = child_shared
            .inner
            .lock()
            .consumer(child.handle())
            .expect("child slot")
            .to_owned();
        assert!(
            slot.state
                .lock()
                .unacked_tracker
                .as_mut()
                .expect("timeout tracker")
                .poll(commit_deadline)
                .is_empty(),
            "commit prevents message redelivery"
        );
    }

    #[tokio::test]
    async fn interrupted_transaction_outcome_fences_stale_flow_and_retries_close() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let actions = {
            let mut state = inner.state.lock();
            let child = state.children.values().next().expect("attached child");
            let key = (child.source.segment_id(), child.generation);
            let flow = magnetar_proto::StreamConsumerAction::GrantFlow {
                source: child.source.clone(),
                controller_incarnation: state.model.controller_incarnation(),
                child_generation: child.generation,
                reservation: state.flow_reservations[&key],
                purpose: magnetar_proto::FlowPurpose::Message,
            };
            let mut actions = state
                .model
                .require_resync()
                .expect("produce confirmation-bearing close");
            actions.insert(0, flow);
            actions
        };
        assert!(matches!(
            actions.as_slice(),
            [
                magnetar_proto::StreamConsumerAction::GrantFlow { .. },
                magnetar_proto::StreamConsumerAction::CloseChild { .. }
            ]
        ));
        let completion = Arc::new(TransactionOutcomeCompletion::new(
            magnetar_proto::TransactionAcknowledgementOutcome::Committed,
        ));
        *completion.work.lock() = Some(TransactionOutcomeWork {
            actions: actions.into(),
            completions: VecDeque::new(),
        });
        let txn_id = magnetar_proto::TxnId::new(21, 31);
        let mut first = Box::pin(inner.propagate_transaction_outcome(
            txn_id,
            magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            &completion,
        ));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(first.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        drop(first);
        assert_eq!(inner.state.lock().children.len(), 1);
        let mut first_staged = child_shared.inner.lock().poll_transmit();
        let mut first_flows = 0;
        let mut original_close = None;
        while !first_staged.is_empty() {
            let command = magnetar_proto::decode_one(&mut first_staged)
                .expect("decode first outcome work")
                .command;
            if command.flow.is_some() {
                first_flows += 1;
            }
            if let Some(close) = command.close_consumer {
                assert!(original_close.replace(close.request_id).is_none());
            }
        }
        assert_eq!(first_flows, 0, "closing children reject stale FLOW work");
        let close_request_id = original_close.expect("original confirmation-bearing close");

        let mut retry = Box::pin(inner.propagate_transaction_outcome(
            txn_id,
            magnetar_proto::TransactionAcknowledgementOutcome::Committed,
            &completion,
        ));
        std::future::poll_fn(|context| {
            assert!(matches!(
                std::future::Future::poll(retry.as_mut(), context),
                std::task::Poll::Pending
            ));
            std::task::Poll::Ready(())
        })
        .await;
        {
            let mut staged = child_shared.inner.lock().poll_transmit();
            let mut retried_closes = 0;
            let mut retried_flows = 0;
            while !staged.is_empty() {
                let command = magnetar_proto::decode_one(&mut staged)
                    .expect("decode child close")
                    .command;
                if let Some(close) = command.close_consumer {
                    assert_eq!(close.request_id, close_request_id);
                    retried_closes += 1;
                }
                if command.flow.is_some() {
                    retried_flows += 1;
                }
            }
            assert_eq!(retried_flows, 0, "completed FLOW prefix is not replayed");
            assert_eq!(
                retried_closes, 0,
                "retry resumes the original close request"
            );
        };
        let success = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close_request_id,
                schema: None,
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(child_shared.now_instant(), &encode(&success))
            .expect("confirm retried close");
        retry.await.expect("retained action completes");
        assert!(inner.state.lock().children.is_empty());
    }

    #[test]
    fn local_close_discards_runtime_transaction_state() {
        let inner = empty_aggregate_inner();
        let txn_id = magnetar_proto::TxnId::new(7, 11);
        let source = inner
            .state
            .lock()
            .model
            .assignment()
            .expect("assignment")
            .segments()[0]
            .source();
        {
            let mut state = inner.state.lock();
            state.pending_transactions.insert(txn_id, Vec::new());
            state
                .transaction_registrations
                .insert((txn_id, source), TransactionRegistration::Registered);
        }

        inner.close_best_effort();

        let state = inner.state.lock();
        assert!(state.pending_transactions.is_empty());
        assert!(state.transaction_registrations.is_empty());
    }

    #[test]
    fn retired_controller_route_swallows_late_events_and_allows_new_incarnation() {
        let shared = shared();
        let epoch = shared.inner.lock().session_epoch();
        let route = shared.scalable_routes.claim_at_epoch(
            shared.clone(),
            ScalableRouteKey::consumer(11, magnetar_proto::ControllerIncarnation(1)),
            epoch,
        );
        drop(route);
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::ConsumerRejected {
                    consumer_id: 11,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    reason: "late".to_owned(),
                })
                .is_none()
        );
        shared.scalable_routes.claim_at_epoch(
            shared.clone(),
            ScalableRouteKey::consumer(11, magnetar_proto::ControllerIncarnation(2)),
            epoch,
        );
    }

    #[test]
    fn control_plane_route_errors_distinguish_resync_from_terminal_closure() {
        let replaced = ClientError::ScalableRoute(ScalableRouteError::ConnectionReplaced);
        let overflow = ClientError::ScalableRoute(ScalableRouteError::Overflow { capacity: 1 });
        let closed = ClientError::ScalableRoute(ScalableRouteError::ConnectionClosed);

        assert!(route_error_is_recoverable(&replaced));
        assert!(route_error_is_recoverable(&overflow));
        assert!(!control_plane_error_is_terminal(&replaced));
        assert!(!control_plane_error_is_terminal(&overflow));
        assert!(control_plane_error_is_terminal(&closed));
        assert!(control_plane_error_is_terminal(&ClientError::PeerClosed));
    }

    #[test]
    fn retired_route_tombstones_are_bounded_and_fence_recent_events() {
        let shared = shared();
        let epoch = shared.inner.lock().session_epoch();
        let first_id = 10_000;
        for offset in 0..=MAX_RETIRED_ROUTES as u64 {
            let route = shared.scalable_routes.claim_at_epoch(
                shared.clone(),
                ScalableRouteKey::consumer(
                    first_id + offset,
                    magnetar_proto::ControllerIncarnation(1),
                ),
                epoch,
            );
            drop(route);
        }

        {
            let state = shared.scalable_routes.state.lock();
            assert!(state.routes.is_empty());
            assert!(state.active.is_empty());
            assert_eq!(state.retired.len(), MAX_RETIRED_ROUTES);
        }

        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::ConsumerRejected {
                    consumer_id: first_id + MAX_RETIRED_ROUTES as u64,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    reason: "recent late event".to_owned(),
                })
                .is_none(),
            "the newest bounded tombstone must still swallow late events"
        );
        assert!(matches!(
            shared
                .scalable_routes
                .publish(ScalableEvent::ConsumerRejected {
                    consumer_id: first_id,
                    incarnation: magnetar_proto::ControllerIncarnation(1),
                    reason: "expired late event".to_owned(),
                }),
            Some(ScalableEvent::ConsumerRejected { .. })
        ));
    }

    #[tokio::test]
    async fn scalable_authorities_preserve_scheme_and_obey_allow_list() {
        let subscriber = subscriber_with_allow_list();
        let bootstrap = subscriber
            .resolve_direct_url("pulsar://allowed.example:6650")
            .await
            .expect("matching bootstrap authority");
        assert!(Arc::ptr_eq(&bootstrap, &subscriber.bootstrap));
        assert!(matches!(
            subscriber
                .resolve_direct_url("pulsar://rejected.example:6650")
                .await,
            Err(ClientError::ScalableAuthorityRejected)
        ));
        assert!(matches!(
            subscriber
                .resolve_direct_url("pulsar+ssl://allowed.example:6651")
                .await,
            Err(ClientError::ControllerRoutingUnsupported { .. })
        ));

        crate::tls_crypto::install_default_provider();
        let tls_config = Arc::new(
            rustls::ClientConfig::builder_with_provider(crate::tls_crypto::active_provider())
                .with_safe_default_protocol_versions()
                .expect("rustls default protocol versions")
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth(),
        );
        let bootstrap = shared();
        let tls_pool = ProxyConnectionPool::new(crate::pool::ConnectionFactory {
            addr: "allowed.example:6651".to_owned(),
            bootstrap_config: magnetar_proto::ConnectionConfig {
                redirect_url_allow_list: Some(magnetar_proto::RedirectUrlAllowList::Exact(vec![
                    "pulsar+ssl://allowed.example:6651".to_owned(),
                ])),
                ..Default::default()
            },
            operation_retry: Arc::new(Mutex::new(magnetar_proto::OperationRetryConfig::default())),
            established_reattach_limit: Arc::new(Mutex::new(None)),
            handle_ids: Arc::new(magnetar_proto::HandleIdAllocator::new()),
            memory_limit: bootstrap.memory_limit.clone(),
            providers: moonpool_core::TokioProviders::new(),
            tls_config: Some(tls_config),
            service_url_provider: None,
            dns_resolver: None,
            schemeless_default_port: 6651,
            routing: Arc::default(),
        });
        let tls_subscriber = SegmentSubscriber::new(
            bootstrap.clone(),
            tls_pool,
            std::time::Duration::from_secs(1),
            crate::tokio_sleep_provider(),
        );
        let (snapshot, assignment) = control_plane_fixture();
        let source = assignment.segments()[0].source();
        let mut descriptor = snapshot
            .segment(source.segment_id())
            .expect("assigned TLS descriptor")
            .clone();
        descriptor.broker_url_tls = None;
        assert!(matches!(
            tls_subscriber
                .open_segment_consumer(
                    &source,
                    &descriptor,
                    &SegmentConsumerOptions {
                        subscription: "workers".to_owned(),
                        consumer_name: "worker-a".to_owned(),
                        schema: magnetar_proto::pb::Schema::default(),

                        max_uncompressed_message_size: magnetar_proto::MAX_FRAME_SIZE,
                    },
                    &[],
                )
                .await,
            Err(ClientError::ControllerUnavailable)
        ));
        let dag = DagSession {
            shared: bootstrap,
            route: claim_dag(&tls_subscriber.bootstrap, 91),
            session_id: 91,
            requested_topic: "topic://public/default/scaled".to_owned(),
            resolved_topic_name: Some("topic://public/default/scaled".to_owned()),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
            snapshot,
            closed: true,
        };
        let controller_error = tls_subscriber
            .open_controller_session(&dag, "workers", "worker-a")
            .await
            .expect_err("driverless TLS bootstrap rejects controller registration");
        assert!(
            matches!(
                &controller_error,
                ClientError::Other(message)
                    if message == "broker does not support scalable topics (PIP-460): \
                        CommandConnected did not advertise supports_scalable_topics"
            ),
            "unexpected driverless TLS controller error: {controller_error:?}"
        );
    }

    #[tokio::test]
    async fn assigned_bucket_ranges_select_sticky_segment_dispatch() {
        for bucket_ranges in [
            Vec::new(),
            vec![
                magnetar_proto::KeyRange::new(0, 32767).expect("range"),
                magnetar_proto::KeyRange::new(32768, 65535).expect("range"),
            ],
        ] {
            let subscriber = subscriber_with_allow_list();
            connect_shared(&subscriber.bootstrap);
            let (snapshot, assignment) = control_plane_fixture();
            let source = assignment.segments()[0].source();
            let descriptor = snapshot.segment(source.segment_id()).expect("descriptor");
            let options = SegmentConsumerOptions {
                subscription: "workers".to_owned(),
                consumer_name: "member".to_owned(),
                schema: magnetar_proto::pb::Schema::default(),

                max_uncompressed_message_size: magnetar_proto::MAX_FRAME_SIZE,
            };
            let mut opening = Box::pin(subscriber.open_segment_consumer(
                &source,
                descriptor,
                &options,
                &bucket_ranges,
            ));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(opening.as_mut(), &mut context).is_pending());
            let command =
                magnetar_proto::decode_one(&mut subscriber.bootstrap.inner.lock().poll_transmit())
                    .expect("subscribe")
                    .command
                    .subscribe
                    .expect("subscribe body");
            if bucket_ranges.is_empty() {
                assert_eq!(
                    command.sub_type,
                    magnetar_proto::pb::command_subscribe::SubType::Exclusive as i32
                );
                assert!(command.key_shared_meta.is_none());
            } else {
                assert_eq!(
                    command.sub_type,
                    magnetar_proto::pb::command_subscribe::SubType::KeyShared as i32
                );
                let meta = command.key_shared_meta.expect("bucket routing metadata");
                assert_eq!(meta.entry_bucket_dispatch, Some(true));
                assert_eq!(
                    meta.key_shared_mode,
                    magnetar_proto::pb::KeySharedMode::Sticky as i32
                );
                assert_eq!(
                    meta.hash_ranges,
                    vec![
                        magnetar_proto::pb::IntRange {
                            start: 0,
                            end: 32767
                        },
                        magnetar_proto::pb::IntRange {
                            start: 32768,
                            end: 65535
                        }
                    ]
                );
            }
            subscriber
                .bootstrap
                .inner
                .lock()
                .handle_bytes(
                    std::time::Instant::now(),
                    &encode(&magnetar_proto::pb::BaseCommand {
                        r#type: magnetar_proto::pb::base_command::Type::Success as i32,
                        success: Some(magnetar_proto::pb::CommandSuccess {
                            request_id: command.request_id,
                            schema: None,
                        }),
                        ..Default::default()
                    }),
                )
                .expect("subscribe success");
            subscriber.bootstrap.event_waker.notify_waiters();
            let consumer = opening.await.expect("child");
            assert!(consumer.is_paused());
            assert_eq!(consumer.available_permits(), 0);
        }
    }

    #[tokio::test]
    async fn segment_subscribe_starts_paused_without_initial_flow() {
        let shared = connected_shared();
        let request = magnetar_proto::SubscribeRequest {
            topic: "segment://public/default/scaled/0000-ffff-1".to_owned(),
            subscription: "sub".to_owned(),
            receiver_queue_size: 0,
            ..Default::default()
        };
        let task_shared = shared.clone();
        let task = tokio::spawn(async move {
            subscribe_manual_flow_on::<moonpool_core::TokioProviders>(
                task_shared,
                request,
                std::time::Duration::from_secs(1),
                crate::tokio_sleep_provider(),
            )
            .await
        });
        tokio::task::yield_now().await;
        let request_id = {
            let mut conn = shared.inner.lock();
            let mut transmit = conn.poll_transmit();
            magnetar_proto::decode_one(&mut transmit)
                .expect("subscribe frame")
                .command
                .subscribe
                .expect("subscribe payload")
                .request_id
        };
        let success = encode(&magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        });
        shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &success)
            .expect("subscribe success");
        shared.event_waker.notify_waiters();
        let consumer = task.await.expect("task").expect("consumer");
        assert!(consumer.is_paused());
        assert_eq!(consumer.current_receiver_queue_size(), 0);
        assert_eq!(consumer.available_permits(), 0);
        assert!(shared.inner.lock().poll_transmit().is_empty());
    }

    #[tokio::test]
    async fn aggregate_batch_reservation_is_atomic() {
        let inner = aggregate_inner_with_two_messages();
        {
            let mut state = inner.state.lock();
            let QueuedDelivery::Fresh {
                message_id_data, ..
            } = &mut state.queue[1].delivery
            else {
                panic!("aggregate fixture queue entries are fresh");
            };
            message_id_data.partition = Some(-2);
        }

        assert!(matches!(
            inner.reserve_batch(2, usize::MAX).await,
            Err(StreamConsumerError::Model(
                magnetar_proto::StreamConsumerModelError::Position(
                    magnetar_proto::StreamPositionError::ImpossibleOrdinaryId {
                        field: "partition",
                        value: -2,
                    }
                )
            ))
        ));
        {
            let state = inner.state.lock();
            assert_eq!(state.queue.len(), 2);
            assert!(state.model.delivered_position().is_empty());
        }

        {
            let mut state = inner.state.lock();
            let QueuedDelivery::Fresh {
                message_id_data, ..
            } = &mut state.queue[1].delivery
            else {
                panic!("aggregate fixture queue entries are fresh");
            };
            message_id_data.partition = Some(-1);
        }
        let messages = inner
            .reserve_batch(2, usize::MAX)
            .await
            .expect("valid batch");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].message.message_id.entry_id, 1);
        assert_eq!(messages[1].message.message_id.entry_id, 2);
        let state = inner.state.lock();
        assert!(state.queue.is_empty());
        assert_eq!(state.model.delivered_position().len(), 1);
    }

    #[tokio::test]
    async fn cancelled_acknowledgement_releases_operation_authority() {
        let inner = aggregate_inner_with_two_messages();
        let messages = inner.reserve_batch(1, usize::MAX).await.expect("delivery");
        let transition = inner
            .state
            .lock()
            .model
            .admit_individual_acknowledgement(&messages[0].token)
            .expect("acknowledgement admission");

        drop(AcknowledgementCancellation::new(
            &inner,
            &transition.authority,
        ));

        let retry = inner
            .state
            .lock()
            .model
            .admit_individual_acknowledgement(&messages[0].token)
            .expect("cancelled operation is retryable");
        inner
            .state
            .lock()
            .model
            .cancel_acknowledgement(&retry.authority)
            .expect("retry cleanup");
    }

    #[tokio::test]
    async fn cancelled_transaction_registration_releases_singleflight_slot() {
        let inner = aggregate_inner_with_two_messages();
        let source = inner
            .state
            .lock()
            .model
            .assignment()
            .expect("assignment")
            .segments()[0]
            .source();
        let key = (magnetar_proto::TxnId::new(1, 2), source);
        inner
            .state
            .lock()
            .transaction_registrations
            .insert(key.clone(), TransactionRegistration::Pending);

        drop(TransactionRegistrationCancellation::new(
            &inner,
            key.clone(),
        ));

        assert!(
            !inner
                .state
                .lock()
                .transaction_registrations
                .contains_key(&key)
        );
    }

    #[tokio::test]
    async fn cancelled_close_keeps_owned_cleanup_running() {
        let (inner, child_shared) = aggregate_inner_with_child();
        let mut first = Box::pin(inner.close());
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(first.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let close_request_id = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let mut staged = child_shared.inner.lock().poll_transmit();
                while !staged.is_empty() {
                    let command = magnetar_proto::decode_one(&mut staged)
                        .expect("decode child close")
                        .command;
                    if let Some(close) = command.close_consumer {
                        assert!(staged.is_empty(), "one confirmation-bearing child close");
                        return close.request_id;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("child close starts before caller cancellation");
        drop(first);
        let mut second = Box::pin(inner.close());
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(second.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let success = magnetar_proto::pb::BaseCommand {
            r#type: magnetar_proto::pb::base_command::Type::Success as i32,
            success: Some(magnetar_proto::pb::CommandSuccess {
                request_id: close_request_id,
                ..Default::default()
            }),
            ..Default::default()
        };
        child_shared
            .inner
            .lock()
            .handle_bytes(std::time::Instant::now(), &encode(&success))
            .expect("confirm original child close");
        tokio::time::timeout(std::time::Duration::from_secs(1), second)
            .await
            .expect("cleanup outlives initiating close future")
            .expect("second close completes");
        inner.reap_completed_tasks();
        let state = inner.state.lock();
        assert_eq!(state.close_state, AggregateCloseState::Closed);
        assert!(state.children.is_empty());
        assert!(state.tasks.is_empty());
        assert!(state.controller_registration.is_none());
        assert!(state.flow_reservations.is_empty());
        assert!(
            state
                .model
                .segment_phase(magnetar_proto::SegmentId(1))
                .is_none()
        );
        assert_eq!(state.model.status().receiver_budget_used(), 0);
        assert!(
            child_shared.inner.lock().poll_transmit().is_empty(),
            "no duplicate close"
        );
    }

    #[tokio::test]
    async fn concurrent_close_waits_for_owned_task_barrier() {
        let inner = aggregate_inner_with_two_messages();
        let gate = Arc::new(Notify::new());
        let task_gate = gate.clone();
        let handle = inner
            .subscriber
            .spawn_task("scalable-close-test", async move {
                task_gate.notified().await;
            });
        inner.state.lock().tasks.push(handle);

        let first_inner = inner.clone();
        let first = tokio::spawn(async move { first_inner.close().await });
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while inner.state.lock().close_state != AggregateCloseState::Closing {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first close owns cleanup");
        let second_inner = inner.clone();
        let second = tokio::spawn(async move { second_inner.close().await });
        tokio::task::yield_now().await;
        assert!(!second.is_finished());

        gate.notify_one();
        first.await.expect("first task").expect("first close");
        second.await.expect("second task").expect("second close");
    }

    #[tokio::test]
    async fn buffered_event_wakes_without_a_lost_notification() {
        let shared = shared();
        let route = claim_dag(&shared, 10);
        for _ in 0..MAX_ROUTE_EVENTS {
            assert!(
                shared
                    .scalable_routes
                    .publish(ScalableEvent::DagWatchClosed {
                        session_id: 10,
                        reason: None,
                    })
                    .is_none()
            );
        }
        assert!(
            shared
                .scalable_routes
                .publish(ScalableEvent::DagWatchClosed {
                    session_id: 10,
                    reason: None,
                })
                .is_none()
        );
        assert!(matches!(
            route.next().await,
            Err(ScalableRouteError::Overflow {
                capacity: MAX_ROUTE_EVENTS
            })
        ));
    }

    /// Run `check` under a subscriber that enables every event and discards
    /// the output, so the idle-check log's fields are evaluated as in a
    /// deployment that records them.
    fn logging_every_event(check: impl FnOnce()) {
        let log_every_event = tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
            .with_writer(std::io::sink)
            .finish();
        tracing::subscriber::with_default(log_every_event, check);
    }

    /// Two active sibling segments on one split DAG, both assigned.
    fn two_segment_fixture() -> (
        magnetar_proto::DagSnapshot,
        magnetar_proto::ConsumerAssignment,
    ) {
        let parent = "topic://public/default/scaled";
        let ranges = [(1, 0, 32_767), (2, 32_768, 65_535)];
        let dag = magnetar_proto::pb::ScalableTopicDag {
            epoch: 1,
            segments: ranges
                .iter()
                .map(
                    |&(segment_id, hash_start, hash_end)| magnetar_proto::pb::SegmentInfoProto {
                        entry_bucket_splits: Vec::new(),
                        segment_id,
                        hash_start,
                        hash_end,
                        state: magnetar_proto::pb::SegmentState::Active as i32,
                        parent_ids: Vec::new(),
                        child_ids: Vec::new(),
                        created_at_epoch: 0,
                        sealed_at_epoch: None,
                        created_at_ms: 0,
                        sealed_at_ms: None,
                        legacy_topic_name: None,
                    },
                )
                .collect(),
            segment_brokers: ranges
                .iter()
                .map(
                    |&(segment_id, _, _)| magnetar_proto::pb::SegmentBrokerAddress {
                        segment_id,
                        broker_url: "pulsar://allowed.example:6650".to_owned(),
                        broker_url_tls: None,
                    },
                )
                .collect(),
            controller_broker_url: Some("pulsar://allowed.example:6650".to_owned()),
            controller_broker_url_tls: None,
        };
        let snapshot = magnetar_proto::DagSnapshot::try_from_pb(&dag).expect("valid DAG");
        let assignment = magnetar_proto::ConsumerAssignment::try_from_pb(
            &magnetar_proto::pb::ScalableConsumerAssignment {
                layout_epoch: 1,
                segments: ranges
                    .iter()
                    .map(|&(segment_id, hash_start, hash_end)| {
                        magnetar_proto::pb::ScalableAssignedSegment {
                            bucket_ranges: Vec::new(),
                            segment_id,
                            hash_start,
                            hash_end,
                            segment_topic: magnetar_proto::canonical_segment_topic(
                                parent,
                                magnetar_proto::KeyRange::new(hash_start, hash_end).expect("range"),
                                magnetar_proto::SegmentId(segment_id),
                            )
                            .expect("segment topic"),
                        }
                    })
                    .collect(),
            },
            parent,
        )
        .expect("valid assignment");
        (snapshot, assignment)
    }

    /// A fixed one-permit budget whose permit sits on segment 1 while
    /// segment 2 waits for budget (issue #946).
    fn aggregate_inner_with_idle_permit(
        receiver_budget: magnetar_proto::ReceiverBudget,
    ) -> Arc<StreamConsumerInner<moonpool_core::TokioProviders>> {
        let (snapshot, assignment) = two_segment_fixture();
        let (inner, _) = aggregate_inner_with_child_from_ordered_limits(
            snapshot,
            assignment,
            magnetar_proto::OrderingMode::BrokerManaged,
            receiver_budget,
            magnetar_proto::MAX_FRAME_SIZE,
        );
        {
            let mut state = inner.state.lock();
            let generation = state
                .model
                .child_generation(
                    &state.model.assignment().expect("assignment").segments()[1].source(),
                )
                .expect("segment 2 generation");
            assert!(
                state
                    .model
                    .child_opened(magnetar_proto::SegmentId(2), generation)
                    .expect("segment 2 attached")
                    .is_empty(),
                "one permit, already on segment 1"
            );
        }
        inner
    }

    #[tokio::test]
    async fn idle_flow_check_sleeps_until_the_model_asks_and_forever_when_disabled() {
        let delay = magnetar_proto::MIN_IDLE_PERMIT_RECLAIM;
        let budget = magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024)
            .expect("budget")
            .with_idle_permit_reclaim(delay);
        let enabled = aggregate_inner_with_idle_permit(budget);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            enabled.idle_flow_check_wait(),
        )
        .await
        .expect("the check is due within half a delay");

        let disabled = aggregate_inner_with_idle_permit(budget.without_idle_permit_reclaim());
        assert!(
            tokio::time::timeout(delay * 50, disabled.idle_flow_check_wait())
                .await
                .is_err(),
            "a disabled reclaim never wakes the control loop"
        );
        disabled.reclaim_idle_flow();
        assert_eq!(
            disabled
                .state
                .lock()
                .model
                .segment_phase(magnetar_proto::SegmentId(1)),
            Some(&magnetar_proto::SegmentPhase::Flowing),
            "and a check run anyway leaves the parked permit where it is"
        );
    }

    #[tokio::test]
    async fn idle_permit_is_reclaimed_by_closing_its_child() {
        let delay = magnetar_proto::MIN_IDLE_PERMIT_RECLAIM;
        let inner = aggregate_inner_with_idle_permit(
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024)
                .expect("budget")
                .with_idle_permit_reclaim(delay),
        );
        inner.reclaim_idle_flow();
        assert_eq!(
            inner
                .state
                .lock()
                .model
                .segment_phase(magnetar_proto::SegmentId(1)),
            Some(&magnetar_proto::SegmentPhase::Flowing),
            "the first check only observes the idle permit"
        );
        tokio::time::sleep(delay * 2).await;
        logging_every_event(|| inner.reclaim_idle_flow());
        let state = inner.state.lock();
        assert_eq!(
            state.model.segment_phase(magnetar_proto::SegmentId(1)),
            Some(&magnetar_proto::SegmentPhase::Closing),
            "the idle child closes to return its permit"
        );
        assert_eq!(
            state
                .model
                .pending_ownership()
                .iter()
                .map(magnetar_proto::SegmentSource::segment_id)
                .collect::<Vec<_>>(),
            [magnetar_proto::SegmentId(1)],
            "and reopens on the same segment once closed"
        );
        assert!(
            !state.tasks.is_empty(),
            "the close runs on a tracked aggregate task"
        );
    }

    /// A fixed one-permit budget on which segment 1 received while segment 2
    /// is still opening, so segment 1 leaves the free permit to segment 2
    /// (issue #946, ADR-0164). Returns the aggregate and segment 1's
    /// generation.
    fn aggregate_inner_deferring_to_an_opening_sibling(
        receiver_budget: magnetar_proto::ReceiverBudget,
    ) -> (
        Arc<StreamConsumerInner<moonpool_core::TokioProviders>>,
        magnetar_proto::ChildGeneration,
    ) {
        let (snapshot, assignment) = two_segment_fixture();
        let (inner, _) = aggregate_inner_with_child_from_ordered_limits(
            snapshot,
            assignment,
            magnetar_proto::OrderingMode::BrokerManaged,
            receiver_budget,
            magnetar_proto::MAX_FRAME_SIZE,
        );
        let generation = {
            let mut state = inner.state.lock();
            let (&(segment_id, generation), &reservation) = state
                .flow_reservations
                .iter()
                .next()
                .expect("segment 1 holds the permit");
            let arrival = state
                .model
                .message_arrived(segment_id, generation, reservation, 0)
                .expect("arrival on segment 1");
            assert!(
                arrival.actions.is_empty(),
                "the permit waits for segment 2, got {:?}",
                arrival.actions
            );
            generation
        };
        (inner, generation)
    }

    #[tokio::test]
    async fn opening_priority_lapse_serves_the_held_back_segment() {
        let delay = magnetar_proto::MIN_IDLE_PERMIT_RECLAIM;
        let (inner, _) = aggregate_inner_deferring_to_an_opening_sibling(
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024)
                .expect("budget")
                .with_idle_permit_reclaim(delay),
        );
        inner.reclaim_idle_flow();
        assert_eq!(
            inner
                .state
                .lock()
                .model
                .segment_phase(magnetar_proto::SegmentId(1)),
            Some(&magnetar_proto::SegmentPhase::OpenBlocked(
                magnetar_proto::FlowBlock::Budget
            )),
            "the first check only observes the held-back segment"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            inner.idle_flow_check_wait(),
        )
        .await
        .expect("the lapse is due within one delay");
        tokio::time::sleep(delay * 2).await;
        logging_every_event(|| inner.reclaim_idle_flow());
        // Segment 1 now flows and segment 2 is still opening: nothing waits
        // for budget, so the next check has nothing to observe.
        inner.reclaim_idle_flow();
        let state = inner.state.lock();
        assert_eq!(
            state.model.segment_phase(magnetar_proto::SegmentId(1)),
            Some(&magnetar_proto::SegmentPhase::Flowing),
            "the lapsed priority serves segment 1"
        );
        assert!(state.terminal_error.is_none());
        assert!(
            !state.tasks.is_empty(),
            "its FLOW runs on a tracked aggregate task"
        );
    }

    #[tokio::test]
    async fn opening_priority_lapse_failure_is_terminal() {
        let delay = magnetar_proto::MIN_IDLE_PERMIT_RECLAIM;
        let (inner, generation) = aggregate_inner_deferring_to_an_opening_sibling(
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024)
                .expect("budget")
                .with_idle_permit_reclaim(delay),
        );
        inner.reclaim_idle_flow();
        inner
            .state
            .lock()
            .model
            .set_pre_terminal_reservations_for_test(
                magnetar_proto::SegmentId(1),
                generation,
                usize::MAX,
            )
            .expect("inject corrupted counter boundary");
        tokio::time::sleep(delay * 2).await;
        inner.reclaim_idle_flow();
        let state = inner.state.lock();
        assert_eq!(
            state.terminal_error.as_deref(),
            Some("segment 1 pre-terminal reservation counter exhausted")
        );
        assert!(
            state.tasks.is_empty(),
            "nothing is spawned for a failed grant"
        );
    }

    #[tokio::test]
    async fn idle_permit_reclaim_drains_a_holder_with_pending_work() {
        let delay = magnetar_proto::MIN_IDLE_PERMIT_RECLAIM;
        let inner = aggregate_inner_with_idle_permit(
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024)
                .expect("budget")
                .with_idle_permit_reclaim(delay),
        );
        let generation = {
            let mut state = inner.state.lock();
            let (&(segment_id, generation), _) = state
                .flow_reservations
                .iter()
                .next()
                .expect("segment 1 holds the permit");
            state
                .model
                .begin_pre_terminal_reservation(segment_id, generation)
                .expect("work accepted on segment 1");
            generation
        };
        inner.reclaim_idle_flow();
        tokio::time::sleep(delay * 2).await;
        inner.reclaim_idle_flow();
        let mut state = inner.state.lock();
        assert_eq!(
            state.model.segment_phase(magnetar_proto::SegmentId(1)),
            Some(&magnetar_proto::SegmentPhase::Draining),
            "work accepted before the reclaim holds the drain open"
        );
        let settled = state
            .model
            .settle_pre_terminal_reservation(magnetar_proto::SegmentId(1), generation)
            .expect("work settles");
        assert!(
            matches!(
                settled.as_slice(),
                [magnetar_proto::StreamConsumerAction::CloseChild { source, .. }]
                    if source.segment_id() == magnetar_proto::SegmentId(1)
            ),
            "the settled drain closes the child, got {settled:?}"
        );
    }

    #[tokio::test]
    async fn closed_aggregate_never_wakes_for_an_idle_flow_check() {
        let delay = magnetar_proto::MIN_IDLE_PERMIT_RECLAIM;
        let inner = aggregate_inner_with_idle_permit(
            magnetar_proto::ReceiverBudget::bytes(16 * 1024 * 1024)
                .expect("budget")
                .with_idle_permit_reclaim(delay),
        );
        {
            let mut state = inner.state.lock();
            let closes = state.model.close().expect("close the aggregate");
            for action in closes {
                if let magnetar_proto::StreamConsumerAction::CloseChild {
                    source,
                    child_generation,
                    ..
                } = action
                {
                    state
                        .model
                        .child_closed(source.segment_id(), child_generation)
                        .expect("child closed");
                }
            }
            assert_eq!(state.model.phase(), magnetar_proto::AggregatePhase::Closed);
        }
        assert!(
            tokio::time::timeout(delay * 50, inner.idle_flow_check_wait())
                .await
                .is_err(),
            "a closed aggregate never needs an idle-permit check"
        );
    }
}

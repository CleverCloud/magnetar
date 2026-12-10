// SPDX-License-Identifier: Apache-2.0

//! Partition-aware consumer.
//!
//! Mirrors Java's `PartitionedConsumerImpl`. On `subscribe()` the builder queries the broker
//! for the topic's partition count via `CommandPartitionedTopicMetadata`. If the count is
//! `> 0` it opens one child consumer per partition (`<topic>-partition-N`) and merges
//! their delivery streams under a single subscription name. Otherwise it subscribes to the
//! original topic directly.
//!
//! Under the hood this is a [`crate::MultiTopicsConsumer`] with broker-discovered topics, so
//! the receive-side semantics (cancel-safe `select_all`, per-topic ack routing) are shared
//! with the manually-listed multi-topics case.
//!
//! Engine genericity
//! -----------------
//! [`PartitionedConsumerBuilder<'a, E>`] is engine-generic and lifts to a
//! [`PartitionedConsumer<C>`] whose `C` is the engine's concrete consumer type
//! (`<E::ClientState as SubscribeApi>::Consumer`). The metadata lookup uses the
//! engine-generic [`crate::PulsarClient::partitions_for_topic`].

use crate::client::PulsarError;
use crate::{Engine, MultiTopicsConsumer, PulsarClient, SubscribeApi};

/// Partition-aware consumer. Effectively a [`crate::MultiTopicsConsumer`] whose topic list
/// was auto-discovered from a partitioned topic.
pub type PartitionedConsumer<C = magnetar_runtime_tokio::Consumer> = MultiTopicsConsumer<C>;

/// Builder for a partition-aware consumer.
///
/// Generic over `E: crate::Engine` (default [`crate::TokioEngine`]). The
/// `.subscribe()` method routes through [`crate::MultiTopicsConsumerBuilder`]
/// so each per-partition child uses the engine's concrete consumer type.
pub struct PartitionedConsumerBuilder<'a, E: Engine = crate::TokioEngine> {
    client: &'a PulsarClient<E>,
    topic: String,
    subscription: Option<String>,
    consumer_name: Option<String>,
    sub_type: magnetar_proto::pb::command_subscribe::SubType,
    receiver_queue_size: usize,
    max_uncompressed_message_size: Option<usize>,
    /// Issue #301: pluggable receiver-queue policy forwarded to every per-partition child.
    receiver_queue_policy: Option<std::sync::Arc<dyn magnetar_proto::ReceiverQueuePolicy>>,
    receiver_queue_adjust_interval: Option<std::time::Duration>,
    initial_position: magnetar_proto::pb::command_subscribe::InitialPosition,
    durable: bool,
    priority_level: Option<i32>,
    properties: Vec<(String, String)>,
    subscription_properties: Vec<(String, String)>,
    read_compacted: bool,
    negative_ack_redelivery_delay: Option<std::time::Duration>,
    ack_timeout: Option<std::time::Duration>,
    ack_group_time: Option<std::time::Duration>,
    dlq_policy: Option<(u32, Option<String>)>,
    max_pending_chunked_message: Option<usize>,
    auto_ack_oldest_chunked_message_on_queue_full: Option<bool>,
    expire_time_of_incomplete_chunked_message: Option<std::time::Duration>,
    key_shared: Option<magnetar_proto::KeySharedConfig>,
    replicate_subscription_state: Option<bool>,
    force_topic_creation: Option<bool>,
    start_message_rollback_duration_sec: Option<u64>,
    /// [`Self::start_message_id`] calls, in order (issue #945, ADR-0163).
    start_message_ids: Vec<magnetar_proto::MessageId>,
    auto_update_partitions_interval: Option<std::time::Duration>,
    /// Optional push-delivery callback (Java `ConsumerBuilder#messageListener` at
    /// the partitioned scope). Set via [`Self::message_listener`] and subscribe via
    /// [`Self::subscribe_with_listener`]; the plain [`Self::subscribe`] ignores it.
    /// Forwarded onto the underlying [`crate::MultiTopicsConsumerBuilder`].
    listener: Option<crate::consumer_listener::WrapperMessageListener>,
}

impl<E: Engine> std::fmt::Debug for PartitionedConsumerBuilder<'_, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionedConsumerBuilder")
            .field("topic", &self.topic)
            .field("subscription", &self.subscription)
            .field("sub_type", &self.sub_type)
            .finish()
    }
}

impl<'a, E: Engine> PartitionedConsumerBuilder<'a, E> {
    pub(crate) fn new(client: &'a PulsarClient<E>, topic: String) -> Self {
        Self {
            client,
            topic,
            subscription: None,
            consumer_name: None,
            sub_type: magnetar_proto::pb::command_subscribe::SubType::Exclusive,
            receiver_queue_size: 1000,
            max_uncompressed_message_size: None,
            receiver_queue_policy: None,
            receiver_queue_adjust_interval: None,
            initial_position: magnetar_proto::pb::command_subscribe::InitialPosition::Latest,
            durable: true,
            priority_level: None,
            properties: Vec::new(),
            subscription_properties: Vec::new(),
            read_compacted: false,
            negative_ack_redelivery_delay: None,
            ack_timeout: None,
            ack_group_time: None,
            dlq_policy: None,
            max_pending_chunked_message: None,
            auto_ack_oldest_chunked_message_on_queue_full: None,
            expire_time_of_incomplete_chunked_message: None,
            key_shared: None,
            replicate_subscription_state: None,
            force_topic_creation: None,
            start_message_rollback_duration_sec: None,
            start_message_ids: Vec::new(),
            auto_update_partitions_interval: None,
            listener: None,
        }
    }

    /// Test-support seam (`#[doc(hidden)]`, not part of the stable API):
    /// `true` once a push-delivery listener has been set via
    /// [`Self::message_listener`].
    #[doc(hidden)]
    #[must_use]
    pub fn has_listener_for_test(&self) -> bool {
        self.listener.is_some()
    }

    /// Test-support seam (`#[doc(hidden)]`): the consumer name this builder will
    /// propagate to every per-partition child via the underlying multi-topics
    /// builder. Lets the builder-surface guard test pin the `name()` → field
    /// plumbing without a broker.
    #[doc(hidden)]
    #[must_use]
    pub fn consumer_name_for_test(&self) -> Option<&str> {
        self.consumer_name.as_deref()
    }

    /// Register a push-delivery callback (Java `ConsumerBuilder#messageListener`
    /// at the partitioned scope). Once set, subscribe via
    /// [`Self::subscribe_with_listener`] to start a background poller over the
    /// per-partition consumer set, handing every message to `listener`
    /// sequentially and in order, with no auto-ack. The callback receives the
    /// originating partition topic so it can ack against the right child. The
    /// plain [`Self::subscribe`] ignores the listener and returns a pull-mode
    /// consumer.
    #[must_use]
    pub fn message_listener(
        mut self,
        listener: crate::consumer_listener::WrapperMessageListener,
    ) -> Self {
        self.listener = Some(listener);
        self
    }

    /// Required: set the subscription name (shared across every per-partition child consumer).
    #[must_use]
    pub fn subscription(mut self, name: impl Into<String>) -> Self {
        self.subscription = Some(name.into());
        self
    }

    /// Mirrors `ConsumerBuilder::name`. The name is propagated verbatim to every
    /// per-partition child consumer (no per-partition suffix), so each child
    /// subscribes with the same `consumer_name` and broker `topics stats` reports
    /// it for every partition — matching the Java client and letting you attribute
    /// a Failover-active consumer to an instance. Default `None` lets the broker
    /// assign a name.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.consumer_name = Some(name.into());
        self
    }

    /// Test-support seam (`#[doc(hidden)]`): the bounded-chunk-reassembly knobs
    /// propagated to every per-partition child consumer. Lets the builder-surface
    /// guard test pin the setter → field plumbing without a broker.
    #[doc(hidden)]
    #[must_use]
    pub fn chunk_knobs_for_test(
        &self,
    ) -> (Option<usize>, Option<bool>, Option<std::time::Duration>) {
        (
            self.max_pending_chunked_message,
            self.auto_ack_oldest_chunked_message_on_queue_full,
            self.expire_time_of_incomplete_chunked_message,
        )
    }

    /// Set the subscription type for every per-partition child consumer.
    #[must_use]
    pub fn subscription_type(
        mut self,
        sub_type: magnetar_proto::pb::command_subscribe::SubType,
    ) -> Self {
        self.sub_type = sub_type;
        self
    }

    /// Per-partition receiver queue size.
    #[must_use]
    pub fn receiver_queue_size(mut self, size: usize) -> Self {
        self.receiver_queue_size = size;
        self.receiver_queue_policy = None;
        self.receiver_queue_adjust_interval = None;
        self
    }

    /// Set a pluggable receiver-queue-size policy (issue #301) applied to every
    /// per-partition child. The byte budget on [`magnetar_proto::Auto`] is
    /// divided across the live partition count inside the policy's `adjust`, so
    /// the aggregate buffered bytes across all partitions stay within
    /// `max_bytes`. Enabling a policy turns on auto-adjust with a default
    /// 5-second tick; override with [`Self::receiver_queue_adjust_interval`].
    #[must_use]
    pub fn receiver_queue_policy(
        mut self,
        policy: std::sync::Arc<dyn magnetar_proto::ReceiverQueuePolicy>,
    ) -> Self {
        self.receiver_queue_policy = Some(policy);
        if self.receiver_queue_adjust_interval.is_none() {
            self.receiver_queue_adjust_interval = Some(std::time::Duration::from_secs(5));
        }
        self
    }

    /// Override the auto-adjust tick cadence for [`Self::receiver_queue_policy`].
    #[must_use]
    pub fn receiver_queue_adjust_interval(mut self, interval: std::time::Duration) -> Self {
        self.receiver_queue_adjust_interval = Some(interval);
        self
    }

    /// Initial position for every per-partition child consumer.
    #[must_use]
    pub fn initial_position(
        mut self,
        position: magnetar_proto::pb::command_subscribe::InitialPosition,
    ) -> Self {
        self.initial_position = position;
        self
    }

    /// Toggle durability of the underlying subscriptions.
    #[must_use]
    pub fn durable(mut self, durable: bool) -> Self {
        self.durable = durable;
        self
    }

    /// Mirrors `ConsumerBuilder::priority_level`.
    #[must_use]
    pub fn priority_level(mut self, level: i32) -> Self {
        self.priority_level = Some(level);
        self
    }

    /// Mirrors `ConsumerBuilder::property`.
    #[must_use]
    pub fn property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.push((key.into(), value.into()));
        self
    }

    /// Mirrors `ConsumerBuilder::subscription_property`.
    #[must_use]
    pub fn subscription_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.subscription_properties
            .push((key.into(), value.into()));
        self
    }

    /// Mirrors `ConsumerBuilder::read_compacted`.
    #[must_use]
    pub fn read_compacted(mut self, on: bool) -> Self {
        self.read_compacted = on;
        self
    }

    /// Mirrors `ConsumerBuilder::negative_ack_redelivery_delay`.
    #[must_use]
    pub fn negative_ack_redelivery_delay(mut self, delay: std::time::Duration) -> Self {
        self.negative_ack_redelivery_delay = Some(delay);
        self
    }

    /// Mirrors `ConsumerBuilder::ack_timeout`.
    #[must_use]
    pub fn ack_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.ack_timeout = Some(timeout);
        self
    }

    /// Mirrors `ConsumerBuilder::ack_group_time`. Applied to every per-partition child.
    #[must_use]
    pub fn ack_group_time(mut self, window: std::time::Duration) -> Self {
        self.ack_group_time = Some(window);
        self
    }

    /// Mirrors `ConsumerBuilder::dead_letter_policy`.
    #[must_use]
    pub fn dead_letter_policy(
        mut self,
        max_redeliver_count: u32,
        dead_letter_topic: Option<String>,
    ) -> Self {
        self.dlq_policy = Some((max_redeliver_count, dead_letter_topic));
        self
    }

    /// Mirrors `ConsumerBuilder::max_pending_chunked_message`.
    #[must_use]
    pub fn max_pending_chunked_message(mut self, max: usize) -> Self {
        self.max_pending_chunked_message = Some(max);
        self
    }

    /// Set the per-partition decompressed payload ceiling in bytes. Defaults to 5 MiB.
    #[must_use]
    pub fn max_uncompressed_message_size(mut self, bytes: usize) -> Self {
        self.max_uncompressed_message_size = Some(bytes);
        self
    }

    /// Mirrors `ConsumerBuilder::auto_ack_oldest_chunked_message_on_queue_full`.
    #[must_use]
    pub fn auto_ack_oldest_chunked_message_on_queue_full(mut self, auto_ack: bool) -> Self {
        self.auto_ack_oldest_chunked_message_on_queue_full = Some(auto_ack);
        self
    }

    /// Mirrors `ConsumerBuilder::expire_time_of_incomplete_chunked_message`.
    #[must_use]
    pub fn expire_time_of_incomplete_chunked_message(
        mut self,
        expire: std::time::Duration,
    ) -> Self {
        self.expire_time_of_incomplete_chunked_message = Some(expire);
        self
    }

    /// Mirrors `ConsumerBuilder::key_shared_policy`.
    #[must_use]
    pub fn key_shared_policy(mut self, cfg: magnetar_proto::KeySharedConfig) -> Self {
        self.key_shared = Some(cfg);
        self
    }

    /// Mirrors `ConsumerBuilder::replicate_subscription_state`.
    #[must_use]
    pub fn replicate_subscription_state(mut self, on: bool) -> Self {
        self.replicate_subscription_state = Some(on);
        self
    }

    /// Mirrors `ConsumerBuilder::force_topic_creation`.
    #[must_use]
    pub fn force_topic_creation(mut self, on: bool) -> Self {
        self.force_topic_creation = Some(on);
        self
    }

    /// Mirrors `ConsumerBuilder::start_message_rollback_duration`.
    #[must_use]
    pub fn start_message_rollback_duration(mut self, seconds: u64) -> Self {
        self.start_message_rollback_duration_sec = Some(seconds);
        self
    }

    /// Start a partition at `id` instead of [`Self::initial_position`]. Mirrors
    /// `ConsumerBuilder::start_message_id` (issue #945, ADR-0163).
    ///
    /// A message id belongs to one partition, named by `id.partition`:
    ///
    /// - `id.partition >= 0`: only partition `id.partition` subscribes at `id`; the others keep the
    ///   initial position, or the sentinel below. Call it once per partition to resume every
    ///   partition from its own saved id; for one partition, the last call wins.
    /// - `id.partition < 0` (the [`magnetar_proto::MessageId::EARLIEST`] /
    ///   [`magnetar_proto::MessageId::LATEST`] sentinels, or an id from a non-partitioned topic):
    ///   every partition without a partition-specific id subscribes at `id`.
    ///
    /// On a non-partitioned topic the id (the last one given) is forwarded as-is to the single
    /// subscribe. [`Self::subscribe`] fails with [`PulsarError::Config`], before any partition
    /// subscribes, if an id names a partition the topic does not have. A partition opened later
    /// with [`PartitionedConsumer::add_topic`] after the topic grew takes the sentinel, if any.
    ///
    /// As for the single-topic consumer, the broker honours a start id only for a non-durable
    /// subscription ([`Self::durable`]`(false)`), when it creates that subscription's cursor: a
    /// durable subscription starts from its persisted cursor, or from the initial position when it
    /// is new. A partition re-subscribing after a reconnect sends its id again unless the
    /// subscription is durable and was already attached.
    #[must_use]
    pub fn start_message_id(mut self, id: magnetar_proto::MessageId) -> Self {
        self.start_message_ids.push(id);
        self
    }

    /// Enable a background timer that signals every `interval`, intended to drive
    /// re-checks of the topic's partition count. Mirrors Java
    /// `ConsumerBuilder#autoUpdatePartitionsInterval`.
    ///
    /// The internal timer task signals
    /// [`PartitionedConsumer::partitions_changed_notify`] on every tick. Callers
    /// run [`PartitionedConsumer::refresh_partitions`] in response to the signal
    /// (or on their own cadence) to actually call
    /// [`PulsarClient::partitions_for_topic`].
    ///
    /// Default `None` — no timer is spawned. Pass a non-zero `Duration` to opt
    /// in. The timer is aborted when the [`PartitionedConsumer`] (and every
    /// clone) is dropped.
    ///
    /// Setting a zero `interval` is treated as "disable" — same as the default.
    #[must_use]
    pub fn auto_update_partitions_interval(mut self, interval: std::time::Duration) -> Self {
        self.auto_update_partitions_interval = if interval.is_zero() {
            None
        } else {
            Some(interval)
        };
        self
    }
}

impl<E> PartitionedConsumerBuilder<'_, E>
where
    E: Engine,
    E::ClientState: SubscribeApi + crate::BrokerMetadataApi,
    <E::ClientState as SubscribeApi>::Consumer: Clone,
{
    /// Query partition count, then open one per-partition consumer. If the broker reports
    /// `0` partitions the builder falls back to a single consumer on the original topic.
    ///
    /// # Errors
    /// - [`PulsarError::Config`] if no subscription name was set, or if a
    ///   [`Self::start_message_id`] names a partition the topic does not have.
    /// - A failed metadata lookup or per-partition subscribe, kept typed (issue #945, ADR-0162): a
    ///   broker refusal carries the broker's code, read with [`PulsarError::server_error_code`] on
    ///   either engine. See [`crate::PulsarClient::partitions_for_topic`] for the per-engine
    ///   shapes.
    pub async fn subscribe(
        self,
    ) -> Result<PartitionedConsumer<<E::ClientState as SubscribeApi>::Consumer>, PulsarError> {
        let mut deadline =
            crate::SubscribeApi::new_subscribe_operation_deadline(&self.client.inner);
        self.subscribe_with_deadline(&mut deadline).await
    }

    async fn subscribe_with_deadline(
        self,
        deadline: &mut crate::OperationDeadline,
    ) -> Result<PartitionedConsumer<<E::ClientState as SubscribeApi>::Consumer>, PulsarError> {
        let subscription = self
            .subscription
            .ok_or_else(|| PulsarError::Config("subscription name is required".to_owned()))?;
        let partitions = self
            .client
            .partitions_for_topic_with_deadline(&self.topic, deadline)
            .await?;
        let topics: Vec<String> = if partitions == 0 {
            vec![self.topic.clone()]
        } else {
            (0..partitions)
                .map(|i| format!("{}-partition-{}", self.topic, i))
                .collect()
        };
        let mut builder = self
            .client
            .multi_topics_consumer()
            .topics(topics)
            .subscription(subscription)
            .subscription_type(self.sub_type)
            .receiver_queue_size(self.receiver_queue_size)
            .initial_position(self.initial_position)
            .durable(self.durable)
            .read_compacted(self.read_compacted);
        if let Some(bytes) = self.max_uncompressed_message_size {
            builder = builder.max_uncompressed_message_size(bytes);
        }
        if let Some(name) = self.consumer_name {
            builder = builder.name(name);
        }
        // Issue #301: forward the receiver-queue policy + cadence to every
        // per-partition child. `receiver_queue_size` above seeds the `Fixed`
        // default; a `Some(policy)` overrides it.
        if let Some(policy) = self.receiver_queue_policy {
            builder = builder.receiver_queue_policy(policy);
            if let Some(interval) = self.receiver_queue_adjust_interval {
                builder = builder.receiver_queue_adjust_interval(interval);
            }
        }
        if let Some(level) = self.priority_level {
            builder = builder.priority_level(level);
        }
        for (k, v) in self.properties {
            builder = builder.property(k, v);
        }
        for (k, v) in self.subscription_properties {
            builder = builder.subscription_property(k, v);
        }
        if let Some(d) = self.negative_ack_redelivery_delay {
            builder = builder.negative_ack_redelivery_delay(d);
        }
        if let Some(t) = self.ack_timeout {
            builder = builder.ack_timeout(t);
        }
        if let Some(w) = self.ack_group_time {
            builder = builder.ack_group_time(w);
        }
        if let Some((max, topic_opt)) = self.dlq_policy {
            builder = builder.dead_letter_policy(max, topic_opt);
        }
        if let Some(max) = self.max_pending_chunked_message {
            builder = builder.max_pending_chunked_message(max);
        }
        if let Some(auto_ack) = self.auto_ack_oldest_chunked_message_on_queue_full {
            builder = builder.auto_ack_oldest_chunked_message_on_queue_full(auto_ack);
        }
        if let Some(expire) = self.expire_time_of_incomplete_chunked_message {
            builder = builder.expire_time_of_incomplete_chunked_message(expire);
        }
        if let Some(cfg) = self.key_shared {
            builder = builder.key_shared_policy(cfg);
        }
        if let Some(on) = self.replicate_subscription_state {
            builder = builder.replicate_subscription_state(on);
        }
        if let Some(on) = self.force_topic_creation {
            builder = builder.force_topic_creation(on);
        }
        if let Some(sec) = self.start_message_rollback_duration_sec {
            builder = builder.start_message_rollback_duration(sec);
        }
        // Issue #945 (ADR-0163): keyed to the base topic, the multi-topics rule routes a
        // partition's id to `<topic>-partition-<n>` only, a sentinel to every partition, and any
        // id to the topic itself when it is not partitioned.
        for id in self.start_message_ids {
            builder = builder.topic_start_message_id(self.topic.clone(), id);
        }
        if let Some(interval) = self.auto_update_partitions_interval {
            builder = builder
                .auto_update_partitions_interval(interval)
                .auto_update_base_topic(self.topic.clone());
        }
        if let Some(listener) = self.listener {
            builder = builder.message_listener(listener);
        }
        builder.subscribe_with_deadline(deadline).await
    }
}

impl<E> PartitionedConsumerBuilder<'_, E>
where
    E: Engine,
    E::ClientState: SubscribeApi + crate::BrokerMetadataApi,
    <E::ClientState as SubscribeApi>::Consumer: Clone + Send + Sync + 'static,
{
    /// Query the partition count, open one consumer per partition, and start a
    /// push-delivery poller over the resulting [`PartitionedConsumer`], returning
    /// the owning [`crate::MessageListenerHandle`]. Mirrors Java's
    /// `ConsumerBuilder#messageListener(...)` + `subscribe()` against a
    /// partitioned topic.
    ///
    /// Same semantics as [`crate::MultiTopicsConsumerBuilder::subscribe_with_listener`]:
    /// sequential, in-order delivery across every partition, no auto-ack (the
    /// callback acks via the topic-routed [`PartitionedConsumer::ack`]), clean
    /// shutdown on consumer-set drain / handle drop.
    ///
    /// # Errors
    /// - [`PulsarError::Config`] if no listener was set via [`Self::message_listener`].
    /// - any subscribe / metadata-lookup error from [`Self::subscribe`].
    pub async fn subscribe_with_listener(
        self,
    ) -> Result<crate::MessageListenerHandle, PulsarError> {
        let Some(listener) = self.listener.clone() else {
            return Err(PulsarError::Config(
                "subscribe_with_listener() requires a listener — \
                 call message_listener(...) first (or use subscribe() for pull mode)"
                    .to_owned(),
            ));
        };
        let consumer = self.subscribe().await?;
        Ok(crate::consumer_listener::spawn_wrapper_message_listener(
            consumer, listener,
        ))
    }
}

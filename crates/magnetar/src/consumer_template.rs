// SPDX-License-Identifier: Apache-2.0

//! Shared private [`ConsumerTemplate`] used by [`crate::MultiTopicsConsumer`] and
//! [`crate::PatternConsumer`] to propagate a frozen [`crate::ConsumerBuilder`]
//! configuration to each per-topic child consumer.
//!
//! Both surfaces capture the same superset of [`crate::ConsumerBuilder`] knobs
//! and replay them through [`Self::apply`] when subscribing newly-added
//! (multi-topics) or newly-discovered (pattern) topics. Keeping a single
//! definition here means the two call sites cannot drift out of sync as new
//! consumer knobs land.
//!
//! Private — no public API surface.

/// Frozen [`crate::ConsumerBuilder`] template propagated to every per-topic child.
#[derive(Debug, Clone)]
pub(crate) struct ConsumerTemplate {
    pub(crate) subscription: String,
    /// Consumer name propagated verbatim to every per-topic child (no per-partition
    /// suffix — broker `topics stats` then shows the same `consumerName` for each
    /// child, matching the Java client). `None` lets the broker assign one.
    pub(crate) consumer_name: Option<String>,
    pub(crate) sub_type: magnetar_proto::pb::command_subscribe::SubType,
    pub(crate) receiver_queue_size: usize,
    pub(crate) max_uncompressed_message_size: Option<usize>,
    /// Issue #301: pluggable receiver-queue policy propagated to every child
    /// consumer so partitioned / multi-topics consumers self-tune too. `None`
    /// keeps the `Fixed(receiver_queue_size)` default.
    pub(crate) receiver_queue_policy:
        Option<std::sync::Arc<dyn magnetar_proto::ReceiverQueuePolicy>>,
    /// Issue #301: auto-adjust tick cadence for [`Self::receiver_queue_policy`].
    pub(crate) receiver_queue_adjust_interval: Option<std::time::Duration>,
    pub(crate) initial_position: magnetar_proto::pb::command_subscribe::InitialPosition,
    pub(crate) durable: bool,
    pub(crate) properties: Vec<(String, String)>,
    pub(crate) negative_ack_redelivery_delay: Option<std::time::Duration>,
    pub(crate) ack_timeout: Option<std::time::Duration>,
    pub(crate) ack_group_time: Option<std::time::Duration>,
    pub(crate) dlq_policy: Option<(u32, Option<String>)>,
    pub(crate) max_pending_chunked_message: Option<usize>,
    pub(crate) auto_ack_oldest_chunked_message_on_queue_full: Option<bool>,
    pub(crate) expire_time_of_incomplete_chunked_message: Option<std::time::Duration>,
    pub(crate) read_compacted: bool,
    pub(crate) priority_level: Option<i32>,
    pub(crate) subscription_properties: Vec<(String, String)>,
    pub(crate) key_shared: Option<magnetar_proto::KeySharedConfig>,
    pub(crate) replicate_subscription_state: Option<bool>,
    pub(crate) force_topic_creation: Option<bool>,
    pub(crate) start_message_rollback_duration_sec: Option<u64>,
    /// Per-child `start_message_id` rule (issue #945, ADR-0163). Empty for a pattern consumer.
    pub(crate) start_message_ids: StartMessageIds,
}

/// The `start_message_id` each per-topic child of a multi-topics or partitioned consumer
/// subscribes with (issue #945, ADR-0163).
///
/// A message id names its partition but not its topic, so an id is keyed to a topic, and the
/// child `topic` resolves to the most specific match, the last call winning among equals:
///
/// 1. an id keyed to `topic` itself, forwarded as-is;
/// 2. an id naming partition `p >= 0`, keyed to `base`, when `topic` is `base-partition-p`;
/// 3. an id with a negative partition (the `EARLIEST` / `LATEST` sentinels, or an id from a
///    non-partitioned topic), keyed to `base`, when `topic` is any partition of `base`;
/// 4. the all-topics id.
#[derive(Debug, Clone, Default)]
pub(crate) struct StartMessageIds {
    /// `MultiTopicsConsumerBuilder::start_message_id`: every child with no keyed match.
    pub(crate) all_topics: Option<magnetar_proto::MessageId>,
    /// Topic-keyed ids, in call order.
    pub(crate) keyed: Vec<(String, magnetar_proto::MessageId)>,
}

impl StartMessageIds {
    /// The rank of the rule `(key, id)` for the child `topic`, higher being more specific, or
    /// `None` if the rule does not apply to it.
    fn rank(key: &str, id: &magnetar_proto::MessageId, topic: &str) -> Option<u8> {
        if key == topic {
            return Some(3);
        }
        let index = topic.strip_prefix(key)?.strip_prefix("-partition-")?;
        if index.is_empty() || !index.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        if id.partition < 0 {
            Some(1)
        } else {
            (index == id.partition.to_string()).then_some(2)
        }
    }

    /// The start id the child subscribed to `topic` carries, if any.
    pub(crate) fn for_topic(&self, topic: &str) -> Option<magnetar_proto::MessageId> {
        let mut best: Option<(u8, magnetar_proto::MessageId)> = None;
        for (key, id) in &self.keyed {
            if let Some(rank) = Self::rank(key, id, topic)
                && best.is_none_or(|(held, _)| rank >= held)
            {
                best = Some((rank, *id));
            }
        }
        best.map(|(_, id)| id).or(self.all_topics)
    }

    /// Reject, before any child subscribes, an id that no subscribed topic would carry: dropping
    /// it silently would lose the caller's cursor.
    ///
    /// # Errors
    /// [`crate::PulsarError::Config`] for an all-topics id naming a partition, or for a keyed id
    /// that matches none of `topics` (a partition index the topic does not have, or a topic that
    /// is not subscribed).
    pub(crate) fn validate(&self, topics: &[String]) -> Result<(), crate::PulsarError> {
        if let Some(id) = self.all_topics
            && id.partition >= 0
        {
            return Err(crate::PulsarError::Config(format!(
                "start_message_id names partition {} but no topic: key it to its topic with \
                 topic_start_message_id(topic, id)",
                id.partition
            )));
        }
        for (key, id) in &self.keyed {
            if !topics.iter().any(|t| Self::rank(key, id, t).is_some()) {
                return Err(crate::PulsarError::Config(if id.partition >= 0 {
                    format!(
                        "start_message_id names partition {} of `{key}`, but neither `{key}` nor \
                         `{key}-partition-{}` is a subscribed topic",
                        id.partition, id.partition
                    )
                } else {
                    format!("start_message_id for `{key}` matches none of the subscribed topics")
                }));
            }
        }
        Ok(())
    }
}

impl ConsumerTemplate {
    /// Apply the template to a [`crate::ConsumerBuilder`] for the given topic.
    pub(crate) fn apply<'a, E: crate::Engine>(
        &self,
        mut builder: crate::ConsumerBuilder<'a, E>,
    ) -> crate::ConsumerBuilder<'a, E> {
        builder = builder
            .subscription(self.subscription.clone())
            .subscription_type(self.sub_type)
            .durable(self.durable)
            .initial_position(self.initial_position)
            .receiver_queue_size(self.receiver_queue_size)
            .read_compacted(self.read_compacted);
        if let Some(name) = &self.consumer_name {
            builder = builder.name(name.clone());
        }
        if let Some(bytes) = self.max_uncompressed_message_size {
            builder = builder.max_uncompressed_message_size(bytes);
        }
        // Issue #301: propagate the receiver-queue policy (and its tick cadence)
        // to every per-topic child so partitioned / multi-topics consumers
        // self-tune too. `receiver_queue_size` above already seeds the `Fixed`
        // default; a `Some(policy)` here overrides it (and the builder's
        // last-setter-wins keeps them consistent).
        if let Some(policy) = self.receiver_queue_policy.clone() {
            builder = builder.receiver_queue_policy(policy);
            if let Some(interval) = self.receiver_queue_adjust_interval {
                builder = builder.receiver_queue_adjust_interval(interval);
            }
        }
        for (k, v) in &self.properties {
            builder = builder.property(k.clone(), v.clone());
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
        if let Some((max, topic_opt)) = &self.dlq_policy {
            builder = builder.dead_letter_policy(*max, topic_opt.clone());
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
        if let Some(level) = self.priority_level {
            builder = builder.priority_level(level);
        }
        for (k, v) in &self.subscription_properties {
            builder = builder.subscription_property(k.clone(), v.clone());
        }
        if let Some(cfg) = self.key_shared.clone() {
            builder = builder.key_shared_policy(cfg);
        }
        if let Some(on) = self.replicate_subscription_state {
            builder = builder.replicate_subscription_state(on);
        }
        if let Some(on) = self.force_topic_creation {
            builder = builder.force_topic_creation(on);
        }
        if let Some(s) = self.start_message_rollback_duration_sec {
            builder = builder.start_message_rollback_duration(s);
        }
        if let Some(id) = self.start_message_ids.for_topic(builder.topic_name()) {
            builder = builder.start_message_id(id);
        }
        builder
    }
}

#[cfg(test)]
mod tests {
    use magnetar_proto::MessageId;

    use super::StartMessageIds;
    use crate::PulsarError;

    const BASE: &str = "persistent://public/default/t";

    fn id(entry: u64, partition: i32) -> MessageId {
        MessageId {
            ledger_id: 7,
            entry_id: entry,
            partition,
            batch_index: -1,
            batch_size: -1,
        }
    }

    fn partition(n: u32) -> String {
        format!("{BASE}-partition-{n}")
    }

    fn keyed(ids: &[(&str, MessageId)]) -> StartMessageIds {
        StartMessageIds {
            all_topics: None,
            keyed: ids.iter().map(|(t, id)| ((*t).to_owned(), *id)).collect(),
        }
    }

    #[test]
    fn partition_id_reaches_only_its_partition() {
        let ids = keyed(&[(BASE, id(3, 1))]);
        assert_eq!(ids.for_topic(&partition(0)), None);
        assert_eq!(ids.for_topic(&partition(1)), Some(id(3, 1)));
        assert_eq!(ids.for_topic(&partition(11)), None);
        assert_eq!(
            ids.for_topic(BASE),
            Some(id(3, 1)),
            "a non-partitioned topic takes it as-is"
        );
        assert!(ids.validate(&[partition(0), partition(1)]).is_ok());
    }

    #[test]
    fn sentinel_fills_every_partition_without_its_own_id() {
        // Call order does not matter across ranks; within a rank the last call wins.
        let ids = keyed(&[
            (BASE, id(3, 1)),
            (BASE, MessageId::EARLIEST),
            (BASE, id(4, 1)),
            (BASE, MessageId::LATEST),
        ]);
        assert_eq!(ids.for_topic(&partition(0)), Some(MessageId::LATEST));
        assert_eq!(ids.for_topic(&partition(1)), Some(id(4, 1)));
        assert_eq!(ids.for_topic(&partition(7)), Some(MessageId::LATEST));
        // Not a partition of `BASE`: a longer name, a missing or non-numeric index.
        assert_eq!(ids.for_topic(&format!("{BASE}x-partition-0")), None);
        assert_eq!(ids.for_topic(&format!("{BASE}-partition-")), None);
        assert_eq!(ids.for_topic(&format!("{BASE}-partition-+1")), None);
        assert_eq!(ids.for_topic("persistent://public/default/other"), None);
    }

    #[test]
    fn exact_topic_beats_partition_beats_all_topics() {
        let ids = StartMessageIds {
            all_topics: Some(MessageId::EARLIEST),
            keyed: vec![
                (partition(0), id(9, 5)),
                (BASE.to_owned(), id(3, 0)),
                (BASE.to_owned(), id(4, 1)),
            ],
        };
        assert_eq!(ids.for_topic(&partition(0)), Some(id(9, 5)));
        assert_eq!(ids.for_topic(&partition(1)), Some(id(4, 1)));
        assert_eq!(ids.for_topic(&partition(2)), Some(MessageId::EARLIEST));
        assert_eq!(
            ids.for_topic("persistent://public/default/u"),
            Some(MessageId::EARLIEST)
        );
    }

    #[test]
    fn unroutable_ids_are_rejected() {
        let topics = [partition(0), partition(1)];
        let config = |result: Result<(), PulsarError>| match result {
            Err(PulsarError::Config(message)) => message,
            other => panic!("expected a Config error, got {other:?}"),
        };
        let message = config(keyed(&[(BASE, id(3, 2))]).validate(&topics));
        assert!(message.contains("partition 2"), "{message}");
        let message = config(
            keyed(&[("persistent://public/default/u", MessageId::EARLIEST)]).validate(&topics),
        );
        assert!(message.contains("matches none"), "{message}");
        let message = config(
            StartMessageIds {
                all_topics: Some(id(3, 0)),
                keyed: Vec::new(),
            }
            .validate(&topics),
        );
        assert!(message.contains("topic_start_message_id"), "{message}");
        assert!(
            StartMessageIds {
                all_topics: Some(MessageId::LATEST),
                keyed: vec![(BASE.to_owned(), MessageId::EARLIEST)],
            }
            .validate(&topics)
            .is_ok()
        );
        assert_eq!(StartMessageIds::default().for_topic(BASE), None);
    }
}

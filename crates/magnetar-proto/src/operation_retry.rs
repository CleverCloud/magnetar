// SPDX-License-Identifier: Apache-2.0

//! Retry policy for broker-facing setup operations.
//!
//! This policy is deliberately separate from
//! [`SupervisorConfig`](crate::SupervisorConfig): the supervisor redials a
//! failed transport, while operation retry re-issues a command on a healthy
//! or freshly-reconnected transport after a retryable broker reply.

use core::time::Duration;

use crate::backoff::{Backoff, DEFAULT_MANDATORY_STOP};
use crate::pb;

/// Broker-facing setup operation whose error is being classified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationKind {
    /// `CommandLookupTopic`.
    Lookup,
    /// `CommandPartitionedTopicMetadata`.
    PartitionedMetadata,
    /// `CommandProducer`.
    ProducerOpen,
    /// `CommandSubscribe`.
    Subscribe,
}

/// Classify a broker error under ADR-0080's operation-specific compatibility policy.
#[must_use]
pub fn is_retryable_broker_error(operation: OperationKind, code: i32) -> bool {
    let Ok(error) = pb::ServerError::try_from(code) else {
        return false;
    };
    let common_retryable = matches!(
        error,
        pb::ServerError::MetadataError
            | pb::ServerError::PersistenceError
            | pb::ServerError::ServiceNotReady
            | pb::ServerError::TooManyRequests
    );
    let producer_quota_retryable = operation == OperationKind::ProducerOpen
        && matches!(
            error,
            pb::ServerError::ProducerBlockedQuotaExceededError
                | pb::ServerError::ProducerBlockedQuotaExceededException
        );
    let busy_retryable = matches!(
        (operation, error),
        (OperationKind::ProducerOpen, pb::ServerError::ProducerBusy)
            | (OperationKind::Subscribe, pb::ServerError::ConsumerBusy)
    );
    common_retryable || producer_quota_retryable || busy_retryable
}

/// Configuration for lookup, partition-metadata, producer-open, and subscribe retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationRetryConfig {
    /// Initial delay before the first re-issue.
    pub initial_backoff: Duration,
    /// Maximum delay between re-issues.
    pub max_backoff: Duration,
    /// Maximum re-issues after the initial attempt.
    ///
    /// `Some(0)` disables retries. `None` removes the count cap, but runtime
    /// engines still stop at the enclosing operation deadline.
    ///
    /// Bounds provisional create/subscribe, lookups, partition metadata and segment-child
    /// reattach; established handles are bounded only by `established_reattach_limit`
    /// (issue #935, ADR-0157).
    pub max_retries: Option<u32>,
}

impl Default for OperationRetryConfig {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(8),
            max_retries: Some(crate::conn::MAX_TRANSIENT_OPEN_RETRIES),
        }
    }
}

impl OperationRetryConfig {
    /// Whether a broker failure numbered `failures` should schedule a re-issue.
    ///
    /// `failures` is one-based: the first failed attempt passes `1`.
    #[must_use]
    pub fn should_retry_after_failure(&self, failures: u32) -> bool {
        self.max_retries.is_none_or(|max| failures <= max)
    }

    /// Delay for the one-based failed-attempt number.
    ///
    /// The backoff is stepped at most 64 times, so the cost is constant
    /// for an unbounded established re-attach counter (issue #935). The schedule has long
    /// saturated at `max_backoff` by then.
    #[must_use]
    pub fn delay_after_failure(&self, failures: u32) -> Duration {
        self.stepped_delay(failures, 0)
    }

    /// Delay before the next re-attach of an ESTABLISHED handle (issue #935, ADR-0157).
    ///
    /// Exponential from `initial_backoff` to `max_backoff` with up to 20 % negative jitter
    /// seeded per handle, so many handles detached by the same unload do not re-attach in
    /// lock-step. Never above `max_backoff`; constant work for any `failures`.
    #[must_use]
    pub fn delay_for_reattach(&self, failures: u32, seed: u64) -> Duration {
        self.stepped_delay(failures, seed)
    }

    fn stepped_delay(&self, failures: u32, seed: u64) -> Duration {
        let steps = failures.clamp(1, MAX_BACKOFF_STEPS);
        let mut backoff = Backoff::new(
            self.initial_backoff.min(self.max_backoff),
            self.max_backoff,
            DEFAULT_MANDATORY_STOP,
            seed,
        );
        let mut delay = backoff.next();
        for _ in 1..steps {
            delay = backoff.next();
        }
        delay
    }
}

/// Upper bound on the number of backoff steps one delay computation walks.
const MAX_BACKOFF_STEPS: u32 = 64;

/// Whether a broker rejection of an ESTABLISHED handle's re-attach is terminal (issue #935,
/// ADR-0157).
///
/// Mirrors the Java client: once a producer or consumer has attached, it keeps reconnecting
/// until the user closes it, except on `TopicNotFound` (every operation) and, for a producer,
/// `TopicTerminatedError` and `ProducerFenced`. Every other code — `ServiceNotReady`,
/// authorization, schema, unknown codes — is retried.
#[must_use]
pub fn established_reattach_is_terminal(operation: OperationKind, code: i32) -> bool {
    let Ok(error) = pb::ServerError::try_from(code) else {
        return false;
    };
    matches!(error, pb::ServerError::TopicNotFound)
        || (operation == OperationKind::ProducerOpen
            && matches!(
                error,
                pb::ServerError::TopicTerminatedError | pb::ServerError::ProducerFenced
            ))
}

/// Whether `topic` names a scalable-topic segment child (`segment://`).
///
/// Segment children keep the bounded ADR-0080 re-attach policy: their controller
/// re-assigns them, so an endless re-attach would fight its self-heal (ADR-0157).
#[must_use]
pub fn is_segment_topic(topic: &str) -> bool {
    topic.starts_with("segment://")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_preserve_the_existing_transient_open_policy() {
        let config = OperationRetryConfig::default();
        assert_eq!(config.initial_backoff, Duration::from_secs(2));
        assert_eq!(config.max_backoff, Duration::from_secs(8));
        assert_eq!(config.max_retries, Some(8));
    }

    #[test]
    fn max_retries_counts_reissues_after_the_initial_attempt() {
        let disabled = OperationRetryConfig {
            max_retries: Some(0),
            ..OperationRetryConfig::default()
        };
        assert!(!disabled.should_retry_after_failure(1));

        let finite = OperationRetryConfig {
            max_retries: Some(2),
            ..OperationRetryConfig::default()
        };
        assert!(finite.should_retry_after_failure(1));
        assert!(finite.should_retry_after_failure(2));
        assert!(!finite.should_retry_after_failure(3));

        let count_unbounded = OperationRetryConfig {
            max_retries: None,
            ..OperationRetryConfig::default()
        };
        assert!(count_unbounded.should_retry_after_failure(u32::MAX));
    }

    #[test]
    fn delay_grows_and_caps_at_the_configured_maximum() {
        let config = OperationRetryConfig::default();
        let first = config.delay_after_failure(1);
        let second = config.delay_after_failure(2);
        let tenth = config.delay_after_failure(10);

        assert!(first >= Duration::from_millis(1_600));
        assert!(first <= Duration::from_secs(2));
        assert!(second >= Duration::from_millis(3_200));
        assert!(second <= Duration::from_secs(4));
        assert!(tenth >= Duration::from_millis(6_400));
        assert!(tenth <= Duration::from_secs(8));
    }

    #[test]
    fn initial_delay_is_clamped_to_the_configured_maximum() {
        let config = OperationRetryConfig {
            initial_backoff: Duration::from_secs(10),
            max_backoff: Duration::from_secs(3),
            max_retries: Some(1),
        };

        assert!(config.delay_after_failure(1) <= Duration::from_secs(3));
    }

    /// Issue #935: the default schedule a reporter sees before a bounded give-up. Nine
    /// failures span about fifty seconds of sleeps, not eight — the quoted log window only
    /// showed the last leg.
    #[test]
    fn default_schedule_spans_about_fifty_seconds() {
        let config = OperationRetryConfig::default();
        let expected_ms = [1_904_u64, 3_516, 6_648, 6_960, 7_544, 7_864, 7_792, 7_528];
        let mut total = Duration::ZERO;
        for (index, expected) in expected_ms.iter().enumerate() {
            let delay = config.delay_after_failure(index as u32 + 1);
            let millis = delay.as_millis() as u64;
            assert!(
                millis.abs_diff(*expected) <= 1,
                "failure {} slept {millis} ms, expected {expected} ms",
                index + 1
            );
            total += delay;
        }
        assert!(total >= Duration::from_secs(45) && total <= Duration::from_secs(50));
    }

    #[test]
    fn delay_after_failure_is_constant_work_for_huge_counts() {
        let config = OperationRetryConfig::default();
        assert_eq!(
            config.delay_after_failure(u32::MAX),
            config.delay_after_failure(64)
        );
        assert!(config.delay_after_failure(u32::MAX) <= config.max_backoff);
    }

    #[test]
    fn delay_for_reattach_is_capped_and_seeded() {
        let config = OperationRetryConfig::default();
        let floor = config.initial_backoff.min(config.max_backoff).mul_f64(0.8);
        for seed in 0..64 {
            for failures in [0, 1, 2, 3, 10, u32::MAX] {
                let delay = config.delay_for_reattach(failures, seed);
                assert!(delay >= floor, "seed {seed} failures {failures}: {delay:?}");
                assert!(delay <= config.max_backoff);
            }
        }
    }

    #[test]
    fn reattach_jitter_differs_across_handles() {
        let config = OperationRetryConfig::default();
        let delays: std::collections::BTreeSet<Duration> = (1..=8)
            .map(|seed| config.delay_for_reattach(3, seed))
            .collect();
        assert!(
            delays.len() > 1,
            "per-handle seeds must spread the schedule"
        );
    }

    #[test]
    fn established_terminal_set_matches_java() {
        let terminal = [
            (OperationKind::ProducerOpen, pb::ServerError::TopicNotFound),
            (
                OperationKind::ProducerOpen,
                pb::ServerError::TopicTerminatedError,
            ),
            (OperationKind::ProducerOpen, pb::ServerError::ProducerFenced),
            (OperationKind::Subscribe, pb::ServerError::TopicNotFound),
            (OperationKind::Lookup, pb::ServerError::TopicNotFound),
        ];
        for (operation, code) in terminal {
            assert!(
                established_reattach_is_terminal(operation, code as i32),
                "{operation:?} {code:?} is terminal"
            );
        }
        let retried = [
            (
                OperationKind::Subscribe,
                pb::ServerError::TopicTerminatedError as i32,
            ),
            (
                OperationKind::Subscribe,
                pb::ServerError::ProducerFenced as i32,
            ),
            (
                OperationKind::Lookup,
                pb::ServerError::TopicTerminatedError as i32,
            ),
            (
                OperationKind::ProducerOpen,
                pb::ServerError::ServiceNotReady as i32,
            ),
            (
                OperationKind::ProducerOpen,
                pb::ServerError::AuthorizationError as i32,
            ),
            (
                OperationKind::ProducerOpen,
                pb::ServerError::IncompatibleSchema as i32,
            ),
            (
                OperationKind::Subscribe,
                pb::ServerError::SubscriptionNotFound as i32,
            ),
            (
                OperationKind::ProducerOpen,
                pb::ServerError::UnknownError as i32,
            ),
            (OperationKind::ProducerOpen, 9_999),
            (OperationKind::ProducerOpen, -1),
        ];
        for (operation, code) in retried {
            assert!(
                !established_reattach_is_terminal(operation, code),
                "{operation:?} {code} is retried"
            );
        }
        assert!(is_segment_topic("segment://public/default/t/0000"));
        assert!(!is_segment_topic("persistent://public/default/t"));
    }

    #[test]
    fn compatibility_error_classification_is_operation_specific() {
        for operation in [
            OperationKind::Lookup,
            OperationKind::PartitionedMetadata,
            OperationKind::ProducerOpen,
            OperationKind::Subscribe,
        ] {
            for code in [
                pb::ServerError::MetadataError,
                pb::ServerError::PersistenceError,
                pb::ServerError::ServiceNotReady,
                pb::ServerError::TooManyRequests,
            ] {
                assert!(is_retryable_broker_error(operation, code as i32));
            }
        }

        for quota in [
            pb::ServerError::ProducerBlockedQuotaExceededError,
            pb::ServerError::ProducerBlockedQuotaExceededException,
        ] {
            assert!(is_retryable_broker_error(
                OperationKind::ProducerOpen,
                quota as i32
            ));
            assert!(!is_retryable_broker_error(
                OperationKind::Subscribe,
                quota as i32
            ));
        }

        assert!(is_retryable_broker_error(
            OperationKind::ProducerOpen,
            pb::ServerError::ProducerBusy as i32
        ));
        assert!(!is_retryable_broker_error(
            OperationKind::Subscribe,
            pb::ServerError::ProducerBusy as i32
        ));
        assert!(is_retryable_broker_error(
            OperationKind::Subscribe,
            pb::ServerError::ConsumerBusy as i32
        ));
        assert!(!is_retryable_broker_error(
            OperationKind::ProducerOpen,
            pb::ServerError::ConsumerBusy as i32
        ));

        for terminal in [
            pb::ServerError::AuthorizationError,
            pb::ServerError::TopicNotFound,
            pb::ServerError::InvalidTopicName,
            pb::ServerError::IncompatibleSchema,
            pb::ServerError::NotAllowedError,
            pb::ServerError::ProducerFenced,
        ] {
            assert!(!is_retryable_broker_error(
                OperationKind::ProducerOpen,
                terminal as i32
            ));
        }
    }
}

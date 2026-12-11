# ADR-0164 — Reclaim an idle FLOW permit on a timer and let a sibling still opening take the next permit first

- **Status**: Accepted (amends [ADR-0141](0141-default-stream-consumer-budget-grows-per-assigned-segment.md) §Consequences "Residual, not fixed here" for explicit budgets)
- **Date**: 2026-12-10
- **Decider**: Florentin Dubois
- **Tags**: scalable-topics, stream-consumer, receive-budget, flow-control, liveness, issue-946

## Context

[Issue #946](https://github.com/CleverCloud/magnetar/issues/946): with an explicit fixed `ReceiverBudget::bytes(16 MiB)`, a two-segment `StreamConsumer` can park one segment forever.
16 MiB holds exactly one FLOW permit (data limit 16,711,680 − authority headroom 8,388,744 = 8,322,936 bytes, one permit is `MAX_FRAME_SIZE`, 5,242,880).
Traced on `scalable_aggregate_runs_on_sim_providers_across_seeded_schedules` under Moonpool 0.9 (seeds 10841892441700724363, 689003845255762320, 11998575250522125020):

1. Segment A's message arrives while segment B is still `Opening`, and `arbitrate_flow` hands the freed permit back to A, the only eligible child.
2. B's `child_opened` finds no room and B parks in `OpenBlocked(Budget)`.
3. A receives nothing more, so its permit is never consumed, and B's message is never delivered.

Moonpool 0.8 opened both segments in the same simulated instant, which hid the order; 0.9 charges connect and accept latency per connection ([ADR-0160](0160-upgrade-moonpool-to-0-9.md)).
The order reproduces in the proto model alone (`fixed_budget_without_reclaim_parks_its_only_permit_on_a_segment_that_received_while_a_sibling_opened`), so the Tokio engine shares it.
[ADR-0141](0141-default-stream-consumer-budget-grows-per-assigned-segment.md) fixed the default budget by growing it, and left explicit budgets below one permit per assigned segment as a documented residual, naming a timer-driven reclaim as the remedy if the maintainers wanted one.

Pulsar has no command that takes a granted permit back: closing the consumer is the only way to return it.

The Apache Pulsar Java v5 client (`ScalableStreamConsumer`, 5.0.0) has no shared budget to starve: each segment is a v4 consumer with its own `receiverQueueSize`, counted in messages, behind a `V5ReceiveQueue` that pauses and resumes; consumer memory is bounded only when `autoScaledReceiverQueueSizeEnabled` is set.
Magnetar keeps its one aggregate byte budget ([ADR-0120](0120-assignment-driven-m1-hardened-stream-consumer.md)), so it needs its own liveness rule.

Options considered:

- **Keep the documented residual.** Not taken: a fixed budget is a supported configuration, and a silent forever-wait with no event and no error is not an acceptable outcome for it.
- **Refuse, at assignment, a fixed budget below one permit per assigned segment.** Not taken: a split can raise the segment count of a running consumer, which would then fail although it worked a moment earlier, and the single-permit rotation over two segments is pinned as supported behaviour (`observe_single_permit_budget`).
- **Reclaim an unused permit on a timer by closing and reopening its child.** Taken: it is the only option that repairs every order that parks a permit, not only the start-up race.
- **Do not hand the permit back to the segment just served while a sibling is still opening.** Taken as well, after the reclaim alone left one case open.
  A reclaim closes the holder, and the close has to wait until the application settles every delivery of that child, because a delivery token is bound to its child generation and the broker would redeliver an unacknowledged message to the reopened consumer.
  An application that keeps A's message unacknowledged while it waits for B's, which is the issue's own scenario, therefore still stalls with the reclaim alone.

## Decision

Both rules live in the sans-io model (`StreamConsumerModel`), so the Tokio and Moonpool engines behave identically; time enters it only through `reclaim_idle_flow(now)` and `next_idle_flow_check(now)`.

- **`ReceiverBudget` carries an idle-permit reclaim delay**, `DEFAULT_IDLE_PERMIT_RECLAIM` (1 s) for every budget that `bytes` or `growing_bytes` builds.
  `with_idle_permit_reclaim(delay)` changes it, raising anything below `MIN_IDLE_PERMIT_RECLAIM` (10 ms) so the check cannot spin, and `without_idle_permit_reclaim()` turns both rules of this ADR off.
- **Each engine's control loop asks the model when to check next.** `next_idle_flow_check(now)` returns half the configured delay after `now`, or earlier when an observed permit becomes reclaimable or a deferred grant lapses, and `None` once the aggregate is closed or the reclaim is disabled, in which case the loop never wakes for it.
  On that tick the engine calls `reclaim_idle_flow(now)` and runs the actions it returns; a model error from it is terminal, as on every other arbitration.
- **A permit is idle** while its child is `Flowing` for a complete message (`FlowPurpose::Message`; a chunk continuation finishes a chain already reserved and is never reclaimed) and has not consumed it.
  Permits are observed only while a sibling waits in `OpenBlocked(Budget)`; otherwise the observations are dropped.
- **After one delay of observed idleness the oldest idle permit is reclaimed**: its child drains like a lost one, without waiting for its outstanding permit (`wait_for_flow_drain = false`), and the segment stays owned (`pending_ownership`).
  Once its deliveries, acknowledgements and pre-terminal reservations settle the child closes; `child_closed` returns the permit to the budget, the arbiter grants it to the waiting sibling, and the same segment reopens.
  The segment's delivered position survives that close, because every delivery from it settled first and the reopened child serves the same source.
- **The delay backs off while nothing arrives**: each reclaim doubles it, up to eight times the configured delay, and any arrival on any child resets it, so an aggregate whose segments are all quiet closes and reopens a child at most once per eight delays instead of once per delay.
- **A sibling still opening takes the next permit before the segment served last.** When the arbiter is about to re-grant the child it served last (`flow_cursor`), it skips that child if any sibling is `Opening` and the budget could not hold a permit for that child and for each opening sibling.
  The skipped child waits in `OpenBlocked(Budget)`; the opening sibling takes the permit in `child_opened`, and rotation returns it afterwards.
  A child that holds a chunk assembly is never skipped, and a budget with room for every opener, the growing default among them, never skips anyone.
- **That priority lapses after one configured delay**, unstretched by the backoff: `reclaim_idle_flow` records when it first saw the segment served last refused a free permit, and once that lasted one delay it grants in plain rotation.
  A sibling whose broker does not answer therefore delays its neighbour by at most one delay per open attempt.

## Consequences

- The issue's three seeds deliver both messages on a fixed 16 MiB budget, with the application keeping the first message unacknowledged until the second arrives; with `without_idle_permit_reclaim()` they still stall, which the tests pin as the opt-out.
- **Every budget now reclaims by default**, explicit ones included.
  The default growing budget holds a permit per assigned segment, so no sibling ever waits for budget and neither rule fires; an explicit budget sized to that rule is unaffected in the same way.
- **Residual: a holder with unsettled deliveries.** The reclaim cannot close a child before the application settles what that child delivered.
  An application that holds deliveries from the permit holder while it waits for a message from a sibling that has no permit still stalls on a budget below one permit per segment, until it acknowledges or negatively acknowledges.
  The opening priority removes the start-up form of that case, the one issue #946 reports; the steady-state form remains, and the remedy is to settle deliveries promptly or size the budget to one permit per assigned segment.
- **Throughput on one permit shared by a busy and an idle segment** is about one message per reclaim delay: after every arrival the rotation hands the permit to the idle sibling, and only the reclaim brings it back.
  That is a liveness floor, not a throughput target; a busy aggregate needs a budget that holds a permit per segment.
- **Latency after a quiet period**: once the backoff is at its cap, a message on a segment waiting for budget is delivered up to eight and a half delays after it was published.
- **Churn**: an aggregate on a too-small budget closes and reopens a quiet child at most once per eight delays, one broker round trip each, and logs each reclaim at `debug`.
- The control loop of every stream consumer whose reclaim is enabled wakes every half delay, 500 ms by default, to run a check that is a no-op unless a sibling waits for budget.
- The reclaim and the priority are visible as `SegmentPhaseChanged` events (`Draining`, then `OpenBlocked(Budget)` and `Flowing` for the reopened child), like any other drain; no new event or status field is added.
- `reclaim_idle_flow` returns a `Result` because a lapsed priority grants through `arbitrate_flow`, whose completion counters can, in principle, be exhausted.

## References

- `crates/magnetar-proto/src/stream_consumer.rs` — `ReceiverBudget::with_idle_permit_reclaim`, `StreamConsumerModel::next_idle_flow_check`, `reclaim_idle_flow`, `arbitrate_flow_with`, `defers_to_opening_sibling`, and their unit tests.
- `crates/magnetar-runtime-tokio/src/scalable.rs`, `crates/magnetar-runtime-moonpool/src/scalable.rs` — `idle_flow_check_wait`, `reclaim_idle_flow`, and the `ControlUpdate::IdleFlowCheck` arm of the control loop.
- `crates/magnetar-runtime-moonpool/tests/scalable_topic.rs` — `scalable_aggregate_runs_on_sim_providers_across_seeded_schedules` runs a fixed 16 MiB budget over the sweep seeds plus the issue's seeds.
- `crates/magnetar-differential/tests/stream_consumer_equivalence.rs` — `fixed_budget_reclaims_the_idle_sibling_permit_equivalently`.
- `crates/magnetar/tests/e2e_scalable_topic.rs` — `e2e_fixed_budget_reclaims_an_idle_sibling_permit` (and its `_moonpool` twin) on Pulsar 5.0.0.
- [ADR-0120](0120-assignment-driven-m1-hardened-stream-consumer.md), [ADR-0141](0141-default-stream-consumer-budget-grows-per-assigned-segment.md), [ADR-0160](0160-upgrade-moonpool-to-0-9.md).

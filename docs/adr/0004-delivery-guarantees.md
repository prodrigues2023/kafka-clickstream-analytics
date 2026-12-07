# ADR-0004: At-least-once delivery with deduplication

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Losing events makes the numbers wrong; so does counting them twice. Kafka transactions give
exactly-once from Kafka to Kafka, but the destination here is an external database, which they do
not cover.

Options considered:

1. **At-most-once** (commit before writing). Loses data on a crash.
2. **Kafka transactions.** Do not extend to ClickHouse.
3. **At-least-once, deduplicated by event id.** Duplicates are possible and handled.

## Decision

- Producer: `acks=all` and `enable.idempotence=true`, set explicitly (idempotence is off by default
  in librdkafka).
- Consumer: offsets are committed only **after** the database confirms the batch. Automatic
  offset storing is turned off.
- Every event has a unique `event_id`. The raw table uses `ReplacingMergeTree`, with the event id
  in its sorting key, and exact queries read with `FINAL`.
- Invalid records go to `clickstream.events.dlq` with the reason, then are committed past.

`ReplacingMergeTree` removes duplicates only when parts are merged, at no guaranteed time. Reading
without `FINAL` can count a duplicate. For the same reason no materialized view sums raw inserts:
it would count a repeated batch twice.

## Consequences

**Positive** — a crash repeats work instead of losing it, and reconciliation can prove it.

**Negative** — `FINAL` costs query time, which grows with volume. If Milestone 4 shows the console
queries are too slow, pre-aggregation needs a new ADR that solves deduplication first.
`acks=all` adds latency compared with `acks=1`; the difference is measured, not assumed.

# ADR-0005: ClickHouse as the analytics store

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

The store must absorb tens of thousands of rows per second and answer aggregate queries while
writing.

Options considered:

1. **PostgreSQL.** Familiar, but row storage makes it likely to become the bottleneck, which would
   hide Kafka's behaviour.
2. **TimescaleDB.** Better for time series; already used in iot-realtime-ingestion.
3. **ClickHouse.** Columnar, built for large batch inserts and aggregations.

## Decision

ClickHouse, single node. The writer inserts in large batches, closing a batch by size or by time,
whichever comes first. Time windows are computed from each event's own timestamp.

The writer is a .NET consumer rather than ClickHouse's built-in Kafka engine, so that offsets,
batching and failure handling are visible in the code.

## Consequences

**Positive** — the store is unlikely to be the first limit, and queries stay simple SQL.

**Negative** — one more technology to learn. Small frequent inserts hurt ClickHouse, so batching
adds a delay before an event is visible. A single node has no redundancy.

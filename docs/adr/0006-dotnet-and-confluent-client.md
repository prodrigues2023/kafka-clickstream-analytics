# ADR-0006: .NET 10 with Confluent.Kafka, used directly

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Services need a language and a level of abstraction over Kafka.

Options considered:

1. **A messaging framework** (such as MassTransit). Less code, but hides offsets and partitions,
   which are the point here.
2. **Java**, Kafka's native ecosystem. Strongest tooling, but not the author's main stack.
3. **.NET with Confluent.Kafka directly.**

## Decision

.NET 10 (the current long-term support release) with the `Confluent.Kafka` client and no
framework on top. Consumers use cooperative-sticky assignment, so a rebalance does not stop every
consumer. Everything builds in Docker, so no local SDK is required to run it.

Kafka's newer consumer group protocol (`group.protocol=consumer`) is left for evaluation in
Milestone 4.

## Consequences

**Positive** — every Kafka behaviour is visible and explainable.

**Negative** — commit handling, shutdown and rebalance callbacks are written by hand and are easy
to get wrong; they need tests. Without Kafka Streams, stateful stream processing is not covered.

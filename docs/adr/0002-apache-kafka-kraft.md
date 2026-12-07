# ADR-0002: Apache Kafka in KRaft mode, three brokers

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

The goal is to learn and demonstrate Kafka. It must run locally with one command.

Options considered:

1. **Redpanda.** Light and Kafka-API compatible, but its internals and operations are not Kafka's.
2. **A managed service.** Realistic, but needs a cloud account and costs money.
3. **One Apache Kafka broker.** Small, but cannot show replication or broker loss.
4. **Three Apache Kafka brokers in KRaft mode.** Heavier, and shows both.

## Decision

Three Apache Kafka 4.x nodes in KRaft mode (no ZooKeeper), each acting as broker and controller.
Replication factor 3 and `min.insync.replicas=2`.

## Consequences

**Positive** — stopping one broker is a real demonstration: leaders move and writes continue.

**Negative** — noticeably more memory than a single broker. Combined broker and controller roles
are a local simplification; production clusters normally separate them. Stopping two brokers
stops writes, by design.

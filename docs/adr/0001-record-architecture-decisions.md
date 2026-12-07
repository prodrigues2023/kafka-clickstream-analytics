# ADR-0001: Record architecture decisions in ADRs

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Most Kafka choices look like configuration values: a partition count, `acks`, a retention limit.
Six months later nobody can tell which were reasoned and which were copied.

## Decision

Every decision that changes data safety, ordering, capacity or operations is recorded as a
numbered ADR with context, decision and consequences. Accepted ADRs are superseded, not edited.
A number with no measurement behind it is labelled provisional.

## Consequences

**Positive** — a reader can see why a value was chosen and what would justify changing it.

**Negative** — writing them takes time, and provisional numbers may be copied by readers who skip
the label.

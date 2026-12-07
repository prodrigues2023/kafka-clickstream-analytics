# ADR-0003: Partition by session id

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

The key decides both ordering and how load spreads. A funnel only makes sense if one visitor's
events stay in order.

Options considered:

1. **No key.** Even spread, no ordering per visitor.
2. **Key by product id.** Popular products create hot partitions in normal traffic.
3. **Key by user id.** Anonymous visitors have none.
4. **Key by session id.** Every event has one, there are many, and each is short-lived.

## Decision

The key is `session_id`, on a topic with 12 partitions (provisional: other counts were not tried, see
[capacity-model.md](../capacity-model.md)).

The .NET client is built on librdkafka, whose default partitioner differs from the Java client's.
Producers set `partitioner=murmur2_random`, so a key maps to the same partition from either.

## Consequences

**Positive** — per-session order holds, and load spreads well because sessions are numerous.

**Negative** — a single very active session (the bot scenario) overloads one partition, and adding
consumers does not help. Changing the partition count later moves keys and breaks per-key order
across the change.

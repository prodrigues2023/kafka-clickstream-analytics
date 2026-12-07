# Roadmap

## Milestone 1 — Design (docs only) — done

Context, Kafka primer, load generator design, capacity model, data flow, ADR-0001 to 0006.

**Exit criteria:** a reader can explain how an event travels, what happens on a crash, and which
numbers are still estimates.

## Milestone 2 — Contracts

| Deliverable | Content |
| --- | --- |
| Event schema | Fields, types and validation rules for each event type |
| Topic specification | Names, partitions, replication, retention, DLQ record headers |
| Run manifest and control API | What the generator records and how the console drives it |
| ADR-0007 | Event format and schema evolution (JSON with schema, Avro or Protobuf) |

**Exit criteria:** producer and consumers could be built independently and agree.

## Milestone 3 — Implementation

`make up` starts the cluster, generator, both consumers, ClickHouse and the console.

**Exit criteria:** a reader changes the rate in the console, sees throughput and lag respond, and
the reconciliation of that run passes.

## Milestone 4 — Load and failure tests

| Test | Question answered |
| --- | --- |
| Sustained load | What rate does this hardware hold, with what latency? |
| Producer settings | What do `acks`, batching and compression cost or save? |
| Consumer scaling | Does lag drain faster with more consumers, up to 12? |
| Consumer crash | Are any events lost or double counted? |
| Broker loss | Do writes continue, and for how long are they delayed? |
| Hot partition | What does the bot scenario do to lag? |
| Replay | Can a new consumer group rebuild results from the retained log? |

**Exit criteria:** every provisional number is replaced by a measurement with its hardware, or is
still marked provisional with the reason.

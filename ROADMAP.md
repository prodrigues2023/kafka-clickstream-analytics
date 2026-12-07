# Roadmap

## Milestone 1 — Design (docs only) — done

Context, Kafka primer, load generator design, capacity model, data flow, ADR-0001 to 0006.

**Exit criteria:** a reader can explain how an event travels, what happens on a crash, and which
numbers are still estimates.

## Milestone 2 — Contracts — done

| Deliverable | Content |
| --- | --- |
| [Event schema](./docs/contracts/event-schema.md) | Avro schema, field rules per event type, evolution rules |
| [Topics](./docs/contracts/topics.md) | Topic and client settings, retry or reject, DLQ headers |
| [Analytics table](./docs/contracts/analytics-table.md) | ClickHouse table and how to read it exactly |
| [Generator API](./docs/contracts/generator-api.md) and [run manifest](./docs/contracts/run-manifest.md) | Control and reconciliation |
| [ADR-0007](./docs/adr/0007-avro-and-schema-registry.md) | Avro with Schema Registry |

**Exit criteria:** producer and consumers could be built independently and agree.

## Milestone 3 — Implementation — done

`make up` (or `docker compose up -d --build`) starts the cluster, generator, both consumers,
ClickHouse and the console.

**Exit criteria:** a reader changes the rate in the console, sees throughput and lag respond, and
the reconciliation of that run passes.

## Milestone 4 — Load and failure tests — done

Measured on GitHub-hosted runners: [results](./docs/results.md). The workflow
[load.yml](./.github/workflows/load.yml) repeats them on demand.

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

The 50,000/s target was not demonstrated; 40,000/s held.

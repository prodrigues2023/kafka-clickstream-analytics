# Context and scope

## The problem

An online store produces a constant stream of small events: pages viewed, products added to a
cart, orders placed. The volume is high and uneven, several consumers want the same events for
different purposes, and some of them need to go back and read old events again.

A traditional message queue is built to hand each message to a worker and then forget it. This
workload needs a **partitioned log**: events are kept, each consumer group reads at its own pace,
and parallelism comes from partitions.

This repository demonstrates that with Apache Kafka and .NET, using simulated traffic, and
measures it instead of asserting it.

## Who it is for

| Reader | What they get |
| --- | --- |
| Engineer who knows RabbitMQ, SQS or ActiveMQ | The Kafka concepts shown through running behaviour |
| Architect or reviewer | Each decision, its alternatives and its cost, in ADRs |
| Operator | What consumer lag, rebalancing and broker loss look like |

## In scope

- A load generator with controllable rate, skew and failure scenarios ([load-generator.md](./load-generator.md))
- A 3-broker Apache Kafka cluster running locally ([ADR-0002](./adr/0002-apache-kafka-kraft.md))
- Two independent consumer groups reading the same topic ([data flow](./diagrams/data-flow.md))
- At-least-once delivery with deduplication ([ADR-0004](./adr/0004-delivery-guarantees.md))
- A console showing throughput, lag and the funnel, with controls for the generator
- Measured results for throughput, latency, recovery and loss

## Out of scope

- **Real user tracking.** No browser SDK, no personal data. All events are simulated.
- **A general stream-processing engine.** Kafka Streams has no official .NET version, and adding
  Flink would make the project about Flink. Aggregation happens in the analytics store.
- **Production security.** No TLS, SASL or ACLs locally. This is stated, not implied to exist.
- **Multi-region replication.**

## Constraints

1. One command starts everything on a laptop with Docker. No cloud account.
2. Every performance number is measured and published with the hardware it ran on, or it is
   marked as a target.
3. Nothing is claimed as "no data lost" without a reconciliation that checks it.

## How this differs from related repositories

- [iot-realtime-ingestion](https://github.com/prodrigues2023/iot-realtime-ingestion) uses a
  Kafka-compatible log as a buffer for device telemetry. Here Kafka itself is the subject.
- [event-driven-dotnet-reference](https://github.com/prodrigues2023/event-driven-dotnet-reference)
  covers outbox, idempotent consumers and sagas on RabbitMQ. Here the subject is volume,
  partitioning and replay.

# ADR-0007: Avro with Schema Registry

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Producers and consumers must agree on the record format and keep agreeing as it changes. Old
records stay in the log, so a new consumer may read data written by an old producer.

Options considered:

1. **JSON without a registry.** Readable and simple. Field names repeat in every record, and
   nothing stops a breaking change.
2. **JSON Schema with a registry.** Compatibility is checked; records stay large.
3. **Protobuf with a registry.** Compact, with very good .NET code generation.
4. **Avro with a registry.** Compact, long established with Kafka, and designed around reading
   old data with a newer schema.

## Decision

Avro, with Confluent Schema Registry, compatibility `FULL_TRANSITIVE`, and schemas registered by a
setup step rather than by producers.

Protobuf would also be a sound choice. Avro wins here because the project's purpose is to practise
what a Kafka environment commonly uses.

## Consequences

**Positive** — incompatible changes are refused before they reach the topic, and records carry a
4-byte schema id instead of field names.

**Negative** — one more service to run. Records are not readable in a raw console consumer.
Avro tooling for .NET is less comfortable than Protobuf's. Schema Registry is under the Confluent
Community License, which is free to use here but is not an open-source licence in the OSI sense.

The [capacity model](../capacity-model.md) assumed 500 bytes per event. Measured later: 249 bytes on
disk without compression and 98 with lz4 ([results](../results.md)).

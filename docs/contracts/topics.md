# Topics and client settings

Topics and schemas are created by a setup step. `auto.create.topics.enable` is `false`, and
producers do not register schemas on their own.

## Topics

| Setting | `clickstream.events` | `clickstream.events.dlq` |
| --- | --- | --- |
| Partitions | 12 | 3 |
| Replication factor | 3 | 3 |
| `min.insync.replicas` | 2 | 2 |
| `cleanup.policy` | `delete` | `delete` |
| `retention.ms` | 86400000 (24 h) | 604800000 (7 days) |
| `retention.bytes` (per partition) | 1 GiB | 256 MiB |
| `segment.bytes` | 256 MiB | 64 MiB |

Sizes and retention are provisional ([capacity model](../capacity-model.md)).

The compose file starts `clickstream.events` smaller, with 256 MiB per partition and 64 MiB
segments, so that it fits a machine that is also doing other work. Set `RETENTION_BYTES=1073741824`
and `SEGMENT_BYTES=268435456` before the first start for the sizes in the table. Existing topics are
not changed.

Schema subject: `clickstream.events-value`.

## Producer

| Setting | Value | Note |
| --- | --- | --- |
| `acks` | `all` | [ADR-0004](../adr/0004-delivery-guarantees.md) |
| `enable.idempotence` | `true` | Off by default in librdkafka |
| `partitioner` | `murmur2_random` | [ADR-0003](../adr/0003-partitioning-by-session.md) |
| `compression.type` | `lz4` | [Measured](../results.md#producer-settings) |
| `linger.ms` | 20 | [Measured](../results.md#producer-settings); added delay not measured |
| `message.timeout.ms` | 120000 | How long the client retries a send before giving up |

When the client's local queue is full, the producer waits and retries. It never drops an event
silently.

The application does not send a failed event again. The client already retries until
`message.timeout.ms`, keeping the order within a session and adding no duplicates; a resend from the
application would guarantee neither. An outage longer than that is reported in the run manifest as
`notWritten` or `unknown`.

## Consumer groups

| Setting | `warehouse-writer` | `live-metrics` |
| --- | --- | --- |
| `auto.offset.reset` | `earliest` | `latest` |
| `partition.assignment.strategy` | `cooperative-sticky` | `cooperative-sticky` |
| `enable.auto.offset.store` | `false` | `true` |
| Offset stored | After ClickHouse confirms the batch | When read |
| Rejected records | Sent to the DLQ | Counted and skipped |

The writer closes a batch at 10,000 records or 1 second, whichever comes first (provisional: other
values were not tried).
When partitions are revoked, it drops their unwritten records; the new owner reads them again.

## Failures: retry or reject

| Failure | Action |
| --- | --- |
| Record fails decoding or validation | Reject to the DLQ, then move past it |
| ClickHouse unavailable | Retry the batch; pause the partitions; store no offsets |
| Schema Registry unavailable | Retry. This is **not** a bad record |
| DLQ write fails | Retry; store no offsets |
| Schema Registry unavailable when a run starts | Retry for up to 45 s, then answer `503` |
| Passing consume error | Log it and keep consuming |
| Fatal client error | The process ends and its restart policy starts a new one |

Rejecting a record because a dependency is down would turn an outage into data loss.

Connection errors are not handled in code: the client reconnects by itself. Every Kafka client logs
them as `kafka <client>: <code>: <reason>`.

## Dead-letter record

Key, value and original headers are copied unchanged. Added headers:

| Header | Content |
| --- | --- |
| `dlq.reason` | `DESERIALIZATION_FAILED` or `VALIDATION_FAILED` |
| `dlq.detail` | Human-readable explanation |
| `dlq.source.topic` | Original topic |
| `dlq.source.partition` | Original partition |
| `dlq.source.offset` | Original offset |
| `dlq.consumer.group` | Group that rejected it |
| `dlq.failed_at` | UTC time, ISO 8601 |

A repeated batch can write the same record to the DLQ twice. Readers identify a rejection by
source partition and offset.

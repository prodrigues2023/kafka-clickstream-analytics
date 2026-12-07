# Data flow

```mermaid
graph LR
    gen["Load generator"] -->|"key = session_id"| topic[("clickstream.events<br/>12 partitions, RF 3")]
    gen -.->|"run manifest"| rec["Reconciliation"]

    topic --> w["Group: warehouse-writer<br/>batch insert"]
    topic --> l["Group: live-metrics<br/>per-second counters"]

    w --> ch[("ClickHouse<br/>raw events")]
    w -->|"invalid records"| dlq[("clickstream.events.dlq")]

    l --> ui["Console"]
    ch --> ui
    ch --> rec
    dlq --> rec
    ui -->|"rate and scenarios"| gen
    reg["Schema Registry"] -.-> gen
    reg -.-> w
    reg -.-> l
```

The two groups are independent. If `warehouse-writer` falls behind, `live-metrics` is unaffected,
and the reverse.

- **warehouse-writer** is the accurate path: every event stored, duplicates removed at query time.
- **live-metrics** is the fast path: approximate counters that may double-count after a restart.
  The console labels them as approximate.

## Writing a batch

```mermaid
sequenceDiagram
    participant K as Kafka
    participant W as warehouse-writer
    participant C as ClickHouse

    W->>K: poll
    K-->>W: records
    W->>W: validate, set invalid ones aside
    W->>K: produce invalid records to the DLQ topic
    W->>C: insert batch
    C-->>W: ok
    W->>K: commit offsets
    Note over W,C: A crash between the insert and the commit repeats the batch.<br/>Deduplication by event_id absorbs it.
```

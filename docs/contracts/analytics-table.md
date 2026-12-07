# Analytics table

What `warehouse-writer` writes and the console reads.

```sql
CREATE TABLE clickstream_events
(
    event_id        String,
    run_id          String,
    event_type      LowCardinality(String),
    session_id      String,
    visitor_id      String,
    sequence        Int64,
    occurred_at     DateTime64(3, 'UTC'),
    page            String,
    product_id      Nullable(String),
    quantity        Nullable(Int32),
    amount_cents    Nullable(Int64),
    order_id        Nullable(String),
    kafka_partition Int32,
    kafka_offset    Int64,
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(occurred_at)
ORDER BY (run_id, event_type, occurred_at, event_id)
TTL toDateTime(occurred_at) + INTERVAL 24 HOUR;
```

A duplicate has the same `run_id`, `event_type`, `occurred_at` and `event_id`, so it falls in the
same partition and sorting key and can be replaced.

Copies that arrive in the same insert block are usually collapsed at insert time. Copies in
different blocks stay until ClickHouse merges parts. So the raw row count says little about how many
duplicates were sent. **Exact numbers require `FINAL`:**

```sql
SELECT event_type, count() AS events, sum(amount_cents) AS amount_cents
FROM clickstream_events FINAL
WHERE run_id = {run_id:String}
GROUP BY event_type;
```

`ingested_at - occurred_at` is the end-to-end delay for events that were not generated late.

# Load generator

The generator is part of the system, not a test script. Without it there is no throughput to show
and no failure to reproduce.

## What it simulates

Visitors browsing a store. Each visitor session follows a funnel:

```
page_view -> product_view -> add_to_cart -> checkout_started -> order_placed
```

Most sessions stop early. Product popularity is skewed (a few products get most views).

## Controls

| Control | Meaning |
| --- | --- |
| Target rate | Events per second, changeable while running |
| Seed | Same seed and settings give the same events in the same order, per worker |
| Workers | Parallel producers inside one generator process |

Timestamps are taken from the clock, so they differ between runs. Everything else repeats.

## Scenarios

| Scenario | What happens | What it demonstrates |
| --- | --- | --- |
| Flash sale | Rate jumps 10x for a period | Lag builds and drains; effect of adding consumers |
| Bot | One session emits a large share of all events | A hot partition, which more consumers cannot fix |
| Duplicates | Some events are sent twice with the same `event_id` | Deduplication |
| Malformed | Some records are undecodable bytes, others decode but break a rule | Dead-letter topic |
| Late events | Some events carry an old timestamp | Aggregation by event time, not arrival time |

## Known answers

Each run has a `run_id`. The generator writes a **run manifest**: events acknowledged by Kafka per
type, total order value, duplicates sent and malformed records sent. A reconciliation compares the
manifest with what reached the analytics store and the dead-letter topic.

A send that times out may or may not have been written. The manifest counts those separately as
**unknown**, so the reconciliation has a stated range instead of a false exact figure.

## Not being the bottleneck

- Events are built in memory; nothing is read from a database while sending
- Sends are asynchronous and batched by the Kafka client
- The generator reports the **achieved** rate next to the requested rate

If achieved is below requested while brokers are idle, the generator is the limit, and the result
says nothing about Kafka.

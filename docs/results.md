# Load and failure results

Measured on 2026-12-07 by [scripts/load.py](../scripts/load.py) in
[this run](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/runs/47876295697).

## Read this first

- **Hardware:** GitHub-hosted runners, 4 vCPU, about 15.5 GiB RAM, one per experiment group. The CPU
  model differed between runners, so compare numbers within a table, not across tables.
- **Everything shares that machine:** 3 brokers, generator, writers, ClickHouse and console. The
  numbers say nothing about a cluster on separate servers. Replication crosses no real network.
- **Few repetitions.** Only the producer table repeats each case. Treat small differences as noise.
- Every reconciliation below ended in `PASS`.

## Sustained rate

Full pipeline, one writer, 60 s per step, first 10 s not counted for the rate. A rate **holds** when
at least 95% of it is acknowledged and 95% of events reach ClickHouse within 5 s.

| Requested/s | Acknowledged/s | Delay p95 | Holds |
| --- | --- | --- | --- |
| 5,000 | 5,004 | 1.4 s | yes |
| 10,000 | 10,094 | 1.1 s | yes |
| 20,000 | 20,192 | 0.6 s | yes |
| 40,000 | 38,626 | 0.7 s | yes |
| 80,000 | 64,106 | 23.3 s | no |
| **40,000 for 5 minutes** | **39,823** | **1.4 s** | **yes** |

The target of 50,000/s sustained was **not demonstrated**: 40,000/s is the highest rate that held,
and nothing between it and 80,000/s was tried. At 80,000/s one CPU sample showed the 4 cores nearly
all in use across generator, brokers and consumers, so no single component is named as the limit.

## Producer settings

Generator and brokers only, asked for more than they can send. Median of 3 runs of 15 s, after a
warm-up run.

| Setting | Acknowledged/s (range) | Bytes on disk per event, one replica |
| --- | --- | --- |
| `acks=all`, lz4, `linger.ms=20` (default) | 149,515 (142,353 to 154,785) | 98 |
| `acks=1` | 172,693 (168,115 to 178,894) | 96 |
| `acks=0` | 166,474 (162,996 to 175,277) | 96 |
| no compression | 121,097 (115,517 to 121,879) | 249 |
| zstd | 130,578 (129,385 to 138,400) | 62 |
| `linger.ms=0` | 55,641 (55,379 to 55,921) | 122 |
| `linger.ms=100` | 185,584 (183,022 to 187,174) | 88 |

- **Batching mattered most.** Waiting 20 ms instead of 0 gave 2.7 times the throughput.
- **`acks=all` with idempotence cost about 13%** against `acks=1`. A real network would likely make
  it cost more.
- **Compression paid for itself:** lz4 was faster than none and used 61% less disk. zstd used less
  disk still, for less throughput.

The defaults stay: lz4 and 20 ms. `linger.ms=100` sends more but delays each event longer, and that
delay was not measured here.

## More consumers

About 2 million events written first, then drained by 1 to 12 writers into an empty table.

| Writers | Time to store all | Events/s | With the bot: time | With the bot: events/s |
| --- | --- | --- | --- | --- |
| 1 | 49 s | 46,891 | 47 s | 46,845 |
| 2 | 35 s | 73,227 | | |
| 4 | 31 s | 86,830 | 38 s | 64,041 |
| 12 | 29 s | 109,343 | | |

- Adding writers helped, far less than in proportion: 12 writers gave 2.3 times one writer. They
  share 4 cores with ClickHouse.
- **Hot partition:** with the bot, one partition held 54% of the records (an even share is 8%).
  Four writers then gained 1.4 times, against 1.9 times with balanced keys.

## Failures

At 10,000 events/s.

| Failure | Observed |
| --- | --- |
| One broker stopped cleanly for 30 s | Acknowledgements paused for at most 1.0 s |
| One broker killed for 30 s | Paused for up to 6.5 s (8.5 s in an [earlier run](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/runs/47873305042)) |
| One of two writers killed, not restarted | Its 6 partitions stored nothing for up to **51.6 s** |
| One writer killed twice | Lag peaked at 771,868; 6,039 extra rows, removed by `FINAL` |
| New consumer group into an empty table | 636,509 records replayed in 19 s, identical funnel |

No send ended as unknown during the broker tests.

### Every broker away

Added after the measurements above, from [a CI run](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/runs/47908388882)
of [scripts/failures.sh](../scripts/failures.sh) at 2,000 events/s, with `message.timeout.ms=120000`.

| Failure | Observed |
| --- | --- |
| All 3 brokers stopped for 45 s | 183,772 events stored; none unknown or given up; 1,996/s afterwards |
| Schema Registry stopped when a run was requested | The run started after it returned |

An outage longer than the delivery timeout was not tested.

## What differs from a queue

- **A dead consumer is not noticed at once.** Kafka keeps its partitions assigned until the session
  timeout (45 s by default in this client) ends. In RabbitMQ a dropped connection returns unacknowledged
  messages to the queue right away. Shortening `session.timeout.ms` was not tested.
- **Lag is measured on committed offsets**, which this client commits every 5 s. Records already
  stored can therefore show as lag. Alert on its trend, or on end-to-end delay, not on it being zero.
- **Reading does not delete.** The replay above needed no copy of the data and no help from the
  producer, only a new group name.

## Still not measured

Partition count other than 12, writer batch size and age, `FINAL` query time at larger volumes, retention
limits on disk, runs longer than 5 minutes and separate machines.

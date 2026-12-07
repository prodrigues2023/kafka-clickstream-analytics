# Capacity model

The volumes below are **estimates made before building**, kept for comparison. The
[measurements](./results.md) replace the event size.

## Measured event size

On disk, per replica: 249 bytes without compression, **98 with lz4** (the default), 62 with zstd.
At 50,000/s with lz4 that is about 4.9 MB/s, or 53 GB per hour with 3 replicas, a fifth of the
estimate. The replay window at that rate is then about 11 minutes with the compose default and 44
minutes with the larger sizes. These two windows are calculated, not observed.

## Assumptions

- Average event: 500 bytes before compression. This is a deliberately high figure for Avro
  ([ADR-0007](./adr/0007-avro-and-schema-registry.md))
- Target: 50,000 events/s sustained, 100,000 events/s peak
- 12 partitions, replication factor 3

## Volume

| Rate | Per second | Per hour | Per hour on disk with 3 replicas |
| --- | --- | --- | --- |
| 50,000/s | 25 MB | 90 GB | 270 GB |
| 100,000/s | 50 MB | 180 GB | 540 GB |

Compression will reduce this. By how much is not assumed here; it is measured.

## What follows from it

- **Retention is capped by size, not only by time.** A laptop disk fills within minutes otherwise.
  Provisional: 1 GiB per partition or 24 hours, whichever comes first. `retention.bytes` is per
  partition, so this is about 36 GiB across 3 replicas of 12 partitions.
- **Segments must be smaller than the cap.** Kafka deletes only closed segments, and the default
  segment size is 1 GiB. Provisional: `segment.bytes` of 256 MiB. Actual disk use still runs
  somewhat above 36 GiB, so plan for about 50 GiB free.
- **The replay window is short at full load.** About 12 GiB of unique data at 25 MB/s is roughly
  8 minutes uncompressed. Replay demos run at lower rates or soon after the load.
- **The local default is a quarter of this.** The compose file uses 256 MiB per partition and
  64 MiB segments, about 9 GiB across replicas, with a replay window of about 2 minutes at 50,000/s.
  The figures above apply when the larger sizes are set ([topics](./contracts/topics.md)).
- **The analytics store needs its own expiry.** Raw rows expire after a provisional 24 hours.

## Partition count

12 is a starting point: it divides evenly by 2, 3, 4 and 6 consumers, and about 4,200 events/s per
partition at 50,000/s leaves headroom. It is not a measured optimum.

## Limits of a laptop

Three brokers on one machine share CPU, disk and network. The cluster shows replication and
failover behaviour correctly, but its throughput says nothing about three separate servers.

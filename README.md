# Kafka Clickstream Analytics

> Simulated e-commerce traffic through Apache Kafka at tens of thousands of events per second,
> with the behaviour under load and failure measured rather than claimed.

[![ci](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/workflows/ci.yml)
[![Phase](https://img.shields.io/badge/phase-4%20measured-blue)](./ROADMAP.md)
[![ADRs](https://img.shields.io/badge/ADRs-7-green)](./docs/adr)
[![License](https://img.shields.io/badge/license-MIT-lightgrey)](./LICENSE)

**Português:** [README.pt-BR.md](./README.pt-BR.md)

**Status:** implemented, checked by CI and measured on a small shared machine.
[Full results](./docs/results.md).

| Measured on a 4 vCPU GitHub runner running everything | |
| --- | --- |
| Highest rate that held, whole pipeline, 5 minutes | 39,823 events/s, p95 delay 1.4 s |
| Producer and brokers alone, default settings | 149,515 events/s |
| One broker killed | Writes paused up to 6.5 to 8.5 s, nothing lost |
| One writer killed | Its partitions waited up to 51.6 s, nothing lost or double counted |

![Console during a run](./docs/images/console-running.png)

## What it shows

- A load generator with adjustable rate and scenarios: flash sale, bot, duplicates, bad records
- A 3-broker Kafka cluster, 12 partitions, keyed by visitor session
- Two independent consumer groups on the same topic
- At-least-once delivery, deduplication and a dead-letter topic
- A console with throughput, consumer lag and the purchase funnel
- A reconciliation that checks what arrived against what was sent

**Target:** 50,000 events/s sustained, 100,000 peak. **Not demonstrated:** the highest rate tried that
held was 40,000/s, and the next step, 80,000/s, did not.

## Run it

Needs Docker with Compose. The memory limits of the containers add up to about 7.5 GB, so check what
else is running on the machine first.

```sh
docker compose up -d --build
```

Open http://localhost:8080, choose a rate and press **Start run**. After **Stop**, press
**Check this run** to reconcile it. `docker compose down -v` removes everything, data included.

With `make` installed: `make up`, `make e2e`, `make failures`, `make clean`.

![Console after reconciliation](./docs/images/console-reconciled.png)

## What has been checked

Results of [one CI run](https://github.com/prodrigues2023/kafka-clickstream-analytics/actions/runs/47908388882) on a GitHub-hosted runner, at low rates. They show correctness, not
capacity.

| Check | Result |
| --- | --- |
| Duplicates, bad records, late events and a bot | PASS: 59,986 events, 583 rejections |
| One of 3 brokers stopped for 20 s | Writes continued at 1,998/s of 2,000/s; PASS afterwards |
| ClickHouse stopped, then the writer killed | PASS: 104,382 events, 990 rejections |
| Rate changed in the console, from 1,000/s to 3,000/s | 999/s, then 2,925/s acknowledged; PASS |
| All 3 brokers stopped for 45 s | PASS: 183,772 events, none given up or unknown |
| Schema Registry stopped when a run was requested | The run started once it returned; PASS |

PASS means the stored events, the order total and the rejections equal what the generator recorded.

## Known limits

- With a broker down, the console takes about 5 s to answer, the timeout of its Kafka requests.
- The producer retries for 120 s. A longer Kafka outage loses events at the generator, which has no
  outbox; the manifest counts them. Such an outage was not tested.
- While Kafka is unreachable, stopping a run waits for the pending sends, up to 2 minutes.
- Kafka client errors are logged without throttling: the 45 s outage wrote 621 lines in the generator
  and 1,234 in the writer.
- Local use only: no TLS, no authentication, ports bound to `127.0.0.1`.
- On the author's Docker Desktop, shared with other workloads, the clock inside containers jumped by
  about 3 minutes. Pacing and the live chart use a monotonic clock; event times and the delay card
  still depend on the wall clock.

## Read in this order

| Document | Content |
| --- | --- |
| [Context](./docs/context.md) | Problem, scope and what is excluded |
| [Kafka for queue users](./docs/kafka-for-queue-users.md) | For RabbitMQ, SQS and ActiveMQ experience |
| [Data flow](./docs/diagrams/data-flow.md) | Components and the write path |
| [Load generator](./docs/load-generator.md) | Simulation, scenarios and known answers |
| [Capacity model](./docs/capacity-model.md) | Estimates and their consequences |
| [Results](./docs/results.md) | Load and failure measurements, with their limits |
| [Contracts](./docs/contracts) | Schema, topics, table, generator API, reconciliation |
| [Decisions](./docs/adr) | Why each choice was made |
| [Roadmap](./ROADMAP.md) | Four milestones |

## Author

Paulo Roberto Franco Rodrigues — Solutions Architect.
[LinkedIn](https://linkedin.com/in/paulo-roberto-franco-rodrigues)

## License

MIT — see [LICENSE](./LICENSE).

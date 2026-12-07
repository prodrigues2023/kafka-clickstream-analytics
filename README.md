# Kafka Clickstream Analytics

> Simulated e-commerce traffic through Apache Kafka at tens of thousands of events per second,
> with the behaviour under load and failure measured rather than claimed.

[![Phase](https://img.shields.io/badge/phase-2%20contracts-blue)](./ROADMAP.md)
[![ADRs](https://img.shields.io/badge/ADRs-7-green)](./docs/adr)
[![License](https://img.shields.io/badge/license-MIT-lightgrey)](./LICENSE)

**Português:** [README.pt-BR.md](./README.pt-BR.md)

**Status:** design and contracts. There is no code to run yet, and no performance number here is a
measurement.

## What it will show

- A load generator with adjustable rate and scenarios: flash sale, bot, duplicates, bad records
- A 3-broker Kafka cluster, 12 partitions, keyed by visitor session
- Two independent consumer groups on the same topic
- At-least-once delivery, deduplication and a dead-letter topic
- A console with throughput, consumer lag and the purchase funnel
- A reconciliation that checks what arrived against what was sent

**Target:** 50,000 events/s sustained, 100,000 peak on a laptop. To be measured.

## Read in this order

| Document | Content |
| --- | --- |
| [Context](./docs/context.md) | Problem, scope and what is excluded |
| [Kafka for queue users](./docs/kafka-for-queue-users.md) | For RabbitMQ, SQS and ActiveMQ experience |
| [Data flow](./docs/diagrams/data-flow.md) | Components and the write path |
| [Load generator](./docs/load-generator.md) | Simulation, scenarios and known answers |
| [Capacity model](./docs/capacity-model.md) | Estimates and their consequences |
| [Contracts](./docs/contracts) | Schema, topics, table, generator API, reconciliation |
| [Decisions](./docs/adr) | Why each choice was made |
| [Roadmap](./ROADMAP.md) | Four milestones |

## Author

Paulo Roberto Franco Rodrigues — Solutions Architect.
[LinkedIn](https://linkedin.com/in/paulo-roberto-franco-rodrigues)

## License

MIT — see [LICENSE](./LICENSE).

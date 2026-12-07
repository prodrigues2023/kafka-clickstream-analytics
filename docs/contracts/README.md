# Contracts

| Contract | Between |
| --- | --- |
| [Event schema](./event-schema.md) | Generator and both consumers |
| [Topics and client settings](./topics.md) | Everything that talks to Kafka |
| [Analytics table](./analytics-table.md) | `warehouse-writer` and the console |
| [Generator control API](./generator-api.md) | Console and generator |
| [Run manifest](./run-manifest.md) | Generator and reconciliation |

These are specifications written before the code. Milestone 3 implements and tests them; where
reality disagrees, the contract is corrected and the reason recorded.

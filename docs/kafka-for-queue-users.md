# Kafka for people who know queues

| You are used to | In Kafka | What it changes |
| --- | --- | --- |
| A queue | A **topic**, split into **partitions** | A partition is an append-only file, not a to-do list |
| Ack removes the message | The consumer **commits an offset** | The message stays until retention removes it; you can rewind |
| Competing consumers | A **consumer group** | In a classic group, each partition goes to one member, so extra members sit idle |
| Fanout exchange, SNS to SQS | A second consumer group | No copies are made; each group has its own offsets |
| FIFO queue or message group id | The message **key** | Order holds within one partition only |
| Per-message retry and DLQ | Not part of the consumer protocol | You design retry and dead-letter topics yourself |
| Prefetch | The consumer fetches batches at its own pace | A slow consumer builds up **lag** instead of back-pressuring the broker |
| Queue depth | **Consumer lag** per partition | The main health signal |

Two habits to unlearn:

1. **You cannot skip one bad message and leave it for later.** Committing an offset means
   "everything before this is done". A poison message must be moved to a dead-letter topic, then
   committed past.
2. **Adding partitions later is not free.** It changes which partition a key maps to, so ordering
   per key is broken across the change.

# Generator control API

One generator process with several parallel producer workers. The console calls this API. It has
no authentication and is for local use only.

| Method and path | Body | Result |
| --- | --- | --- |
| `GET /api/status` | | State, run id, target rate, achieved rate, active scenarios |
| `POST /api/runs` | `seed`, `rate`, `workers`, optional `durationSeconds` | `201` with `runId`; `409` if a run is active; `503` if the Schema Registry does not answer within 45 s |
| `PATCH /api/runs/current` | `rate` | `200`; `404` if no run |
| `POST /api/runs/current/scenarios` | `type`, `durationSeconds` | `202`; `400` for an unknown type |
| `POST /api/runs/current/stop` | | Stops sending, flushes, closes the manifest. While Kafka is unreachable, it waits up to the delivery timeout |
| `GET /api/runs/{runId}/manifest` | | The run manifest |

Limits: `rate` from 1 to 200000, `workers` from 1 to 32.

Scenario `type`: `flash_sale`, `bot`, `duplicates`, `malformed`, `late_events`
([what each does](../load-generator.md)).

The same seed, worker count and settings produce the same events per worker. Order **between**
workers, and timestamps, differ from run to run. Changing the rate or starting a scenario by hand
also changes the result, because it happens at a different point in the sequence.

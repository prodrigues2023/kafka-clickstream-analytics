# Run manifest and reconciliation

## Manifest

```json
{
  "runId": "7b0e6c3e-2f3a-4a55-9d0c-0f6f4c8a1e11",
  "seed": 42,
  "workers": 4,
  "status": "completed",
  "startedAt": "2026-12-07T12:00:00Z",
  "stoppedAt": "2026-12-07T12:05:00Z",
  "acknowledged": {
    "events": 1000,
    "byType": {
      "page_view": 600,
      "product_view": 250,
      "add_to_cart": 90,
      "checkout_started": 40,
      "order_placed": 20
    },
    "orderAmountCents": 184500
  },
  "unknown": { "events": 0, "orderEvents": 0, "orderAmountCents": 0, "malformed": 0 },
  "notWritten": 0,
  "duplicateCopiesSent": 5,
  "malformedSent": { "undecodable": 2, "invalid": 3 }
}
```

The numbers above are an illustration, not a result.

| Field | Meaning |
| --- | --- |
| `acknowledged` | Distinct valid events Kafka confirmed. Excludes extra copies and broken records |
| `unknown` | Sends with no definite answer; they may or may not be in the log |
| `notWritten` | Events the client gave up on and knows are not in the log. Not part of any check: it shows loss at the producer |
| `duplicateCopiesSent` | Extra copies, on top of `acknowledged` |
| `malformedSent` | Broken records Kafka confirmed |
| `status` | `running`, `completed`, `stopped` or `failed` |

## Reconciliation

| Check | Passes when |
| --- | --- |
| Events | Distinct rows for the run are between `acknowledged.events` and that plus `unknown.events` |
| Revenue | `order_placed` total is between `acknowledged.orderAmountCents` and that plus `unknown.orderAmountCents` |
| Rejections | Distinct DLQ source positions for the run are between the malformed total and that plus `unknown.malformed` |

| Verdict | Meaning |
| --- | --- |
| `PASS` | All checks pass |
| `FAIL` | A check fails after the writer has caught up |
| `PENDING` | The writer still has lag |
| `INCONCLUSIVE` | The manifest never closed (generator crash), or data has expired |

Reconciliation must run before the 24-hour table expiry.

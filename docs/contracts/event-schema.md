# Event schema

Schema file: [schemas/clickstream-event.avsc](./schemas/clickstream-event.avsc). Format decision:
[ADR-0007](../adr/0007-avro-and-schema-registry.md).

## Record on the wire

| Part | Content |
| --- | --- |
| Key | `session_id`, UTF-8 string |
| Value | Schema Registry wire format: byte `0`, 4-byte schema id, Avro binary |
| Header `run_id` | UTF-8 string, on **every** record, including deliberately broken ones |

The header lets a record that cannot be decoded still be attributed to its run.

## Fields required per event type

All types require `event_id`, `run_id`, `event_type`, `session_id`, `visitor_id`, `sequence`,
`occurred_at` and `page`.

| `event_type` | `product_id` | `quantity` | `amount_cents` | `order_id` |
| --- | --- | --- | --- | --- |
| `page_view` | null | null | null | null |
| `product_view` | required | null | null | null |
| `add_to_cart` | required | required, > 0 | required: value of the line | null |
| `checkout_started` | null | null | required: cart total | null |
| `order_placed` | null | null | required: order total | required |

Money is an integer number of cents in a single currency. There are no floating-point amounts.

## Validation

A consumer rejects a record when:

- the bytes cannot be decoded with the schema id they carry
- `event_type` is not one of the five above
- a required value is missing or empty, or a "null" column in the table has a value
- `quantity` is zero or negative, `amount_cents` is negative, or `sequence` is below 1
- `occurred_at` is more than 5 minutes in the future or more than 24 hours in the past

A late event inside the 24-hour limit is **valid** and is counted in the time window it belongs to.

`event_type` is a string, not an Avro enum, so that adding a type does not break older readers at
decode time. The price is that the list above is enforced by code, not by the schema.

## Ordering

Within one session, `sequence` increases by 1. Records of a session share a partition, so a
consumer sees them in send order. A gap or a step backwards is counted and reported, not rejected:
duplicates, rejected records and unacknowledged sends can all cause one.

## Changing the schema

Compatibility mode is `FULL_TRANSITIVE`: a new version must be readable by every older reader, and
every older record by the new reader.

| Change | Allowed |
| --- | --- |
| Add a field with a default | Yes |
| Remove a field that has a default | Yes |
| Add or remove a field without a default | No |
| Rename a field or change its type | No |

A change that is not allowed needs a new topic.

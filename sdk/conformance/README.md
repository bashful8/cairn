# SDK conformance

Every SDK must pass `cases.json` using an in-memory transport.

Behaviour: `track` stamps a UUIDv7 `event_id` and `occurred_at`; `flush` sends the queue in order in batches of
at most `batchSize` (≤ 500) events and 1 MB, adding `sent_at` to each event.

- `202`: the batch is done. Items listed in `rejected` are reported and never retried.
- `429`, `500`, `502`, `503`, `504` or a network error (`status: 0`): retry the same batch with the same
  `event_id`s, waiting `Retry-After` seconds or an exponential backoff, at most `maxRetries` times; then keep the
  events queued and stop.
- Any other status: drop the batch and report it.

A case gives `events` (how many to track), `padBytes` (extra payload size each), `batchSize`, `maxRetries` and the
scripted `responses` (once exhausted: 202). `expect` gives the size of every request sent, and the counts of events
`delivered`, `rejected`, `dropped` and `pending`.

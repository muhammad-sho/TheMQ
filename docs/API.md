# TheMQ API reference

Base URL: `http://host:port` (default port `3000`).

All routes except `GET /health/live` and `GET /health/ready` require:

```http
Authorization: Bearer <API_TOKEN>
```

When `API_TOKEN` is unset, TheMQ generates a random token on first start
and persists it in Redis. The value is never logged — fetch it with
`redis-cli GET <REDIS_KEY_PREFIX>:auth:api-token`, or pin `API_TOKEN`.
No token is committed anywhere; there is no default secret in the image
or Compose file.
`AUTH_DISABLED=true` disables auth (development only; refused when
`NODE_ENV=production`). A pinned `API_TOKEN` must be at least 16
characters.

Conventions used below: `$TOKEN` is the bearer token, `localhost:3000`
the server. `queue` and message `id` segments are URL-encoded.

Queue names must not contain `:` (the key-segment separator) or control
characters; message ids are otherwise unrestricted (up to 500 chars).

## Message format

A message is an id plus arbitrary JSON data. API responses describe
messages with these fields:

```json
{
  "id": "msg_kgTkgkO1DBXA",
  "queue": "orders",
  "data": { "message": "hello" },
  "state": "ready",
  "consumerId": "worker-1",
  "deliveryCount": 1,
  "availableAt": 1758840600000,
  "visibleAt": 1758840630000,
  "createdAt": 1758840600000,
  "updatedAt": 1758840600000
}
```

- `state` — `ready` (waiting), `delayed` (hidden until `availableAt`),
  `unacked` (leased to `consumerId`; `visibleAt` is the REST lease deadline,
  `0` for deadline-free subscribed holds).
- `deliveryCount` — how many times the message was delivered;
  `redelivered` (`true` when delivered before) appears on consume output.
- `consumerId` — current holder, `null` unless `unacked`.
- `executionId` — n8n execution id saved for this held lease, when saved.
- `holder` — on `GET /queues/{queue}/messages/{id}` only:
  `{"connected", "cancelExecution", "executionId"}` for the current lease
  holder.

## Errors

Failures return a stable body, never backend internals:

```json
{ "error": { "code": "NOT_FOUND", "message": "queue 'x' not found." } }
```

| Code                  | HTTP | Meaning                                                                            |
| --------------------- | ---- | ---------------------------------------------------------------------------------- |
| `VALIDATION_ERROR`    | 400  | Invalid input (schemas are strict; malformed JSON bodies map here too)             |
| `UNAUTHENTICATED`     | 401  | Missing or invalid Bearer token                                                    |
| `NOT_FOUND`           | 404  | Unknown queue, message, or route                                                   |
| `CONFLICT`            | 409  | Message is not in the required state (e.g. settling a message that isn't leased)   |
| `SERVICE_UNAVAILABLE` | 503  | Redis unreachable, queue full (`MAX_QUEUE_LENGTH`), or backend timeout (retryable) |
| `INTERNAL_ERROR`      | 500  | Unexpected failure                                                                 |
| `VALIDATION_ERROR`    | 429  | Rate limit exceeded; retry later (`details.retryable: true`)                       |

## Capabilities

`GET /capabilities` returns server version + machine-readable features,
so clients can detect support instead of probing errors:

```json
{
  "service": "themq",
  "version": "3.9.1",
  "capabilities": {
    "waitForQueues": true,
    "waitForQueuesMatch": true,
    "waitForQueuesMatchValueFrom": true,
    "waitForQueuesTimeout": true,
    "deadLetterQueue": true,
    "upsert": true,
    "publishIfProcessing": true,
    "messageTtl": true,
    "websocketSubscribe": true,
    "holderCancellation": true,
    "leaseFencing": true
  },
  "limits": {
    "maxMessageBytes": 1048576,
    "defaultPrefetch": 100,
    "maxConsumeCount": 100,
    "maxQueueLength": 0,
    "maxDeliveryAttempts": 0,
    "deadLetterQueue": null
  }
}
```

`GET /health/live` includes `version`. TheMQ is a single-instance
service per Redis prefix; see deployment docs.

## Queues

Declare (idempotent; returns `{queue, created}`):

```bash
curl -s -X PUT -H "Authorization: Bearer $TOKEN" localhost:3000/queues/orders
```

List all queues with `ready` / `delayed` / `unacked` depths (up to 1000
queues, sorted by name):

```bash
curl -s -H "Authorization: Bearer $TOKEN" localhost:3000/queues
```

Inspect one queue — depths, per-consumer leases (up to 1000 consumers),
lifetime counters (`published`, `delivered`, `acked`, `requeued`,
`deleted`, `updated`, `deadLettered`):

```bash
curl -s -H "Authorization: Bearer $TOKEN" localhost:3000/queues/orders
```

Delete a queue and every message in it (`204`). In-flight acks for its
leases afterwards `404`; persistent subscribers are disconnected:

```bash
curl -s -X DELETE -H "Authorization: Bearer $TOKEN" localhost:3000/queues/orders
```

Publishing to a missing queue declares it automatically.

## Publish

```bash
curl -s -X POST localhost:3000/queues/orders/messages \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"id":"order-42","data":{"message":"hello"},"ttlMs":60000}'
```

Body: `id` (**required** — the message key, never generated), `data`
(required, arbitrary JSON), `ttlMs` (optional delay in ms before the
message becomes available; `0` = immediately), `upsert` (optional boolean,
default `false`), `ifProcessing` (optional `"error"`, `"skip"`, `"requeue"`,
or `"cancel_requeue"`, default `"error"`), and `exceptExecutionId`
(optional execution that must never be asked to cancel; only used with
`"cancel_requeue"`).

Two independent rules decide what happens when the id already exists
(`ifProcessing` replaces the pre-3.9.0 `onConflict` field, which is no
longer accepted):

- **Waiting messages** (`ready`/`delayed`, not yet picked) are governed
  by `upsert` alone. Without it → `409 CONFLICT`. With `"upsert": true`
  → `200 OK` with `upserted: true`: updated in place with the new data
  and TTL, as if freshly published (deliveries reset; the original
  creation time is kept). A message that stays `ready` keeps its FIFO
  position; one that moves between `ready` and `delayed` is re-placed
  by its new availability. Still only one copy ever exists.
  `ifProcessing` never skips or replaces a waiting message.

- **Processing messages** (`unacked`/leased, currently picked) are
  governed by `ifProcessing` alone; `upsert` has no effect on them:
  - `"error"` (default) → `409 CONFLICT` with the lease untouched.
  - `"skip"` → `200 OK` with `skipped: true` and the message's current
    `state`, `availableAt`, `createdAt`, and `deliveryCount`. Nothing
    changes: no counters move and the lease stays intact (its holder
    can still ack).
  - `"requeue"` → the lease is settled (acked) and the new data/delay
    is queued again at a fresh delivery count (`deliveryCount: 0`).
  - `"cancel_requeue"` → like `"requeue"`, but the delivery count is
    preserved and the holder is asked to cancel. The response adds
    `ifProcessingApplied`, `holderConsumerId`, `holderExecutionId`
    (the saved execution id, or `null`), and `cancelSignaled` (`true`
    when a connected holder that declared `cancelExecution` was sent
    a cancel frame; the caller stops the workflow via
    `holderExecutionId` otherwise). Because the count is preserved, a
    message already at `MAX_DELIVERY_ATTEMPTS` dead-letters with the
    new data instead of requeueing (`deadLettered: true` plus
    `deadLetterQueue`/`deadLetteredId`; the holder is still reported
    for cancellation). Plain `"requeue"` resets the count to `0`, so
    it never dead-letters.

- New id → `201 Created`: `{id, queue, state, availableAt, createdAt,
upserted: false, skipped: false, deliveryCount: 0}` — for every
  `ifProcessing` value.
- Payloads over `MAX_MESSAGE_BYTES` → `413`.
- When `MAX_QUEUE_LENGTH` is set, a new id published into a full queue
  → `503 SERVICE_UNAVAILABLE` (retryable); upserting an existing id is
  still allowed.

## Inspect a message

```bash
curl -s -H "Authorization: Bearer $TOKEN" localhost:3000/queues/orders/messages/msg_123
```

Returns the full message format above. Missing messages → `404`.

## Consume (HTTP, one-shot)

```bash
curl -s -X POST localhost:3000/queues/orders/consume \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"consumerId":"worker-1","count":10,"visibilityTimeoutMs":30000,"prefetch":100}' | jq .
```

Response: `{consumerId, messages: [{id, queue, data, deliveryCount,
redelivered, dependencyTimedOut, visibleAt}]}`. Consuming an unknown queue → `404` (declare or
publish first).

- `consumerId` (optional, generated when empty) — identifies the consumer
  for prefetch accounting and cancellation.
- `count` (default 1, capped by `MAX_CONSUME_COUNT`) — bounds this call.
- `visibilityTimeoutMs` (default `DEFAULT_VISIBILITY_TIMEOUT_MS`) — the
  per-message lease; ack within it or the message is redelivered.
- `prefetch` (default `DEFAULT_PREFETCH`, stored per consumer on first
  explicit use — omitting it later keeps the stored value) — caps the
  consumer's outstanding leases; a consumer at its cap receives zero
  messages until it settles some.
- `waitForQueues` (optional array, max 20) — hold a message while any
  listed dependency is still pending **for that message**. The
  dependency check runs inside the atomic consume script, so a gated
  message is never leased; it is delivered once its own dependencies
  release and it is ready. Gating is per message: a gated message waits
  in place (waiting messages keep their relative order) while later
  messages whose dependencies are clear are delivered — a gated head
  never starves the queue behind it. The check runs only when a message
  is about to be delivered (never at publish or activation time): a
  dependency queue that is empty or not yet declared releases
  immediately, and a delayed source is first evaluated once due. The
  consumer's own queue is ignored/rejected.
  Each entry is either a **string queue name** (hold while `Q` contains a
  message with the same id) or an **object**:
  ```json
  { "queue": "Q", "match": { "key": "K", "value": "V" } }
  ```
  `match` is optional; omitted (or `{queue:"Q"}`) → same-id. `match.key`
  is an arbitrary JSON key inside `Q.data`, not message id; supports a
  top-level key or JSON path (`a.b`, `a[0].c`, `["a.b"]`). `match.value`
  may be any JSON value (string, number, boolean, `null`, object, array);
  no value is hardcoded. `match.valueFrom` (optional, mutually exclusive
  with `match.value`) derives the value dynamically from the source
  message, e.g. `"id"` or `"data.<key>"` (JSON path). `key` and `value`
  are independent. `match` applies only to `Q`, not to whether the
  source message is emitted; source id/data are unchanged.
  A source is held while **any** pending `Q` message satisfies the match
  (ready, delayed, or unacked); released when no matching `Q` message
  remains. A merely delivered message is still pending; only
  **ack/delete** (processed) releases; a requeued/redelivered `Q`
  message keeps holding. `Q.id` need not match source id when `match`
  is used. The many-to-one form — many `Q` messages pointing back at one
  source — is `match: {"key": "<K>", "valueFrom": "id"}` with each `Q`
  message carrying the source id at `data.<K>`; the source then waits
  for all of them. `waitForQueuesTimeoutMs` and self-queue rejection
  behave as before.
- `waitForQueuesTimeoutMs` (optional; 0/omitted = wait forever) — release
  a gated message after this many ms even if a dependency still holds
  it. The message is then delivered with `dependencyTimedOut: true`.
  Breaks accidental cyclic/absent dependencies. (`DEFAULT_WAIT_FOR_QUEUES_TIMEOUT_MS`
  sets the server default.)
- Competing consumers each get different messages; delivery is FIFO
  (gated messages aside — see `waitForQueues` above).

Due delayed messages are promoted and expired leases reclaimed inline, so
a consume call never depends on background timing.

## Subscribe (WebSocket, persistent)

`GET /queues/{queue}/subscribe` as a WebSocket, with the usual
`Authorization: Bearer <token>` header. The broker pushes a `message`
frame the moment a message becomes available — no polling.

```text
Client →  { "action": "hello", "consumerId": "worker-1", "prefetch": 10 }
Server →  { "type": "ready", "queue": "orders", "consumerId": "worker-1",
            "prefetch": 10 }
Server →  { "type": "message", "queue": "orders", "id": "msg_123",
            "consumerId": "worker-1", "data": {...},
            "deliveryCount": 1, "redelivered": false, "visibleAt": 0 }
Client →  { "action": "ack", "id": "msg_123" }
Server →  { "type": "acked", "id": "msg_123", "deliveries": 1 }
```

Deliveries are held RabbitMQ-style: **no visibility deadline**, so a
message stays leased however long processing takes — it returns to the
queue only when requeued (optionally on new terms), or when the
connection drops. `visibleAt` is therefore `0` on subscribed messages.

Hello fields: `consumerId` (optional, generated when omitted),
`prefetch` (1–1000, default `DEFAULT_PREFETCH`), and
`waitForQueues` (optional array of up to 20 entries; same shape as HTTP
consume: plain names for same-id, or `{queue, match?}` with `match.key`

- `match.value` / `match.valueFrom` for dynamic JSON matching inside
  `Q.data`. Broker withholds while any dependency is pending; pushed, no
  polling, no lease held while waiting), plus `waitForQueuesTimeoutMs`.
  Set `cancelExecution: true` when the client can stop the workflow that
  is processing a message; only such consumers receive the
  `cancelExecution` control frame described below.
  Listing the consumer's own queue is a protocol error. The first frame
  must be `hello` (10 s grace, then the socket closes with code `4400`).
  Inbound frames are capped (`MAX_MESSAGE_BYTES` payload + a per-socket
  rate limit; excess closes with `1008`); output is sent in order.

Client actions:

| Action frame                                                                              | Reply                                                                                                                        |
| ----------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `{ "action": "ack", "id" }`                                                               | `{ "type": "acked", "id", "deliveries" }`                                                                                    |
| `{ "action": "requeue", "id", "data"?, "ttlMs"?, "cancelHolder"?, "exceptExecutionId"? }` | `{ "type": "requeued", "id", "queue", "requeued", "deadLettered", "state", "availableAt", "deliveries", "cancelSignaled"? }` |
| `{ "action": "cancel" }`                                                                  | `{ "type": "cancelled", "requeued" }`, then close `1000`                                                                     |

Acknowledging/requeueing a held message over HTTP or WebSocket with
`{"cancelHolder": true}` also asks the consumer holding the lease to stop
the workflow processing it. Capable consumers receive:

```text
Server →  { "type": "cancel", "id": "msg_123", "deliveryCount": 1,
            "exceptExecutionId": "..."? }
```

`deliveryCount` identifies which delivery (and execution) to stop.
`exceptExecutionId`, when set, names an execution that must **not** be
cancelled (the settling caller); consumers must skip it.

The signal is best-effort and sent only to a consumer that declared
`cancelExecution: true` in `hello`. The settling call reports
`cancelSignaled: true|false`; it means "the request was delivered", not
"the execution is confirmed stopped". Consumers that cannot cancel simply
receive no frame, and `cancelSignaled` is `false`.

Violations and settle failures arrive as
`{ "type": "error", "code", "message", "id"? }` and never close the socket.
Settling a message that is not leased reports `CONFLICT`, exactly like
the HTTP endpoints. Requeue frames are strict: only `action`, `id`,
`data`, `ttlMs`, `cancelHolder`, and `exceptExecutionId` are accepted;
unknown fields report `PROTOCOL_ERROR`. `id` is validated like a message id.

Lifecycle:

- Closing the socket requeues the consumer's pending messages, so
  unacknowledged work is redelivered — the same guarantee a dropped
  consumer connection gives.
- A server restart requeues every leased message before serving
  traffic, so deadline-free holds survive restarts with redelivery
  (marking them `redelivered` with a bumped `deliveryCount`).
- Deleting the queue closes subscribers with code `4410`.
- Subscribing to an unknown queue sends `NOT_FOUND` and closes with
  `4404` (declare or publish first).
- The server heartbeats idle sockets (ping every 30 s) and drops dead
  ones; clients should reconnect and resume.

Flow control is server-side: the broker leases at most `prefetch`
messages per consumer through the same atomic path as HTTP consume.

### Save execution id

```bash
curl -s -X POST localhost:3000/queues/orders/messages/msg_123/execution \
  -H "Authorization: Bearer $TOKEN" -H "content-type: application/json" \
  -d '{"executionId":"123"}'
```

Only a `unacked` message accepts this. It stores `executionId` on the held
lease (`holder.executionId`), cleared on requeue/redelivery. The n8n trigger
calls it automatically once it knows its execution id.

## Acknowledge / requeue

```bash
curl -s -X POST localhost:3000/queues/orders/messages/msg_123/ack \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{}'

curl -s -X POST localhost:3000/queues/orders/messages/msg_123/requeue \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"data":{"attempt":2},"ttlMs":60000}'
```

- Ack removes the message permanently (`{id, queue, acked: true,
deliveries}`). Queue + id identify the message; no owner needed.
- Requeue is for leased messages (picked up but unacked): plain `{}` returns
  it to the ready tail with its original details; `data` replaces the payload
  and `ttlMs` delays redelivery (`{id, queue, requeued: true, deadLettered,
state, availableAt, deliveries}`). The next delivery keeps the same id with
  an incremented `deliveryCount` and `redelivered: true`.
- Both bodies accept optional lease fencing: `"consumerId"` and
  `"deliveryCount"` matching the current lease. A mismatch is a `409`
  stale-lease conflict (the message was redelivered in the meantime).
- Both bodies accept `{"cancelHolder": true}`. After settling, the broker
  asks the _previous_ lease holder to cancel its workflow (see the
  WebSocket control frame above) and returns `cancelSignaled` in the
  response. `"exceptExecutionId"` (optional) is forwarded to the holder
  and must never be cancelled.
- `GET /queues/{queue}/messages/{id}` includes a `holder` object:
  `{"connected": boolean, "cancelExecution": boolean, "executionId": string|null}`.
  A Delete client can use it to refuse a cancel request before dropping
  the lease or find the execution holding the message.
- Only leased (`unacked`) messages can be settled — otherwise `409`.
  Waiting messages (never picked up) are edited with upsert instead.
- **Settle ownership.** Queue + id identify the message; **no consumer
  ownership is checked** for ack/requeue. Any holder of the API token
  can settle any leased message. This is intentional (n8n's
  `laterMessageNode` settles over a different identity) but means a
  shared token grants full settlement rights; see `MAX_DELIVERY_ATTEMPTS`.
- **Ordering.** Delivery is FIFO. A message that stays `ready`
  (including a zero-TTL update or a ready in-place upsert) keeps its
  position. A message that becomes available again — promoted from
  `delayed`, requeued, reclaimed after a lease timeout, restored on
  disconnect, or moved between ready and delayed — is placed at the
  **tail** for redelivery. A dependency-gated head retains its head
  position. No attempt is made to restore an expired lease to its old
  slot.

## Delete a queued message

```bash
curl -s -X DELETE -H "Authorization: Bearer $TOKEN" \
  localhost:3000/queues/orders/messages/msg_123
```

Removes the message if it is still waiting (`204`) so it is never
delivered. Missing messages → `404`; leased messages → `409` (ack or
requeue first).

## Change/reset a message TTL

```bash
curl -s -X PUT localhost:3000/queues/orders/messages/msg_123/ttl \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"ttl":60000}'
```

Sets availability to now + `ttl` ms and moves the message between ready
and delayed accordingly (`{id, queue, state, availableAt}`). `0` makes it
available immediately; a ready message whose TTL stays zero keeps its
FIFO position. When the TTL passes, the message is delivered to
consumers normally — nothing else happens. Missing messages → `404`;
leased messages → `409`.

## Poison messages / dead-letter queue

Optional (off by default). Set `MAX_DELIVERY_ATTEMPTS` (e.g. `5`) and
`DEAD_LETTER_QUEUE` (e.g. `dead`). When a message's `deliveryCount`
reaches the cap and it would be returned (visibility expiry, `requeue`,
consumer cancellation, or orphan recovery), it is moved instead to
`DEAD_LETTER_QUEUE` as `<sourceQueue>:<id>`, preserving payload,
`deliveryCount`, `createdAt`, and any saved `executionId`. The source
queue's `deadLettered` counter increments; the copy starts ready.
Messages already in the dead-letter queue are never re-dead-lettered.
Acking removes a message; ordinary requeue preserves `deliveryCount`
(only publishing a new message resets it). A `requeue` onto a capped
message reports `requeued: false, deadLettered: true` (`requeued` frame
`deadLettered: true`). Inspect or consume the dead-letter queue like any
other queue.

## Cancel a consumer

```bash
curl -s -X POST -H "Authorization: Bearer $TOKEN" \
  localhost:3000/queues/orders/consumers/worker-1/cancel
```

Requeues all of that consumer's leased messages (`{queue, consumerId,
cancelled: true, requeued}`); idempotent.

## Health

Unauthenticated, for orchestrator probes:

- `GET /health/live` — the process is running. Never touches Redis.
- `GET /health/ready` — Redis is reachable. `503 SERVICE_UNAVAILABLE`
  with generic per-check status when not ready; backend details stay in
  server logs.

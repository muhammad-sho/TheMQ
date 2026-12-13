# n8n-nodes-themq

[![npm version](https://img.shields.io/npm/v/n8n-nodes-themq.svg)](https://www.npmjs.com/package/n8n-nodes-themq)
[![license](https://img.shields.io/badge/license-ISC-blue.svg)](LICENSE)

Native n8n community nodes for [TheMQ](https://github.com/muhammad-sho/TheMQ) —
a lightweight, Redis-backed message broker built around queues and consumers.

- **TheMQ Trigger** starts one workflow execution per message over a persistent
  consumer connection.
- **TheMQ** publishes messages and settles delivered ones.

## Requirements

- n8n with community nodes available.
- TheMQ **3.0.0 or newer**, reachable from n8n. The **Wait for Queues**
  option requires TheMQ **3.4.0 or newer** (feature-checked via
  `GET /capabilities` on TheMQ **3.5.0+**; older servers fall back to a
  protocol-error check). Delete's **Cancel Workflow** options require TheMQ
  **3.7.0 or newer**. A TheMQ API token.

## Install

### From the n8n UI

1. Open **Settings → Community Nodes**.
2. Select **Install**.
3. Enter `n8n-nodes-themq` and confirm.
4. Restart n8n if your installation requires it.

### From npm

```bash
cd ~/.n8n
npm install n8n-nodes-themq
# restart n8n
```

### Add the credential

Create a **TheMQ API** credential:

| Field         | Value                                                                                                                                         |
| ------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| **Base URL**  | `http://localhost:3000` (or your configured `API_PORT`) when n8n runs on the host; `http://themq:3000` when n8n shares TheMQ's Docker network |
| **API Token** | The `API_TOKEN` configured on TheMQ                                                                                                           |

If `API_TOKEN` is unset, TheMQ generates one on first start and persists it in
Redis. Fetch it with `redis-cli GET <REDIS_KEY_PREFIX>:auth:api-token` (the
default prefix is `themq`).

## Quick start

1. Add a **TheMQ Trigger** and select the credential.
2. Enter the queue to listen to.
3. Under **Options**, set **Acknowledge** to **Execution Finishes Successfully**
   for retry-on-failure, or choose another mode below.
4. Add your processing nodes.
5. To control acknowledgement manually, choose **Specified Later in Workflow**
   and add **TheMQ → Acknowledge** where the work is done.

```text
TheMQ Trigger (Specified Later in Workflow)
      ↓
   Process
      ↓
TheMQ → Acknowledge
```

The default mode is **Immediately** (acknowledged on arrival). For most
workflows that need retries, use **Execution Finishes Successfully**.

## TheMQ Trigger

The trigger listens to a queue **over a persistent consumer connection** —
every message starts an execution immediately. There is no polling interval;
deactivating the workflow closes the connection and pending messages are
requeued for redelivery.

| Setting                       | What it does                                                                 |
| ----------------------------- | ---------------------------------------------------------------------------- |
| **Queue**                     | The queue to listen to. Declared automatically if it does not exist.         |
| **Acknowledge**               | When messages are acknowledged (see the modes below).                        |
| **Max Concurrent Executions** | How many messages this trigger holds at once (default `1`).                  |
| **Wait for Queues**           | Queues that must release this message first (same ID, or matching data key). |

### Acknowledge modes

Every delivered message is leased, not given away: it must be acknowledged,
or it comes back. There is **no deadline** — like a RabbitMQ manual-ack
consumer, the broker holds the message however long the workflow takes. When
the acknowledgement happens depends on this mode:

| Mode                                | Acknowledged when                                  | If the execution fails                                                                                                                                     |
| ----------------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Immediately**                     | As soon as the message arrives                     | The message is already acknowledged, so the failure cannot return it.                                                                                      |
| **Execution Finishes**              | The execution ends, whether it succeeded or failed | Already acknowledged; the failure cannot return it.                                                                                                        |
| **Execution Finishes Successfully** | The execution succeeds                             | The message returns to the queue and is delivered again.                                                                                                   |
| **Specified Later in Workflow**     | A **TheMQ → Acknowledge** node runs                | If the run ends without an ack/requeue: success acknowledges, failure returns it. A failure _after_ the Ack/Requeue node runs cannot undo that settlement. |

**Immediately** has no concurrency limit (RabbitMQ auto-ack), so **Max
Concurrent Executions** is hidden in that mode.

Whichever mode you pick, a dropped connection returns its pending messages
immediately for redelivery. If the connection drops while the workflow is
active (TheMQ restart, deploy, network blip), the trigger reconnects on its
own with backoff instead of failing — only misconfiguration (bad credentials,
deleted queue, protocol errors) deactivates it with an error.

Delivery is at-least-once: keep your workflow idempotent if duplicates would
hurt.

> **Manual test runs consume real messages.** “Execute step” in the editor
> leases the oldest message from the same queue and settles it like a
> production run. Use a dedicated test queue for manual testing. Likewise,
> any client holding the API token can ack/requeue/delete any message by
> queue + ID — there is no per-consumer ownership on those endpoints; the
> optional `consumerId`/`deliveryCount` fencing fields only reject settles
> whose lease incarnation no longer matches.

### Max Concurrent Executions

At most this many messages being processed at the same time (default `1`).
The broker leases no more than this many unacknowledged messages to the
trigger, so further messages wait in the queue until one is acknowledged. Raise
the limit when your workflow can safely run in parallel.

### Wait for Queues

Use this when a message on this queue must wait for work in other
queues before it is processed — each message is gated individually, by
its own dependencies.

Add the **Wait for Queues** setting on the trigger node itself (not in
Options) — its queues, match key/mode/value, and timeout fields all
appear together in that one group. Set **Queues** to one or more
comma-separated queue names. The TheMQ broker checks those queues
before it hands the message to the trigger:

- With no **Match Key**, a queue holds the message while it has a
  pending copy with the **same message ID**. Missing or acknowledged
  there → delivered immediately.
- Waiting, **delayed**, or **leased** dependencies keep holding; only
  **ack/delete** (processed) releases. A merely delivered (leased) or
  requeued dependency message still holds.
- The check runs inside the broker's atomic consume step, so there is
  no client polling and no busy waiting. While it waits, the message is
  **not leased**: it occupies no **Max Concurrent Executions** slot and
  cannot expire.
- Gating is per message: a gated message waits in place (waiting
  messages keep their relative order) while later messages whose
  dependencies are clear are delivered. A gated head never starves the
  queue behind it.
- The gate is evaluated only when a message is about to be delivered —
  never at publish or workflow-activation time. If a listed queue is
  empty or does not exist (yet), nothing is pending there and the
  message is delivered right away; a delayed message is first evaluated
  once it becomes due.

Do not list the trigger's own queue, and do not make two triggers wait
on each other — that deadlocks both (unless a timeout is set).

**Matching.** With **Match Key** set, a queue holds the message while
any pending message there has that key/path in its `data` equal to the
matched value. The most common form needs no other field:

- **Match Key** — key/path inside the dependency message's `data`
  (e.g. `parentId`, without a `data.` prefix), not its message id.
- **Match Mode** (default **Equals This Message's ID**) — the matched
  value is this message's own ID: publish each dependency message with
  `data.<Match Key>` set to the source message's ID, and the source
  waits until all of them are acknowledged.
- **Equals Match Value** — compare against the literal **Match Value**
  (any JSON) instead.
- **Derived From This Message** — derive the value from this message
  via **Match Value From** (e.g. `id` or `data.<key>`).
- **Wait Timeout (Ms)** — release a stuck gate after this many
  milliseconds; `0` uses the server default (itself wait-forever unless
  configured).

With a match key, the node sends `waitForQueues` object entries
`{queue, match:{key, value}}` / `{queue, match:{key, valueFrom}}`;
otherwise comma-separated queue names. Source id/data unchanged.
Self-queue rejection, `laterMessageNode`, message id, `ifProcessing`,
and `dependencyTimedOut` output are preserved.

This option requires a TheMQ server with dependency-gate support
(**3.4.0+**; match modes need `waitForQueuesMatch` support).

**Same ID:**

```text
Queue "primary"    message order-42  → waits for "fallback"
Queue "fallback"   message order-42  → processes it, then acknowledges
Queue "primary"    order-42 is released once "fallback" has no order-42
```

**Many dependency messages → one source** (Wait for Queues: `steps`,
Match Key: `parentId`):

```text
Queue "steps"      step-1  {parentId: "order-42"}  → processes, acks
Queue "steps"      step-2  {parentId: "order-42"}  → processes, acks
Queue "primary"    order-42 is released once no pending "steps" message
                   has parentId "order-42" (and order-42 itself is ready)
```

### Output item

```json
{
  "queue": "orders",
  "messageId": "order-42",
  "consumerId": "cons_abc",
  "data": { "message": "hello" },
  "deliveryCount": 1,
  "redelivered": false,
  "dependencyTimedOut": false,
  "workflowId": "workflow-id",
  "triggerNode": "TheMQ Trigger",
  "executionId": "execution-id"
}
```

- `queue` and `messageId` identify the message.
- `consumerId` is this trigger's consumer.
- `data` is the published payload.
- `deliveryCount` counts deliveries; `redelivered` is `true` on retries.
- `dependencyTimedOut` marks a `waitForQueues` timeout release.
- `workflowId`, `triggerNode`, and `executionId` identify the holding run.

### Handling failures

A message that keeps failing will keep coming back. To stop the loop, check
`deliveryCount` with an IF node and route poison messages to a
**TheMQ → Acknowledge** node — acknowledging removes them for good. The
**Delete Message** operation is for messages still waiting in the queue, not
for ones already delivered.

### Troubleshooting

#### "Timed out waiting for a TheMQ hello reply" on activation

The trigger opened the connection but the server never answered. Check, in
order:

1. TheMQ is reachable from n8n and is version **3.0.0+**. Try
   `docker compose pull && docker compose up -d`, then
   `curl http://<host>:3000/health/ready`.
2. Redis is healthy (`/health/ready` returns `200`, not `503`).
3. TheMQ logs around activation (`docker compose logs themq`):
   `Consumer connected` means the hello succeeded; `subscribe-failed` /
   `frame-failed` entries explain the refusal.

#### TheMQ is not reachable

The Base URL in your credential is wrong, or TheMQ is down. Verify with
`curl http://<host>:3000/health/live` from the n8n host.

#### UNAUTHENTICATED

The API Token in your credential is wrong or stale. Fetch the current one from
Redis or pin `API_TOKEN`.

## TheMQ node

Four operations for publishing and settling messages:

| Operation          | What it does                                                     |
| ------------------ | ---------------------------------------------------------------- |
| **Publish**        | Creates a message; Message ID is required and is the upsert key. |
| **Acknowledge**    | Marks a trigger-delivered message as processed.                  |
| **Requeue**        | Ensures a message is queued, whatever state it is in.            |
| **Delete Message** | Removes a waiting message before delivery.                       |

**Publish** also needs **Message Data**; **Delay (Ms)** hides the message
until it is due. Unlike the settle operations, Publish does **not** safely
inherit Queue/Message ID/Message Data from a trigger item (its defaults
would reuse the consumed message’s ID with placeholder data) — set them
explicitly. **Acknowledge**, **Requeue**, and **Delete Message** default
Queue and Message ID to the trigger item, so a connected workflow needs no
extra wiring.

**Publish options**

- **Upsert** — update a _waiting_ message (ready or delayed, not yet picked)
  in place with the new data and delay instead of failing with a conflict.
  This is the only rule for waiting messages: without Upsert they conflict,
  even if **If Processing** is set.
- **If Processing** — what to do only when the existing message is currently
  being processed (leased). It never skips or replaces a waiting message:
  - **Error** (default) — fail with a conflict error; nothing changes.
  - **Skip** — do nothing; return the current state with `skipped: true`
    and leave the lease intact.
  - **Requeue** — acknowledge the processing message and queue the new data
    and delay again with a fresh delivery count.
  - **Cancel Workflow and Requeue** — acknowledge the processing message,
    cancel the workflow holding it (never the workflow running this Publish
    node), and queue the new data and delay again with the **same** delivery
    count (at the server's delivery cap the new data dead-letters instead —
    `deadLettered: true` in the output — and the holder is still cancelled).
    Needs an **n8n API** credential on this Publish node (same
    credential as Delete cancellation); it is checked before anything is
    published. Output adds `ifProcessingApplied`, `holderConsumerId`,
    `holderExecutionId`, `executionCancelled`, and
    `currentWorkflowCancelled: false`.

Non-default **If Processing** values need a TheMQ server with
`publishIfProcessing` support (**3.9.0+**); older servers reject the field.

**Requeue details**

Leased messages (picked up but unacked) are requeued. Messages still waiting
are left in place unless **Options** carry replacement **Message Data** or a
**Delay**. Missing messages are published and need Message Data (or a trigger
item carrying the payload). A Delay of `0` releases a waiting delayed message
immediately. Empty options requeue with the original details.

**Delete Message** removes waiting messages. When the message is already leased
(processing), **If the Message Is Processing** decides what happens:

- **Skip** — leave it untouched and return `skipped: true`.
- **Cancel Workflow and Acknowledge** — acknowledge the message; cancels the
  workflow holding the message, **not** the workflow running this Delete node;
  the message is not requeued.
- **Cancel Workflow and Requeue** — return the message to the queue; cancels
  the workflow holding the message, **not** the workflow running this Delete
  node.

**If the Message Does Not Exist** defaults to **Skip**, returning
`{"skipped": true, "state": "not_exist"}` instead of failing with a 404. Choose
**Error** to keep the old NOT_FOUND behavior.

**How cancellation reaches the other workflow.** The **settling node does
everything** (Delete cancel options, and Publish **Cancel Workflow and
Requeue**). The trigger is a normal n8n node too:

- n8n calls its `execute` inside the holding execution. There, `$execution.id`
  / `this.getExecutionId()` is the **real execution id**.
- The trigger passes `executionId` through in its output and saves it back to
  TheMQ on the held message (`POST /queues/{q}/messages/{id}/execution`).
- Delete reads `holder.executionId`; Publish reads it from the publish
  response (`holderExecutionId`). **No n8n execution scan is needed** when an
  id was saved. The trigger owns saving it; both operations fall back to
  scanning n8n for `messageId` (matched by holder consumer id) only if
  nothing was saved.

1. On **this node** (Delete, or Publish with Cancel Workflow and Requeue),
   add an **n8n API** credential (API key + Base URL ending in `/api/v1`;
   `execution:stop`, plus `execution:read` only if using the scan fallback).
   No n8n API credential is needed on the trigger.
2. The node settles the message **without cancelling itself**.
3. The node calls `POST /api/v1/executions/{holderExecutionId}/stop`.

Outputs `holderExecutionId`, `executionCancelled`, `currentWorkflowCancelled:
false`. `executionCancelled` means n8n accepted stop, not a guaranteed
rollback. For Delete, no holding execution → refuse before settling. For
Publish, the server reports exactly which lease was settled, so the node
stops that holder (or honestly reports `executionCancelled: false` when it
already finished or is this execution itself).

## Examples

### Publish on a schedule

```text
Schedule Trigger → TheMQ (Publish: queue "orders", id "order-42", data {...})
```

The Message ID is required — it is the upsert key. Tick **Upsert** to update an
existing ID instead of conflicting.

### Run competing workers

Activate two workflows with **TheMQ Triggers** on the same queue. Each trigger
gets different messages, in FIFO order.

### Requeue a delivered message

```text
TheMQ → Requeue
```

Return a delivered message with new data, a delay, or both.

### Drop a queued message

```text
TheMQ → Delete Message
```

Remove a message before it is ever delivered.

## Development

```bash
npm install
npm run typecheck
npm run lint
npm run format
npm run test
npm run build        # tsc -> dist/ (+ icons)
```

`npm test` builds `dist/` and runs the unit tests.

## License

ISC — see [LICENSE](LICENSE).

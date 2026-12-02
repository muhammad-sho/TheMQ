# Configuration

All settings are environment variables with safe defaults — a plain
`docker compose up -d` needs none of them. Copy `.env.example` to `.env`
only for the values you want to change. Invalid values fail fast at
startup with a message naming the variable.

## Redis

| Variable             | Default                                                      | Meaning                                                                                                                                                                                     |
| -------------------- | ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `REDIS_URL`          | `redis://127.0.0.1:6379` (`redis://redis:6379` in the image) | Redis connection (`redis://` or `rediss://`). Use `rediss://` for TLS                                                                                                                       |
| `REDIS_KEY_PREFIX`   | `themq`                                                      | Key prefix for all broker data. One TheMQ instance per prefix (single-instance; a second instance fails fast)                                                                               |
| `REDIS_TUNING`       | `false`                                                      | **Opt-in** self-tuning for a _dedicated_, stock Redis on boot (AOF + `noeviction` + memory cap, re-applied every boot). Leave `false` for managed/shared Redis where `CONFIG` is restricted |
| `REDIS_MAXMEMORY_MB` | `256`                                                        | Redis memory cap when tuning is on. Guide: 128 on a 512 MB box, 256 on 1 GB, 512 on 2 GB+                                                                                                   |

Redis requests are bounded: `maxRetriesPerRequest`, `commandTimeout`,
`connectTimeout`, `retryStrategy`, and `enableOfflineQueue:false` are
set so a Redis flap returns `503 SERVICE_UNAVAILABLE` promptly instead
of hanging. Requests at the HTTP layer also have `connectionTimeout`
and `requestTimeout`.

## API

| Variable                         | Default       | Meaning                                                                                                                                                                                                                              |
| -------------------------------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `API_HOST`                       | `0.0.0.0`     | Listen address                                                                                                                                                                                                                       |
| `API_PORT`                       | `3000`        | Listen port (`0` is test-only: ephemeral port)                                                                                                                                                                                       |
| `API_TOKEN`                      | _(generated)_ | Bearer token. **No token is committed.** Unset/empty → a random 256-bit token is generated once and persisted in Redis (fetch with `redis-cli GET <prefix>:auth:api-token`). A pinned token must be **≥16 characters**. Never logged |
| `AUTH_DISABLED`                  | `false`       | Bypass auth entirely. Development only; **refused when `NODE_ENV=production`**                                                                                                                                                       |
| `TRUST_PROXY`                    | `false`       | Honor `X-Forwarded-For`/`X-Forwarded-Proto`. Enable **only** behind a trusted reverse proxy; otherwise clients can spoof rate-limit identity                                                                                         |
| `RATE_LIMIT_MAX_PER_MINUTE`      | `1000`        | Requests per rolling minute per client IP (health probes exempt). Raise for high-throughput deployments                                                                                                                              |
| `WS_FRAME_RATE_LIMIT_PER_SECOND` | `1000`        | Client frames per second allowed on one subscribe socket; excess closes with `1008`                                                                                                                                                  |

## Consumers

| Variable                        | Default | Meaning                                                                                             |
| ------------------------------- | ------- | --------------------------------------------------------------------------------------------------- |
| `DEFAULT_VISIBILITY_TIMEOUT_MS` | `30000` | Lease per REST-consumed message: unacked past this, it is redelivered. Overridable per consume call |
| `DEFAULT_PREFETCH`              | `100`   | Max leased messages per consumer. Overridable per consume call / hello                              |
| `MAX_CONSUME_COUNT`             | `100`   | Max messages returned by a single consume call                                                      |

Persistent (WebSocket) deliveries carry no deadline — they are held until
acked, requeued, or disconnected, so these timeouts don't apply to them.

**Dependency gate.** `waitForQueues` adds no separate timeout; combine
with `waitForQueuesTimeoutMs` (or `DEFAULT_WAIT_FOR_QUEUES_TIMEOUT_MS`,
default `0` = wait forever). A cyclic or permanently absent dependency
would otherwise wait indefinitely; the timeout releases the message
with `dependencyTimedOut: true`.

## Housekeeping

| Variable                             | Default   | Meaning                                                                                                             |
| ------------------------------------ | --------- | ------------------------------------------------------------------------------------------------------------------- |
| `SWEEPER_INTERVAL_MS`                | `1000`    | Background sweep promoting delayed messages and reclaiming expired REST leases                                      |
| `MAX_MESSAGE_BYTES`                  | `1048576` | Max JSON payload bytes per message (also caps the HTTP body and WebSocket frame)                                    |
| `MAX_QUEUE_LENGTH`                   | `0`       | Max waiting + unacked messages per queue; `0` = unlimited. New ids into a full queue → `503` (upsert still allowed) |
| `MAX_DELIVERY_ATTEMPTS`              | `0`       | Poison-message cap; `0` = retry forever. Requires `DEAD_LETTER_QUEUE`                                               |
| `DEAD_LETTER_QUEUE`                  | _(unset)_ | Destination queue for exhausted messages (`<sourceQueue>:<id>`); ready, payload preserved                           |
| `DEFAULT_WAIT_FOR_QUEUES_TIMEOUT_MS` | `0`       | Default dependency-wait timeout (ms); `0` = wait forever                                                            |

## Logging

| Variable     | Default | Meaning                                                                  |
| ------------ | ------- | ------------------------------------------------------------------------ |
| `LOG_LEVEL`  | `info`  | `fatal` \| `error` \| `warn` \| `info` \| `debug` \| `trace` \| `silent` |
| `LOG_PRETTY` | `false` | Human-readable logs. Development only; production stays JSON             |

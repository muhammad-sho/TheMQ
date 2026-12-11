# Deployment

## First install

```bash
git clone https://github.com/muhammad-sho/TheMQ.git
cd TheMQ
docker compose up -d
```

No token is committed. Unset/empty `API_TOKEN` → TheMQ generates a
256-bit token on first start, persists it in Redis (never logged), and
serves with it. Fetch it:

```bash
docker compose exec redis redis-cli GET ${REDIS_KEY_PREFIX:-themq}:auth:api-token
```

Or pin one (≥16 chars):

```bash
API_TOKEN=$(openssl rand -base64 32) docker compose up -d
```

This starts TheMQ (`:latest` from GHCR) plus Redis with data in
`./data/redis`. Check health:

```bash
curl http://localhost:3000/health/live    # process alive
curl http://localhost:3000/health/ready   # Redis reachable
```

## Production checklist

- **Never share or commit `API_TOKEN`.** One token = full read/settle/
  delete rights; anyone with it can read, ack, and delete every message.
  Use `openssl rand -base64 32`, keep it out of screenshots, and note
  **there is no consumer ownership** (see API docs). Rotate by pinning a
  new `API_TOKEN`. `AUTH_DISABLED=true` is refused when
  `NODE_ENV=production`.
- **Run a single instance per Redis prefix.** TheMQ keeps consumer
  state in process and requeues orphaned leases at startup; a second
  instance on the same `REDIS_KEY_PREFIX` would steal leases and miss
  push wake-ups. TheMQ acquires a Redis lock and **fails closed** if
  another instance holds it. Scale with competing consumers, not
  replicas; scale Redis first if needed.
- **Persist Redis.** The shipped Compose file bind-mounts `./data/redis`.
  Without a volume, a Redis container replacement loses all queues.
- **Use `noeviction`.** TheMQ state spans several Redis keys per message;
  an `allkeys-*` eviction policy can silently evict part of a message and
  strand or lose it. Keep the default `noeviction` (or enable
  `REDIS_TUNING=true` on a dedicated Redis, which sets it).
- **Back up `./data/redis`.** That folder is the entire system state.
  Stop writes (or snapshot the volume) before copying.
- **Size Redis.** Set `REDIS_MAXMEMORY_MB` (and `REDIS_TUNING=true`
  only on a dedicated, stock Redis you own) to fit the box (see
  [configuration](configuration.md)); over-limit writes fail cleanly
  instead of inviting the OOM-killer. Prefer `rediss://` for any Redis
  off localhost. By default `REDIS_TUNING` is `false` and TheMQ never
  mutates the Redis server.
- **Raise the rate limit if needed.** The default ceiling is 1000
  requests/min per client IP (`RATE_LIMIT_MAX_PER_MINUTE`, health
  probes exempt). Set `TRUST_PROXY=true` only behind a trusted proxy.
- **Keep n8n on the same network** when both run in Docker, so the
  credential can use `http://themq:3000`.

## Updating

```bash
docker compose pull && docker compose up -d
```

Leased messages survive restarts: shutdown requeues them, and startup
recovers any orphans before serving traffic (they come back marked
`redelivered`).

## Resources

TheMQ runs comfortably in 256 MB of heap (`--max-old-space-size=256` is
baked into the image) plus whatever Redis needs for your payloads.
Publish throughput is HTTP-bound (~1k messages/s per instance);
consume is an order of magnitude faster. Scale out with competing
consumers (and `Max Concurrent Executions` in the n8n trigger), not
replicas, before reaching for bigger boxes.

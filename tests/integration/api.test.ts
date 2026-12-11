import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { buildSystem, type BuiltSystem } from "../../src/app/build-app.js";
import { portOf, testConfig, uniquePrefix } from "./helpers.js";

describe("broker HTTP API", () => {
  let system: BuiltSystem;
  let base: string;

  beforeEach(async () => {
    const config = testConfig(uniquePrefix("http"), {
      API_PORT: "0",
      SWEEPER_INTERVAL_MS: "100",
    });
    system = await buildSystem(config);
    await system.fastifyApp.listen({ host: "127.0.0.1", port: 0 });
    base = `http://127.0.0.1:${String(portOf(system))}`;
  });

  afterEach(async () => {
    await system.close();
  });

  it("serves unauthenticated health probes", async () => {
    const live = await fetch(`${base}/health/live`);
    expect(live.status).toBe(200);
    const ready = await fetch(`${base}/health/ready`);
    expect(ready.status).toBe(200);
  });

  it("honors waitForQueuesTimeoutMs on the REST consume route", async () => {
    for (const queue of ["primary", "blocker"]) {
      await fetch(`${base}/queues/${queue}`, { method: "PUT" });
    }
    await fetch(`${base}/queues/primary/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "shared", data: {} }),
    });
    await fetch(`${base}/queues/blocker/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "shared", data: {} }),
    });
    const consume = () =>
      fetch(`${base}/queues/primary/consume`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          consumerId: "c1",
          waitForQueues: ["blocker"],
          waitForQueuesTimeoutMs: 100,
        }),
      }).then((response) => response.json() as Promise<{ messages: Array<{ id: string }> }>);

    expect((await consume()).messages).toEqual([]);
    await new Promise((resolve) => setTimeout(resolve, 150));
    expect((await consume()).messages.map((message) => message.id)).toEqual(["shared"]);
  });

  it("publishes {id, data} messages and consumes them", async () => {
    let res = await fetch(`${base}/queues/hello`, { method: "PUT" });
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ queue: "hello", created: true });

    res = await fetch(`${base}/queues/hello/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "msg_123", data: { message: "hello" } }),
    });
    expect(res.status).toBe(201);
    const published = (await res.json()) as { id: string; state: string };
    expect(published.id).toBe("msg_123");
    expect(published.state).toBe("ready");

    res = await fetch(`${base}/queues/hello/consume`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ consumerId: "worker-1", count: 10 }),
    });
    expect(res.status).toBe(200);
    const consumed = (await res.json()) as {
      consumerId: string;
      messages: Array<{ id: string; data: unknown; deliveryCount: number }>;
    };
    expect(consumed.consumerId).toBe("worker-1");
    expect(consumed.messages).toHaveLength(1);
    expect(consumed.messages[0]).toMatchObject({
      id: "msg_123",
      data: { message: "hello" },
      deliveryCount: 1,
    });

    res = await fetch(`${base}/queues/hello/messages/msg_123/ack`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({}),
    });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ acked: true });
  });

  it("requeues leased messages plainly or on new terms", async () => {
    await fetch(`${base}/queues/rq`, { method: "PUT" });
    const post = (id: string, path: string, body: unknown): Promise<Response> =>
      fetch(`${base}/queues/rq/messages/${id}/${path}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
    const publish = (id: string, data: unknown): Promise<Response> =>
      fetch(`${base}/queues/rq/messages`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ id, data }),
      });
    const consume = (): Promise<{ messages: Array<{ id: string }> }> =>
      fetch(`${base}/queues/rq/consume`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ count: 10 }),
      }).then((res) => res.json()) as Promise<{ messages: Array<{ id: string }> }>;

    // Waiting messages cannot be requeued: upsert edits those instead.
    await publish("waiting", { v: 1 });
    let res = await post("waiting", "requeue", {});
    expect(res.status).toBe(409);

    // Plain requeue: tail, original details.
    await publish("plain", { v: 1 });
    await consume();
    res = await post("plain", "requeue", {});
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ requeued: true, state: "ready", deliveries: 1 });

    // New payload + delay: delayed state, edited data, bumped count on redelivery.
    await publish("terms", { v: 1 });
    await consume();
    res = await post("terms", "requeue", { data: { v: 2 }, ttlMs: 300 });
    expect(res.status).toBe(200);
    const requeued = (await res.json()) as { state: string; availableAt: number };
    expect(requeued.state).toBe("delayed");
    expect(requeued.availableAt).toBeGreaterThan(Date.now());
    expect((await consume()).messages.map((m) => m.id)).not.toContain("terms");

    // Unknown requeue fields and bad delays are validation errors.
    res = await post("terms", "requeue", { bogus: true });
    expect(res.status).toBe(400);
    res = await post("terms", "requeue", { ttlMs: -1 });
    expect(res.status).toBe(400);
    res = await post("missing", "requeue", {});
    expect(res.status).toBe(404);
  });

  it("requires a message id and supports upsert publishing", async () => {
    await fetch(`${base}/queues/up`, { method: "PUT" });
    const post = (body: unknown): Promise<Response> =>
      fetch(`${base}/queues/up/messages`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });

    // Missing id is a validation error, not a generated id.
    let res = await post({ data: { v: 0 } });
    expect(res.status).toBe(400);
    expect(await res.json()).toMatchObject({ error: { code: "VALIDATION_ERROR" } });

    res = await post({ id: "msg_up", data: { v: 1 } });
    expect(res.status).toBe(201);
    expect(await res.json()).toMatchObject({ id: "msg_up", upserted: false });

    // Same id without upsert conflicts.
    res = await post({ id: "msg_up", data: { v: 2 } });
    expect(res.status).toBe(409);

    // Same id with upsert updates in place (200, single copy).
    res = await post({ id: "msg_up", data: { v: 2 }, upsert: true });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ id: "msg_up", upserted: true });

    res = await fetch(`${base}/queues/up/messages/msg_up`);
    expect(await res.json()).toMatchObject({ data: { v: 2 } });
    const stats = (await (await fetch(`${base}/queues/up`)).json()) as { ready: number };
    expect(stats.ready).toBe(1);
  });

  it("applies ifProcessing only to leased messages, never to waiting ones", async () => {
    await fetch(`${base}/queues/sk`, { method: "PUT" });
    const post = (body: unknown): Promise<Response> =>
      fetch(`${base}/queues/sk/messages`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
    const consume = (): Promise<Response> =>
      fetch(`${base}/queues/sk/consume`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ consumerId: "worker-1" }),
      });

    let res = await post({ id: "msg_sk", data: { v: 1 }, ttlMs: 60_000 });
    expect(res.status).toBe(201);

    // Waiting (delayed, not leased) duplicate: every ifProcessing
    // policy conflicts like a plain duplicate; upsert alone updates it.
    for (const policy of ["skip", "requeue", "cancel_requeue"]) {
      res = await post({ id: "msg_sk", data: { v: 2 }, ifProcessing: policy });
      expect(res.status).toBe(409);
    }
    res = await fetch(`${base}/queues/sk/messages/msg_sk`);
    expect(await res.json()).toMatchObject({ data: { v: 1 }, state: "delayed" });
    res = await post({ id: "msg_sk", data: { v: 2 }, upsert: true, ifProcessing: "skip" });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ upserted: true, skipped: false, state: "ready" });

    // Leased duplicate: skip leaves it untouched, holder still acks fine.
    res = await consume();
    expect(res.status).toBe(200);
    res = await post({ id: "msg_sk", data: { v: 3 }, ifProcessing: "skip" });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ skipped: true, state: "unacked" });
    // Upsert does not override skip either: leased is ifProcessing's domain.
    res = await post({ id: "msg_sk", data: { v: 3 }, upsert: true, ifProcessing: "skip" });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ skipped: true, upserted: false });
    res = await fetch(`${base}/queues/sk/messages/msg_sk`);
    expect(await res.json()).toMatchObject({ data: { v: 2 } });

    // Leased + requeue: settled and replaced at a fresh delivery count.
    res = await post({ id: "msg_sk", data: { v: 4 }, ifProcessing: "requeue" });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({
      ifProcessingApplied: "requeue",
      holderConsumerId: "worker-1",
      deliveryCount: 0,
      state: "ready",
    });
    res = await fetch(`${base}/queues/sk/messages/msg_sk`);
    expect(await res.json()).toMatchObject({ data: { v: 4 }, deliveryCount: 0 });

    // Leased again + cancel_requeue: same delivery count preserved,
    // holder reported, and no WS holder to signal (cancelSignaled false).
    res = await consume();
    expect(res.status).toBe(200);
    res = await post({ id: "msg_sk", data: { v: 5 }, ifProcessing: "cancel_requeue" });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({
      ifProcessingApplied: "cancel_requeue",
      holderConsumerId: "worker-1",
      deliveryCount: 1,
      cancelSignaled: false,
    });
    res = await fetch(`${base}/queues/sk/messages/msg_sk`);
    expect(await res.json()).toMatchObject({ data: { v: 5 }, deliveryCount: 1, state: "ready" });

    // Unknown policy value and the removed legacy name are validation
    // errors, not publishes.
    res = await post({ id: "msg_sk2", data: { v: 1 }, ifProcessing: "replace" });
    expect(res.status).toBe(400);
    res = await post({ id: "msg_sk2", data: { v: 1 }, onConflict: "skip" });
    expect(res.status).toBe(400);
  });

  it("deletes a queued message so consumers never see it", async () => {
    await fetch(`${base}/queues/del`, { method: "PUT" });
    for (const id of ["msg_1", "msg_2"]) {
      await fetch(`${base}/queues/del/messages`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ id, data: { n: id } }),
      });
    }
    const deleted = await fetch(`${base}/queues/del/messages/msg_1`, { method: "DELETE" });
    expect(deleted.status).toBe(204);
    const consumed = await fetch(`${base}/queues/del/consume`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ consumerId: "c1", count: 10 }),
    });
    const body = (await consumed.json()) as { messages: Array<{ id: string }> };
    expect(body.messages.map((m) => m.id)).toEqual(["msg_2"]);
  });

  it("changes a message TTL and delivers it once the TTL passes", async () => {
    await fetch(`${base}/queues/delayed`, { method: "PUT" });
    await fetch(`${base}/queues/delayed/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "msg_ttl", data: { message: "later" } }),
    });
    let res = await fetch(`${base}/queues/delayed/messages/msg_ttl/ttl`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ttl: 60_000 }),
    });
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ id: "msg_ttl", state: "delayed" });

    res = await fetch(`${base}/queues/delayed/messages/msg_ttl`);
    expect(((await res.json()) as { state: string }).state).toBe("delayed");

    res = await fetch(`${base}/queues/delayed/messages/msg_ttl/ttl`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ttl: 0 }),
    });
    expect(((await res.json()) as { state: string }).state).toBe("ready");

    res = await fetch(`${base}/queues/delayed/consume`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ consumerId: "c1" }),
    });
    const body = (await res.json()) as { messages: Array<{ id: string }> };
    expect(body.messages.map((m) => m.id)).toEqual(["msg_ttl"]);
  });

  it("returns stable error codes", async () => {
    let res = await fetch(`${base}/queues/nope/consume`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({}),
    });
    expect(res.status).toBe(404);
    expect(((await res.json()) as { error: { code: string } }).error.code).toBe("NOT_FOUND");

    res = await fetch(`${base}/queues/err/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ noData: true }),
    });
    expect(res.status).toBe(400);
    expect(((await res.json()) as { error: { code: string } }).error.code).toBe("VALIDATION_ERROR");
  });
});

describe("broker HTTP limits", () => {
  async function startWith(
    env: Record<string, string>,
  ): Promise<{ system: BuiltSystem; base: string }> {
    const config = testConfig(uniquePrefix("limits"), { API_PORT: "0", ...env });
    const system = await buildSystem(config);
    await system.fastifyApp.listen({ host: "127.0.0.1", port: 0 });
    return { system, base: `http://127.0.0.1:${String(portOf(system))}` };
  }

  it("enforces the per-client rate limit", async () => {
    const { system, base } = await startWith({ RATE_LIMIT_MAX_PER_MINUTE: "3" });
    try {
      await fetch(`${base}/queues/rl`, { method: "PUT" });
      const publish = (): Promise<Response> =>
        fetch(`${base}/queues/rl/messages`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ id: `m${String(Math.random())}`, data: 1 }),
        });
      await publish();
      await publish();
      const limited = await publish();
      expect(limited.status).toBe(429);
      expect(await limited.json()).toMatchObject({ error: { code: "VALIDATION_ERROR" } });
    } finally {
      await system.close();
    }
  });

  it("caps request bodies at MAX_MESSAGE_BYTES", async () => {
    const { system, base } = await startWith({ MAX_MESSAGE_BYTES: "2048" });
    try {
      await fetch(`${base}/queues/big`, { method: "PUT" });
      const res = await fetch(`${base}/queues/big/messages`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ id: "too-big", data: "x".repeat(8192) }),
      });
      // 413 (not the broker 400): the HTTP body cap fired first, proving
      // the MAX_MESSAGE_BYTES wiring holds end to end.
      expect(res.status).toBe(413);
      expect(await res.json()).toMatchObject({ error: { code: "VALIDATION_ERROR" } });
    } finally {
      await system.close();
    }
  });
});

describe("broker HTTP auth", () => {
  let system: BuiltSystem;
  let base: string;

  beforeEach(async () => {
    const prefix = uniquePrefix("auth");
    const { loadConfig } = await import("../../src/config/env.js");
    const { REDIS_URL } = await import("./helpers.js");
    const config = loadConfig({
      AUTH_DISABLED: "false",
      API_TOKEN: "s3cret-0123456789ab",
      API_PORT: "0",
      REDIS_URL,
      REDIS_KEY_PREFIX: prefix,
      SWEEPER_INTERVAL_MS: "100",
    });
    system = await buildSystem(config);
    await system.fastifyApp.listen({ host: "127.0.0.1", port: 0 });
    base = `http://127.0.0.1:${String(portOf(system))}`;
  });

  afterEach(async () => {
    await system.close();
  });

  it("requires a bearer token outside /health/*", async () => {
    let res = await fetch(`${base}/queues`);
    expect(res.status).toBe(401);
    res = await fetch(`${base}/queues`, {
      headers: { authorization: "Bearer s3cret-0123456789ab" },
    });
    expect(res.status).toBe(200);
    const live = await fetch(`${base}/health/live`);
    expect(live.status).toBe(200);
  });
});

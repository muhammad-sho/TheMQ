import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import type { BuiltSystem } from "../../src/app/build-app.js";
import { buildSystem } from "../../src/app/build-app.js";
import { frameToString } from "../../src/api/frames.js";
import {
  SUBSCRIBE_CLOSE_PROTOCOL_ERROR,
  SUBSCRIBE_CLOSE_QUEUE_DELETED,
  SUBSCRIBE_CLOSE_UNKNOWN_QUEUE,
} from "../../src/api/routes/subscribe.js";
import { portOf, testConfig, uniquePrefix } from "./helpers.js";

interface ServerFrame {
  type: string;
  [key: string]: unknown;
}

/** Open a raw consumer socket with frame helpers. */
function openConsumer(
  base: string,
  queue: string,
): {
  ws: WebSocket;
  nextFrame: (timeoutMs?: number) => Promise<ServerFrame>;
  closed: Promise<{ code: number; reason: string }>;
} {
  const wsUrl = base.replace("http://", "ws://");
  const ws = new WebSocket(`${wsUrl}/queues/${encodeURIComponent(queue)}/subscribe`);
  const queue_: ServerFrame[] = [];
  const waiters: Array<{
    resolve: (frame: ServerFrame) => void;
    reject: (err: Error) => void;
    timer: ReturnType<typeof setTimeout>;
  }> = [];
  ws.on("message", (raw) => {
    const frame = JSON.parse(frameToString(raw)) as ServerFrame;
    const waiter = waiters.shift();
    if (waiter) {
      clearTimeout(waiter.timer);
      waiter.resolve(frame);
    } else {
      queue_.push(frame);
    }
  });
  ws.on("error", () => {
    // surfaced via close/timeout, not thrown
  });
  const closed = new Promise<{ code: number; reason: string }>((resolve) => {
    ws.on("close", (code: number, reason: Buffer) => {
      resolve({ code, reason: reason.toString() });
    });
  });
  const nextFrame = (timeoutMs = 10000): Promise<ServerFrame> => {
    const queued = queue_.shift();
    if (queued) return Promise.resolve(queued);
    return new Promise<ServerFrame>((resolve, reject) => {
      const waiter: {
        resolve: (frame: ServerFrame) => void;
        reject: (err: Error) => void;
        timer: ReturnType<typeof setTimeout>;
      } = {
        resolve,
        reject,
        timer: setTimeout(() => {
          // A timed-out wait must not swallow a later frame.
          const index = waiters.indexOf(waiter);
          if (index >= 0) waiters.splice(index, 1);
          reject(new Error("Timed out waiting for server frame"));
        }, timeoutMs),
      };
      waiters.push(waiter);
    });
  };
  return { ws, nextFrame, closed };
}

async function waitOpen(ws: WebSocket): Promise<void> {
  if (ws.readyState === WebSocket.OPEN) return;
  await new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("error", (err) => reject(err));
  });
}

describe("persistent consumers (WebSocket subscribe)", () => {
  let system: BuiltSystem;
  let base: string;
  let prefix: string;

  beforeEach(async () => {
    prefix = uniquePrefix("sub");
    const config = testConfig(prefix, { API_PORT: "0", SWEEPER_INTERVAL_MS: "100" });
    system = await buildSystem(config);
    await system.fastifyApp.listen({ host: "127.0.0.1", port: 0 });
    base = `http://127.0.0.1:${String(portOf(system))}`;
    // buildSystem does not start the background sweeper (lifecycle.run does
    // in production); start it so TTL promotion works exactly like live.
    system.sweeper.start();
  });

  afterEach(async () => {
    await system.close();
  });

  async function declareQueue(queue: string): Promise<void> {
    const res = await fetch(`${base}/queues/${queue}`, { method: "PUT" });
    expect(res.status).toBe(200);
  }

  let publishSeq = 0;
  async function publish(queue: string, body: unknown): Promise<{ id: string }> {
    publishSeq += 1;
    const res = await fetch(`${base}/queues/${queue}/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      // Message ids are mandatory; the helper mints one per call.
      body: JSON.stringify({ id: `msg_sub${publishSeq}`, ...(body as Record<string, unknown>) }),
    });
    expect(res.status).toBe(201);
    return (await res.json()) as { id: string };
  }

  it("delivers published messages immediately and settles them over the socket", async () => {
    await declareQueue("live");
    const { ws, nextFrame, closed } = openConsumer(base, "live");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));

    const ready = await nextFrame();
    expect(ready).toMatchObject({ type: "ready", queue: "live", consumerId: "c1", prefetch: 5 });

    const { id } = await publish("live", { data: { hello: "world" } });
    const delivered = await nextFrame();
    expect(delivered).toMatchObject({
      type: "message",
      queue: "live",
      id,
      consumerId: "c1",
      data: { hello: "world" },
      deliveryCount: 1,
      redelivered: false,
    });

    ws.send(JSON.stringify({ action: "ack", id }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id, deliveries: 1 });

    const stats = (await (await fetch(`${base}/queues/live`)).json()) as {
      ready: number;
      unacked: number;
    };
    expect(stats).toMatchObject({ ready: 0, unacked: 0 });

    ws.send(JSON.stringify({ action: "cancel" }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "cancelled", requeued: 0 });
    await expect(closed).resolves.toMatchObject({ code: 1000 });
  });

  it("requeues over the socket and redelivers with a bumped delivery count", async () => {
    await declareQueue("retry");
    const { ws, nextFrame } = openConsumer(base, "retry");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await nextFrame();

    const { id } = await publish("retry", { data: 1 });
    const first = await nextFrame();
    expect(first).toMatchObject({ id, deliveryCount: 1 });

    ws.send(JSON.stringify({ action: "requeue", id }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "requeued", id });

    const second = await nextFrame();
    expect(second).toMatchObject({ id, deliveryCount: 2, redelivered: true });
    ws.close();
  });

  it("rejects unknown queues with an error frame and close code 4404", async () => {
    const { ws, nextFrame, closed } = openConsumer(base, "missing");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello" }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "error", code: "NOT_FOUND" });
    await expect(closed).resolves.toMatchObject({ code: SUBSCRIBE_CLOSE_UNKNOWN_QUEUE });
  });

  it("answers hello with an error and closes when subscribing fails mid-handshake", async () => {
    await declareQueue("flaky");
    // Sabotage the lease step: the queue exists (hello passes validation)
    // but delivery blows up. The client must get an error frame and a
    // close — never silence followed by a client-side timeout.
    const consume = system.broker.consume.bind(system.broker);
    system.broker.consume = () => Promise.reject(new Error("backend exploded"));
    try {
      const { ws, nextFrame, closed } = openConsumer(base, "flaky");
      await waitOpen(ws);
      ws.send(JSON.stringify({ action: "hello", prefetch: 5 }));
      // Registration succeeds and ready goes first; the failed initial
      // fill then surfaces as an error frame and a 1011 close.
      await expect(nextFrame()).resolves.toMatchObject({ type: "ready", queue: "flaky" });
      await expect(nextFrame()).resolves.toMatchObject({
        type: "error",
        code: "INTERNAL_ERROR",
      });
      await expect(closed).resolves.toMatchObject({ code: 1011 });
    } finally {
      system.broker.consume = consume;
    }
  });

  it("answers protocol violations with error frames and keeps the socket open", async () => {
    await declareQueue("strict");
    const { ws, nextFrame } = openConsumer(base, "strict");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", prefetch: 2 }));
    const ready = await nextFrame();
    expect(ready.type).toBe("ready");

    ws.send("not-json{{{");
    await expect(nextFrame()).resolves.toMatchObject({ type: "error", code: "PROTOCOL_ERROR" });
    ws.send(JSON.stringify({ action: "bogus" }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "error", code: "PROTOCOL_ERROR" });
    ws.send(JSON.stringify({ action: "ack", id: "nope" }));
    await expect(nextFrame()).resolves.toMatchObject({
      type: "error",
      code: "NOT_FOUND",
      id: "nope",
    });
    expect(ws.readyState).toBe(WebSocket.OPEN);
    ws.close();
  });

  it("holds subscribed messages without a deadline", async () => {
    await declareQueue("hold");
    const { ws, nextFrame } = openConsumer(base, "hold");
    await waitOpen(ws);
    // Persistent deliveries carry no deadline (RabbitMQ manual-ack style).
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await nextFrame();

    const { id } = await publish("hold", { data: "patient" });
    const delivered = await nextFrame();
    expect(delivered).toMatchObject({ id, deliveryCount: 1, redelivered: false });

    // Several sweeper intervals pass: no redelivery may arrive.
    await expect(nextFrame(700)).rejects.toThrow("Timed out waiting for server frame");
    const stats = (await (await fetch(`${base}/queues/hold`)).json()) as {
      ready: number;
      unacked: number;
    };
    expect(stats).toMatchObject({ ready: 0, unacked: 1 });

    ws.send(JSON.stringify({ action: "ack", id }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id, deliveries: 1 });
    ws.close();
  });

  it("requeues over the socket with new payload and delay", async () => {
    await declareQueue("terms");
    const { ws, nextFrame } = openConsumer(base, "terms");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await nextFrame();

    const { id } = await publish("terms", { data: { v: 1 } });
    const first = await nextFrame();
    expect(first).toMatchObject({ id, deliveryCount: 1 });

    ws.send(JSON.stringify({ action: "requeue", id, data: { v: 2 }, ttlMs: 400 }));
    const requeued = await nextFrame();
    expect(requeued).toMatchObject({ type: "requeued", id, state: "delayed", deliveries: 1 });

    const second = await nextFrame(8000);
    expect(second).toMatchObject({ id, data: { v: 2 }, deliveryCount: 2, redelivered: true });
    ws.send(JSON.stringify({ action: "ack", id }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id, deliveries: 2 });
    ws.close();
  });

  it("rejects requeue frames with invalid options", async () => {
    await declareQueue("strict-rq");
    const { ws, nextFrame } = openConsumer(base, "strict-rq");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", prefetch: 5 }));
    await nextFrame();

    const { id } = await publish("strict-rq", { data: 1 });
    await nextFrame();
    ws.send(JSON.stringify({ action: "requeue", id, ttlMs: -5 }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "error", code: "PROTOCOL_ERROR", id });
    ws.send(JSON.stringify({ action: "requeue", id, unknownOption: true }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "error", code: "PROTOCOL_ERROR", id });
    expect(ws.readyState).toBe(WebSocket.OPEN);
    ws.close();
  });

  it("requeues pending messages when the socket drops, so work is redelivered", async () => {
    await declareQueue("drop");
    const { ws, nextFrame } = openConsumer(base, "drop");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await nextFrame();

    await publish("drop", { data: "work" });
    const delivered = await nextFrame();
    expect(delivered.type).toBe("message");

    // Drop the connection without acking: the lease must come back.
    ws.terminate();
    await new Promise((resolve) => setTimeout(resolve, 300));

    const res = await fetch(`${base}/queues/drop/consume`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ consumerId: "c2", count: 5 }),
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { messages: Array<{ deliveryCount: number }> };
    expect(body.messages).toHaveLength(1);
    expect(body.messages[0]?.deliveryCount).toBe(2);
  });

  it("supports a reconnect cycle: drop, resubscribe, redeliver, settle", async () => {
    await declareQueue("reconnect");
    const first = openConsumer(base, "reconnect");
    await waitOpen(first.ws);
    first.ws.send(JSON.stringify({ action: "hello", consumerId: "c-old", prefetch: 5 }));
    await first.nextFrame();

    const { id } = await publish("reconnect", { data: "held" });
    const delivered = await first.nextFrame();
    expect(delivered).toMatchObject({ id, deliveryCount: 1, redelivered: false });

    // Connection dies mid-processing (server restart, deploy, blip).
    first.ws.terminate();
    await first.closed;

    // Client reconnects with a fresh consumer: the lease was requeued on
    // drop, so the message comes back marked redelivered — and settles.
    // (The redelivery may arrive before the ready frame; both orders occur.)
    const second = openConsumer(base, "reconnect");
    await waitOpen(second.ws);
    second.ws.send(JSON.stringify({ action: "hello", consumerId: "c-new", prefetch: 5 }));
    const frameA = await second.nextFrame();
    const frameB = await second.nextFrame();
    const frames = [frameA, frameB];
    expect(frames).toContainEqual(expect.objectContaining({ type: "ready", consumerId: "c-new" }));
    const redelivered = frames.find((frame) => frame["type"] === "message");
    expect(redelivered).toMatchObject({ id, deliveryCount: 2, redelivered: true });
    second.ws.send(JSON.stringify({ action: "ack", id }));
    await expect(second.nextFrame()).resolves.toMatchObject({ type: "acked", id, deliveries: 2 });
    second.ws.close();
  });

  it("pushes TTL-delayed messages as soon as they become available", async () => {
    await declareQueue("delayed");
    const { ws, nextFrame } = openConsumer(base, "delayed");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", prefetch: 5 }));
    await nextFrame();

    await publish("delayed", { data: "later", ttlMs: 300 });
    const delivered = await nextFrame(8000);
    expect(delivered).toMatchObject({ type: "message", data: "later" });
    ws.close();
  });

  it("closes subscriptions with 4410 when the queue is deleted", async () => {
    await declareQueue("doomed");
    const { ws, nextFrame, closed } = openConsumer(base, "doomed");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", prefetch: 5 }));
    await nextFrame();

    const res = await fetch(`${base}/queues/doomed`, { method: "DELETE" });
    expect(res.status).toBe(204);
    await expect(closed).resolves.toMatchObject({ code: SUBSCRIBE_CLOSE_QUEUE_DELETED });
  });

  it("keeps the live subscriber when a stale socket with the same consumer id closes", async () => {
    await declareQueue("shared");
    const a = openConsumer(base, "shared");
    await waitOpen(a.ws);
    a.ws.send(JSON.stringify({ action: "hello", consumerId: "c-shared", prefetch: 5 }));
    await a.nextFrame();

    const b = openConsumer(base, "shared");
    await waitOpen(b.ws);
    b.ws.send(JSON.stringify({ action: "hello", consumerId: "c-shared", prefetch: 5 }));
    await b.nextFrame();

    // The old socket's close must not unregister the replacement.
    a.ws.close();
    await a.closed;

    const { id } = await publish("shared", { data: "still-yours" });
    const delivered = await b.nextFrame();
    expect(delivered).toMatchObject({ type: "message", id, data: "still-yours" });
    b.ws.close();
  });

  it("a stale cancel cannot cancel work leased to a reconnected consumer", async () => {
    await declareQueue("stale-cancel");
    const a = openConsumer(base, "stale-cancel");
    await waitOpen(a.ws);
    a.ws.send(JSON.stringify({ action: "hello", consumerId: "c-stale", prefetch: 5 }));
    await a.nextFrame();

    const b = openConsumer(base, "stale-cancel");
    await waitOpen(b.ws);
    b.ws.send(JSON.stringify({ action: "hello", consumerId: "c-stale", prefetch: 5 }));
    await b.nextFrame();

    a.ws.send(JSON.stringify({ action: "cancel" }));
    await expect(a.nextFrame()).resolves.toMatchObject({ type: "cancelled", requeued: 0 });
    await a.closed;

    const { id } = await publish("stale-cancel", { data: "safe" });
    await expect(b.nextFrame()).resolves.toMatchObject({ type: "message", id });
    b.ws.send(JSON.stringify({ action: "ack", id }));
    await expect(b.nextFrame()).resolves.toMatchObject({ type: "acked", id });
    b.ws.close();
  });

  it("releases a gated message on timeout without further queue traffic", async () => {
    await declareQueue("gate-primary");
    await declareQueue("gate-blocker");
    await publishWithId("gate-primary", "gated-1");
    await publishWithId("gate-blocker", "gated-1");
    const { ws, nextFrame } = openConsumer(base, "gate-primary");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "gated-timeout",
        prefetch: 5,
        waitForQueues: ["gate-blocker"],
        waitForQueuesTimeoutMs: 100,
      }),
    );
    await expect(nextFrame()).resolves.toMatchObject({ type: "ready" });
    // No dependency traffic follows; the periodic gated refill must
    // release the head message once its timeout elapses.
    const frame = await nextFrame(8000);
    expect(frame).toMatchObject({ type: "message", dependencyTimedOut: true });
    ws.close();
  });

  it("resends leases inherited by a reconnected consumer id", async () => {
    await declareQueue("reconnect-pending");
    const { id } = await publish("reconnect-pending", { data: { v: 7 } });
    const leased = await system.broker.consume("reconnect-pending", {
      consumerId: "reconn-1",
      noExpiry: true,
    });
    expect(leased.messages.map((m) => m.id)).toEqual([id]);
    const { ws, nextFrame } = openConsumer(base, "reconnect-pending");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "reconn-1", prefetch: 5 }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "ready" });
    await expect(nextFrame()).resolves.toMatchObject({
      type: "message",
      id,
      consumerId: "reconn-1",
    });
    ws.send(JSON.stringify({ action: "ack", id, consumerId: "reconn-1", deliveryCount: 1 }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id });
    ws.close();
  });

  it("cancels phantom leases when an established fill fails after leasing", async () => {
    await declareQueue("phantom-fill");
    const { ws, nextFrame, closed } = openConsumer(base, "phantom-fill");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "phantom-consumer", prefetch: 5 }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "ready" });
    const realConsume = system.broker.consume.bind(system.broker);
    let armed = true;
    system.broker.consume = async (...args: Parameters<typeof realConsume>) => {
      const result = await realConsume(...args);
      if (armed && result.messages.length > 0) {
        armed = false;
        throw new Error("Command timed out");
      }
      return result;
    };
    try {
      const { id } = await publish("phantom-fill", { data: { v: 1 } });
      await expect(closed).resolves.toMatchObject({ code: 1011 });
      const stats = (await (await fetch(`${base}/queues/phantom-fill`)).json()) as {
        ready: number;
        unacked: number;
      };
      expect(stats).toMatchObject({ ready: 1, unacked: 0 });
      const again = await system.broker.consume("phantom-fill", { consumerId: "next" });
      expect(again.messages.map((m) => m.id)).toEqual([id]);
    } finally {
      system.broker.consume = realConsume;
    }
    void ws;
  });

  it("answers garbage before hello with an error but still accepts the hello", async () => {
    await declareQueue("strict2");
    const { ws, nextFrame } = openConsumer(base, "strict2");
    await waitOpen(ws);
    ws.send("not-json{{{");
    await expect(nextFrame()).resolves.toMatchObject({ type: "error", code: "PROTOCOL_ERROR" });
    ws.send(JSON.stringify({ action: "hello", prefetch: 2 }));
    const ready = await nextFrame();
    expect(ready).toMatchObject({ type: "ready", queue: "strict2" });
    expect(ws.readyState).toBe(WebSocket.OPEN);
    ws.close();
  });

  async function publishWithId(queue: string, id: string): Promise<void> {
    const res = await fetch(`${base}/queues/${queue}/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id, data: { id } }),
    });
    expect(res.status).toBe(201);
  }

  it("withholds a gated message and pushes it when the other copy is deleted", async () => {
    await declareQueue("primary");
    await declareQueue("fallback");
    await publishWithId("fallback", "shared");
    await publishWithId("primary", "shared");

    const { ws, nextFrame } = openConsumer(base, "primary");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "c-gate",
        prefetch: 5,
        waitForQueues: ["fallback"],
      }),
    );
    await expect(nextFrame()).resolves.toMatchObject({ type: "ready", queue: "primary" });

    // No polling client: the broker must not deliver while fallback holds it.
    await expect(nextFrame(300)).rejects.toThrow("Timed out waiting for server frame");

    const deleted = await fetch(`${base}/queues/fallback/messages/shared`, { method: "DELETE" });
    expect(deleted.status).toBe(204);

    await expect(nextFrame()).resolves.toMatchObject({
      type: "message",
      id: "shared",
      queue: "primary",
    });
    ws.send(JSON.stringify({ action: "ack", id: "shared" }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id: "shared" });
    ws.close();
  });

  it("withholds a match-gated message and pushes it when matching dependencies are acked", async () => {
    await declareQueue("mx");
    await declareQueue("my");
    await system.broker.publish("my", { parentId: "X1", step: 1 }, { id: "y1" });
    await system.broker.publish("my", { parentId: "X1", step: 2 }, { id: "y2" });
    await system.broker.publish("my", { parentId: "OTHER" }, { id: "y3" });
    await system.broker.publish("mx", { v: 1 }, { id: "X1" });

    const { ws, nextFrame } = openConsumer(base, "mx");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "c-match",
        prefetch: 5,
        waitForQueues: [{ queue: "my", match: { key: "parentId", valueFrom: "id" } }],
      }),
    );
    await expect(nextFrame()).resolves.toMatchObject({ type: "ready", queue: "mx" });
    await expect(nextFrame(400)).rejects.toThrow("Timed out waiting for server frame");

    // Acking one of the two matching dependencies must not release X1.
    await system.broker.consume("my", { consumerId: "cy", count: 10 });
    await system.broker.ack("my", "y1");
    await expect(nextFrame(400)).rejects.toThrow("Timed out waiting for server frame");

    // The last matching ack pushes X1 with no further X traffic.
    await system.broker.ack("my", "y2");
    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id: "X1", queue: "mx" });
    ws.send(JSON.stringify({ action: "ack", id: "X1" }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id: "X1" });
    ws.close();
  });

  it("delivers immediately when the match dependency queue does not exist", async () => {
    await declareQueue("mx-free");
    await system.broker.publish("mx-free", { v: 1 }, { id: "free-1" });
    const { ws, nextFrame } = openConsumer(base, "mx-free");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "c-free",
        prefetch: 5,
        waitForQueues: [{ queue: "ghost-dep", match: { key: "parentId", valueFrom: "id" } }],
      }),
    );
    await expect(nextFrame()).resolves.toMatchObject({ type: "ready", queue: "mx-free" });
    // No dependency exists, so the very first delivery attempt releases.
    await expect(nextFrame(3000)).resolves.toMatchObject({
      type: "message",
      id: "free-1",
      queue: "mx-free",
    });
    ws.close();
  });

  it("releases a gated message when the dependency queue is deleted", async () => {
    await declareQueue("primary");
    await declareQueue("fallback");
    await publishWithId("fallback", "shared");
    await publishWithId("primary", "shared");

    const { ws, nextFrame } = openConsumer(base, "primary");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        prefetch: 5,
        waitForQueues: ["fallback"],
      }),
    );
    await nextFrame();
    await expect(nextFrame(300)).rejects.toThrow("Timed out waiting for server frame");

    const deleted = await fetch(`${base}/queues/fallback`, { method: "DELETE" });
    expect(deleted.status).toBe(204);

    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id: "shared" });
    ws.close();
  });

  it("rejects a self dependency in hello", async () => {
    await declareQueue("self");
    const { ws, nextFrame, closed } = openConsumer(base, "self");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", prefetch: 1, waitForQueues: ["self"] }));
    await expect(nextFrame()).resolves.toMatchObject({
      type: "error",
      code: "PROTOCOL_ERROR",
    });
    await expect(closed).resolves.toMatchObject({ code: SUBSCRIBE_CLOSE_PROTOCOL_ERROR });
  });

  it("reports the lease holder and signals a cancel on HTTP ack", async () => {
    await declareQueue("cancel-ack");
    const { ws, nextFrame } = openConsumer(base, "cancel-ack");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "c1",
        prefetch: 5,
        cancelExecution: true,
      }),
    );
    await nextFrame();

    const { id } = await publish("cancel-ack", { data: { v: 1 } });
    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id });

    const held = (await (await fetch(`${base}/queues/cancel-ack/messages/${id}`)).json()) as Record<
      string,
      unknown
    >;
    expect(held).toMatchObject({
      consumerId: "c1",
      holder: { connected: true, cancelExecution: true },
    });

    const ack = await fetch(`${base}/queues/cancel-ack/messages/${id}/ack`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ cancelHolder: true }),
    });
    expect(ack.status).toBe(200);
    expect(await ack.json()).toMatchObject({ acked: true, cancelSignaled: true });
    await expect(nextFrame()).resolves.toMatchObject({ type: "cancel", id });
    ws.close();
  });

  it("signals a cancel on HTTP requeue even when the message is redelivered", async () => {
    await declareQueue("cancel-requeue");
    const { ws, nextFrame } = openConsumer(base, "cancel-requeue");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "c1",
        prefetch: 5,
        cancelExecution: true,
      }),
    );
    await nextFrame();

    const { id } = await publish("cancel-requeue", { data: { v: 1 } });
    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id });

    const requeue = await fetch(`${base}/queues/cancel-requeue/messages/${id}/requeue`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ cancelHolder: true }),
    });
    expect(requeue.status).toBe(200);
    expect(await requeue.json()).toMatchObject({ requeued: true, cancelSignaled: true });

    // Requeue wakes the same consumer, so a fresh delivery may arrive
    // before the cancel control frame; scan past it.
    let frame: ServerFrame | undefined;
    for (let i = 0; i < 5; i += 1) {
      frame = await nextFrame();
      if (frame.type === "cancel") break;
    }
    expect(frame).toMatchObject({ type: "cancel", id });
    ws.close();
  });

  it("signals a cancel when publish replaces a leased message with cancel_requeue", async () => {
    await declareQueue("publish-cancel-requeue");
    const { ws, nextFrame } = openConsumer(base, "publish-cancel-requeue");
    await waitOpen(ws);
    ws.send(
      JSON.stringify({
        action: "hello",
        consumerId: "c1",
        prefetch: 5,
        cancelExecution: true,
      }),
    );
    await nextFrame();

    const { id } = await publish("publish-cancel-requeue", { data: { v: 1 } });
    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id });

    const replaced = await fetch(`${base}/queues/publish-cancel-requeue/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id, data: { v: 2 }, ifProcessing: "cancel_requeue" }),
    });
    expect(replaced.status).toBe(200);
    expect(await replaced.json()).toMatchObject({
      ifProcessingApplied: "cancel_requeue",
      holderConsumerId: "c1",
      deliveryCount: 1,
      cancelSignaled: true,
    });

    // The replacement is ready again immediately, so a redelivery frame
    // may arrive around the cancel frame; scan past it.
    let frame: ServerFrame | undefined;
    for (let i = 0; i < 5; i += 1) {
      frame = await nextFrame();
      if (frame.type === "cancel") break;
    }
    expect(frame).toMatchObject({ type: "cancel", id, deliveryCount: 1 });
    ws.close();
  });

  it("does not signal a holder that did not advertise cancelExecution", async () => {
    await declareQueue("no-cancel");
    const { ws, nextFrame } = openConsumer(base, "no-cancel");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await nextFrame();

    const { id } = await publish("no-cancel", { data: { v: 1 } });
    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id });

    const held = (await (await fetch(`${base}/queues/no-cancel/messages/${id}`)).json()) as Record<
      string,
      unknown
    >;
    expect(held).toMatchObject({
      holder: { connected: true, cancelExecution: false },
    });

    const ack = await fetch(`${base}/queues/no-cancel/messages/${id}/ack`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ cancelHolder: true }),
    });
    expect(ack.status).toBe(200);
    expect(await ack.json()).toMatchObject({ acked: true, cancelSignaled: false });
    await expect(nextFrame(150)).rejects.toThrow("Timed out");
    ws.close();
  });

  it("stores the execution id on the held message and reports it to holders", async () => {
    await declareQueue("execid");
    const { ws, nextFrame } = openConsumer(base, "execid");
    await waitOpen(ws);
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await nextFrame();

    const { id } = await publish("execid", { data: { v: 1 } });
    await expect(nextFrame()).resolves.toMatchObject({ type: "message", id });

    const saved = await fetch(`${base}/queues/execid/messages/${id}/execution`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ executionId: "exec-123" }),
    });
    expect(saved.status).toBe(200);

    const held = (await (await fetch(`${base}/queues/execid/messages/${id}`)).json()) as Record<
      string,
      unknown
    >;
    expect(held).toMatchObject({ holder: { executionId: "exec-123" } });

    ws.send(JSON.stringify({ action: "ack", id }));
    await expect(nextFrame()).resolves.toMatchObject({ type: "acked", id });
    ws.close();
  });
});

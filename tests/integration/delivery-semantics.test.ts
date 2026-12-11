import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { ApiError } from "../../src/api/errors.js";
import { buildTestBroker, closeTestBroker, uniquePrefix, type TestBroker } from "./helpers.js";

describe("delivery semantics hardening", () => {
  let system: TestBroker;

  beforeEach(async () => {
    system = await buildTestBroker(uniquePrefix("delivery"), { SWEEPER_INTERVAL_MS: "100" });
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("preserves FIFO when upserting a ready message in the middle", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "a" });
    await system.broker.publish("q", { v: 1 }, { id: "b" });
    await system.broker.publish("q", { v: 1 }, { id: "c" });
    await system.broker.publish("q", { v: 2 }, { id: "b", upsert: true });
    const out = await system.broker.consume("q", { consumerId: "c1", count: 10 });
    expect(out.messages.map((m) => m.id)).toEqual(["a", "b", "c"]);
  });

  it("preserves FIFO when resetting a ready message's TTL to zero", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "a" });
    await system.broker.publish("q", { v: 1 }, { id: "b" });
    await system.broker.publish("q", { v: 1 }, { id: "c" });
    await system.broker.setMessageTtl("q", "b", 0);
    const out = await system.broker.consume("q", { consumerId: "c1", count: 10 });
    expect(out.messages.map((m) => m.id)).toEqual(["a", "b", "c"]);
  });

  it("redelivers requeued messages at the tail", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "a" });
    await system.broker.publish("q", { v: 1 }, { id: "b" });
    const first = await system.broker.consume("q", { consumerId: "c1", count: 1 });
    expect(first.messages[0]?.id).toBe("a");
    await system.broker.requeue("q", "a");
    const next = await system.broker.consume("q", { consumerId: "c1", count: 10 });
    expect(next.messages.map((m) => m.id)).toEqual(["b", "a"]);
  });

  it("releases a stuck dependency gate after waitForQueuesTimeoutMs", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "shared" });
    await system.broker.publish("blocker", { v: 1 }, { id: "shared", ttlMs: 60_000 });

    const held = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["blocker"],
      waitForQueuesTimeoutMs: 100,
    });
    expect(held.messages).toEqual([]);

    // Without a timeout it stays gated...
    const still = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["blocker"],
      waitForQueuesTimeoutMs: 100,
    });
    expect(still.messages).toEqual([]);

    await new Promise((r) => setTimeout(r, 150));
    const released = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["blocker"],
      waitForQueuesTimeoutMs: 100,
    });
    expect(released.messages.map((m) => m.id)).toEqual(["shared"]);
    expect(released.messages[0]?.dependencyTimedOut).toBe(true);
  });

  it("notifies dependents when consume promotes a delayed message", async () => {
    const changes: string[] = [];
    const off = system.broker.onChange((queue) => changes.push(queue));
    try {
      await system.broker.publish("q", { v: 1 }, { id: "delayed", ttlMs: 50 });
      changes.length = 0;
      await new Promise((resolve) => setTimeout(resolve, 75));
      await system.broker.consume("q", { consumerId: "c1", count: 1 });
      expect(changes).toContain("q");
    } finally {
      off();
    }
  });

  it("does not overwrite a leased dead-letter copy or leak its replacement holder", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("dlq-overwrite"), {
      MAX_DELIVERY_ATTEMPTS: "1",
      DEAD_LETTER_QUEUE: "dead",
    });
    await system.broker.publish("q", { version: 1 }, { id: "poison" });
    await system.broker.consume("q", { consumerId: "q1" });
    await system.broker.requeue("q", "poison");

    await system.broker.consume("dead", { consumerId: "dead1", noExpiry: true });
    await system.broker.publish("q", { version: 2 }, { id: "poison" });
    await system.broker.consume("q", { consumerId: "q2" });
    await system.broker.requeue("q", "poison");

    const existing = await system.broker.getMessage("dead", "q:poison");
    expect(existing.data).toEqual({ version: 1 });
    expect(existing.consumerId).toBe("dead1");
    expect((await system.broker.getMessage("q", "poison")).state).toBe("delayed");
    await system.broker.ack("dead", "q:poison");
  });

  it("replaces a waiting dead-letter copy with the latest exhausted copy", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("dlq-replace"), {
      MAX_DELIVERY_ATTEMPTS: "1",
      DEAD_LETTER_QUEUE: "dead",
    });
    await system.broker.publish("q", { version: 1 }, { id: "poison" });
    await system.broker.consume("q", { consumerId: "q1" });
    await system.broker.requeue("q", "poison");
    await system.broker.publish("q", { version: 2 }, { id: "poison" });
    await system.broker.consume("q", { consumerId: "q2" });
    const moved = await system.broker.requeue("q", "poison");
    expect(moved).toMatchObject({
      requeued: false,
      deadLettered: true,
      deadLetteredId: "q:poison",
    });
    expect((await system.broker.getMessage("dead", "q:poison")).data).toEqual({ version: 2 });
    await expect(system.broker.getMessage("q", "poison")).rejects.toMatchObject({
      code: "NOT_FOUND",
    });
  });

  it("keeps long dead-letter ids settleable within the message id limit", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("dlq-long"), {
      MAX_DELIVERY_ATTEMPTS: "1",
      DEAD_LETTER_QUEUE: "dead",
    });
    const longId = "x".repeat(500);
    await system.broker.publish("longq", { v: 1 }, { id: longId });
    await system.broker.consume("longq", { consumerId: "q1" });
    const moved = await system.broker.requeue("longq", longId);
    expect(moved.deadLettered).toBe(true);
    expect(moved.deadLetteredId).toHaveLength(500);
    const copy = await system.broker.getMessage("dead", moved.deadLetteredId ?? "");
    expect(copy.id).toBe(moved.deadLetteredId);
    await system.broker.consume("dead", { consumerId: "d1" });
    await system.broker.ack("dead", moved.deadLetteredId ?? "");
  });

  it("keeps multibyte long dead-letter ids addressable", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("dlq-unicode"), {
      MAX_DELIVERY_ATTEMPTS: "1",
      DEAD_LETTER_QUEUE: "dead",
    });
    const longId = "é".repeat(300);
    await system.broker.publish("longq", { v: 1 }, { id: longId });
    await system.broker.consume("longq", { consumerId: "q1" });
    const moved = await system.broker.requeue("longq", longId);
    expect(moved.deadLettered).toBe(true);
    const destId = moved.deadLetteredId ?? "";
    expect(Buffer.byteLength(destId, "utf8")).toBeLessThanOrEqual(500);
    const copy = await system.broker.getMessage("dead", destId);
    expect(copy.id).toBe(destId);
    await system.broker.consume("dead", { consumerId: "d1" });
    await system.broker.ack("dead", destId, { consumerId: "d1", deliveryCount: 2 });
  });

  it("moves exhausted messages to a dead-letter queue", async () => {
    // build a separate system with caps
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("dlq"), {
      SWEEPER_INTERVAL_MS: "100",
      MAX_DELIVERY_ATTEMPTS: "2",
      DEAD_LETTER_QUEUE: "dead",
    });
    await system.broker.publish("q", { v: 1 }, { id: "poison" });

    // delivery 1
    const one = await system.broker.consume("q", { consumerId: "c1", visibilityTimeoutMs: 100 });
    expect(one.messages).toHaveLength(1);
    // visibility expiry -> redelivery (delivery 2)
    await new Promise((r) => setTimeout(r, 150));
    const two = await system.broker.consume("q", { consumerId: "c2", visibilityTimeoutMs: 100 });
    expect(two.messages[0]?.deliveryCount).toBe(2);
    // second failure reclaims -> now at cap -> DLQ
    await new Promise((r) => setTimeout(r, 150));
    await system.broker.sweep("q");

    expect((await system.broker.getQueue("q")).ready).toBe(0);
    const moved = await system.broker.getMessage("dead", "q:poison");
    expect(moved.deliveryCount).toBe(2);
    expect(moved.state).toBe("ready");
    const dlq = await system.broker.consume("dead", { consumerId: "d1", count: 10 });
    expect(dlq.messages.map((m) => m.id)).toEqual(["q:poison"]);
    expect((await system.broker.getQueue("q")).deadLettered).toBe(1);
  });

  it("caps queue length when MAX_QUEUE_LENGTH is set", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("cap"), { MAX_QUEUE_LENGTH: "2" });
    await system.broker.publish("q", { v: 1 }, { id: "a" });
    await system.broker.publish("q", { v: 1 }, { id: "b" });
    await expectCode(system.broker.publish("q", { v: 1 }, { id: "c" }), "SERVICE_UNAVAILABLE");
    // upsert of an existing id is still allowed at capacity
    await system.broker.publish("q", { v: 9 }, { id: "a", upsert: true });
  });
});

async function expectCode(promise: Promise<unknown>, code: string): Promise<void> {
  try {
    await promise;
  } catch (err) {
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).code).toBe(code);
    return;
  }
  throw new Error(`Expected ${code}`);
}

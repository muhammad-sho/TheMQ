import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { ApiError } from "../../src/api/errors.js";
import {
  buildTestBroker,
  closeTestBroker,
  uniquePrefix,
  waitFor,
  type TestBroker,
} from "./helpers.js";

async function expectCode(promise: Promise<unknown>, code: string): Promise<ApiError> {
  try {
    await promise;
  } catch (err) {
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).code).toBe(code);
    return err as ApiError;
  }
  throw new Error(`Expected ApiError ${code} but the call succeeded`);
}

describe("broker queues", () => {
  let system: TestBroker;
  let prefix: string;

  beforeEach(async () => {
    prefix = uniquePrefix("queues");
    system = await buildTestBroker(prefix);
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("declares queues idempotently and lists them", async () => {
    const first = await system.broker.declareQueue("orders");
    expect(first).toEqual({ queue: "orders", created: true });
    const second = await system.broker.declareQueue("orders");
    expect(second.created).toBe(false);

    const queues = await system.broker.listQueues();
    expect(queues).toEqual({
      queues: [{ queue: "orders", ready: 0, delayed: 0, unacked: 0, consumers: 0 }],
      truncated: false,
    });
  });

  it("returns NOT_FOUND for unknown queues", async () => {
    await expectCode(system.broker.getQueue("missing"), "NOT_FOUND");
    await expectCode(system.broker.deleteQueue("missing"), "NOT_FOUND");
    await expectCode(system.broker.consume("missing"), "NOT_FOUND");
  });

  it("maps a dead backend to SERVICE_UNAVAILABLE, not INTERNAL_ERROR", async () => {
    await system.broker.publish("q", { n: 1 }, { id: "msg_probe" });
    await system.connections.closeAll();
    await expectCode(system.broker.listQueues(), "SERVICE_UNAVAILABLE");
    await expectCode(system.broker.getQueue("q"), "SERVICE_UNAVAILABLE");
  });

  it("publishes implicitly declare the queue", async () => {
    await system.broker.publish("auto", { message: "hello" }, { id: "msg_auto" });
    const stats = await system.broker.getQueue("auto");
    expect(stats.ready).toBe(1);
    expect(stats.published).toBe(1);
  });

  it("deletes a queue with all its messages", async () => {
    await system.broker.publish("temp", { n: 1 }, { id: "msg_t1" });
    await system.broker.publish("temp", { n: 2 }, { id: "msg_t2", ttlMs: 60_000 });
    await system.broker.consume("temp", { consumerId: "c1" });
    await system.broker.deleteQueue("temp");
    await expectCode(system.broker.getQueue("temp"), "NOT_FOUND");
    expect(await system.broker.listQueues()).toEqual({ queues: [], truncated: false });
    await expectCode(system.broker.consume("temp"), "NOT_FOUND");
  });

  it("supports queue names with spaces and glob characters", async () => {
    await system.broker.publish("my queue", { a: 1 }, { id: "msg_space" });
    await system.broker.publish("q*test[1]", { b: 2 }, { id: "msg_glob" });
    const names = (await system.broker.listQueues()).queues.map((q) => q.queue).sort();
    expect(names).toEqual(["my queue", "q*test[1]"]);
    await system.broker.deleteQueue("q*test[1]");
    await expectCode(system.broker.getQueue("q*test[1]"), "NOT_FOUND");
    expect((await system.broker.getQueue("my queue")).ready).toBe(1);
  });
});

describe("broker publish/consume/ack", () => {
  let system: TestBroker;

  beforeEach(async () => {
    system = await buildTestBroker(uniquePrefix("flow"), { SWEEPER_INTERVAL_MS: "100" });
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("delivers messages FIFO with the {id, data} shape", async () => {
    for (let i = 0; i < 5; i += 1) {
      await system.broker.publish("q", { message: `m${String(i)}` }, { id: `msg_m${String(i)}` });
    }
    const result = await system.broker.consume("q", { consumerId: "c1", count: 5 });
    expect(result.consumerId).toBe("c1");
    expect(result.messages.map((m) => m.data)).toEqual([
      { message: "m0" },
      { message: "m1" },
      { message: "m2" },
      { message: "m3" },
      { message: "m4" },
    ]);
    for (const m of result.messages) {
      expect(m.id).toMatch(/^msg_/);
      expect(m.deliveryCount).toBe(1);
      expect(m.redelivered).toBe(false);
    }
    expect((await system.broker.getQueue("q")).unacked).toBe(5);
  });

  it("supports explicit ids and rejects duplicates", async () => {
    await system.broker.publish("q", { message: "hello" }, { id: "msg_123" });
    const err = await expectCode(
      system.broker.publish("q", { message: "again" }, { id: "msg_123" }),
      "CONFLICT",
    );
    expect(err.resource).toMatchObject({ type: "message", id: "msg_123", queue: "q" });
  });

  it("upserts an existing ready message with new data, keeping one copy", async () => {
    const first = await system.broker.publish("q", { v: 1 }, { id: "msg_up" });
    expect(first.upserted).toBe(false);
    const second = await system.broker.publish("q", { v: 2 }, { id: "msg_up", upsert: true });
    expect(second.upserted).toBe(true);
    expect(second.createdAt).toBe(first.createdAt);

    const inspected = await system.broker.getMessage("q", "msg_up");
    expect(inspected.data).toEqual({ v: 2 });
    expect(inspected.state).toBe("ready");
    expect(inspected.deliveryCount).toBe(0);

    const consumed = await system.broker.consume("q", { consumerId: "c1", count: 5 });
    expect(consumed.messages.map((m) => m.id)).toEqual(["msg_up"]);
    expect(consumed.messages[0]?.data).toEqual({ v: 2 });
  });

  it("upsert moves messages between ready and delayed with the new TTL", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_move", ttlMs: 60_000 });
    expect((await system.broker.getQueue("q")).delayed).toBe(1);

    const released = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_move", ttlMs: 0, upsert: true },
    );
    expect(released).toMatchObject({ upserted: true, state: "ready" });
    const stats = await system.broker.getQueue("q");
    expect(stats).toMatchObject({ ready: 1, delayed: 0 });

    const hidden = await system.broker.publish(
      "q",
      { v: 3 },
      { id: "msg_move", ttlMs: 60_000, upsert: true },
    );
    expect(hidden).toMatchObject({ upserted: true, state: "delayed" });
    expect((await system.broker.consume("q", { consumerId: "c1" })).messages).toHaveLength(0);
  });

  it("upsert on a missing id creates the message", async () => {
    const created = await system.broker.publish("q", { v: 1 }, { id: "msg_new", upsert: true });
    expect(created.upserted).toBe(false);
    expect((await system.broker.getQueue("q")).ready).toBe(1);
  });

  it("upsert alone on a leased message conflicts; leased needs ifProcessing", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_lease" });
    await system.broker.consume("q", { consumerId: "c1" });
    await expectCode(
      system.broker.publish("q", { v: 2 }, { id: "msg_lease", upsert: true }),
      "CONFLICT",
    );
    await expectCode(
      system.broker.publish("q", { v: 2 }, { id: "msg_lease", ifProcessing: "error" }),
      "CONFLICT",
    );
    // Nothing was settled or replaced by either attempt.
    const held = await system.broker.getMessage("q", "msg_lease");
    expect(held).toMatchObject({ state: "unacked", data: { v: 1 }, consumerId: "c1" });
  });

  it("ifProcessing never skips or replaces a waiting message", async () => {
    // The reported bug: skip must not swallow a delayed (not leased)
    // duplicate. Waiting messages are governed by upsert alone.
    await system.broker.publish("q", { v: 1 }, { id: "msg_wait", ttlMs: 60_000 });
    for (const policy of ["skip", "requeue", "cancel_requeue"] as const) {
      await expectCode(
        system.broker.publish("q", { v: 2 }, { id: "msg_wait", ifProcessing: policy }),
        "CONFLICT",
      );
    }
    const waiting = await system.broker.getMessage("q", "msg_wait");
    expect(waiting).toMatchObject({ state: "delayed", data: { v: 1 }, deliveryCount: 0 });
    // With upsert, the waiting message is updated in place and no
    // leased policy applies.
    const updated = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_wait", ttlMs: 0, upsert: true, ifProcessing: "skip" },
    );
    expect(updated).toMatchObject({ upserted: true, skipped: false, state: "ready" });
    expect(updated.ifProcessingApplied).toBeUndefined();
    expect((await system.broker.getMessage("q", "msg_wait")).data).toEqual({ v: 2 });
  });

  it("upsert wins for waiting messages even when ifProcessing is set", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_wait_up" });
    const updated = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_wait_up", upsert: true, ifProcessing: "requeue" },
    );
    expect(updated).toMatchObject({ upserted: true, skipped: false, deliveryCount: 0 });
    expect(updated.ifProcessingApplied).toBeUndefined();
  });

  it("skips only a leased message and leaves the lease intact", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_skipl" });
    await system.broker.consume("q", { consumerId: "c1" });
    for (const extra of [{}, { upsert: true }] as const) {
      const skipped = await system.broker.publish(
        "q",
        { v: 2 },
        { id: "msg_skipl", ifProcessing: "skip", ...extra },
      );
      expect(skipped).toMatchObject({ skipped: true, upserted: false, state: "unacked" });
    }
    // The message still acks afterwards: nothing was disturbed.
    const held = await system.broker.getMessage("q", "msg_skipl");
    expect(held).toMatchObject({ state: "unacked", data: { v: 1 }, consumerId: "c1" });
    await system.broker.ack("q", "msg_skipl");
    expect((await system.broker.getQueue("q")).unacked).toBe(0);
  });

  it("ifProcessing on a missing id publishes normally", async () => {
    for (const [id, policy] of [
      ["msg_new_skip", "skip"],
      ["msg_new_req", "requeue"],
      ["msg_new_creq", "cancel_requeue"],
    ] as const) {
      const created = await system.broker.publish("q", { v: 1 }, { id, ifProcessing: policy });
      expect(created).toMatchObject({ skipped: false, upserted: false, state: "ready" });
      expect(created.ifProcessingApplied).toBeUndefined();
    }
  });

  it("requeue ifProcessing settles the lease with new data at a fresh delivery count", async () => {
    const first = await system.broker.publish("q", { v: 1 }, { id: "msg_req" });
    await system.broker.consume("q", { consumerId: "c1" });
    await system.broker.setExecutionId("q", "msg_req", "exec-9", "c1");
    const before = await system.broker.getQueue("q");
    const replaced = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_req", ifProcessing: "requeue" },
    );
    expect(replaced).toMatchObject({
      upserted: true,
      skipped: false,
      state: "ready",
      deliveryCount: 0,
      ifProcessingApplied: "requeue",
      holderConsumerId: "c1",
      holderExecutionId: "exec-9",
    });
    expect(replaced.createdAt).toBe(first.createdAt);
    const waiting = await system.broker.getMessage("q", "msg_req");
    expect(waiting).toMatchObject({
      state: "ready",
      data: { v: 2 },
      deliveryCount: 0,
      consumerId: null,
      executionId: null,
    });
    const stats = await system.broker.getQueue("q");
    expect(stats.unacked).toBe(before.unacked - 1);
    expect(stats.requeued).toBe(before.requeued + 1);
    // Fresh count: the next delivery is a first delivery again.
    const consumed = await system.broker.consume("q", { consumerId: "c2" });
    expect(consumed.messages).toHaveLength(1);
    expect(consumed.messages[0]).toMatchObject({ deliveryCount: 1, redelivered: false });
    expect(consumed.messages[0]?.data).toEqual({ v: 2 });
  });

  it("requeue ifProcessing honors the new delay", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_req_delay" });
    await system.broker.consume("q", { consumerId: "c1" });
    const replaced = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_req_delay", ttlMs: 60_000, ifProcessing: "requeue" },
    );
    expect(replaced).toMatchObject({ state: "delayed", deliveryCount: 0 });
    expect((await system.broker.consume("q", { consumerId: "c1" })).messages).toHaveLength(0);
  });

  it("cancel_requeue ifProcessing preserves the delivery count and reports the holder", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_creq" });
    await system.broker.consume("q", { consumerId: "c1" });
    await system.broker.requeue("q", "msg_creq");
    await system.broker.consume("q", { consumerId: "c1" });
    const held = await system.broker.getMessage("q", "msg_creq");
    expect(held.deliveryCount).toBe(2);
    await system.broker.setExecutionId("q", "msg_creq", "exec-7", "c1");
    const replaced = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_creq", ttlMs: 60_000, ifProcessing: "cancel_requeue" },
    );
    expect(replaced).toMatchObject({
      state: "delayed",
      deliveryCount: 2,
      ifProcessingApplied: "cancel_requeue",
      holderConsumerId: "c1",
      holderExecutionId: "exec-7",
    });
    const waiting = await system.broker.getMessage("q", "msg_creq");
    expect(waiting).toMatchObject({
      state: "delayed",
      data: { v: 2 },
      deliveryCount: 2,
      consumerId: null,
    });
    // Same count preserved: promoting the delay (without an upsert,
    // which would reset the count) redelivers at count+1.
    await system.broker.setMessageTtl("q", "msg_creq", 0);
    const consumed = await system.broker.consume("q", { consumerId: "c2" });
    expect(consumed.messages[0]).toMatchObject({ deliveryCount: 3, redelivered: true });
  });

  it("cancel_requeue at the delivery cap dead-letters the new data; requeue resets past it", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("pub-dlq"), {
      MAX_DELIVERY_ATTEMPTS: "1",
      DEAD_LETTER_QUEUE: "dead",
    });
    await system.broker.publish("q", { v: 1 }, { id: "msg_cap" });
    await system.broker.consume("q", { consumerId: "c1" });
    await system.broker.setExecutionId("q", "msg_cap", "exec-cap", "c1");
    const moved = await system.broker.publish(
      "q",
      { v: 2 },
      { id: "msg_cap", ifProcessing: "cancel_requeue" },
    );
    expect(moved).toMatchObject({
      deadLettered: true,
      deadLetterQueue: "dead",
      deadLetteredId: "q:msg_cap",
      deliveryCount: 1,
      ifProcessingApplied: "cancel_requeue",
      holderConsumerId: "c1",
      holderExecutionId: "exec-cap",
    });
    await expectCode(system.broker.getMessage("q", "msg_cap"), "NOT_FOUND");
    expect(await system.broker.getMessage("dead", "q:msg_cap")).toMatchObject({
      data: { v: 2 },
      deliveryCount: 1,
      state: "ready",
    });
    expect((await system.broker.getQueue("q")).deadLettered).toBe(1);

    // Plain requeue resets the count, so the cap never applies to it.
    await system.broker.publish("q", { v: 3 }, { id: "msg_fresh" });
    await system.broker.consume("q", { consumerId: "c1" });
    const replaced = await system.broker.publish(
      "q",
      { v: 4 },
      { id: "msg_fresh", ifProcessing: "requeue" },
    );
    expect(replaced.deadLettered).toBeUndefined();
    expect(replaced).toMatchObject({ state: "ready", deliveryCount: 0 });
    expect((await system.broker.getQueue("q")).deadLettered).toBe(1);
  });

  it("cancel_requeue at the cap keeps the copy queued while its DLQ copy is leased", async () => {
    await closeTestBroker(system);
    system = await buildTestBroker(uniquePrefix("pub-dlq-park"), {
      MAX_DELIVERY_ATTEMPTS: "1",
      DEAD_LETTER_QUEUE: "dead",
    });
    // Exhaust one copy into the DLQ and lease the DLQ copy.
    await system.broker.publish("q", { v: 1 }, { id: "poison" });
    await system.broker.consume("q", { consumerId: "q1" });
    await system.broker.requeue("q", "poison");
    await system.broker.consume("dead", { consumerId: "dead1", noExpiry: true });
    // A fresh copy of the same id reaches the cap in the source queue.
    await system.broker.publish("q", { v: 2 }, { id: "poison" });
    await system.broker.consume("q", { consumerId: "q1" });
    const replaced = await system.broker.publish(
      "q",
      { v: 3 },
      { id: "poison", ifProcessing: "cancel_requeue" },
    );
    // The leased DLQ copy must not be overwritten: the replacement
    // stays in the source queue on the publish terms instead.
    expect(replaced.deadLettered).toBeUndefined();
    expect(replaced).toMatchObject({
      state: "ready",
      deliveryCount: 1,
      ifProcessingApplied: "cancel_requeue",
      holderConsumerId: "q1",
    });
    expect(await system.broker.getMessage("q", "poison")).toMatchObject({
      data: { v: 3 },
      deliveryCount: 1,
      state: "ready",
    });
    expect(await system.broker.getMessage("dead", "q:poison")).toMatchObject({
      data: { v: 1 },
      consumerId: "dead1",
    });
  });

  it("shares work across competing consumers without duplicates", async () => {
    for (let i = 0; i < 10; i += 1) {
      await system.broker.publish("q", { n: i }, { id: `msg_w${String(i)}` });
    }
    const [a, b] = await Promise.all([
      system.broker.consume("q", { consumerId: "a", count: 10 }),
      system.broker.consume("q", { consumerId: "b", count: 10 }),
    ]);
    const ids = [...a.messages, ...(b?.messages ?? [])].map((m) => m.id);
    expect(new Set(ids).size).toBe(10);
    expect((await system.broker.getQueue("q")).ready).toBe(0);
  });

  it("enforces prefetch per consumer", async () => {
    for (let i = 0; i < 5; i += 1) {
      await system.broker.publish("q", { n: i }, { id: `msg_p${String(i)}` });
    }
    const first = await system.broker.consume("q", { consumerId: "c1", count: 10, prefetch: 2 });
    expect(first.messages).toHaveLength(2);
    const second = await system.broker.consume("q", { consumerId: "c1", count: 10 });
    expect(second.messages).toHaveLength(0);
    await system.broker.ack("q", first.messages[0]?.id ?? "");
    const third = await system.broker.consume("q", { consumerId: "c1", count: 10 });
    expect(third.messages).toHaveLength(1);
  });

  it("acks remove messages by queue and id alone", async () => {
    const published = await system.broker.publish("q", { message: "hello" }, { id: "msg_ack" });
    // Waiting messages cannot be settled.
    await expectCode(system.broker.ack("q", published.id), "CONFLICT");
    await system.broker.consume("q", { consumerId: "owner" });
    // No ownership check: queue + id settle any holder's lease.
    const acked = await system.broker.ack("q", published.id);
    expect(acked.deliveries).toBe(1);
    await expectCode(system.broker.ack("q", published.id), "NOT_FOUND");
    await expectCode(system.broker.getMessage("q", published.id), "NOT_FOUND");
    expect((await system.broker.getQueue("q")).acked).toBe(1);
    await expectCode(system.broker.ack("q", "msg_missing"), "NOT_FOUND");
  });

  it("rejects stale ack/requeue attempts that do not match the lease incarnation", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_fence" });
    await system.broker.consume("q", { consumerId: "owner-1" });
    await expectCode(
      system.broker.ack("q", "msg_fence", { consumerId: "someone-else", deliveryCount: 1 }),
      "CONFLICT",
    );
    await expectCode(
      system.broker.requeue("q", "msg_fence", { consumerId: "owner-1", deliveryCount: 99 }),
      "CONFLICT",
    );
    const requeued = await system.broker.requeue("q", "msg_fence", {
      consumerId: "owner-1",
      deliveryCount: 1,
    });
    expect(requeued.requeued).toBe(true);
    const again = await system.broker.consume("q", { consumerId: "owner-2" });
    expect(again.messages[0]?.deliveryCount).toBe(2);
    await system.broker.ack("q", "msg_fence", { consumerId: "owner-2", deliveryCount: 2 });
  });

  it("requeues leased messages for redelivery", async () => {
    await system.broker.publish("q", { message: "hello" }, { id: "msg_rq" });
    const first = await system.broker.consume("q", { consumerId: "c1" });
    const id = first.messages[0]?.id ?? "";
    const requeued = await system.broker.requeue("q", id);
    expect(requeued).toMatchObject({ requeued: true, state: "ready", deliveries: 1 });
    const stats = await system.broker.getQueue("q");
    expect(stats.ready).toBe(1);
    expect(stats.unacked).toBe(0);
    const second = await system.broker.consume("q", { consumerId: "c2" });
    expect(second.messages[0]?.id).toBe(id);
    expect(second.messages[0]?.deliveryCount).toBe(2);
    expect(second.messages[0]?.redelivered).toBe(true);
  });

  it("requeues with a new payload on the same id", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_edit" });
    await system.broker.consume("q", { consumerId: "c1" });
    const requeued = await system.broker.requeue("q", "msg_edit", { data: { v: 2 } });
    expect(requeued).toMatchObject({ requeued: true, state: "ready", deliveries: 1 });
    expect(await system.broker.getMessage("q", "msg_edit")).toMatchObject({
      data: { v: 2 },
      state: "ready",
    });
    const second = await system.broker.consume("q", { consumerId: "c2" });
    expect(second.messages[0]).toMatchObject({
      id: "msg_edit",
      data: { v: 2 },
      deliveryCount: 2,
      redelivered: true,
    });
  });

  it("requeues with a delay as a delayed message", async () => {
    await system.broker.publish("q", { message: "later" }, { id: "msg_delay" });
    await system.broker.consume("q", { consumerId: "c1" });
    const before = Date.now();
    const requeued = await system.broker.requeue("q", "msg_delay", { ttlMs: 400 });
    expect(requeued.state).toBe("delayed");
    expect(requeued.availableAt).toBeGreaterThanOrEqual(before + 400);
    expect((await system.broker.consume("q", { consumerId: "c2" })).messages).toHaveLength(0);
    await waitFor(
      async () => (await system.broker.consume("q", { consumerId: "c2" })).messages.length === 1,
      { label: "requeue delay redelivery" },
    );
    const inspected = await system.broker.getMessage("q", "msg_delay");
    expect(inspected.deliveryCount).toBeGreaterThanOrEqual(2);
  });

  it("requeues with a new payload and a delay together", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "msg_both" });
    await system.broker.consume("q", { consumerId: "c1" });
    const requeued = await system.broker.requeue("q", "msg_both", {
      data: { v: 9 },
      ttlMs: 300,
    });
    expect(requeued).toMatchObject({ requeued: true, state: "delayed" });
    let redelivered: { id: string; data: unknown } | undefined;
    await waitFor(
      async () => {
        const found = await system.broker.consume("q", { consumerId: "c2" });
        if (found.messages.length === 1) {
          redelivered = found.messages[0];
          return true;
        }
        return false;
      },
      { label: "edited delay redelivery" },
    );
    expect(redelivered).toMatchObject({ id: "msg_both", data: { v: 9 } });
  });

  it("requeue rejects missing and non-leased messages", async () => {
    await expectCode(system.broker.requeue("q", "msg_missing"), "NOT_FOUND");
    await system.broker.publish("q", { message: "waiting" }, { id: "msg_wait" });
    // Waiting messages are edited with upsert, never requeued.
    await expectCode(system.broker.requeue("q", "msg_wait"), "CONFLICT");
    await expectCode(system.broker.requeue("q", "msg_wait", { ttlMs: 100 }), "CONFLICT");
  });

  it("redelivers unacked messages after the visibility timeout", async () => {
    await system.broker.publish("q", { message: "hello" }, { id: "msg_vis" });
    const first = await system.broker.consume("q", {
      consumerId: "c1",
      visibilityTimeoutMs: 300,
    });
    const id = first.messages[0]?.id ?? "";
    await waitFor(
      async () => (await system.broker.consume("q", { consumerId: "c2" })).messages.length === 1,
      { label: "visibility expiry redelivery" },
    );
    const second = await system.broker.consume("q", { consumerId: "c2" });
    // Either the waitFor poll or this call got the redelivery.
    const redelivered = second.messages.length === 1 ? second.messages[0] : undefined;
    expect(redelivered?.id ?? id).toBe(id);
    const inspected = await system.broker.getMessage("q", id);
    expect(inspected.deliveryCount).toBeGreaterThanOrEqual(2);
    expect(inspected.state).toBe("unacked");
  });

  it("holds noExpiry leases past sweeps without redelivery", async () => {
    await system.broker.publish("q", { message: "hello" }, { id: "msg_hold" });
    const first = await system.broker.consume("q", { consumerId: "c1", noExpiry: true });
    expect(first.messages[0]?.visibleAt).toBe(0);
    // Sweep repeatedly: a deadline-free lease must never be reclaimed.
    for (let i = 0; i < 3; i += 1) {
      const swept = await system.broker.sweep("q");
      expect(swept.reclaimed).toBe(0);
    }
    expect((await system.broker.getQueue("q")).unacked).toBe(1);
    expect((await system.broker.consume("q", { consumerId: "c2" })).messages).toHaveLength(0);
    // The hold settles normally.
    await system.broker.ack("q", "msg_hold");
    expect((await system.broker.getQueue("q")).unacked).toBe(0);
  });

  it("requeueOrphanedLeases recovers every leased message, then reports none", async () => {
    await system.broker.publish("q", { n: 1 }, { id: "msg_o1" });
    await system.broker.publish("q", { n: 2 }, { id: "msg_o2" });
    await system.broker.consume("q", { consumerId: "dead-conn", count: 2, noExpiry: true });
    expect((await system.broker.getQueue("q")).unacked).toBe(2);
    const recovered = await system.broker.requeueOrphanedLeases("q");
    expect(recovered.requeued).toBe(2);
    const stats = await system.broker.getQueue("q");
    expect(stats).toMatchObject({ ready: 2, unacked: 0 });
    // Recovery is RabbitMQ-restart style: redelivered with a bumped count.
    const next = await system.broker.consume("q", { consumerId: "c2", count: 2 });
    expect(next.messages).toHaveLength(2);
    for (const message of next.messages) {
      expect(message.deliveryCount).toBe(2);
      expect(message.redelivered).toBe(true);
    }
    expect((await system.broker.getQueue("q")).unacked).toBe(2);
    // With nothing leased, recovery reports zero.
    await system.broker.ack("q", "msg_o1");
    await system.broker.ack("q", "msg_o2");
    expect((await system.broker.requeueOrphanedLeases("q")).requeued).toBe(0);
    await expectCode(system.broker.requeueOrphanedLeases("missing"), "NOT_FOUND");
  });

  it("cancelling a consumer requeues its leases", async () => {
    for (let i = 0; i < 3; i += 1) {
      await system.broker.publish("q", { n: i }, { id: `msg_c${String(i)}` });
    }
    await system.broker.consume("q", { consumerId: "c1", count: 3 });
    const cancelled = await system.broker.cancelConsumer("q", "c1");
    expect(cancelled.requeued).toBe(3);
    const stats = await system.broker.getQueue("q");
    expect(stats.ready).toBe(3);
    expect(stats.unacked).toBe(0);
    // Cancelling again is idempotent.
    expect((await system.broker.cancelConsumer("q", "c1")).requeued).toBe(0);
    const next = await system.broker.consume("q", { consumerId: "c2", count: 3 });
    expect(next.messages).toHaveLength(3);
  });
});

describe("broker delete + TTL", () => {
  let system: TestBroker;

  beforeEach(async () => {
    system = await buildTestBroker(uniquePrefix("ttl"), { SWEEPER_INTERVAL_MS: "100" });
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("deletes waiting messages but not leased ones", async () => {
    const keep = await system.broker.publish("q", { n: "keep" }, { id: "msg_keep" });
    const drop = await system.broker.publish("q", { n: "drop" }, { id: "msg_drop" });
    await system.broker.deleteMessage("q", drop.id);
    await expectCode(system.broker.getMessage("q", drop.id), "NOT_FOUND");
    const consumed = await system.broker.consume("q", { consumerId: "c1", count: 5 });
    expect(consumed.messages.map((m) => m.id)).toEqual([keep.id]);
    await expectCode(system.broker.deleteMessage("q", keep.id), "CONFLICT");
    await expectCode(system.broker.deleteMessage("q", "msg_missing"), "NOT_FOUND");
  });

  it("hides published messages until their TTL passes, then delivers them", async () => {
    await system.broker.publish("q", { message: "later" }, { id: "msg_later", ttlMs: 400 });
    expect((await system.broker.consume("q", { consumerId: "c1" })).messages).toHaveLength(0);
    expect((await system.broker.getQueue("q")).delayed).toBe(1);
    await waitFor(
      async () => (await system.broker.consume("q", { consumerId: "c1" })).messages.length === 1,
      { label: "TTL expiry delivery" },
    );
    const stats = await system.broker.getQueue("q");
    expect(stats.delayed).toBe(0);
  });

  it("resets a ready message's TTL and makes it delayed", async () => {
    const published = await system.broker.publish("q", { message: "hello" }, { id: "msg_rt" });
    const changed = await system.broker.setMessageTtl("q", published.id, 60_000);
    expect(changed.state).toBe("delayed");
    expect(changed.availableAt).toBeGreaterThan(Date.now());
    expect((await system.broker.consume("q", { consumerId: "c1" })).messages).toHaveLength(0);
    const inspected = await system.broker.getMessage("q", published.id);
    expect(inspected.state).toBe("delayed");
  });

  it("availableAt is exactly now + ttlMs (milliseconds, never scaled)", async () => {
    const before = Date.now();
    const published = await system.broker.publish(
      "q",
      { message: "hello" },
      { id: "msg_ttl_exact", ttlMs: 10_000 },
    );
    const after = Date.now();
    expect(published.state).toBe("delayed");
    expect(published.availableAt).toBeGreaterThanOrEqual(before + 10_000);
    expect(published.availableAt).toBeLessThanOrEqual(after + 10_000);
    const stored = await system.broker.getMessage("q", "msg_ttl_exact");
    expect(stored.availableAt).toBe(published.availableAt);
  });

  it("a TTL of zero makes a delayed message immediately available", async () => {
    const published = await system.broker.publish(
      "q",
      { message: "hello" },
      { id: "msg_z", ttlMs: 60_000 },
    );
    const changed = await system.broker.setMessageTtl("q", published.id, 0);
    expect(changed.state).toBe("ready");
    const consumed = await system.broker.consume("q", { consumerId: "c1" });
    expect(consumed.messages.map((m) => m.id)).toEqual([published.id]);
  });

  it("rejects TTL changes on leased or missing messages", async () => {
    const published = await system.broker.publish("q", { message: "hello" }, { id: "msg_lc" });
    await system.broker.consume("q", { consumerId: "c1" });
    await expectCode(system.broker.setMessageTtl("q", published.id, 1000), "CONFLICT");
    await expectCode(system.broker.setMessageTtl("q", "msg_missing", 1000), "NOT_FOUND");
  });

  it("TTL expiry does not delete the message — it becomes consumable", async () => {
    await system.broker.publish("q", { message: "hello" }, { id: "msg_exp", ttlMs: 300 });
    await waitFor(async () => (await system.broker.getQueue("q")).delayed === 0, {
      label: "sweeper promotion",
    });
    const consumed = await system.broker.consume("q", { consumerId: "c1" });
    expect(consumed.messages).toHaveLength(1);
    expect(consumed.messages[0]?.data).toEqual({ message: "hello" });
  });
});

describe("broker dependency gate", () => {
  let system: TestBroker;
  let prefix: string;

  beforeEach(async () => {
    prefix = uniquePrefix("gate");
    system = await buildTestBroker(prefix);
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("withholds a message while another queue has the same id ready", async () => {
    await system.broker.publish("primary", { n: 1 }, { id: "shared" });
    await system.broker.publish("fallback", { n: 1 }, { id: "shared" });

    const held = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["fallback"],
    });
    expect(held.messages).toEqual([]);

    const [leased] = (await system.broker.consume("fallback", { consumerId: "c2" })).messages;
    expect(leased?.id).toBe("shared");
    await system.broker.ack("fallback", "shared");

    const delivered = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["fallback"],
    });
    expect(delivered.messages.map((m) => m.id)).toEqual(["shared"]);
  });

  it("releases only after every listed queue no longer has the id", async () => {
    await system.broker.publish("primary", { n: 1 }, { id: "shared" });
    await system.broker.publish("one", { n: 1 }, { id: "shared" });
    await system.broker.publish("two", { n: 1 }, { id: "shared" });

    await system.broker.consume("one", { consumerId: "c1" });
    await system.broker.consume("two", { consumerId: "c2" });

    const held = await system.broker.consume("primary", {
      consumerId: "c3",
      waitForQueues: ["one", "two"],
    });
    expect(held.messages).toEqual([]);

    await system.broker.ack("one", "shared");
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c3",
          waitForQueues: ["one", "two"],
        })
      ).messages,
    ).toEqual([]);

    await system.broker.ack("two", "shared");
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c3",
          waitForQueues: ["one", "two"],
        })
      ).messages.map((m) => m.id),
    ).toEqual(["shared"]);
  });

  it("ignores copies with a different id and queues that do not exist", async () => {
    await system.broker.publish("primary", { n: 1 }, { id: "shared" });
    await system.broker.publish("fallback", { n: 2 }, { id: "other" });

    const delivered = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["fallback", "never-declared"],
    });
    expect(delivered.messages.map((m) => m.id)).toEqual(["shared"]);
  });

  it("holds a delayed copy until it is deleted", async () => {
    await system.broker.publish("primary", { n: 1 }, { id: "shared" });
    await system.broker.publish("fallback", { n: 1 }, { id: "shared", ttlMs: 60_000 });

    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c1",
          waitForQueues: ["fallback"],
        })
      ).messages,
    ).toEqual([]);

    await system.broker.deleteMessage("fallback", "shared");
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c1",
          waitForQueues: ["fallback"],
        })
      ).messages.map((m) => m.id),
    ).toEqual(["shared"]);
  });

  it("gates per message: later ungated messages deliver while gated ones wait in order", async () => {
    await system.broker.publish("primary", { n: 1 }, { id: "blocked-1" });
    await system.broker.publish("primary", { n: 2 }, { id: "free" });
    await system.broker.publish("primary", { n: 3 }, { id: "blocked-2" });
    await system.broker.publish("fallback", { n: 1 }, { id: "blocked-1" });
    await system.broker.publish("fallback", { n: 3 }, { id: "blocked-2" });

    const first = await system.broker.consume("primary", {
      consumerId: "c1",
      count: 10,
      waitForQueues: ["fallback"],
    });
    expect(first.messages.map((m) => m.id)).toEqual(["free"]);
    // Gated messages are still waiting, unleased and in publish order.
    expect(await system.broker.getQueue("primary")).toMatchObject({ ready: 2, unacked: 1 });

    await system.broker.consume("fallback", { consumerId: "c2", count: 10 });
    await system.broker.ack("fallback", "blocked-1");
    await system.broker.ack("fallback", "blocked-2");

    const delivered = await system.broker.consume("primary", {
      consumerId: "c1",
      count: 10,
      waitForQueues: ["fallback"],
    });
    expect(delivered.messages.map((m) => m.id)).toEqual(["blocked-1", "blocked-2"]);
  });

  it("never blocks on the consumer's own queue", async () => {
    await system.broker.publish("primary", { n: 1 }, { id: "shared" });
    const delivered = await system.broker.consume("primary", {
      consumerId: "c1",
      waitForQueues: ["primary"],
    });
    expect(delivered.messages.map((m) => m.id)).toEqual(["shared"]);
  });
});

import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { buildTestBroker, closeTestBroker, uniquePrefix, type TestBroker } from "./helpers.js";

describe("waitForQueues dynamic data matching", () => {
  let system: TestBroker;

  beforeEach(async () => {
    system = await buildTestBroker(uniquePrefix("wfdm"), { SWEEPER_INTERVAL_MS: "100" });
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("preserves string form (same message id)", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "shared" });
    await system.broker.publish("Q", { v: 1 }, { id: "shared" });
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: ["Q"] })).messages,
    ).toEqual([]);
    await system.broker.ack("Q", "shared").catch(() => undefined);
    await system.broker.consume("Q", { consumerId: "x" });
    await system.broker.ack("Q", "shared");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: ["Q"] })).messages
        .length,
    ).toBe(1);
  });

  it("matches a literal value on an arbitrary top-level key; Q.id need not match source id", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "source-1" });
    await system.broker.publish("Q", { k: "V", other: 1 }, { id: "totally-different" });
    const entry = { queue: "Q", match: { key: "k", value: "V" } } as const;
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]);
    // source untouched
    expect(await system.broker.getMessage("primary", "source-1")).toMatchObject({
      id: "source-1",
      data: { v: 1 },
    });
    await system.broker.deleteMessage("Q", "totally-different");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] })).messages
        .length,
    ).toBe(1);
  });

  it("key and value are independent; key is not tied to any value, value not tied to any key", async () => {
    // key `a`, value `2` doesn't match a==1 -> not held
    await system.broker.publish("primary", { v: 1 }, { id: "s1" });
    await system.broker.publish("Q", { a: 1, b: 2 }, { id: "q1" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c1",
          waitForQueues: [{ queue: "Q", match: { key: "a", value: 2 } }],
        })
      ).messages.length,
    ).toBe(1);
    // key `a`, value `1` does hold; an unrelated `b:2` doesn't release it
    await system.broker.publish("primary", { v: 1 }, { id: "s2" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c2",
          waitForQueues: [{ queue: "Q", match: { key: "a", value: 1 } }],
        })
      ).messages,
    ).toEqual([]); // a==1 holds; value2 on b is irrelevant
  });

  it("matches any JSON value incl null, booleans, numbers, objects, arrays", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "s" });
    await system.broker.publish("Q", { k: { x: [1, 2], y: null } }, { id: "q" });
    const value = { x: [1, 2], y: null };
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "k", value } }],
        })
      ).messages,
    ).toEqual([]);
    await system.broker.deleteMessage("Q", "q");
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "k", value } }],
        })
      ).messages.length,
    ).toBe(1);
  });

  it("supports JSON path keys in match.key", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "s" });
    await system.broker.publish("Q", { a: { b: { c: 9 } }, arr: [{ z: 3 }] }, { id: "q" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "a.b.c", value: 9 } }],
        })
      ).messages,
    ).toEqual([]);
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "arr[0].z", value: 3 } }],
        })
      ).messages,
    ).toEqual([]);
  });

  it("valueFrom derives value dynamically from source id", async () => {
    await system.broker.publish("primary", { ref: "x" }, { id: "source-id-9" });
    await system.broker.publish("Q", { k: "source-id-9" }, { id: "not-the-source" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "id" } }],
        })
      ).messages,
    ).toEqual([]);
    await system.broker.deleteMessage("Q", "not-the-source");
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "id" } }],
        })
      ).messages.length,
    ).toBe(1);
  });

  it("valueFrom derives value from source data.<key>", async () => {
    await system.broker.publish("primary", { foo: "bar", nested: { x: 1 } }, { id: "s" });
    await system.broker.publish("Q", { k: "bar" }, { id: "q" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "data.foo" } }],
        })
      ).messages,
    ).toEqual([]);
    // source data unchanged
    expect(await system.broker.getMessage("primary", "s")).toMatchObject({
      data: { foo: "bar", nested: { x: 1 } },
    });
  });

  it("holds while any matching Q message is pending; waits for all matching pending to leave", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "s" });
    await system.broker.publish("Q", { k: "V" }, { id: "q1" });
    await system.broker.publish("Q", { k: "V" }, { id: "q2" });
    await system.broker.publish("Q", { k: "other" }, { id: "q3" });
    const entry = { queue: "Q", match: { key: "k", value: "V" } };
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]);
    await system.broker.deleteMessage("Q", "q1");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]); // q2 still matching
    await system.broker.deleteMessage("Q", "q2");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] })).messages
        .length,
    ).toBe(1); // nonmatching q3 doesn't hold
  });

  it("a merely delivered (leased) Q message still holds; requeue keeps it pending; processed=ack/delete releases", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "s" });
    await system.broker.publish("Q", { k: "V" }, { id: "q" });
    const entry = { queue: "Q", match: { key: "k", value: "V" } };
    // lease Q message -> still pending in Q
    const leased = await system.broker.consume("Q", { consumerId: "w" });
    expect(leased.messages[0]?.id).toBe("q");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]);
    // requeue on failed processing keeps it pending
    await system.broker.requeue("Q", "q");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]);
    // only ack/delete releases
    await system.broker.consume("Q", { consumerId: "w" });
    await system.broker.ack("Q", "q");
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] })).messages
        .length,
    ).toBe(1);
  });

  it("match omitted keeps current same-id behavior; object without match equals string", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "id1" });
    await system.broker.publish("Q", { k: "V" }, { id: "id1" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q" }],
        })
      ).messages,
    ).toEqual([]);
    await system.broker.deleteMessage("Q", "id1");
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q" }],
        })
      ).messages.length,
    ).toBe(1);
  });

  it("self-queue rejection still applies to object form", async () => {
    await system.broker.publish("Q", { k: "V" }, { id: "s" });
    expect(
      (
        await system.broker.consume("Q", {
          consumerId: "c",
          waitForQueues: [{ queue: "Q", match: { key: "k", value: "V" } }],
        })
      ).messages.length,
    ).toBe(1); // broker filters own queue defensively
  });

  it("matches only the named dependency queue when its name contains glob characters", async () => {
    const entry = { queue: "a[bc]", match: { key: "k", value: "V" } };
    // Same data in a lookalike queue must not block.
    await system.broker.publish("ab", { k: "V" }, { id: "lookalike" });
    await system.broker.publish("primary", {}, { id: "s1" });
    expect(
      (
        await system.broker.consume("primary", { consumerId: "c1", waitForQueues: [entry] })
      ).messages.map((m) => m.id),
    ).toEqual(["s1"]);
    // Data in the actual glob-named queue must block.
    await system.broker.publish("a[bc]", { k: "V" }, { id: "real" });
    await system.broker.publish("primary", {}, { id: "s2" });
    expect(
      (await system.broker.consume("primary", { consumerId: "c2", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]);
    await system.broker.deleteMessage("a[bc]", "real");
    expect(
      (
        await system.broker.consume("primary", { consumerId: "c2", waitForQueues: [entry] })
      ).messages.map((m) => m.id),
    ).toEqual(["s2"]);
  });

  it("valueFrom id: many Q messages pointing at one source hold it until all are done", async () => {
    // Option 2 end-to-end: Q messages carry the source id in data.parentId.
    await system.broker.publish("primary", { v: 1 }, { id: "order-42" });
    await system.broker.publish("Q", { parentId: "order-42", step: 1 }, { id: "step-1" });
    await system.broker.publish("Q", { parentId: "order-42", step: 2 }, { id: "step-2" });
    await system.broker.publish("Q", { parentId: "order-99", step: 1 }, { id: "step-9" });
    const entry = { queue: "Q", match: { key: "parentId", valueFrom: "id" } };
    const consumePrimary = () =>
      system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] });
    expect((await consumePrimary()).messages).toEqual([]);

    await system.broker.consume("Q", { consumerId: "w", count: 10 });
    await system.broker.ack("Q", "step-1");
    expect((await consumePrimary()).messages).toEqual([]); // step-2 still pending
    await system.broker.ack("Q", "step-2");
    expect((await consumePrimary()).messages.map((m) => m.id)).toEqual(["order-42"]);
  });

  it("gates per message: a ready source delivers while an earlier gated source waits", async () => {
    await system.broker.publish("primary", { v: 2 }, { id: "order-2" });
    await system.broker.publish("primary", { v: 1 }, { id: "order-1" });
    await system.broker.publish("Q", { parentId: "order-2" }, { id: "step-x" });
    const entry = { queue: "Q", match: { key: "parentId", valueFrom: "id" } };
    const delivered = await system.broker.consume("primary", {
      consumerId: "c",
      count: 10,
      waitForQueues: [entry],
    });
    expect(delivered.messages.map((m) => m.id)).toEqual(["order-1"]);
    await system.broker.deleteMessage("Q", "step-x");
    expect(
      (
        await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] })
      ).messages.map((m) => m.id),
    ).toEqual(["order-2"]);
  });

  it("delivers a delayed source once due and ungated", async () => {
    await system.broker.publish("primary", { v: 1 }, { id: "later", ttlMs: 120 });
    const entry = { queue: "Q", match: { key: "parentId", valueFrom: "id" } };
    expect(
      (await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] }))
        .messages,
    ).toEqual([]);
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(
      (
        await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] })
      ).messages.map((m) => m.id),
    ).toEqual(["later"]);
  });

  it("missing or empty dependency queue releases immediately (match mode)", async () => {
    const entry = { queue: "ghost", match: { key: "parentId", valueFrom: "id" } };
    await system.broker.publish("primary", { v: 1 }, { id: "free-1" });
    // "ghost" was never declared: nothing pending there, so no hold.
    expect(
      (
        await system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] })
      ).messages.map((m) => m.id),
    ).toEqual(["free-1"]);

    // Declared but empty behaves the same.
    await system.broker.declareQueue("empty-dep");
    await system.broker.publish("primary", { v: 2 }, { id: "free-2" });
    expect(
      (
        await system.broker.consume("primary", {
          consumerId: "c",
          waitForQueues: [{ queue: "empty-dep", match: { key: "parentId", valueFrom: "id" } }],
        })
      ).messages.map((m) => m.id),
    ).toEqual(["free-2"]);
  });

  it("gate is evaluated when a delayed source becomes due, not before", async () => {
    await system.broker.publish("Q", { parentId: "later-gated" }, { id: "step-1" });
    await system.broker.publish("primary", { v: 1 }, { id: "later-gated", ttlMs: 150 });
    const entry = { queue: "Q", match: { key: "parentId", valueFrom: "id" } };
    const consumePrimary = () =>
      system.broker.consume("primary", { consumerId: "c", waitForQueues: [entry] });
    // Not due yet: nothing to deliver, gate irrelevant.
    expect((await consumePrimary()).messages).toEqual([]);
    // Past due with the dependency still pending: held at delivery time.
    await new Promise((resolve) => setTimeout(resolve, 220));
    expect((await consumePrimary()).messages).toEqual([]);
    await system.broker.deleteMessage("Q", "step-1");
    expect((await consumePrimary()).messages.map((m) => m.id)).toEqual(["later-gated"]);
  });

  it("matching does not change source id/data", async () => {
    await system.broker.publish("primary", { id: "x", k: 1 }, { id: "s" });
    await system.broker.publish("Q", { k: 1 }, { id: "other" });
    await system.broker.consume("primary", {
      consumerId: "c",
      waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "data.k" } }],
    });
    expect(await system.broker.getMessage("primary", "s")).toMatchObject({
      id: "s",
      data: { id: "x", k: 1 },
    });
  });
});

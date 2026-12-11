import { describe, expect, it } from "vitest";
import {
  consumeSchema,
  publishMessageSchema,
  requeueBodySchema,
  setTtlSchema,
} from "../../src/api/schemas/messages.js";
import { helloSchema } from "../../src/api/schemas/subscribe.js";

describe("broker schemas", () => {
  it("rejects ':' in queue names", () => {
    expect(consumeSchema.safeParse({ waitForQueues: ["a:b"] }).success).toBe(false);
    expect(helloSchema.safeParse({ action: "hello", waitForQueues: ["a:b"] }).success).toBe(false);
  });

  it("accepts string and object waitForQueues forms with optional match", () => {
    expect(consumeSchema.safeParse({ waitForQueues: ["Q"] }).success).toBe(true);
    expect(consumeSchema.safeParse({ waitForQueues: [{ queue: "Q" }] }).success).toBe(true);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", value: "V" } }],
      }).success,
    ).toBe(true);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", value: null } }],
      }).success,
    ).toBe(true);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", value: { x: [1, 2] } } }],
      }).success,
    ).toBe(true);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "id" } }],
      }).success,
    ).toBe(true);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "data.k" } }],
      }).success,
    ).toBe(true);
    // match key not message id; string form still backward compatible
    expect(consumeSchema.safeParse(["Q"]).success).toBe(false);
    expect(
      consumeSchema.safeParse({
        waitForQueues: ["Q", { queue: "Q", match: { key: "k", value: 1 } }],
      }).success,
    ).toBe(true);
  });

  it("rejects invalid match: value+valueFrom, missing value, unknown fields", () => {
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", value: 1, valueFrom: "id" } }],
      }).success,
    ).toBe(false);
    expect(
      consumeSchema.safeParse({ waitForQueues: [{ queue: "Q", match: { key: "k" } }] }).success,
    ).toBe(false);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", value: 1, extra: 2 } }],
      }).success,
    ).toBe(false);
    expect(
      consumeSchema.safeParse({ waitForQueues: [{ queue: "Q", match: { value: 1 } }] }).success,
    ).toBe(false);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", valueFrom: "" } }],
      }).success,
    ).toBe(false);
    expect(
      consumeSchema.safeParse({
        waitForQueues: [{ queue: "Q", match: { key: "k", value: 1 }, extra: 1 }],
      }).success,
    ).toBe(false);
  });

  it("accepts a bounded waitForQueues timeout", () => {
    expect(
      consumeSchema.safeParse({ waitForQueues: ["x"], waitForQueuesTimeoutMs: 5000 }).success,
    ).toBe(true);
    expect(consumeSchema.safeParse({ waitForQueuesTimeoutMs: 1 }).success).toBe(false);
    expect(consumeSchema.safeParse({ waitForQueuesTimeoutMs: -1 }).success).toBe(false);
    expect(consumeSchema.safeParse({ waitForQueuesTimeoutMs: 0 }).success).toBe(true);
    expect(helloSchema.safeParse({ action: "hello", waitForQueuesTimeoutMs: 0 }).success).toBe(
      true,
    );
    expect(helloSchema.safeParse({ action: "hello", waitForQueuesTimeoutMs: 60_000 }).success).toBe(
      true,
    );
  });

  it("accepts a minimal publish body with a mandatory id", () => {
    expect(
      publishMessageSchema.safeParse({ id: "msg_1", data: { message: "hello" } }).success,
    ).toBe(true);
    expect(
      publishMessageSchema.safeParse({ id: "msg_123", data: [1, 2], ttlMs: 60000, upsert: true })
        .success,
    ).toBe(true);
    // Ids are never generated: missing id fails.
    expect(publishMessageSchema.safeParse({ data: { message: "hello" } }).success).toBe(false);
  });

  it("rejects publish bodies without data or with unknown fields", () => {
    expect(publishMessageSchema.safeParse({}).success).toBe(false);
    expect(publishMessageSchema.safeParse({ data: {}, execution: { type: "http" } }).success).toBe(
      false,
    );
    expect(publishMessageSchema.safeParse({ data: {}, ttlMs: -1 }).success).toBe(false);
  });

  it("defaults ifProcessing to error and only accepts its four policies", () => {
    const parsed = publishMessageSchema.safeParse({ id: "msg_1", data: {} });
    expect(parsed.success).toBe(true);
    if (parsed.success) expect(parsed.data.ifProcessing).toBe("error");
    for (const policy of ["error", "skip", "requeue", "cancel_requeue"]) {
      expect(
        publishMessageSchema.safeParse({ id: "msg_1", data: {}, ifProcessing: policy }).success,
      ).toBe(true);
    }
    expect(
      publishMessageSchema.safeParse({ id: "msg_1", data: {}, ifProcessing: "replace" }).success,
    ).toBe(false);
    // The old name is gone: strict bodies reject it instead of silently
    // applying skip to waiting messages.
    expect(
      publishMessageSchema.safeParse({ id: "msg_1", data: {}, onConflict: "skip" }).success,
    ).toBe(false);
  });

  it("accepts consume options within bounds", () => {
    const parsed = consumeSchema.safeParse({
      consumerId: "worker-1",
      count: 10,
      visibilityTimeoutMs: 5000,
      prefetch: 20,
      waitForQueues: ["fallback", "audit"],
    });
    expect(parsed.success).toBe(true);
    expect(consumeSchema.safeParse({ count: 0 }).success).toBe(false);
    expect(consumeSchema.safeParse({ prefetch: 0 }).success).toBe(false);
  });

  it("validates waitForQueues as a bounded list of queue names", () => {
    expect(helloSchema.safeParse({ action: "hello", waitForQueues: ["fallback"] }).success).toBe(
      true,
    );
    expect(consumeSchema.safeParse({ waitForQueues: [] }).success).toBe(true);
    expect(consumeSchema.safeParse({ waitForQueues: [""] }).success).toBe(false);
    expect(consumeSchema.safeParse({ waitForQueues: "fallback" }).success).toBe(false);
    expect(
      consumeSchema.safeParse({
        waitForQueues: Array.from({ length: 21 }, (_, index) => `q${String(index)}`),
      }).success,
    ).toBe(false);
  });

  it("accepts TTL changes including zero (immediately available)", () => {
    expect(setTtlSchema.safeParse({ ttl: 60000 }).success).toBe(true);
    expect(setTtlSchema.safeParse({ ttl: 0 }).success).toBe(true);
    expect(setTtlSchema.safeParse({}).success).toBe(false);
    expect(setTtlSchema.safeParse({ ttl: -1 }).success).toBe(false);
  });

  it("accepts requeue terms: empty, data, delay, or both", () => {
    expect(requeueBodySchema.safeParse({}).success).toBe(true);
    expect(requeueBodySchema.safeParse({ data: { attempt: 2 } }).success).toBe(true);
    expect(requeueBodySchema.safeParse({ ttlMs: 60000 }).success).toBe(true);
    expect(requeueBodySchema.safeParse({ data: [1], ttlMs: 0 }).success).toBe(true);
    expect(requeueBodySchema.safeParse({ ttlMs: -1 }).success).toBe(false);
    expect(requeueBodySchema.safeParse({ consumerId: "c1", deliveryCount: 2 }).success).toBe(true);
    expect(requeueBodySchema.safeParse({ bogus: true }).success).toBe(false);
  });
});

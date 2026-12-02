import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { buildTestBroker, closeTestBroker, uniquePrefix, type TestBroker } from "./helpers.js";

describe("concurrency and corrupt backend", () => {
  let system: TestBroker;

  beforeEach(async () => {
    system = await buildTestBroker(uniquePrefix("conc"), { SWEEPER_INTERVAL_MS: "100" });
  });

  afterEach(async () => {
    await closeTestBroker(system);
  });

  it("two competing consumers never receive the same message", async () => {
    for (let i = 0; i < 50; i += 1) {
      await system.broker.publish("q", { i }, { id: `m${String(i)}` });
    }
    const consumers = await Promise.all(
      Array.from({ length: 8 }, (_, k) =>
        system.broker.consume("q", { consumerId: `c${String(k)}`, count: 10, noExpiry: true }),
      ),
    );
    const ids = consumers.flatMap((c) => c.messages.map((m) => m.id));
    expect(ids.length).toBe(50);
    expect(new Set(ids).size).toBe(50);
  });

  it("concurrent publish + consume stays atomic", async () => {
    await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        system.broker.publish("q", { i }, { id: `p${String(i)}` }),
      ),
    );
    const got = await system.broker.consume("q", { consumerId: "c", count: 100 });
    expect(new Set(got.messages.map((m) => m.id)).size).toBe(20);
  });

  it("a corrupt message hash is an internal error, not NaN", async () => {
    await system.broker.publish("q", { v: 1 }, { id: "bad" });
    // Corrupt a numeric field directly in Redis.
    const redis = system.connections.getShared();
    const key = `${system.config.redisKeyPrefix}:q:q:msg:bad`;
    await redis.hset(key, "deliveries", "not-a-number");
    await expect(system.broker.getMessage("q", "bad")).rejects.toMatchObject({
      code: "INTERNAL_ERROR",
    });
  });
});

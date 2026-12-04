import { describe, expect, it } from "vitest";
import { RedisConnectionManager } from "../../src/infrastructure/redis/connection-manager.js";

describe("RedisConnectionManager", () => {
  it("does not expose Redis URL credentials when startup fails", async () => {
    const connections = new RedisConnectionManager("redis://user:super-secret@127.0.0.1:1");
    connections.getShared();
    try {
      await expect(connections.waitUntilReady(100)).rejects.toSatisfy((error: unknown) => {
        const message = error instanceof Error ? error.message : String(error);
        return message.includes("Redis is unreachable") && !message.includes("super-secret");
      });
    } finally {
      connections.disconnectAll();
    }
  });
});

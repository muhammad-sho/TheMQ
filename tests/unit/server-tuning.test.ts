import { describe, expect, it, vi } from "vitest";
import {
  applyRedisServerTuning,
  type TuningClient,
} from "../../src/infrastructure/redis/server-tuning.js";

function fakeClient(): TuningClient & { calls: string[][] } {
  const calls: string[][] = [];
  return {
    calls,
    config: (...args: string[]) => {
      calls.push(args);
      return Promise.resolve("OK");
    },
  };
}

describe("applyRedisServerTuning", () => {
  it("applies one persistence policy + the memory guard", async () => {
    const client = fakeClient();
    await applyRedisServerTuning(client, { maxmemoryMb: 256 });
    expect(client.calls).toEqual([
      ["SET", "appendonly", "yes"],
      ["SET", "appendfsync", "everysec"],
      ["SET", "save", ""],
      ["SET", "maxmemory", "256mb"],
      ["SET", "maxmemory-policy", "noeviction"],
    ]);
  });

  it("propagates failures so the caller can warn and continue", async () => {
    const client = fakeClient();
    client.config = vi.fn(() => Promise.reject(new Error("ERR unknown command `config`")));
    await expect(applyRedisServerTuning(client, { maxmemoryMb: 256 })).rejects.toThrow(
      /unknown command/,
    );
  });

  it("logs the applied policy", async () => {
    const client = fakeClient();
    const info = vi.fn();
    const logger = { info, warn: vi.fn() } as never;
    await applyRedisServerTuning(client, { maxmemoryMb: 128 }, logger);
    expect(info).toHaveBeenCalledOnce();
  });
});

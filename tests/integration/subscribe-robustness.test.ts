import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { buildSystem, type BuiltSystem } from "../../src/app/build-app.js";
import { frameToString } from "../../src/api/frames.js";
import { portOf, testConfig, uniquePrefix } from "./helpers.js";

describe("subscribe robustness", () => {
  let system: BuiltSystem;
  let base: string;

  beforeEach(async () => {
    const config = testConfig(uniquePrefix("rob"), {
      API_PORT: "0",
      SWEEPER_INTERVAL_MS: "100",
      WS_FRAME_RATE_LIMIT_PER_SECOND: "5",
    });
    system = await buildSystem(config);
    await system.fastifyApp.listen({ host: "127.0.0.1", port: 0 });
    base = `http://127.0.0.1:${String(portOf(system))}`;
  });

  afterEach(async () => {
    await system.close();
  });

  it("closes a socket that sprays frames (per-socket rate limit)", async () => {
    await fetch(`${base}/queues/rob`, { method: "PUT" });
    const wsUrl = base.replace("http://", "ws://");
    const ws = new WebSocket(`${wsUrl}/queues/rob/subscribe`);
    const closed = new Promise<number>((resolve) =>
      ws.once("close", (code: number) => resolve(code)),
    );
    await new Promise<void>((resolve, reject) => {
      ws.once("open", () => resolve());
      ws.once("error", reject);
    });
    ws.on("message", () => {});
    ws.send(JSON.stringify({ action: "hello" }));
    // Wait for ready, then spray invalid frames well beyond 5/sec.
    await new Promise((r) => setTimeout(r, 100));
    for (let i = 0; i < 50; i += 1) ws.send("not-json");
    expect(await closed).toBe(1008);
  });

  it("delivers a well-formed message frame shape", async () => {
    await fetch(`${base}/queues/rob`, { method: "PUT" });
    const wsUrl = base.replace("http://", "ws://");
    const ws = new WebSocket(`${wsUrl}/queues/rob/subscribe`);
    const frames: unknown[] = [];
    const gotMessage = new Promise<void>((resolve) => {
      ws.on("message", (raw) => {
        const f = JSON.parse(frameToString(raw)) as { type: string };
        frames.push(f);
        if (f.type === "message") resolve();
      });
    });
    await new Promise<void>((resolve, reject) => {
      ws.once("open", () => resolve());
      ws.once("error", reject);
    });
    ws.send(JSON.stringify({ action: "hello", consumerId: "c1", prefetch: 5 }));
    await fetch(`${base}/queues/rob/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "m1", data: { ok: true } }),
    });
    await gotMessage;
    const message = frames.find((f) => (f as { type: string }).type === "message");
    expect(message).toMatchObject({ type: "message", id: "m1", dependencyTimedOut: false });
    ws.close();
  });
});

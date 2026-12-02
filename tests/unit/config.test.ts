import { describe, expect, it } from "vitest";
import { loadConfig } from "../../src/config/env.js";

const TOKEN = "0123456789abcdef";

describe("loadConfig", () => {
  it("applies broker defaults", () => {
    const config = loadConfig({});
    expect(config.redisUrl).toBe("redis://127.0.0.1:6379");
    expect(config.redisKeyPrefix).toBe("themq");
    // Mutating a managed Redis must always be opt-in.
    expect(config.redisTuning).toBe(false);
    expect(config.redisMaxmemoryMb).toBe(256);
    expect(config.apiHost).toBe("0.0.0.0");
    expect(config.apiPort).toBe(3000);
    expect(config.apiToken).toBeUndefined();
    expect(config.authDisabled).toBe(false);
    expect(config.trustProxy).toBe(false);
    expect(config.rateLimitMaxPerMinute).toBe(1000);
    expect(config.wsFrameRateLimitPerSecond).toBe(1000);
    expect(config.defaultVisibilityTimeoutMs).toBe(30_000);
    expect(config.defaultPrefetch).toBe(100);
    expect(config.maxConsumeCount).toBe(100);
    expect(config.sweeperIntervalMs).toBe(1000);
    expect(config.maxMessageBytes).toBe(1_048_576);
    expect(config.maxQueueLength).toBe(0);
    expect(config.maxDeliveryAttempts).toBe(0);
    expect(config.deadLetterQueue).toBeUndefined();
    expect(config.defaultWaitForQueuesTimeoutMs).toBe(0);
    expect(config.logLevel).toBe("info");
    expect(config.logPretty).toBe(false);
  });

  it("overrides broker settings from the environment", () => {
    const config = loadConfig({
      REDIS_URL: "rediss://redis:6379",
      REDIS_KEY_PREFIX: "mq",
      REDIS_TUNING: "true",
      REDIS_MAXMEMORY_MB: "128",
      API_HOST: "127.0.0.1",
      API_PORT: "4000",
      API_TOKEN: TOKEN,
      AUTH_DISABLED: "true",
      TRUST_PROXY: "true",
      RATE_LIMIT_MAX_PER_MINUTE: "5000",
      WS_FRAME_RATE_LIMIT_PER_SECOND: "250",
      DEFAULT_VISIBILITY_TIMEOUT_MS: "5000",
      DEFAULT_PREFETCH: "5",
      MAX_CONSUME_COUNT: "10",
      SWEEPER_INTERVAL_MS: "250",
      MAX_MESSAGE_BYTES: "4096",
      MAX_QUEUE_LENGTH: "10000",
      MAX_DELIVERY_ATTEMPTS: "5",
      DEAD_LETTER_QUEUE: "dead",
      DEFAULT_WAIT_FOR_QUEUES_TIMEOUT_MS: "60000",
      LOG_LEVEL: "debug",
      LOG_PRETTY: "true",
    });
    expect(config.redisUrl).toBe("rediss://redis:6379");
    expect(config.redisTuning).toBe(true);
    expect(config.redisMaxmemoryMb).toBe(128);
    expect(config.apiPort).toBe(4000);
    expect(config.apiToken).toBe(TOKEN);
    expect(config.authDisabled).toBe(true);
    expect(config.trustProxy).toBe(true);
    expect(config.rateLimitMaxPerMinute).toBe(5000);
    expect(config.wsFrameRateLimitPerSecond).toBe(250);
    expect(config.defaultVisibilityTimeoutMs).toBe(5000);
    expect(config.defaultPrefetch).toBe(5);
    expect(config.maxConsumeCount).toBe(10);
    expect(config.sweeperIntervalMs).toBe(250);
    expect(config.maxMessageBytes).toBe(4096);
    expect(config.maxQueueLength).toBe(10_000);
    expect(config.maxDeliveryAttempts).toBe(5);
    expect(config.deadLetterQueue).toBe("dead");
    expect(config.defaultWaitForQueuesTimeoutMs).toBe(60_000);
    expect(config.logLevel).toBe("debug");
    expect(config.logPretty).toBe(true);
  });

  it("treats a blank API_TOKEN as unset", () => {
    expect(loadConfig({ API_TOKEN: "   " }).apiToken).toBeUndefined();
  });

  it("requires a full-length API token", () => {
    expect(() => loadConfig({ API_TOKEN: "short" })).toThrow(/apiToken/);
    expect(loadConfig({ API_TOKEN: TOKEN }).apiToken).toBe(TOKEN);
  });

  it("refuses to disable auth in production", () => {
    expect(() => loadConfig({ NODE_ENV: "production", AUTH_DISABLED: "true" })).toThrow(
      /AUTH_DISABLED/,
    );
  });

  it("requires a dead-letter queue when a retry cap is set", () => {
    expect(() => loadConfig({ MAX_DELIVERY_ATTEMPTS: "3" })).toThrow(/DEAD_LETTER_QUEUE/);
    expect(() =>
      loadConfig({ MAX_DELIVERY_ATTEMPTS: "3", DEAD_LETTER_QUEUE: "has:colon" }),
    ).toThrow(/Invalid configuration/);
  });

  it("rejects invalid values with actionable messages", () => {
    expect(() => loadConfig({ API_PORT: "99999" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ LOG_LEVEL: "verbose" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ DEFAULT_PREFETCH: "0" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ AUTH_DISABLED: "maybe" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ RATE_LIMIT_MAX_PER_MINUTE: "0" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ REDIS_TUNING: "maybe" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ REDIS_MAXMEMORY_MB: "8" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ REDIS_URL: "http://redis:6379" })).toThrow(/Invalid configuration/);
    expect(() => loadConfig({ MAX_QUEUE_LENGTH: "-1" })).toThrow(/Invalid configuration/);
  });
});

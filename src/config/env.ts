import { configSchema, type AppConfig } from "./schema.js";

function parseBooleanString(value: string | undefined, defaultValue: boolean): boolean {
  if (value === undefined || value.trim() === "") return defaultValue;
  const normalized = value.trim().toLowerCase();
  if (["1", "true", "yes", "y", "on"].includes(normalized)) return true;
  if (["0", "false", "no", "n", "off"].includes(normalized)) return false;
  throw new Error(`Invalid boolean value ${JSON.stringify(value)} (expected true/false).`);
}

function parseNumberString(value: string | undefined, defaultValue: number, name: string): number {
  if (value === undefined || value.trim() === "") return defaultValue;
  const parsed = Number(value.trim());
  if (!Number.isFinite(parsed)) {
    throw new Error(`Invalid number value ${JSON.stringify(value)} for ${name}.`);
  }
  return parsed;
}

function parseOptionalString(value: string | undefined): string | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  return value.trim();
}

/**
 * Load and validate configuration from environment variables.
 * Throws a descriptive Error when validation fails so the process
 * can fail fast at startup.
 */
export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  let raw: Record<string, unknown>;
  try {
    raw = {
      redisUrl: env["REDIS_URL"]?.trim() || "redis://127.0.0.1:6379",
      redisKeyPrefix: env["REDIS_KEY_PREFIX"]?.trim() || "themq",
      // Opt-in only: never mutate a managed/shared Redis by accident.
      redisTuning: parseBooleanString(env["REDIS_TUNING"], false),
      redisMaxmemoryMb: parseNumberString(env["REDIS_MAXMEMORY_MB"], 256, "REDIS_MAXMEMORY_MB"),
      apiHost: env["API_HOST"]?.trim() || "0.0.0.0",
      apiPort: parseNumberString(env["API_PORT"], 3000, "API_PORT"),
      apiToken: parseOptionalString(env["API_TOKEN"]),
      authDisabled: parseBooleanString(env["AUTH_DISABLED"], false),
      trustProxy: parseBooleanString(env["TRUST_PROXY"], false),
      rateLimitMaxPerMinute: parseNumberString(
        env["RATE_LIMIT_MAX_PER_MINUTE"],
        1000,
        "RATE_LIMIT_MAX_PER_MINUTE",
      ),
      wsFrameRateLimitPerSecond: parseNumberString(
        env["WS_FRAME_RATE_LIMIT_PER_SECOND"],
        1000,
        "WS_FRAME_RATE_LIMIT_PER_SECOND",
      ),
      defaultVisibilityTimeoutMs: parseNumberString(
        env["DEFAULT_VISIBILITY_TIMEOUT_MS"],
        30_000,
        "DEFAULT_VISIBILITY_TIMEOUT_MS",
      ),
      defaultPrefetch: parseNumberString(env["DEFAULT_PREFETCH"], 100, "DEFAULT_PREFETCH"),
      maxConsumeCount: parseNumberString(env["MAX_CONSUME_COUNT"], 100, "MAX_CONSUME_COUNT"),
      sweeperIntervalMs: parseNumberString(env["SWEEPER_INTERVAL_MS"], 1000, "SWEEPER_INTERVAL_MS"),
      maxMessageBytes: parseNumberString(env["MAX_MESSAGE_BYTES"], 1_048_576, "MAX_MESSAGE_BYTES"),
      maxQueueLength: parseNumberString(env["MAX_QUEUE_LENGTH"], 0, "MAX_QUEUE_LENGTH"),
      maxDeliveryAttempts: parseNumberString(
        env["MAX_DELIVERY_ATTEMPTS"],
        0,
        "MAX_DELIVERY_ATTEMPTS",
      ),
      deadLetterQueue: parseOptionalString(env["DEAD_LETTER_QUEUE"]),
      defaultWaitForQueuesTimeoutMs: parseNumberString(
        env["DEFAULT_WAIT_FOR_QUEUES_TIMEOUT_MS"],
        0,
        "DEFAULT_WAIT_FOR_QUEUES_TIMEOUT_MS",
      ),
      logLevel: env["LOG_LEVEL"]?.trim() || "info",
      logPretty: parseBooleanString(env["LOG_PRETTY"], false),
    };
  } catch (err) {
    throw new Error(`Invalid configuration: ${err instanceof Error ? err.message : String(err)}`);
  }

  const result = configSchema.safeParse(raw);
  if (!result.success) {
    const details = result.error.issues
      .map((issue) => {
        const path = issue.path.length > 0 ? issue.path.join(".") : "(root)";
        return `  - ${path}: ${issue.message}`;
      })
      .join("\n");
    throw new Error(`Invalid configuration:\n${details}`);
  }
  // Disabling auth turns every token holder into a full administrator.
  // Never allow that in production, even by accident.
  if (result.data.authDisabled && env["NODE_ENV"] === "production") {
    throw new Error(
      "Invalid configuration: AUTH_DISABLED cannot be enabled when NODE_ENV=production.",
    );
  }
  return result.data;
}

export type { AppConfig };

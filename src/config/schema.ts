import { z } from "zod";
import {
  CONSUME_COUNT_MAX,
  LEASE_TIMEOUT_MAX_MS,
  LEASE_TIMEOUT_MIN_MS,
  PREFETCH_MAX,
  WAIT_FOR_QUEUES_TIMEOUT_MAX_MS,
} from "../broker/types.js";

export const logLevelSchema = z.enum([
  "fatal",
  "error",
  "warn",
  "info",
  "debug",
  "trace",
  "silent",
]);
export type LogLevel = z.infer<typeof logLevelSchema>;

/** Queue name rules shared by configuration and the public API. */
const queueName = z
  .string()
  .min(1)
  .max(200)
  .refine((name) => !name.includes(":"), "must not contain ':'")
  // eslint-disable-next-line no-control-regex
  .refine((name) => !/[\u0000-\u001f\u007f]/.test(name), "must not contain control characters");

/**
 * Fully-resolved, validated application configuration.
 *
 * `apiToken` may be omitted at load time: startup resolves a
 * deployment-scoped token from Redis (`resolveApiAuth`) unless `API_TOKEN`
 * is set or `AUTH_DISABLED=true`. No known default secret exists.
 */
export const configSchema = z
  .object({
    redisUrl: z
      .string()
      .min(1)
      .refine(
        (url) => /^(redis|rediss):\/\//.test(url),
        "Redis URL must start with redis:// or rediss://",
      ),
    redisKeyPrefix: z.string().min(1),
    /**
     * Opt-in self-tuning of the Redis server at startup (persistence +
     * memory guard via CONFIG SET, re-applied every boot). Off by
     * default: managed/shared Redis must never be mutated silently.
     */
    redisTuning: z.boolean(),
    /** Redis maxmemory cap (MB) applied when redisTuning is on. */
    redisMaxmemoryMb: z.number().int().min(16).max(100_000),
    apiHost: z.string().min(1),
    apiPort: z.number().int().min(0).max(65535),
    /** Pinned bearer token; when omitted, a 256-bit token is persisted in Redis. */
    apiToken: z.string().min(16).optional(),
    authDisabled: z.boolean(),
    /** Honor X-Forwarded-* headers (enable only behind a trusted proxy). */
    trustProxy: z.boolean(),
    /** Requests per rolling minute per client IP (shared by HTTP + WS upgrade). */
    rateLimitMaxPerMinute: z.number().int().min(1),
    /** Client frames per second allowed on one subscribe socket. */
    wsFrameRateLimitPerSecond: z.number().int().min(1).max(100_000),
    defaultVisibilityTimeoutMs: z
      .number()
      .int()
      .min(LEASE_TIMEOUT_MIN_MS)
      .max(LEASE_TIMEOUT_MAX_MS),
    defaultPrefetch: z.number().int().min(1).max(PREFETCH_MAX),
    maxConsumeCount: z.number().int().min(1).max(CONSUME_COUNT_MAX),
    sweeperIntervalMs: z.number().int().min(100).max(60_000),
    maxMessageBytes: z.number().int().min(1024).max(100_000_000),
    /** Max waiting messages (ready + delayed) per queue; 0 = unlimited. */
    maxQueueLength: z.number().int().min(0).max(100_000_000),
    /**
     * Delivery attempts before a failed message goes to the dead-letter
     * queue; 0 = retry forever. Requires deadLetterQueue.
     */
    maxDeliveryAttempts: z.number().int().min(0).max(1_000_000),
    /** Destination queue for exhausted messages (required with maxDeliveryAttempts). */
    deadLetterQueue: queueName.optional(),
    /** Default dependency-wait timeout (ms); 0 = wait forever. */
    defaultWaitForQueuesTimeoutMs: z.number().int().min(0).max(WAIT_FOR_QUEUES_TIMEOUT_MAX_MS),
    logLevel: logLevelSchema,
    logPretty: z.boolean(),
  })
  .superRefine((config, ctx) => {
    if (config.maxDeliveryAttempts > 0 && config.deadLetterQueue === undefined) {
      ctx.addIssue({
        code: "custom",
        path: ["deadLetterQueue"],
        message: "DEAD_LETTER_QUEUE is required when MAX_DELIVERY_ATTEMPTS is greater than 0.",
      });
    }
  });

export type AppConfig = z.infer<typeof configSchema>;

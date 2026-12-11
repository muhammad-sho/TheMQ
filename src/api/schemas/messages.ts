import { z } from "zod";
import {
  CONSUME_COUNT_MAX,
  LEASE_TIMEOUT_MAX_MS,
  LEASE_TIMEOUT_MIN_MS,
  PREFETCH_MAX,
  TTL_MAX_MS,
  WAIT_FOR_QUEUES_MAX,
  WAIT_FOR_QUEUES_TIMEOUT_MAX_MS,
  WAIT_FOR_QUEUES_TIMEOUT_MIN_MS,
} from "../../broker/types.js";
import { consumerIdSchema, messageIdSchema, queueNameSchema } from "./common.js";

/** Publish body: a message is an explicit id plus arbitrary JSON data. */
export const publishMessageSchema = z
  .object({
    /** Message id (the upsert key). Always explicit — never generated. */
    id: messageIdSchema,
    data: z.json(),
    /** Delay before the message becomes available (ms from now). */
    ttlMs: z.number().int().min(0).max(TTL_MAX_MS).optional(),
    /**
     * Update a waiting (ready/delayed) message in place when the id
     * already exists (new data and TTL, as if freshly published).
     * Without this, waiting duplicates conflict with 409. Leased
     * messages are governed by `ifProcessing`, not by upsert.
     */
    upsert: z.boolean().optional(),
    /**
     * What to do only when the existing message is currently being
     * processed (leased): `error` rejects with 409, `skip` leaves it
     * untouched, `requeue` settles the lease and queues the new
     * data/delay at a fresh delivery count, and `cancel_requeue` does
     * the same while preserving the delivery count and asking the
     * holder to cancel its workflow (at the delivery cap it
     * dead-letters the new data instead). Waiting messages are governed
     * by `upsert` alone; this field never skips or replaces them.
     */
    ifProcessing: z.enum(["error", "skip", "requeue", "cancel_requeue"]).default("error"),
    /**
     * Execution that must never be asked to cancel (e.g. the caller
     * itself). Only consulted for `ifProcessing: "cancel_requeue"`.
     */
    exceptExecutionId: z.string().min(1).max(200).optional(),
  })
  .strict();

/** Optional match inside a dependency queue's message `data`. */
const waitForQueuesMatchSchema = z
  .object({
    /** JSON key inside `Q.data`; top-level key or JSON path. Not message id. */
    key: z.string(),
    /** Value to match (any JSON value). Mutually exclusive with `valueFrom`. */
    value: z.json().optional(),
    /** Derive value from the source message, e.g. `id` or `data.<key>`. */
    valueFrom: z.string().min(1).optional(),
  })
  .strict()
  .refine((match) => !(match.value !== undefined && match.valueFrom !== undefined), {
    message: "match.value and match.valueFrom are mutually exclusive.",
  })
  .refine((match) => match.value !== undefined || match.valueFrom !== undefined, {
    message: "match requires `value` or `valueFrom`.",
  });

/** A `waitForQueues` entry: queue name, or `{queue, match?}`. */
export const waitForQueuesEntrySchema = z.union([
  queueNameSchema,
  z.object({ queue: queueNameSchema, match: waitForQueuesMatchSchema.optional() }).strict(),
]);

/** Consume body: one-shot pull for a competing consumer (lease + prefetch control). */
export const consumeSchema = z
  .object({
    consumerId: consumerIdSchema.optional(),
    /** Max messages to return in this call. */
    count: z.number().int().min(1).max(CONSUME_COUNT_MAX).optional(),
    /** Lease per delivered message: unacked past this it is redelivered. */
    visibilityTimeoutMs: z
      .number()
      .int()
      .min(LEASE_TIMEOUT_MIN_MS)
      .max(LEASE_TIMEOUT_MAX_MS)
      .optional(),
    /** Max messages leased to this consumer at once. */
    prefetch: z.number().int().min(1).max(PREFETCH_MAX).optional(),
    /** Hold a message until these queues no longer satisfy the dependency. */
    waitForQueues: z.array(waitForQueuesEntrySchema).max(WAIT_FOR_QUEUES_MAX).optional(),
    /**
     * Release the message if a dependency still holds it after this
     * many ms (0/omitted = wait forever). The delivered message carries
     * `dependencyTimedOut: true` when the gate was released this way.
     */
    waitForQueuesTimeoutMs: z
      .number()
      .int()
      .min(0)
      .max(WAIT_FOR_QUEUES_TIMEOUT_MAX_MS)
      .refine((value) => value === 0 || value >= WAIT_FOR_QUEUES_TIMEOUT_MIN_MS, {
        message: `must be 0 or at least ${String(WAIT_FOR_QUEUES_TIMEOUT_MIN_MS)}.`,
      })
      .optional(),
  })
  .strict();

/**
 * Requeue a leased message on new terms: replacement payload and/or
 * delay before it becomes available again. Empty body = plain tail
 * requeue with the original details.
 */
export const requeueBodySchema = z
  .object({
    data: z.json().optional(),
    ttlMs: z.number().int().min(0).max(TTL_MAX_MS).optional(),
    /**
     * Ask TheMQ to notify the consumer holding the lease that its
     * workflow should be cancelled. Only consumers that declared
     * `cancelExecution` in their hello frame act on it.
     */
    cancelHolder: z.boolean().optional(),
    /** Execution that must never be cancelled (e.g. the settling caller). */
    exceptExecutionId: z.string().min(1).max(200).optional(),
    /** Expected lease owner for fencing; mismatch is a stale-lease conflict. */
    consumerId: consumerIdSchema.optional(),
    /** Expected delivery count for fencing. */
    deliveryCount: z.number().int().min(1).optional(),
  })
  .strict();

/** Ack body: optional request to cancel the workflow holding the lease. */
export const ackBodySchema = z
  .object({
    cancelHolder: z.boolean().optional(),
    /** Execution that must never be cancelled (e.g. the settling caller). */
    exceptExecutionId: z.string().min(1).max(200).optional(),
    /** Expected lease owner for fencing; mismatch is a stale-lease conflict. */
    consumerId: consumerIdSchema.optional(),
    /** Expected delivery count for fencing. */
    deliveryCount: z.number().int().min(1).optional(),
  })
  .strict();

/** Change/reset a waiting message's TTL (ms from now; 0 = immediately available). */
export const setTtlSchema = z
  .object({
    ttl: z.number().int().min(0).max(TTL_MAX_MS),
  })
  .strict();

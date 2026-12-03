import { z } from "zod";
import {
  PREFETCH_MAX,
  WAIT_FOR_QUEUES_MAX,
  WAIT_FOR_QUEUES_TIMEOUT_MAX_MS,
  WAIT_FOR_QUEUES_TIMEOUT_MIN_MS,
} from "../../broker/types.js";
import { consumerIdSchema, messageIdSchema } from "./common.js";
import { requeueBodySchema, waitForQueuesEntrySchema } from "./messages.js";

/** First frame a persistent consumer must send after connecting. */
export const helloSchema = z
  .object({
    action: z.literal("hello"),
    consumerId: consumerIdSchema.optional(),
    prefetch: z.number().int().min(1).max(PREFETCH_MAX).optional(),
    /**
     * Dependencies checked atomically by the broker at consume time, so
     * the message is never leased while it waits. A plain name holds
     * while `Q` has the same message id; `{queue, match?}` can match a
     * JSON value inside `Q.data` instead.
     */
    waitForQueues: z.array(waitForQueuesEntrySchema).max(WAIT_FOR_QUEUES_MAX).optional(),
    /** Release after this many ms if a dependency still holds the id. */
    waitForQueuesTimeoutMs: z
      .number()
      .int()
      .min(WAIT_FOR_QUEUES_TIMEOUT_MIN_MS)
      .max(WAIT_FOR_QUEUES_TIMEOUT_MAX_MS)
      .optional(),
    /**
     * Consumer can stop the workflow processing a message when asked.
     * Set by clients that support the server's `cancelExecution` frame.
     */
    cancelExecution: z.boolean().optional(),
  })
  .strict();

/** Ack frame: action + a valid message id. */
export const ackFrameSchema = z
  .object({
    action: z.literal("ack"),
    id: messageIdSchema,
  })
  .strict();

/** Requeue frame: action + id plus the same optional terms as the HTTP body. */
export const requeueFrameSchema = requeueBodySchema
  .extend({
    action: z.literal("requeue"),
    id: messageIdSchema,
  })
  .strict();

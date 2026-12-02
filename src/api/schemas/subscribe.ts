import { z } from "zod";
import { PREFETCH_MAX, WAIT_FOR_QUEUES_MAX } from "../../broker/types.js";
import { consumerIdSchema, queueNameSchema } from "./common.js";
import { requeueBodySchema } from "./messages.js";

/** First frame a persistent consumer must send after connecting. */
export const helloSchema = z
  .object({
    action: z.literal("hello"),
    consumerId: consumerIdSchema.optional(),
    prefetch: z.number().int().min(1).max(PREFETCH_MAX).optional(),
    /**
     * Queues whose copy of a message id must be gone before that message
     * is delivered. Checked atomically by the broker at consume time, so
     * the message is never leased while it waits.
     */
    waitForQueues: z.array(queueNameSchema).max(WAIT_FOR_QUEUES_MAX).optional(),
  })
  .strict();

/** Requeue frame: action + id plus the same optional terms as the HTTP body. */
export const requeueFrameSchema = requeueBodySchema
  .extend({
    action: z.literal("requeue"),
    id: z.string().min(1),
  })
  .strict();

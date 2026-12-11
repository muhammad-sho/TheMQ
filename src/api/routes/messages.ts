import type { AppInstance, ApiServices } from "../server.js";
import {
  ackBodySchema,
  consumeSchema,
  publishMessageSchema,
  requeueBodySchema,
  setTtlSchema,
} from "../schemas/messages.js";
import { consumerParamsSchema, messageParamsSchema, queueParamsSchema } from "../schemas/common.js";
import { parseWith } from "./helpers.js";
import { z } from "zod";

export function registerMessageRoutes(app: AppInstance, services: ApiServices): void {
  const { broker, subscriptions } = services;

  app.post("/queues/:queue/messages", async (request, reply) => {
    const params = parseWith(queueParamsSchema, request.params, "path parameters");
    const input = parseWith(publishMessageSchema, request.body, "request body");
    const published = await broker.publish(params.queue, input.data, {
      id: input.id,
      ...(input.ttlMs !== undefined ? { ttlMs: input.ttlMs } : {}),
      ...(input.upsert === true ? { upsert: true } : {}),
      ...(input.ifProcessing !== "error" ? { ifProcessing: input.ifProcessing } : {}),
    });
    // cancel_requeue settled a lease: ask a cancellable holder (one that
    // declared cancelExecution) to stop its workflow. Best-effort and
    // reported honestly as cancelSignaled; WS triggers that cannot act
    // on it are stopped by the caller via holderExecutionId instead.
    const cancelSignaled =
      published.ifProcessingApplied === "cancel_requeue"
        ? subscriptions.notifyCancel(
            params.queue,
            published.holderConsumerId ?? null,
            input.id,
            published.deliveryCount,
            input.exceptExecutionId,
          )
        : undefined;
    // 201 for a new message, 200 when an existing id was updated,
    // replaced (ifProcessing requeue/cancel_requeue), or skipped.
    const replaced = published.ifProcessingApplied !== undefined;
    return reply
      .status(published.upserted || published.skipped || replaced ? 200 : 201)
      .send({ ...published, ...(cancelSignaled !== undefined ? { cancelSignaled } : {}) });
  });

  app.post("/queues/:queue/consume", async (request) => {
    const params = parseWith(queueParamsSchema, request.params, "path parameters");
    const input = parseWith(consumeSchema, request.body ?? {}, "request body");
    return broker.consume(params.queue, {
      ...(input.consumerId !== undefined ? { consumerId: input.consumerId } : {}),
      ...(input.count !== undefined ? { count: input.count } : {}),
      ...(input.visibilityTimeoutMs !== undefined
        ? { visibilityTimeoutMs: input.visibilityTimeoutMs }
        : {}),
      ...(input.prefetch !== undefined ? { prefetch: input.prefetch } : {}),
      ...(input.waitForQueues !== undefined ? { waitForQueues: input.waitForQueues } : {}),
      ...(input.waitForQueuesTimeoutMs !== undefined
        ? { waitForQueuesTimeoutMs: input.waitForQueuesTimeoutMs }
        : {}),
    });
  });

  app.get("/queues/:queue/messages/:id", async (request) => {
    const params = parseWith(messageParamsSchema, request.params, "path parameters");
    const message = await broker.getMessage(params.queue, params.id);
    // Additive holder view so a Delete node can check, before settling,
    // whether the consumer holding the lease can cancel its workflow.
    return {
      ...message,
      holder: subscriptions.describeHolder(
        params.queue,
        message.consumerId,
        message.executionId ?? null,
      ),
    };
  });

  app.post("/queues/:queue/messages/:id/ack", async (request) => {
    const params = parseWith(messageParamsSchema, request.params, "path parameters");
    const input = parseWith(ackBodySchema, request.body ?? {}, "request body");
    const { deliveries, holder } = await broker.ack(params.queue, params.id, {
      ...(input.consumerId !== undefined ? { consumerId: input.consumerId } : {}),
      ...(input.deliveryCount !== undefined ? { deliveryCount: input.deliveryCount } : {}),
    });
    const cancelSignaled =
      input.cancelHolder === true
        ? subscriptions.notifyCancel(
            params.queue,
            holder,
            params.id,
            deliveries,
            input.exceptExecutionId,
          )
        : false;
    return {
      id: params.id,
      queue: params.queue,
      acked: true,
      deliveries,
      ...(input.cancelHolder === true ? { cancelSignaled } : {}),
    };
  });

  app.post("/queues/:queue/messages/:id/requeue", async (request) => {
    const params = parseWith(messageParamsSchema, request.params, "path parameters");
    const input = parseWith(requeueBodySchema, request.body ?? {}, "request body");
    const { holder, ...requeued } = await broker.requeue(params.queue, params.id, {
      ...(input.data !== undefined ? { data: input.data } : {}),
      ...(input.ttlMs !== undefined ? { ttlMs: input.ttlMs } : {}),
      ...(input.consumerId !== undefined ? { consumerId: input.consumerId } : {}),
      ...(input.deliveryCount !== undefined ? { deliveryCount: input.deliveryCount } : {}),
    });
    const cancelSignaled =
      input.cancelHolder === true
        ? subscriptions.notifyCancel(
            params.queue,
            holder,
            params.id,
            requeued.deliveries,
            input.exceptExecutionId,
          )
        : false;
    return {
      ...requeued,
      ...(input.cancelHolder === true ? { cancelSignaled } : {}),
    };
  });

  app.post("/queues/:queue/messages/:id/execution", async (request) => {
    const params = parseWith(messageParamsSchema, request.params, "path parameters");
    const input = parseWith(
      z
        .object({
          executionId: z.string().min(1).max(200),
          consumerId: z.string().min(1).max(200).optional(),
        })
        .strict(),
      request.body ?? {},
      "request body",
    );
    await broker.setExecutionId(params.queue, params.id, input.executionId, input.consumerId ?? "");
    return { id: params.id, queue: params.queue, executionId: input.executionId };
  });

  app.delete("/queues/:queue/messages/:id", async (request, reply) => {
    const params = parseWith(messageParamsSchema, request.params, "path parameters");
    await broker.deleteMessage(params.queue, params.id);
    return reply.status(204).send();
  });

  app.put("/queues/:queue/messages/:id/ttl", async (request) => {
    const params = parseWith(messageParamsSchema, request.params, "path parameters");
    const input = parseWith(setTtlSchema, request.body, "request body");
    const { state, availableAt } = await broker.setMessageTtl(params.queue, params.id, input.ttl);
    return { id: params.id, queue: params.queue, state, availableAt };
  });

  app.post("/queues/:queue/consumers/:consumerId/cancel", async (request) => {
    const params = parseWith(consumerParamsSchema, request.params, "path parameters");
    const { requeued } = await subscriptions.cancelConsumer(params.queue, params.consumerId);
    return { queue: params.queue, consumerId: params.consumerId, cancelled: true, requeued };
  });
}

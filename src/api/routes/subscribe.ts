import WebSocket from "ws";
import { ApiError } from "../errors.js";
import { frameToString } from "../frames.js";
import { ackFrameSchema, requeueFrameSchema } from "../schemas/subscribe.js";
import type { OutgoingMessage, SubscriberHandle } from "../../broker/subscriptions.js";
import type { Json } from "../../broker/types.js";
import type { WaitForQueuesEntry } from "../../broker/types.js";
import { queueParamsSchema } from "../schemas/common.js";
import { helloSchema } from "../schemas/subscribe.js";
import { parseWith } from "./helpers.js";
import type { Logger } from "../../infrastructure/logging/logger.js";
import type { ApiServices, AppInstance } from "../server.js";

/**
 * WebSocket close codes used by the subscribe endpoint (1000/1011 are
 * standard; 4xxx are application-defined).
 */
export const SUBSCRIBE_CLOSE_UNKNOWN_QUEUE = 4404;
export const SUBSCRIBE_CLOSE_PROTOCOL_ERROR = 4400;
export const SUBSCRIBE_CLOSE_QUEUE_DELETED = 4410;

const HELLO_TIMEOUT_MS = 10_000;
const HEARTBEAT_INTERVAL_MS = 30_000;
/** Max client frames queued behind slow processing before the socket is closed. */
const MAX_PENDING_FRAMES = 100;
const SUBSCRIBE_CLOSE_RATE_LIMITED = 1008;

interface ServerFrame {
  type: string;
  [key: string]: unknown;
}

/**
 * Per-socket ordered sender. `ws.send` calls are ordered, but async frame
 * handlers can interleave a push delivery with an ack reply; chaining
 * makes the logical order deterministic. Closed sockets are skipped and
 * send errors never throw into the caller.
 */
function createFrameSender(
  socket: WebSocket,
  logger: Logger,
): (frame: ServerFrame) => Promise<void> {
  let chain: Promise<void> = Promise.resolve();
  return (frame: ServerFrame): Promise<void> => {
    const payload = JSON.stringify(frame);
    const task = chain.then(async () => {
      if (socket.readyState !== WebSocket.OPEN) {
        throw new Error("subscriber socket is not open");
      }
      if (socket.bufferedAmount > 32 * 1024 * 1024) {
        throw new Error("subscriber socket send buffer is full");
      }
      await new Promise<void>((resolve, reject) => {
        try {
          socket.send(payload, (err?: Error) => {
            if (err) {
              logger.debug({ err, event: "ws-send-failed" }, "WebSocket send failed");
              reject(err);
              return;
            }
            resolve();
          });
        } catch (err) {
          logger.debug({ err, event: "ws-send-failed" }, "WebSocket send failed");
          reject(err instanceof Error ? err : new Error(String(err)));
        }
      });
    });
    // Keep the chain alive after a bad frame; awaiting callers still see
    // this frame's rejection, fire-and-forget callers attach a handler here.
    chain = task.catch(() => undefined);
    task.catch(() => undefined);
    return task;
  };
}

function errorFrame(code: string, message: string, id?: string): ServerFrame {
  return {
    type: "error",
    code,
    message,
    ...(id !== undefined ? { id } : {}),
  };
}

/**
 * Persistent consumer endpoint: `GET /queues/:queue/subscribe`.
 *
 * The client opens a WebSocket, sends one `hello`, then receives
 * `message` frames as deliveries happen — no polling. It settles with
 * `ack` / `requeue` frames and ends with `cancel` or by closing.
 * Deliveries are held RabbitMQ-style: no visibility deadline, so a
 * message stays leased however long processing takes. Closing (or a
 * dropped connection) requeues pending messages, so unacknowledged
 * work is redelivered. Requeue frames accept a new payload and/or
 * delay to redeliver on new terms.
 */
export function registerSubscribeRoutes(app: AppInstance, services: ApiServices): void {
  const { broker, subscriptions, logger, config } = services;

  app.get("/queues/:queue/subscribe", { websocket: true }, (socket, request) => {
    void handleSubscription(socket, request).catch((err: unknown) => {
      logger.warn({ err, event: "subscribe-failed" }, "Subscription setup failed");
      try {
        socket.close(1011, "Internal error");
      } catch {
        // ignore — socket is already gone
      }
    });
  });

  async function handleSubscription(
    socket: WebSocket,
    request: { params: unknown },
  ): Promise<void> {
    const params = parseWith(queueParamsSchema, request.params, "path parameters");
    const queue = params.queue;
    const sendFrame = createFrameSender(socket, logger);

    // Token bucket: bounds a client that sprays frames without blocking
    // legitimate ack bursts (prefetch can be up to 1000).
    const capacity = config.wsFrameRateLimitPerSecond;
    let tokens = capacity;
    let tokensUpdatedAt = Date.now();
    const allowFrame = (): boolean => {
      const now = Date.now();
      tokens = Math.min(capacity, tokens + ((now - tokensUpdatedAt) / 1000) * capacity);
      tokensUpdatedAt = now;
      if (tokens < 1) return false;
      tokens -= 1;
      return true;
    };
    let pendingFrames = 0;

    // Attach listeners before the first await: a fast client hello
    // arriving during the queue check would otherwise be dropped (ws
    // does not buffer 'message' events for later listeners). Frames run
    // through a promise chain to keep their order.
    let handle: SubscriberHandle | undefined;
    let consumerId = "";
    let settled = false;
    // Set only by an accepted hello: junk frames must not disarm the
    // hello timeout, or a client spraying garbage could idle forever.
    let helloAccepted = false;
    let helloTimer: ReturnType<typeof setTimeout> | undefined = setTimeout(() => {
      helloTimer = undefined;
      if (helloAccepted) return;
      void sendFrame(errorFrame("PROTOCOL_ERROR", "Expected a hello frame first."))
        .then(() => socket.close(SUBSCRIBE_CLOSE_PROTOCOL_ERROR, "No hello frame"))
        .catch(() => {
          // ignore — socket is already gone
        });
    }, HELLO_TIMEOUT_MS);
    let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
    let awaitingPong = false;

    const cleanup = (): void => {
      if (settled) return;
      settled = true;
      if (helloTimer) {
        clearTimeout(helloTimer);
        helloTimer = undefined;
      }
      if (heartbeatTimer) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = undefined;
      }
      offDelete();
      if (handle) {
        const done = handle;
        handle = undefined;
        void dropRegistration(done);
      }
      logger.info({ event: "unsubscribed", queue, consumer: consumerId }, "Consumer disconnected");
    };

    /**
     * Forget a registration and requeue its pending messages so
     * unacknowledged work is redelivered. Shared by disconnect cleanup
     * and mid-subscribe aborts.
     */
    const dropRegistration = async (sub: SubscriberHandle): Promise<void> => {
      // Only the currently-registered connection may cancel shared leases;
      // stale sockets must never drop a reconnected consumer.
      const removed = subscriptions.remove(sub);
      if (removed === "replaced") return;
      if (removed === "absent" && subscriptions.takeCancelled(sub)) return;
      await broker.cancelConsumer(queue, sub.consumerId).catch((err: unknown) => {
        logger.warn({ err, queue, event: "cancel-failed" }, "Cancel on disconnect failed");
      });
    };

    let frameChain: Promise<void> = Promise.resolve();
    let rateLimited = false;
    socket.on("message", (raw: WebSocket.RawData) => {
      if (rateLimited) return;
      if (pendingFrames >= MAX_PENDING_FRAMES || !allowFrame()) {
        rateLimited = true;
        void sendFrame(errorFrame("RATE_LIMITED", "Too many client frames; closing connection."));
        try {
          socket.close(SUBSCRIBE_CLOSE_RATE_LIMITED, "Frame rate limit exceeded");
        } catch {
          // ignore — socket is already gone
        }
        return;
      }
      pendingFrames += 1;
      frameChain = frameChain
        .then(() => onClientFrame(raw))
        .catch((err: unknown) => {
          logger.warn({ err, queue, event: "frame-failed" }, "Client frame handling failed");
        })
        .finally(() => {
          pendingFrames -= 1;
        });
    });
    socket.on("close", cleanup);
    socket.on("error", (err: Error) => {
      logger.warn({ err, queue, event: "socket-error" }, "Consumer socket error");
    });

    const offDelete = broker.onDeleteQueue((deleted) => {
      if (deleted === queue) {
        try {
          socket.close(SUBSCRIBE_CLOSE_QUEUE_DELETED, "Queue deleted");
        } catch {
          // ignore — socket is already gone
        }
      }
    });

    try {
      await broker.getQueue(queue);
    } catch (err) {
      if (err instanceof ApiError && err.code === "NOT_FOUND") {
        await sendFrame(errorFrame("NOT_FOUND", `Queue '${queue}' not found.`));
        socket.close(SUBSCRIBE_CLOSE_UNKNOWN_QUEUE, "Unknown queue");
        return;
      }
      throw err;
    }
    // Frames chained during the queue check process now, in order.
    async function onClientFrame(raw: WebSocket.RawData): Promise<void> {
      let frame: unknown;
      try {
        frame = JSON.parse(frameToString(raw)) as unknown;
      } catch {
        void sendFrame(errorFrame("PROTOCOL_ERROR", "Frame must be JSON."));
        return;
      }
      const record = (typeof frame === "object" && frame !== null ? frame : {}) as Record<
        string,
        unknown
      >;
      if (handle === undefined) {
        const input = parseHello(record);
        if (input === undefined) return;
        helloAccepted = true;
        if (helloTimer) {
          clearTimeout(helloTimer);
          helloTimer = undefined;
        }
        const sub = await subscribeOrFail(input);
        if (sub === undefined) return;
        if (settled) {
          // Socket closed mid-subscribe: drop the fresh registration
          // instead of leaking a dead consumer.
          await dropRegistration(sub);
          return;
        }
        handle = sub;
        consumerId = sub.consumerId;
        void sendFrame({
          type: "ready",
          queue,
          consumerId,
          prefetch: input.prefetch ?? config.defaultPrefetch,
        });
        logger.info({ event: "subscribed", queue, consumer: consumerId }, "Consumer connected");
        heartbeatTimer = setInterval(() => {
          if (awaitingPong) {
            try {
              socket.terminate();
            } catch {
              // ignore — socket is already gone
            }
            return;
          }
          awaitingPong = true;
          try {
            socket.ping();
          } catch {
            // ignore — the close handler cleans up
          }
        }, HEARTBEAT_INTERVAL_MS);
        socket.on("pong", () => {
          awaitingPong = false;
        });
        // Ready is enqueued first; the ordered sender keeps it ahead of
        // any message frames from the initial fill.
        const handleToken = handle.token;
        void subscriptions.fillConsumer(handle, false).catch(async (err: unknown) => {
          logger.warn(
            { err, queue, consumer: consumerId, event: "subscribe-failed" },
            "Subscription setup failed",
          );
          const frame =
            err instanceof ApiError
              ? errorFrame(err.code, err.message)
              : errorFrame("INTERNAL_ERROR", "Failed to subscribe.");
          await sendFrame(frame).catch(() => undefined);
          await subscriptions
            .cancelConsumer(queue, consumerId, true, handleToken)
            .catch(() => undefined);
          try {
            socket.close(1011, "Subscribe failed");
          } catch {
            // ignore — socket is already gone
          }
        });
        return;
      }
      await onActionFrame(record, handle);
    }

    /**
     * Register the consumer. Failures reach the client as an error frame
     * plus close — a waiting hello always gets an answer.
     */
    async function subscribeOrFail(input: {
      consumerId?: string;
      prefetch?: number;
      waitForQueues?: WaitForQueuesEntry[];
      waitForQueuesTimeoutMs?: number;
      cancelExecution?: boolean;
    }): Promise<SubscriberHandle | undefined> {
      try {
        if (
          input.waitForQueues?.some(
            (entry) => (typeof entry === "string" ? entry : entry.queue) === queue,
          )
        ) {
          await sendFrame(
            errorFrame(
              "PROTOCOL_ERROR",
              `waitForQueues cannot include the consumer's own queue '${queue}'.`,
            ),
          );
          socket.close(SUBSCRIBE_CLOSE_PROTOCOL_ERROR, "Invalid hello");
          return undefined;
        }
        // Registration defers its first fill (ready goes first), so the
        // queue-existence check must happen here, before registering.
        await broker.getQueue(queue);
        return await subscriptions.add({
          queue,
          ...(input.consumerId !== undefined ? { consumerId: input.consumerId } : {}),
          prefetch: input.prefetch ?? config.defaultPrefetch,
          ...(input.waitForQueues !== undefined && input.waitForQueues.length > 0
            ? { waitForQueues: input.waitForQueues }
            : {}),
          waitForQueuesTimeoutMs:
            input.waitForQueuesTimeoutMs ?? config.defaultWaitForQueuesTimeoutMs,
          deferInitialFill: true,
          send: (message: OutgoingMessage) => {
            // Awaited by the filler so send failures surface instead of
            // leasing messages into a dead socket.
            if (socket.readyState !== WebSocket.OPEN) {
              throw new Error("subscriber socket is not open");
            }
            return sendFrame({ type: "message", ...message });
          },
          cancelExecution: input.cancelExecution === true,
          close: () => {
            try {
              socket.close(1011, "Subscription closed");
            } catch {
              // ignore — socket is already gone
            }
          },
          notifyCancel: (messageId: string, deliveryCount: number, exceptExecutionId?: string) => {
            if (socket.readyState !== WebSocket.OPEN) {
              throw new Error("subscriber socket is not open");
            }
            void sendFrame({
              type: "cancel",
              id: messageId,
              deliveryCount,
              ...(exceptExecutionId !== undefined ? { exceptExecutionId } : {}),
            });
          },
        });
      } catch (err) {
        if (err instanceof ApiError) {
          await sendFrame(errorFrame(err.code, err.message));
        } else {
          logger.warn({ err, queue, event: "subscribe-failed" }, "Subscription setup failed");
          await sendFrame(errorFrame("INTERNAL_ERROR", "Failed to subscribe."));
        }
        try {
          socket.close(
            err instanceof ApiError && err.code === "NOT_FOUND"
              ? SUBSCRIBE_CLOSE_UNKNOWN_QUEUE
              : 1011,
            "Subscribe failed",
          );
        } catch {
          // ignore — socket is already gone
        }
        return undefined;
      }
    }

    function parseHello(record: Record<string, unknown>):
      | {
          consumerId?: string;
          prefetch?: number;
          waitForQueues?: WaitForQueuesEntry[];
          waitForQueuesTimeoutMs?: number;
          cancelExecution?: boolean;
        }
      | undefined {
      const result = helloSchema.safeParse(record);
      if (!result.success) {
        void sendFrame(
          errorFrame("PROTOCOL_ERROR", 'First frame must be {"action":"hello", ...}.'),
        );
        return undefined;
      }
      return {
        ...(result.data.consumerId !== undefined ? { consumerId: result.data.consumerId } : {}),
        ...(result.data.prefetch !== undefined ? { prefetch: result.data.prefetch } : {}),
        ...(result.data.waitForQueues !== undefined
          ? {
              // Dedupe by serialized entry: a Set of match objects would
              // never collapse duplicates (distinct references).
              waitForQueues: [
                ...new Map(
                  result.data.waitForQueues.map((entry) => [JSON.stringify(entry), entry]),
                ).values(),
              ],
            }
          : {}),
        ...(result.data.waitForQueuesTimeoutMs !== undefined
          ? { waitForQueuesTimeoutMs: result.data.waitForQueuesTimeoutMs }
          : {}),
        ...(result.data.cancelExecution !== undefined
          ? { cancelExecution: result.data.cancelExecution }
          : {}),
      };
    }

    /**
     * Optional requeue terms from the frame; unknown or invalid extras
     * are a protocol error, never a silent plain requeue.
     */
    async function onActionFrame(
      record: Record<string, unknown>,
      sub: SubscriberHandle,
    ): Promise<void> {
      const action = record["action"];
      if (action === "ack") {
        const parsed = ackFrameSchema.safeParse(record);
        if (!parsed.success) {
          const id = record["id"];
          void sendFrame(
            errorFrame(
              "PROTOCOL_ERROR",
              "Invalid ack frame.",
              typeof id === "string" ? id : undefined,
            ),
          );
          return;
        }
        const id = parsed.data.id;
        try {
          const { deliveries, holder } = await broker.ack(queue, id, {
            ...(parsed.data.consumerId !== undefined ? { consumerId: parsed.data.consumerId } : {}),
            ...(parsed.data.deliveryCount !== undefined
              ? { deliveryCount: parsed.data.deliveryCount }
              : {}),
          });
          const cancelSignaled =
            parsed.data.cancelHolder === true
              ? subscriptions.notifyCancel(
                  queue,
                  holder,
                  id,
                  deliveries,
                  parsed.data.exceptExecutionId,
                )
              : false;
          void sendFrame({
            type: "acked",
            id,
            deliveries,
            ...(parsed.data.cancelHolder === true ? { cancelSignaled } : {}),
          });
        } catch (err) {
          if (err instanceof ApiError) {
            void sendFrame(errorFrame(err.code, err.message, id));
            return;
          }
          throw err;
        }
        // broker.ack already notified a top-up fill; no second fill here.
        return;
      }
      if (action === "requeue") {
        const parsed = requeueFrameSchema.safeParse(record);
        if (!parsed.success) {
          const id = record["id"];
          void sendFrame(
            errorFrame(
              "PROTOCOL_ERROR",
              "Invalid requeue options.",
              typeof id === "string" ? id : undefined,
            ),
          );
          return;
        }
        const id = parsed.data.id;
        const extras: { data?: Json; ttlMs?: number; consumerId?: string; deliveryCount?: number } =
          {
            ...(parsed.data.data !== undefined ? { data: parsed.data.data } : {}),
            ...(parsed.data.ttlMs !== undefined ? { ttlMs: parsed.data.ttlMs } : {}),
            ...(parsed.data.consumerId !== undefined ? { consumerId: parsed.data.consumerId } : {}),
            ...(parsed.data.deliveryCount !== undefined
              ? { deliveryCount: parsed.data.deliveryCount }
              : {}),
          };
        try {
          // `holder` is internal settlement detail, not protocol data.
          const { holder, ...requeued } = await broker.requeue(queue, id, extras);
          const cancelSignaled =
            parsed.data.cancelHolder === true
              ? subscriptions.notifyCancel(
                  queue,
                  holder,
                  id,
                  requeued.deliveries,
                  parsed.data.exceptExecutionId,
                )
              : false;
          void sendFrame({
            type: "requeued",
            ...requeued,
            ...(parsed.data.cancelHolder === true ? { cancelSignaled } : {}),
          });
        } catch (err) {
          if (err instanceof ApiError) {
            void sendFrame(errorFrame(err.code, err.message, id));
            return;
          }
          throw err;
        }
        // broker.requeue already notified a top-up fill; no second fill here.
        return;
      }
      if (action === "cancel") {
        try {
          const { requeued } = await subscriptions.cancelConsumer(
            queue,
            sub.consumerId,
            false,
            sub.token,
          );
          await sendFrame({ type: "cancelled", requeued });
        } catch (err) {
          if (err instanceof ApiError) {
            await sendFrame(errorFrame(err.code, err.message));
          } else {
            throw err;
          }
        }
        socket.close(1000, "Cancelled by consumer");
        return;
      }
      void sendFrame(errorFrame("PROTOCOL_ERROR", `Unknown action '${String(action)}'.`));
    }
  }
}

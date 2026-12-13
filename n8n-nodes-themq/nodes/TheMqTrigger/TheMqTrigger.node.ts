import { setTimeout as sleep } from "node:timers/promises";
import WebSocket from "ws";
import type {
  IDataObject,
  IExecuteFunctions,
  IExecuteResponsePromiseData,
  INodeExecutionData,
  INodeType,
  INodeTypeDescription,
  IRun,
  ITriggerFunctions,
  ITriggerResponse,
} from "n8n-workflow";
import { NodeConnectionTypes, NodeOperationError } from "n8n-workflow";
import {
  apiCodeOf,
  describeApiError,
  errorMessage,
  isAlreadySettled,
  isFatalConnectionError,
  isRateLimited,
} from "../shared/errors.js";
import {
  frameString,
  parseDeliveredMessage,
  parseFrame,
  type DeliveredMessage,
} from "../shared/frames.js";
import { messagePath, normalizeBaseUrl } from "../shared/http.js";
import { parseQueueNames } from "../shared/queues.js";

type AcknowledgeMode =
  "immediately" | "executionFinishes" | "executionFinishesSuccessfully" | "laterMessageNode";

interface TriggerOptions {
  acknowledge?: AcknowledgeMode;
  maxConcurrentExecutions?: number;
  /**
   * Wait fields below are read only as a fallback for workflows saved
   * before the grouped Wait for Queues setting existed; the grouped
   * setting (its own top-level parameter) takes precedence when present.
   */
  waitForQueues?: string;
  waitForQueuesMatchKey?: string;
  waitForQueuesMatchMode?: string;
  waitForQueuesMatchValue?: unknown;
  waitForQueuesMatchValueFrom?: string;
  waitForQueuesTimeoutMs?: number;
}

interface TheMqCredentials {
  baseUrl?: string;
  apiToken?: string;
}

interface ReadyInfo {
  consumerId: string;
  /** Messages pushed before the ready frame; replay after connecting. */
  early: DeliveredMessage[];
}

type RaceResult =
  { kind: "hook"; action: "ack" | "requeue" | "other" } | { kind: "run"; data: IRun };

interface SettleIncarnation {
  socket: WebSocket | undefined;
  consumerId: string;
  deliveryCount: number;
}

interface PendingSettle {
  action: "ack" | "requeue";
  resolve: () => void;
  reject: (err: Error) => void;
}

/** Bounds mirror the server contract (prefetch cap). */
const MAX_CONCURRENT_CAP = 1000;
const IMMEDIATE_PREFETCH = 1000;
const MANUAL_PREFETCH = 1;
const WAIT_FOR_QUEUES_TIMEOUT_MIN_MS = 100;
const WAIT_FOR_QUEUES_TIMEOUT_MAX_MS = 86_400_000;
const CONNECT_TIMEOUT_MS = 15_000;
const HELLO_TIMEOUT_MS = 15_000;
const MANUAL_MESSAGE_TIMEOUT_MS = 15_000;
const SETTLE_TIMEOUT_MS = 10_000;
const CLOSE_GRACE_MS = 5000;
const CLOSE_WAIT_MAX_ROUNDS = 60;
const CLOSE_WAIT_INTERVAL_MS = 1000;
const WS_NORMAL_CLOSE = 1000;
const RECONNECT_INITIAL_MS = 1000;
const RECONNECT_MAX_MS = 30_000;
const RECONNECT_JITTER_MS = 1000;
/**
 * Close codes that never trigger a reconnect: clean shutdowns plus
 * server rejections no retry can fix (auth/queue/protocol).
 */
const NO_RECONNECT_CLOSE = new Set([WS_NORMAL_CLOSE, 4400, 4404, 4410]);

/** Connect failure in plain language (raw socket errors are cryptic). */
function describeConnectionError(error: unknown, queue: string, baseUrl: string): string {
  const message = error instanceof Error ? error.message : String(error);
  if (
    /unauthorized|unauthenticated|Unexpected server response:\s*401|\bHTTP 401\b|\bcode 401\b/i.test(
      message,
    )
  ) {
    return `TheMQ rejected the connection for queue "${queue}" (unauthorized). Check the API Token in your TheMQ API credential.`;
  }
  return (
    `TheMQ is not reachable at ${baseUrl} for queue "${queue}": ${message} ` +
    "Check that TheMQ is running and the Base URL in your credential is correct."
  );
}

function asJson(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};
}

function isAckResponse(data: unknown, message: DeliveredMessage, queue: string): boolean {
  const json = asJson(data);
  if (json["acked"] !== true) return false;
  if ((json["messageId"] ?? json["id"]) !== message.id) return false;
  return json["queue"] === undefined || json["queue"] === queue;
}

function isRequeueResponse(data: unknown, message: DeliveredMessage, queue: string): boolean {
  const json = asJson(data);
  if (json["requeued"] !== true) return false;
  if ((json["messageId"] ?? json["id"]) !== message.id) return false;
  return json["queue"] === undefined || json["queue"] === queue;
}

function runFailed(run: IRun | undefined): boolean {
  if (run === undefined) return false;
  if (run.data?.resultData?.error) return true;
  return run.status === "error" || run.status === "crashed" || run.status === "canceled";
}

export class TheMqTrigger implements INodeType {
  description: INodeTypeDescription = {
    displayName: "TheMQ Trigger",
    name: "theMqTrigger",
    icon: "file:themq.png",
    group: ["trigger"],
    version: 1,
    description: "Listens to TheMQ messages",
    defaults: {
      name: "TheMQ Trigger",
    },
    triggerPanel: {
      header: "",
      executionsHelp: {
        inactive:
          "<b>While building your workflow</b>, click the 'execute step' button, then publish a message to a TheMQ queue. This will trigger an execution, which will show up in this editor.<br /> <br /><b>Once you're happy with your workflow</b>, publish it. Then every time a message arrives, the workflow will execute. These executions will show up in the <a data-key='executions'>executions list</a>, but not in the editor.",
        active:
          "<b>While building your workflow</b>, click the 'execute step' button, then publish a message to a TheMQ queue. This will trigger an execution, which will show up in this editor.<br /> <br /><b>Your workflow will also execute automatically</b>, since it's activated. Every time a message arrives, this node will trigger an execution. These executions will show up in the <a data-key='executions'>executions list</a>, but not in the editor.",
      },
      activationHint:
        "Once you've finished building your workflow, publish it to have it also listen continuously (you just won't see those executions here).",
    },
    inputs: [],
    outputs: [NodeConnectionTypes.Main],
    credentials: [
      {
        name: "theMqApi",
        required: true,
      },
    ],
    properties: [
      {
        displayName: "Queue",
        name: "queue",
        type: "string",
        default: "",
        required: true,
        placeholder: "queue-name",
        description: "The name of the queue to listen to (declared automatically if missing)",
      },
      {
        // One grouped setting: adding it shows every wait-related field
        // together, instead of hunting through the Options collection.
        displayName: "Wait for Queues",
        name: "waitForQueues",
        type: "fixedCollection",
        typeOptions: { multipleValues: false },
        default: {},
        placeholder: "Add Wait for Queues",
        description:
          "Withhold each message until the queues below release it. The broker checks atomically at delivery time (no polling) and keeps gated messages unleased; later messages whose dependencies are clear are delivered meanwhile. Leave unset to disable. Requires TheMQ 3.4.0+.",
        options: [
          {
            name: "waitForQueues",
            displayName: "Wait for Queues",
            values: [
              {
                displayName: "Queues",
                name: "queues",
                type: "string",
                default: "",
                placeholder: "queue-a, queue-b",
                description:
                  "Comma-separated queues to wait for. Empty or not-yet-existing queues release immediately — the gate is only evaluated when a message is about to be delivered.",
              },
              {
                displayName: "Match Key",
                name: "matchKey",
                type: "string",
                default: "",
                description:
                  "Optional. Hold while a listed queue has a pending message whose `data` value at this key/path equals the matched value (see Match Mode). The key is inside the dependency message's data — e.g. `parentId`, without a `data.` prefix. Leave empty for same-id matching.",
              },
              {
                displayName: "Match Mode",
                name: "matchMode",
                type: "options",
                default: "messageId",
                options: [
                  {
                    name: "Equals This Message's ID",
                    value: "messageId",
                    description:
                      "Hold while a pending dependency message's Match Key equals this message's own ID (many dependency messages can point back to one message)",
                    action: "Match this message's ID",
                  },
                  {
                    name: "Equals Match Value",
                    value: "literal",
                    description:
                      "Hold while a pending dependency message's Match Key equals the literal Match Value",
                    action: "Match a literal value",
                  },
                  {
                    name: "Derived From This Message",
                    value: "valueFrom",
                    description:
                      "Hold while a pending dependency message's Match Key equals a value derived from this message (Match Value From)",
                    action: "Match a derived value",
                  },
                ],
                description:
                  "How the value compared against Match Key is obtained. Only used when Match Key is set.",
              },
              {
                displayName: "Match Value",
                name: "matchValue",
                type: "json",
                default: null,
                description:
                  "Literal JSON value to match (any JSON; `null` allowed). Only used in 'Equals Match Value' mode.",
              },
              {
                displayName: "Match Value From",
                name: "matchValueFrom",
                type: "string",
                default: "",
                description:
                  "Path on this message to derive the match value from, e.g. `id` or `data.<key>`. Only used in 'Derived From This Message' mode.",
              },
              {
                displayName: "Wait Timeout (Ms)",
                name: "timeoutMs",
                type: "number",
                default: 0,
                description:
                  "Release a gated message after this many milliseconds even if a dependency still holds it. 0 uses the server default (which itself defaults to waiting forever). Minimum 100 when set.",
              },
            ],
          },
        ],
      },
      {
        displayName: "Options",
        name: "options",
        type: "collection",
        default: {},
        placeholder: "Add option",
        options: [
          {
            displayName: "Acknowledge",
            name: "acknowledge",
            type: "options",
            options: [
              {
                name: "Execution Finishes",
                value: "executionFinishes",
                description:
                  "After the workflow execution finished, however long it takes. The message is held (never redelivered) until then, and acknowledged whether the execution was successful or not.",
              },
              {
                name: "Execution Finishes Successfully",
                value: "executionFinishesSuccessfully",
                description:
                  "After the workflow execution finished successfully, however long it takes. The message is held (never redelivered) until then. On failure it goes back to the queue and is delivered again.",
              },
              {
                name: "Immediately",
                value: "immediately",
                description:
                  "As soon as the message arrives, without a concurrency limit (RabbitMQ auto-ack). The workflow still runs, but a failure can no longer return the message.",
              },
              {
                name: "Specified Later in Workflow",
                value: "laterMessageNode",
                description:
                  "Using a TheMQ node to acknowledge or requeue the message. The message is held without a deadline until then. An Acknowledge/Requeue node settles immediately when it runs — failures after it cannot undo that. If the run ends without one, success acknowledges and failure returns the message.",
              },
            ],
            default: "immediately",
            description: "When to acknowledge the message (held without a deadline until then)",
          },
          {
            displayName: "Max Concurrent Executions",
            name: "maxConcurrentExecutions",
            type: "number",
            default: 1,
            displayOptions: {
              hide: {
                acknowledge: ["immediately"],
              },
            },
            description:
              "At most this many messages being processed at the same time (RabbitMQ prefetch). Further messages wait in the queue until one is acknowledged.",
          },
        ],
      },
      {
        displayName:
          "To acknowledge the message, insert a TheMQ node later in the workflow and use the 'Acknowledge' operation",
        name: "laterMessageNode",
        type: "notice",
        displayOptions: {
          show: {
            "/options.acknowledge": ["laterMessageNode"],
          },
        },
        default: "",
      },
    ],
  };

  async trigger(this: ITriggerFunctions): Promise<ITriggerResponse> {
    const queue = (this.getNodeParameter("queue") as string).trim();
    const options = this.getNodeParameter("options", {}) as TriggerOptions;

    const acknowledgeMode: AcknowledgeMode = options.acknowledge ?? "immediately";
    const maxConcurrent = options.maxConcurrentExecutions ?? 1;
    if (acknowledgeMode !== "immediately") {
      if (!Number.isInteger(maxConcurrent) || maxConcurrent < 1) {
        throw new NodeOperationError(
          this.getNode(),
          "Max Concurrent Executions must be an integer greater than zero.",
        );
      }
      if (maxConcurrent > MAX_CONCURRENT_CAP) {
        throw new NodeOperationError(
          this.getNode(),
          `Max Concurrent Executions must be at most ${MAX_CONCURRENT_CAP}.`,
        );
      }
    }
    // Consumer identity is server-generated, so workflows never share a
    // lease by accident. Immediately is uncapped (server maximum);
    // otherwise the broker leases at most Max Concurrent Executions.
    // Deliveries carry no deadline: the broker holds each message until
    // it is acked, requeued, or this connection drops (RabbitMQ
    // manual-ack semantics).
    const prefetch = acknowledgeMode === "immediately" ? IMMEDIATE_PREFETCH : maxConcurrent;

    // Wait settings live in the grouped Wait for Queues setting. The
    // pre-grouping Options fields are still read when it is absent, so
    // workflows saved before the grouping keep working unchanged.
    const waitSettings = asJson(this.getNodeParameter("waitForQueues", {}));
    const waitEntry = asJson(waitSettings["waitForQueues"]);
    const fromWaitSetting = Object.keys(waitEntry).length > 0;
    const waitQueuesRaw = fromWaitSetting ? waitEntry["queues"] : options.waitForQueues;
    const waitMatchKeyRaw = fromWaitSetting ? waitEntry["matchKey"] : options.waitForQueuesMatchKey;
    const waitMatchModeRaw = fromWaitSetting
      ? waitEntry["matchMode"]
      : options.waitForQueuesMatchMode;
    const waitMatchValueRaw = fromWaitSetting
      ? waitEntry["matchValue"]
      : options.waitForQueuesMatchValue;
    const waitMatchValueFromRaw = fromWaitSetting
      ? waitEntry["matchValueFrom"]
      : options.waitForQueuesMatchValueFrom;
    const waitTimeoutRaw: unknown = fromWaitSetting
      ? waitEntry["timeoutMs"]
      : options.waitForQueuesTimeoutMs;
    const trimmed = (value: unknown): string => (typeof value === "string" ? value.trim() : "");

    // Dependency gate: the broker withholds a message until these queues
    // release it. The check runs inside the atomic consume script at
    // delivery time, so the message is never leased while it waits.
    const waitForQueueNames = parseQueueNames(waitQueuesRaw);
    if (waitForQueueNames.length > 20) {
      throw new NodeOperationError(this.getNode(), "Wait for Queues accepts at most 20 queues.");
    }
    if (waitForQueueNames.includes(queue)) {
      throw new NodeOperationError(
        this.getNode(),
        `Wait for Queues cannot include "${queue}", the queue this trigger listens to.`,
      );
    }

    // Optional dynamic match applied to every selected dependency queue.
    // With a match key, entries become `{queue, match}` objects whose
    // match value is chosen by Match Mode: this message's own id (the
    // common case — many dependency messages point back to one source
    // message), a literal, or a value derived from this message.
    // Workflows saved before Match Mode existed derive the mode from
    // which legacy field they carry.
    const matchKey = trimmed(waitMatchKeyRaw);
    const matchValueFrom = trimmed(waitMatchValueFromRaw);
    const matchModeParam = trimmed(waitMatchModeRaw);
    const matchValue = waitMatchValueRaw;
    // An emptied JSON field surfaces as "", and the grouped setting
    // materializes the untouched Match Value default as null; neither
    // may read as a set literal value (nor trip exclusivity). Matching
    // an explicit JSON null remains possible in literal mode, whose
    // acceptance check below only requires the field to be present.
    const hasLiteralValue = matchValue !== undefined && matchValue !== "" && matchValue !== null;
    if (
      matchModeParam !== "" &&
      matchModeParam !== "messageId" &&
      matchModeParam !== "literal" &&
      matchModeParam !== "valueFrom"
    ) {
      throw new NodeOperationError(this.getNode(), `Unknown Match Mode "${matchModeParam}".`);
    }
    // Match settings without a key can never take effect; fail loudly
    // instead of silently degrading to same-id matching. The default
    // `messageId` mode alone is harmless without a key.
    if (
      matchKey === "" &&
      (matchValueFrom !== "" ||
        hasLiteralValue ||
        matchModeParam === "literal" ||
        matchModeParam === "valueFrom")
    ) {
      throw new NodeOperationError(
        this.getNode(),
        "Match Key is required when a match mode or value is set.",
      );
    }
    let waitForQueues: Array<string | { queue: string; match?: unknown }> = waitForQueueNames;
    let matchUsesValueFrom = false;
    if (matchKey !== "") {
      if (waitForQueueNames.length === 0) {
        throw new NodeOperationError(
          this.getNode(),
          "Match Key requires Wait for Queues: list at least one queue to wait for.",
        );
      }
      let matchMode: "messageId" | "literal" | "valueFrom";
      if (matchModeParam !== "") {
        matchMode = matchModeParam;
      } else if (matchValueFrom !== "" && hasLiteralValue) {
        throw new NodeOperationError(
          this.getNode(),
          "Match Value and Match Value From are mutually exclusive.",
        );
      } else if (matchValueFrom !== "") {
        matchMode = "valueFrom";
      } else if (hasLiteralValue) {
        matchMode = "literal";
      } else {
        matchMode = "messageId";
      }
      const match: Record<string, unknown> = { key: matchKey };
      if (matchMode === "messageId") {
        match["valueFrom"] = "id";
        matchUsesValueFrom = true;
      } else if (matchMode === "valueFrom") {
        if (matchValueFrom === "") {
          throw new NodeOperationError(
            this.getNode(),
            "Match Value From is required in 'Derived From This Message' mode.",
          );
        }
        match["valueFrom"] = matchValueFrom;
        matchUsesValueFrom = true;
      } else {
        if (matchValue === undefined || matchValue === "") {
          throw new NodeOperationError(
            this.getNode(),
            "Match Value is required in 'Equals Match Value' mode.",
          );
        }
        match["value"] = matchValue;
      }
      waitForQueues = waitForQueueNames.map((q) => ({ queue: q, match }));
    }
    // The grouped setting always carries a timeout value (default 0);
    // 0 means "use the server default", so it is never sent explicitly.
    const waitForQueuesTimeoutMs =
      waitTimeoutRaw === 0 ? undefined : (waitTimeoutRaw as number | undefined);
    if (
      waitForQueuesTimeoutMs !== undefined &&
      (!Number.isInteger(waitForQueuesTimeoutMs) ||
        waitForQueuesTimeoutMs < 0 ||
        waitForQueuesTimeoutMs > WAIT_FOR_QUEUES_TIMEOUT_MAX_MS ||
        (waitForQueuesTimeoutMs > 0 && waitForQueuesTimeoutMs < WAIT_FOR_QUEUES_TIMEOUT_MIN_MS))
    ) {
      throw new NodeOperationError(
        this.getNode(),
        `Wait for Queues Timeout must be 0 or an integer between ${String(WAIT_FOR_QUEUES_TIMEOUT_MIN_MS)} and ${String(WAIT_FOR_QUEUES_TIMEOUT_MAX_MS)} ms.`,
      );
    }

    const credentials = (await this.getCredentials("theMqApi")) as unknown as TheMqCredentials;
    const baseUrl = normalizeBaseUrl((credentials.baseUrl ?? "").trim());
    const apiToken = credentials.apiToken ?? "";
    const wsUrl = `${baseUrl.replace(/^http/, "ws")}/queues/${encodeURIComponent(queue)}/subscribe`;

    // Feature detection: don't rely on a PROTOCOL_ERROR to discover an
    // old server. If /capabilities exists and says no, fail clearly; a
    // 404 (pre-3.5.0 server) falls back to protocol-error handling.
    let timeoutFieldSupported = false;
    if (waitForQueueNames.length > 0) {
      try {
        const caps = (await this.helpers.requestWithAuthentication.call(this, "theMqApi", {
          method: "GET",
          baseURL: baseUrl,
          url: "/capabilities",
          timeout: 10_000,
          json: true,
        })) as {
          capabilities?: {
            waitForQueues?: boolean;
            waitForQueuesMatch?: boolean;
            waitForQueuesMatchValueFrom?: boolean;
            waitForQueuesTimeout?: boolean;
          };
        };
        if (caps?.capabilities?.waitForQueues === false) {
          throw new NodeOperationError(
            this.getNode(),
            "Wait for Queues requires TheMQ 3.4.0 or newer; this server does not support it.",
          );
        }
        // Dynamic data matching requires a server that understands
        // object-form `{queue, match}` entries. Only enforce when the
        // server publishes `/capabilities`; `/capabilities` 404
        // (pre-3.5.0) is handled above and falls back to protocol-error.
        if (matchKey !== "" && caps?.capabilities?.waitForQueuesMatch !== true) {
          throw new NodeOperationError(
            this.getNode(),
            "Wait for Queues Match Key requires a TheMQ server with `waitForQueuesMatch` support.",
          );
        }
        if (matchUsesValueFrom && caps?.capabilities?.waitForQueuesMatchValueFrom !== true) {
          throw new NodeOperationError(
            this.getNode(),
            "Wait for Queues Match Value From requires a TheMQ server with `waitForQueuesMatchValueFrom` support.",
          );
        }
        timeoutFieldSupported = caps?.capabilities?.waitForQueuesTimeout === true;
        if (
          waitForQueuesTimeoutMs !== undefined &&
          waitForQueuesTimeoutMs > 0 &&
          caps?.capabilities?.waitForQueuesTimeout !== true
        ) {
          throw new NodeOperationError(
            this.getNode(),
            "Wait for Queues Timeout requires a TheMQ server with `waitForQueuesTimeout` support.",
          );
        }
      } catch (error) {
        if (error instanceof NodeOperationError) throw error;
        const httpCode = (error as { httpCode?: unknown }).httpCode;
        const missingCapabilities =
          apiCodeOf(error) === "NOT_FOUND" ||
          httpCode === "404" ||
          httpCode === 404 ||
          /404/.test(errorMessage(error));
        if (!missingCapabilities) {
          throw new NodeOperationError(
            this.getNode(),
            describeApiError(error, { operation: "check capabilities", baseUrl }),
          );
        }
        // Older servers without /capabilities fall through to the
        // websocket protocol-error path below.
      }
    }

    // Idempotent declare so listening on a fresh queue does not fail.
    // Reused on reconnects so a deleted-and-recreated queue is picked up.
    const declareOwnQueue = async (): Promise<void> => {
      try {
        await this.helpers.requestWithAuthentication.call(this, "theMqApi", {
          method: "PUT",
          baseURL: baseUrl,
          url: `/queues/${encodeURIComponent(queue)}`,
          body: {},
          timeout: 10_000,
          json: true,
        });
      } catch (error) {
        throw new NodeOperationError(
          this.getNode(),
          describeApiError(error, { operation: "declare queue", queue, baseUrl }),
        );
      }
    };
    await declareOwnQueue();

    const inflight = new Set<symbol>();
    const pendingSettles = new Map<string, PendingSettle[]>();
    let closeRequested = false;
    let socket: WebSocket | undefined;
    let activeConsumerId = "";
    // Manual test runs are one-shot: never reconnect, fail visibly instead.
    const isManualRun = this.getMode() === "manual";
    let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
    let reconnectDelayMs = RECONNECT_INITIAL_MS;

    const log = (level: "error" | "warn", message: string): void => {
      const workflow = this.getWorkflow();
      const node = this.getNode();
      const context = { node: node.name, workflowId: workflow.id };
      if (level === "error") {
        this.logger.error(
          `There was a problem with TheMQ Trigger node "${node.name}" in workflow "${workflow.id}": "${message}"`,
          context,
        );
      } else {
        this.logger.warn(
          `TheMQ Trigger node "${node.name}" in workflow "${workflow.id}": "${message}"`,
          context,
        );
      }
    };

    // No dependency probes at activation: the broker evaluates the gate
    // only when a message is about to be delivered, and a missing or
    // empty dependency queue simply releases it. Checking existence
    // here would be a check before the message is even ready.

    const openSocket = async (): Promise<WebSocket> => {
      const candidate = new WebSocket(wsUrl, {
        headers: { Authorization: `Bearer ${apiToken}` },
      });
      return new Promise<WebSocket>((resolve, reject) => {
        const timer = setTimeout(() => {
          candidate.terminate();
          reject(
            new Error(
              `Timed out connecting to TheMQ for queue "${queue}". Check that TheMQ is running and the Base URL in your credential is correct.`,
            ),
          );
        }, CONNECT_TIMEOUT_MS);
        const onError = (err: Error): void => {
          clearTimeout(timer);
          try {
            candidate.close(WS_NORMAL_CLOSE, "Connect failed");
          } catch {
            // ignore — socket is already gone
          }
          reject(new Error(describeConnectionError(err, queue, baseUrl)));
        };
        candidate.once("open", () => {
          clearTimeout(timer);
          candidate.off("error", onError);
          resolve(candidate);
        });
        candidate.once("error", onError);
      });
    };

    const waitReady = async (candidate: WebSocket): Promise<ReadyInfo> => {
      return new Promise<ReadyInfo>((resolve, reject) => {
        const timer = setTimeout(() => {
          cleanup();
          try {
            candidate.close(WS_NORMAL_CLOSE, "Hello reply timed out");
          } catch {
            // ignore — socket is already gone
          }
          reject(
            new Error(
              `Timed out waiting for a TheMQ hello reply for queue "${queue}" (${wsUrl}). ` +
                "Is TheMQ 3.0.0+ running and reachable from n8n, and is Redis healthy? " +
                "Check TheMQ logs for subscribe/Redis errors.",
            ),
          );
        }, HELLO_TIMEOUT_MS);
        // Deliveries can arrive BEFORE the ready frame — buffer them for
        // replay once the consumer id is known, so none is ever dropped.
        const early: DeliveredMessage[] = [];
        const cleanup = (): void => {
          clearTimeout(timer);
          candidate.off("message", onFrame);
          candidate.off("close", onClose);
          candidate.off("error", onError);
        };
        const onFrame = (raw: WebSocket.RawData): void => {
          const frame = parseFrame(raw);
          if (frame === undefined) return;
          if (frame["type"] === "ready" && typeof frame["consumerId"] === "string") {
            cleanup();
            resolve({ consumerId: frame["consumerId"], early });
          } else if (frame["type"] === "message") {
            const delivered = parseDeliveredMessage(frame);
            if (delivered) early.push(delivered);
          } else if (frame["type"] === "error") {
            cleanup();
            const code = frameString(frame["code"]) || "ERROR";
            const message = frameString(frame["message"]) || "subscribe failed";
            reject(new Error(`TheMQ ${code}: ${message}`));
          }
        };
        const onClose = (code: number): void => {
          cleanup();
          reject(
            new Error(`TheMQ connection closed before the hello reply (code ${String(code)})`),
          );
        };
        const onError = (err: Error): void => {
          cleanup();
          reject(new Error(describeConnectionError(err, queue, baseUrl)));
        };
        candidate.on("message", onFrame);
        candidate.once("close", onClose);
        candidate.once("error", onError);
      });
    };

    const removePendingSettle = (id: string, pending: PendingSettle): void => {
      const list = pendingSettles.get(id);
      if (list === undefined) return;
      const index = list.indexOf(pending);
      if (index >= 0) list.splice(index, 1);
      if (list.length === 0) pendingSettles.delete(id);
    };

    /** Acknowledge/requeue over the persistent connection. */
    const sendSettle = (
      action: "ack" | "requeue",
      id: string,
      incarnation?: SettleIncarnation,
    ): Promise<void> => {
      return new Promise<void>((resolve, reject) => {
        const current = socket;
        if (incarnation !== undefined && current !== incarnation.socket) {
          reject(new Error("TheMQ connection changed; settlement superseded"));
          return;
        }
        if (!current || current.readyState !== WebSocket.OPEN) {
          reject(new Error("TheMQ connection is not open"));
          return;
        }
        const pending: PendingSettle = {
          action,
          resolve: () => {
            clearTimeout(timer);
            resolve();
          },
          reject: (err: Error) => {
            clearTimeout(timer);
            reject(err);
          },
        };
        const timer = setTimeout(() => {
          removePendingSettle(id, pending);
          reject(new Error("Timed out settling the TheMQ message"));
        }, SETTLE_TIMEOUT_MS);
        const list = pendingSettles.get(id) ?? [];
        list.push(pending);
        pendingSettles.set(id, list);
        try {
          current.send(
            JSON.stringify({
              action,
              id,
              ...(incarnation !== undefined && incarnation.consumerId !== ""
                ? { consumerId: incarnation.consumerId }
                : {}),
              ...(incarnation !== undefined && incarnation.deliveryCount > 0
                ? { deliveryCount: incarnation.deliveryCount }
                : {}),
            }),
          );
        } catch (error) {
          removePendingSettle(id, pending);
          clearTimeout(timer);
          reject(error instanceof Error ? error : new Error(String(error)));
        }
      });
    };

    const settle = async (
      action: "ack" | "requeue",
      id: string,
      incarnation?: SettleIncarnation,
    ): Promise<void> => {
      try {
        await sendSettle(action, id, incarnation);
      } catch (error) {
        // Older servers reject unknown fencing fields with
        // PROTOCOL_ERROR; retry once unfenced on the same socket.
        if (incarnation !== undefined && errorMessage(error).includes("PROTOCOL_ERROR")) {
          await sendSettle(action, id, undefined);
          return;
        }
        // Already settled elsewhere — nothing left to do.
        if (!isAlreadySettled(error)) throw error;
      }
    };

    const settleSafely = async (
      action: "ack" | "requeue",
      id: string,
      incarnation?: SettleIncarnation,
    ): Promise<void> => {
      try {
        await settle(action, id, incarnation);
      } catch (error) {
        // A failed ack must not strand a held message; requeue once.
        if (action !== "ack") {
          log("error", `message "${id}": settlement failed: ${errorMessage(error)}`);
          return;
        }
        try {
          await settle("requeue", id, incarnation);
        } catch (requeueError) {
          log(
            "error",
            `message "${id}": settlement failed (${errorMessage(error)}); requeue failed: ${errorMessage(requeueError)}`,
          );
        }
      }
    };

    const takePendingSettle = (
      id: string,
      action?: PendingSettle["action"],
    ): PendingSettle | undefined => {
      const list = pendingSettles.get(id);
      if (list === undefined) return undefined;
      const index =
        action === undefined ? 0 : list.findIndex((pending) => pending.action === action);
      if (index < 0) return undefined;
      const [pending] = list.splice(index, 1);
      if (list.length === 0) pendingSettles.delete(id);
      return pending;
    };

    const routeReplyFrame = (frame: IDataObject): void => {
      const id = frame["id"];
      if (typeof id !== "string") return;
      if (frame["type"] === "acked") {
        takePendingSettle(id, "ack")?.resolve();
      } else if (frame["type"] === "requeued") {
        takePendingSettle(id, "requeue")?.resolve();
      } else if (frame["type"] === "error") {
        const pending = takePendingSettle(id);
        if (pending === undefined) return;
        const code = frameString(frame["code"]) || "ERROR";
        const message = frameString(frame["message"]) || "settle failed";
        pending.reject(new Error(`TheMQ ${code}: ${message}`));
      }
    };

    const toItem = (message: DeliveredMessage): INodeExecutionData => ({
      json: {
        queue,
        messageId: message.id,
        consumerId: activeConsumerId,
        // The trigger cannot read n8n's emitted execution id in-process;
        // these fields let a Delete node find the holding execution via
        // the n8n API instead of saving a fake execution id.
        workflowId: this.getWorkflow().id ?? null,
        triggerNode: this.getNode().name,
        data: message.data as IDataObject,
        deliveryCount: message.deliveryCount,
        redelivered: message.redelivered,
        dependencyTimedOut: message.dependencyTimedOut,
      },
    });

    const awaitRunFailed = async (promise: Promise<IRun>): Promise<boolean> => {
      try {
        return runFailed(await promise);
      } catch {
        return true;
      }
    };

    const handleMessage = async (message: DeliveredMessage): Promise<void> => {
      if (closeRequested) return;
      const token = Symbol(message.id);
      inflight.add(token);
      const incarnation: SettleIncarnation = {
        socket,
        consumerId: message.consumerId !== "" ? message.consumerId : activeConsumerId,
        deliveryCount: message.deliveryCount,
      };
      try {
        const item = toItem(message);
        if (acknowledgeMode === "immediately") {
          this.emit([[item]]);
          await settleSafely("ack", message.id, incarnation);
          return;
        }
        if (acknowledgeMode === "laterMessageNode") {
          const responsePromiseHook =
            this.helpers.createDeferredPromise<IExecuteResponsePromiseData>();
          // Also await execution end, so a failed run requeues even when
          // no TheMQ node fires first.
          const responsePromise = this.helpers.createDeferredPromise<IRun>();
          this.emit([[item]], responsePromiseHook, responsePromise);
          const first = await Promise.race<RaceResult>([
            responsePromiseHook.promise.then((data): RaceResult => ({
              kind: "hook",
              action: isAckResponse(data, message, queue)
                ? "ack"
                : isRequeueResponse(data, message, queue)
                  ? "requeue"
                  : "other",
            })),
            responsePromise.promise.then((data): RaceResult => ({ kind: "run", data })),
          ]);
          if (first.kind === "hook" && first.action === "ack") {
            await settleSafely("ack", message.id, incarnation);
          } else if (first.kind === "hook" && first.action === "requeue") {
            await settleSafely("requeue", message.id, incarnation);
          } else {
            const failed =
              first.kind === "run"
                ? runFailed(first.data)
                : await awaitRunFailed(responsePromise.promise);
            if (failed) {
              await settleSafely("requeue", message.id, incarnation);
            } else {
              await settleSafely("ack", message.id, incarnation);
            }
          }
          return;
        }
        const responsePromise = this.helpers.createDeferredPromise<IRun>();
        this.emit([[item]], undefined, responsePromise);
        const failed = await awaitRunFailed(responsePromise.promise);
        if (failed && acknowledgeMode === "executionFinishesSuccessfully") {
          await settleSafely("requeue", message.id, incarnation);
          return;
        }
        await settleSafely("ack", message.id, incarnation);
      } catch (error) {
        log("error", `message "${message.id}": ${errorMessage(error)}`);
        await settleSafely("requeue", message.id, incarnation);
      } finally {
        inflight.delete(token);
      }
    };

    const onSocketFrame = (raw: WebSocket.RawData): void => {
      const frame = parseFrame(raw);
      if (frame === undefined) return;
      if (frame["type"] === "message") {
        if (isManualRun) return;
        const delivered = parseDeliveredMessage(frame);
        if (delivered) void handleMessage(delivered);
        return;
      }
      if (frame["type"] === "acked" || frame["type"] === "requeued" || frame["type"] === "error") {
        routeReplyFrame(frame);
        if (frame["type"] === "error" && frame["id"] === undefined) {
          const code = frameString(frame["code"]) || "ERROR";
          const message = frameString(frame["message"]);
          log("error", message === "" ? `TheMQ ${code}` : `TheMQ ${code}: ${message}`);
        }
      }
    };

    const rejectPendingSettles = (message: string): void => {
      for (const pendingList of pendingSettles.values()) {
        for (const pending of pendingList) pending.reject(new Error(message));
      }
      pendingSettles.clear();
    };

    const closeFunction = async (): Promise<void> => {
      closeRequested = true;
      if (reconnectTimer !== undefined) {
        clearTimeout(reconnectTimer);
        reconnectTimer = undefined;
      }
      // Bounded grace period for in-flight executions; leftovers requeue
      // server-side on close.
      let waits = 0;
      while (inflight.size > 0 && waits++ < CLOSE_WAIT_MAX_ROUNDS) {
        await sleep(CLOSE_WAIT_INTERVAL_MS);
      }
      rejectPendingSettles("TheMQ Trigger is closing");
      const current = socket;
      socket = undefined;
      if (current) {
        if (current.readyState === WebSocket.CLOSED || current.readyState === WebSocket.CLOSING) {
          return;
        }
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, CLOSE_GRACE_MS);
          current.once("close", () => {
            clearTimeout(timer);
            resolve();
          });
          try {
            current.close(WS_NORMAL_CLOSE, "Trigger deactivated");
          } catch {
            clearTimeout(timer);
            resolve();
          }
        });
      }
    };

    const connectConsumer = async (
      helloPrefetch: number,
      attachMessageHandler: boolean,
    ): Promise<DeliveredMessage[]> => {
      const candidate = await openSocket();
      socket = candidate;
      try {
        candidate.send(
          JSON.stringify({
            action: "hello",
            prefetch: helloPrefetch,
            ...(waitForQueues.length > 0
              ? {
                  waitForQueues,
                  ...(waitForQueuesTimeoutMs !== undefined &&
                  (waitForQueuesTimeoutMs > 0 || timeoutFieldSupported)
                    ? { waitForQueuesTimeoutMs }
                    : {}),
                }
              : {}),
          }),
        );
        const ready = await waitReady(candidate).catch((error: unknown) => {
          const message = errorMessage(error);
          if (waitForQueueNames.length > 0 && message.includes("PROTOCOL_ERROR")) {
            throw new Error(`${message} Wait for Queues requires TheMQ 3.4.0 or newer.`);
          }
          throw error;
        });
        activeConsumerId = ready.consumerId;
        if (attachMessageHandler) {
          candidate.on("message", onSocketFrame);
        }
        candidate.on("error", (err: Error) => {
          log("error", err.message);
        });
        candidate.on("close", (code: number) => {
          if (socket === candidate) socket = undefined;
          rejectPendingSettles("TheMQ connection closed");
          if (closeRequested) return;
          // Manual test runs fail visibly; the live trigger rides out
          // transport drops (server restarts, deploys, blips) by
          // reconnecting — the server requeued our leases on its side.
          // Only rejections no retry can fix surface as errors.
          if (isManualRun || NO_RECONNECT_CLOSE.has(code)) {
            this.emitError(new Error(`TheMQ connection closed (code ${String(code)})`));
            return;
          }
          scheduleReconnect();
        });
        // Client watchdog: a half-open socket (no RST) would otherwise
        // hold deadline-free leases until the server heartbeat fires.
        let lastActivity = Date.now();
        const activity = (): void => {
          lastActivity = Date.now();
        };
        candidate.on("message", activity);
        candidate.on("pong", activity);
        candidate.on("ping", activity);
        const heartbeatTimer = setInterval(() => {
          if (Date.now() - lastActivity > 45_000) {
            candidate.terminate();
            return;
          }
          try {
            candidate.ping();
          } catch {
            // The close handler drives reconnect.
          }
        }, 15_000);
        heartbeatTimer.unref?.();
        candidate.once("close", () => clearInterval(heartbeatTimer));
        return ready.early;
      } catch (error) {
        if (socket === candidate) socket = undefined;
        rejectPendingSettles("TheMQ connection closed");
        try {
          candidate.close(WS_NORMAL_CLOSE, "Subscribe failed");
        } catch {
          // ignore — socket is already gone
        }
        throw error;
      }
    };

    /** Re-establish the consumer after a drop; back off while unreachable. */
    const establish = async (): Promise<void> => {
      // Re-declare so a queue deleted while disconnected is recreated
      // instead of the hello failing with NOT_FOUND forever.
      await declareOwnQueue();
      const early = await connectConsumer(prefetch, true);
      if (closeRequested) {
        // Deactivated mid-handshake: drop the fresh connection at once
        // instead of leaking a live consumer nobody reads from.
        const current = socket;
        socket = undefined;
        try {
          current?.close(WS_NORMAL_CLOSE, "Trigger deactivated");
        } catch {
          // ignore — socket is already gone
        }
        return;
      }
      reconnectDelayMs = RECONNECT_INITIAL_MS;
      for (const message of early) {
        void handleMessage(message);
      }
    };

    const scheduleReconnect = (): void => {
      if (closeRequested || isManualRun || reconnectTimer !== undefined) return;
      const wait = reconnectDelayMs + Math.floor(Math.random() * RECONNECT_JITTER_MS);
      reconnectDelayMs = Math.min(reconnectDelayMs * 2, RECONNECT_MAX_MS);
      log("warn", `connection lost; reconnecting in ${(wait / 1000).toFixed(1)}s`);
      reconnectTimer = setTimeout(() => {
        reconnectTimer = undefined;
        if (closeRequested) return;
        establish().catch((error: unknown) => {
          if (closeRequested) return;
          const message = errorMessage(error);
          if (isFatalConnectionError(error)) {
            this.emitError(new Error(message));
            return;
          }
          log("warn", `reconnect failed (${message}); retrying`);
          scheduleReconnect();
        });
      }, wait);
    };

    if (isManualRun) {
      const manualTriggerFunction = async (): Promise<void> => {
        // Catch one message for the editor test run, use the production
        // settlement path, then disconnect. Hello uses prefetch 1.
        let cleanupManual = (): void => {};
        try {
          const early = await connectConsumer(MANUAL_PREFETCH, true);
          let first: DeliveredMessage;
          if (early[0] !== undefined) {
            first = early[0];
          } else {
            const current = socket;
            if (!current) throw new Error("TheMQ connection is not open");
            const messagePromise = new Promise<DeliveredMessage>((resolve, reject) => {
              const onFrame = (raw: WebSocket.RawData): void => {
                const frame = parseFrame(raw);
                if (frame === undefined) return;
                if (frame["type"] === "message") {
                  const delivered = parseDeliveredMessage(frame);
                  if (delivered) {
                    cleanupManual();
                    resolve(delivered);
                  }
                }
              };
              const onClose = (): void => {
                cleanupManual();
                reject(new Error("TheMQ connection closed before a message arrived"));
              };
              cleanupManual = (): void => {
                current.off("message", onFrame);
                current.off("close", onClose);
              };
              current.on("message", onFrame);
              current.once("close", onClose);
            });
            const timeoutPromise = new Promise<never>((_resolve, reject) => {
              const timer = setTimeout(() => {
                cleanupManual();
                reject(new Error("Timed out waiting for a message in manual mode"));
              }, MANUAL_MESSAGE_TIMEOUT_MS);
              const previousCleanup = cleanupManual;
              cleanupManual = (): void => {
                clearTimeout(timer);
                previousCleanup();
              };
            });
            first = await Promise.race([messagePromise, timeoutPromise]);
          }
          await handleMessage(first);
        } finally {
          cleanupManual();
          await closeFunction();
        }
      };

      return {
        closeFunction,
        manualTriggerFunction,
      };
    }

    // Initial connect still throws after a bounded retry: transient
    // outages at publish time must not leave the workflow inactive,
    // while permanent misconfiguration (bad URL/token) fails visibly.
    // Clean up any partial socket; no closeFunction is returned.
    let initialError: unknown;
    for (let attempt = 0; attempt < 4; attempt += 1) {
      try {
        await establish();
        initialError = undefined;
        break;
      } catch (error) {
        initialError = error;
        if (isFatalConnectionError(error) || attempt === 3) break;
        await sleep(Math.min(1000 * 2 ** attempt, 8000));
      }
    }
    if (initialError !== undefined) {
      await closeFunction();
      throw initialError instanceof Error ? initialError : new Error(errorMessage(initialError));
    }

    return {
      closeFunction,
    };
  }

  /**
   * Runs as a normal node inside the emitted execution. n8n does not
   * expose the emitted execution id to `trigger()`, but here
   * `getExecutionId()` is the real id. Pass it through as `executionId`
   * and save it back to TheMQ for this held message so a Delete node can
   * stop this execution without scanning n8n.
   */
  async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
    const items = this.getInputData();
    const executionId = this.getExecutionId();
    const workflowId = this.getWorkflow().id ?? null;
    const triggerNode = this.getNode().name;
    let baseUrl = "";
    try {
      const credentials = await this.getCredentials<{ baseUrl?: string }>("theMqApi");
      baseUrl = normalizeBaseUrl((credentials.baseUrl ?? "").trim());
    } catch (error) {
      this.logger.warn(
        `TheMQ Trigger could not read credentials to save execution id: ${errorMessage(error)}`,
      );
    }

    const output: INodeExecutionData[] = [];
    const saves: Promise<void>[] = [];
    for (const item of items) {
      const json = asJson(item.json);
      const queue = typeof json["queue"] === "string" ? json["queue"] : undefined;
      const messageId = typeof json["messageId"] === "string" ? json["messageId"] : undefined;
      const consumerId = typeof json["consumerId"] === "string" ? json["consumerId"] : undefined;
      const enriched: INodeExecutionData = {
        ...item,
        json: { ...json, executionId, workflowId, triggerNode },
      };
      output.push(enriched);
      if (
        queue !== undefined &&
        messageId !== undefined &&
        consumerId !== undefined &&
        consumerId !== "" &&
        executionId !== undefined &&
        executionId !== "" &&
        baseUrl !== ""
      ) {
        // Best-effort; cancellation can still fall back to scanning.
        // Saves run concurrently and are bounded so a slow endpoint
        // cannot stall downstream execution indefinitely.
        const saveQueue = queue;
        const saveMessageId = messageId;
        const saveConsumerId = consumerId;
        saves.push(
          (async (): Promise<void> => {
            for (let attempt = 0; attempt < 3; attempt += 1) {
              try {
                await this.helpers.requestWithAuthentication.call(this, "theMqApi", {
                  method: "POST",
                  baseURL: baseUrl,
                  url: `${messagePath(saveQueue, saveMessageId)}/execution`,
                  body: { executionId, consumerId: saveConsumerId },
                  timeout: 10_000,
                  json: true,
                });
                return;
              } catch (error) {
                if (isRateLimited(error) && attempt < 2) {
                  await sleep(500 * 2 ** attempt);
                  continue;
                }
                this.logger.warn(
                  `TheMQ Trigger could not save execution id for message "${saveMessageId}": ${errorMessage(error)}`,
                );
                return;
              }
            }
          })(),
        );
      }
    }
    await Promise.all(saves);
    return [output];
  }
}

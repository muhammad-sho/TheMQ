import type {
  IDataObject,
  IExecuteFunctions,
  IHttpRequestMethods,
  INodeExecutionData,
  INodeType,
  INodeTypeDescription,
} from "n8n-workflow";
import { NodeConnectionTypes, NodeOperationError } from "n8n-workflow";
import { apiCodeOf, describeApiError, errorMessage, isRateLimited } from "../shared/errors.js";
import {
  messageActionPath,
  messagePath,
  messagesPath,
  normalizeBaseUrl,
  type RequestContext,
} from "../shared/http.js";
import {
  buildPublishBody,
  buildRequeueBody,
  leaseFenceFromItem,
  type PublishIfProcessing,
  type PublishOptions,
} from "../shared/messages.js";
import { boolParam, strParam, toDataObject } from "../shared/params.js";

interface N8nApiCredentials {
  baseUrl?: string;
  apiKey?: string;
}

/** Normalize the n8n API credential URL so it always ends at /api/v1. */
function n8nApiBaseUrl(raw: string | undefined): string {
  const trimmed = (raw ?? "").trim().replace(/\/+$/, "");
  if (trimmed === "") return "";
  return /\/api\/v1$/.test(trimmed) ? trimmed : `${trimmed}/api/v1`;
}

function asRecord(value: unknown): Record<string, unknown> {
  if (typeof value === "string") {
    try {
      const parsed = JSON.parse(value) as unknown;
      if (typeof parsed === "object" && parsed !== null) return parsed as Record<string, unknown>;
    } catch {
      return {};
    }
  }
  return typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};
}

function itemMatchesMessage(
  json: Record<string, unknown>,
  messageId: string,
  queue: string,
): boolean {
  if (json["queue"] !== queue) return false;
  return json["messageId"] === messageId || json["id"] === messageId;
}

/** Scan a TheMQ trigger output for `messageId` on `queue`. */
function executionHasMessage(
  execution: unknown,
  messageId: string,
  queue: string,
  holderConsumerId: string,
): boolean {
  const executionRecord = asRecord(execution);
  const data = asRecord(executionRecord.data);
  const resultData = asRecord(data.resultData ?? executionRecord.resultData);
  const runData = resultData.runData ?? executionRecord.runData;
  const runs = asRecord(runData);
  for (const key of Object.keys(runs)) {
    const nodeRuns = runs[key];
    if (!Array.isArray(nodeRuns)) continue;
    for (const run of nodeRuns) {
      const main = asRecord(asRecord(run).data).main;
      if (!Array.isArray(main)) continue;
      for (const branch of main) {
        if (!Array.isArray(branch)) continue;
        for (const item of branch) {
          const json = asRecord(asRecord(item).json);
          const nestedJson = asRecord(json.json);
          for (const candidate of [json, nestedJson]) {
            if (candidate["triggerNode"] !== key) continue;
            if (candidate["consumerId"] !== holderConsumerId) continue;
            if (itemMatchesMessage(candidate, messageId, queue)) return true;
          }
        }
      }
    }
  }
  return false;
}

async function listExecutions(
  context: IExecuteFunctions,
  baseURL: string,
  query: Record<string, unknown>,
): Promise<unknown> {
  return context.helpers.requestWithAuthentication.call(context, "n8nApi", {
    method: "GET",
    baseURL,
    url: "/executions",
    qs: { ...query, includeData: "true" },
    json: true,
  });
}

/** Find the running execution whose trigger output carries `messageId`. */
async function findExecutionForMessage(
  context: IExecuteFunctions,
  baseURL: string,
  messageId: string,
  selfExecutionId: string | undefined,
  queue: string,
  holderConsumerId: string,
): Promise<string | undefined> {
  for (let attempt = 0; attempt < 3; attempt += 1) {
    for (const status of ["running", "waiting"]) {
      let cursor = "";
      for (let page = 0; page < 5; page += 1) {
        const query = { status, limit: 100, ...(cursor === "" ? {} : { cursor }) };
        const response = await listExecutions(context, baseURL, query);
        const body = asRecord(response);
        const items = Array.isArray(body["data"]) ? body["data"] : [];
        for (const execution of items) {
          const record = asRecord(execution);
          const rawId = record["id"];
          const id =
            typeof rawId === "string" || typeof rawId === "number" ? String(rawId) : undefined;
          if (id === undefined) continue;
          if (id === selfExecutionId) continue; // never cancel THIS execution
          if (executionHasMessage(execution, messageId, queue, holderConsumerId)) return id;
        }
        const next = body["nextCursor"];
        cursor = typeof next === "string" ? next : "";
        if (cursor === "") break;
      }
    }
    if (attempt < 2) await new Promise((resolve) => setTimeout(resolve, 200));
  }
  return undefined;
}

/**
 * Resolve and validate the n8n API credential needed to stop a holding
 * execution. Callers invoke this BEFORE settling a lease under a cancel
 * option, so a missing credential can never leave a settled message
 * whose holder was never told to stop.
 */
async function requireN8nApiBase(
  context: IExecuteFunctions,
  itemIndex: number,
  nodeLabel: string,
): Promise<string> {
  const credentials = (await context.getCredentials("n8nApi").catch(() => undefined)) as
    N8nApiCredentials | undefined;
  const base = n8nApiBaseUrl(credentials?.baseUrl);
  if (base === "" || (credentials?.apiKey ?? "").trim() === "") {
    throw new NodeOperationError(
      context.getNode(),
      `Cancel Workflow options require an n8n API credential on this ${nodeLabel} node ` +
        "(n8n API key + Base URL ending in /api/v1; execution stop, plus read for scan fallback).",
      { itemIndex },
    );
  }
  return base;
}

/**
 * Stop the execution that held a just-settled lease. The saved trigger
 * execution id is preferred; otherwise executions are scanned for the
 * holder consumer/run. The calling execution itself is never stopped.
 * Reporting is honest: `cancelled` is true only when n8n accepted the
 * stop request (not a guarantee the workflow halted instantly).
 */
async function cancelHolderExecution(
  context: IExecuteFunctions,
  baseURL: string,
  input: {
    messageId: string;
    queue: string;
    holderConsumerId: string;
    savedExecutionId: string;
    selfExecutionId: string;
  },
): Promise<{ holderExecutionId: string | null; cancelled: boolean }> {
  let target =
    input.savedExecutionId !== "" && input.savedExecutionId !== input.selfExecutionId
      ? input.savedExecutionId
      : undefined;
  if (target === undefined) {
    target = await findExecutionForMessage(
      context,
      baseURL,
      input.messageId,
      input.selfExecutionId,
      input.queue,
      input.holderConsumerId,
    );
  }
  if (target === undefined) {
    context.logger.warn(
      `TheMQ cancel: no running execution found holding message "${input.messageId}" on queue "${input.queue}"; it may have already finished.`,
    );
    return { holderExecutionId: input.savedExecutionId || null, cancelled: false };
  }
  const cancelled = await stopExecution(context, baseURL, target);
  return { holderExecutionId: target, cancelled };
}

/** Stop one execution; honest false on any failure. */
async function stopExecution(
  context: IExecuteFunctions,
  baseURL: string,
  executionId: string,
): Promise<boolean> {
  try {
    await context.helpers.requestWithAuthentication.call(context, "n8nApi", {
      method: "POST",
      baseURL,
      url: `/executions/${encodeURIComponent(executionId)}/stop`,
      json: true,
    });
    return true;
  } catch (error) {
    // Settlement already happened; report cancellation honestly.
    context.logger.warn(
      `TheMQ cancel: stopping execution "${executionId}" failed: ${error instanceof Error ? error.message : String(error)}`,
    );
    return false;
  }
}

export class TheMq implements INodeType {
  description: INodeTypeDescription = {
    displayName: "TheMQ",
    name: "theMq",
    icon: "file:themq.png",
    group: ["transform"],
    version: 1,
    subtitle: '={{$parameter["operation"]}}',
    description: "Publish and settle messages in TheMQ queues",
    defaults: {
      name: "TheMQ",
    },
    inputs: [NodeConnectionTypes.Main],
    outputs: [NodeConnectionTypes.Main],
    credentials: [
      {
        name: "theMqApi",
        required: true,
      },
      {
        // Optional: needed only for Cancel Workflow options (Delete, and
        // Publish If Processing = Cancel Workflow and Requeue). Stops the
        // execution holding the message through the n8n public API.
        name: "n8nApi",
        required: false,
      },
    ],
    properties: [
      {
        displayName: "Operation",
        name: "operation",
        type: "options",
        noDataExpression: true,
        options: [
          {
            name: "Publish",
            value: "publish",
            description: "Publish a message to a queue",
            action: "Publish a message",
          },
          {
            name: "Acknowledge",
            value: "ack",
            description:
              "Mark a trigger-delivered message as successfully processed (also resolves a waiting 'Specified Later in Workflow' trigger)",
            action: "Acknowledge a message",
          },
          {
            name: "Requeue",
            value: "requeue",
            description:
              "Ensure a message is queued: requeues it when leased, updates it when waiting, publishes it when missing",
            action: "Requeue a message",
          },
          {
            name: "Delete Message",
            value: "delete",
            description: "Delete a waiting message so it is never processed",
            action: "Delete a message",
          },
        ],
        default: "publish",
      },
      {
        displayName: "Queue",
        name: "queue",
        type: "string",
        default: "={{ $json.queue }}",
        required: true,
        description: "Name of the queue (taken from the trigger item when connected)",
      },
      {
        displayName: "Message ID",
        name: "messageId",
        type: "string",
        default: "={{ $json.messageId }}",
        required: true,
        description:
          "Unique id of the message. When publishing this is the upsert key; when acknowledging, requeueing, or deleting it is taken from the trigger item when connected.",
      },
      {
        displayName: "Message Data",
        name: "messageData",
        type: "json",
        default: '{\n  "message": "hello"\n}',
        required: true,
        displayOptions: { show: { operation: ["publish"] } },
        description: "Arbitrary JSON payload for the message",
      },
      {
        displayName: "Upsert",
        name: "upsert",
        type: "boolean",
        default: false,
        displayOptions: { show: { operation: ["publish"] } },
        description:
          "Update a waiting (ready or delayed, not yet picked) message in place with the new data and delay, instead of failing with a conflict. Leased messages are handled by If Processing below.",
      },
      {
        displayName: "If Processing",
        name: "ifProcessing",
        type: "options",
        default: "error",
        displayOptions: { show: { operation: ["publish"] } },
        options: [
          {
            name: "Error",
            value: "error",
            description:
              "Fail with a conflict error when the message is currently being processed (leased)",
            action: "Fail if processing",
          },
          {
            name: "Skip",
            value: "skip",
            description:
              "Do nothing: leave the processing message untouched and return its current state with skipped: true",
            action: "Skip if processing",
          },
          {
            name: "Requeue",
            value: "requeue",
            description:
              "Acknowledge the processing message and queue the new data and delay again with a fresh delivery count",
            action: "Requeue if processing",
          },
          {
            name: "Cancel Workflow and Requeue",
            value: "cancel_requeue",
            description:
              "Acknowledge the processing message, cancel the workflow holding it, and queue the new data and delay again with the same delivery count. Requires an n8n API credential on this node; never cancels the workflow running this Publish node",
            action: "Cancel and requeue if processing",
          },
        ],
        description:
          "What to do only when the existing message is being processed (picked/leased). Waiting messages are governed by Upsert alone: without Upsert they conflict, with Upsert they are updated in place.",
      },
      {
        displayName: "Delay (Ms)",
        name: "ttlMs",
        type: "number",
        default: 0,
        displayOptions: { show: { operation: ["publish"] } },
        description: "Wait this long before the message becomes available (0 = immediately)",
      },
      {
        displayName: "If the Message Does Not Exist",
        name: "notExistAction",
        type: "options",
        default: "skip",
        displayOptions: { show: { operation: ["delete"] } },
        options: [
          {
            name: "Skip",
            value: "skip",
            description: "Return normally with skipped: true.",
            action: "Skip a missing message",
          },
          {
            name: "Error",
            value: "error",
            description: "Fail the node with a NOT_FOUND error.",
            action: "Fail on a missing message",
          },
        ],
        description:
          "What to do when the message is already gone. Skipping keeps the workflow running.",
      },
      {
        displayName: "If the Message Is Processing",
        name: "processingAction",
        type: "options",
        default: "skip",
        displayOptions: { show: { operation: ["delete"] } },
        options: [
          {
            name: "Skip",
            value: "skip",
            description: "Leave the processing message untouched.",
            action: "Skip a processing message",
          },
          {
            name: "Cancel Workflow and Acknowledge",
            value: "cancel_ack",
            description:
              "Acknowledge the processing message. Cancels the workflow holding the message, not the workflow running this Delete node.",
            action: "Cancel and acknowledge",
          },
          {
            name: "Cancel Workflow and Requeue",
            value: "cancel_requeue",
            description:
              "Put the processing message back on the queue. Cancels the workflow holding the message, not the workflow running this Delete node.",
            action: "Cancel and requeue",
          },
        ],
        description:
          "What to do when the message is leased to a consumer. Cancel options settle the message; they must not cancel the workflow running this Delete node.",
      },
      {
        displayName: "Options",
        name: "options",
        type: "collection",
        default: {},
        placeholder: "Add option",
        displayOptions: { show: { operation: ["requeue"] } },
        options: [
          {
            displayName: "Message Data",
            name: "messageData",
            type: "json",
            default: '{\n  "message": "hello"\n}',
            description: "Replacement payload for the next delivery",
          },
          {
            displayName: "Delay (Ms)",
            name: "ttlMs",
            type: "number",
            default: 60000,
            description: "Wait this long before the message becomes available again",
          },
        ],
      },
    ],
  };

  async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
    const items = this.getInputData();
    const returnData: INodeExecutionData[] = [];

    for (let i = 0; i < items.length; i++) {
      try {
        const operation = strParam(this.getNodeParameter("operation", i, "publish"), "publish");
        const queue = strParam(this.getNodeParameter("queue", i, "")).trim();
        const messageId = strParam(this.getNodeParameter("messageId", i, "")).trim();
        if (queue === "") {
          throw new NodeOperationError(this.getNode(), "Queue is required.", { itemIndex: i });
        }
        if (messageId === "") {
          throw new NodeOperationError(this.getNode(), "Message ID is required.", {
            itemIndex: i,
          });
        }
        if (operation === "publish") {
          const data = parseMessageData(this, this.getNodeParameter("messageData", i), i);
          const rawTtl = this.getNodeParameter("ttlMs", i, 0);
          if (
            typeof rawTtl !== "number" ||
            !Number.isFinite(rawTtl) ||
            rawTtl < 0 ||
            rawTtl > 2_592_000_000
          ) {
            throw new NodeOperationError(
              this.getNode(),
              "Delay (Ms) must be a number between 0 and 2592000000.",
              { itemIndex: i },
            );
          }
          const ttlMs = Math.floor(rawTtl);
          const upsert = boolParam(this.getNodeParameter("upsert", i, false));
          const ifProcessingParam = strParam(
            this.getNodeParameter("ifProcessing", i, "error"),
            "error",
          );
          if (
            ifProcessingParam !== "error" &&
            ifProcessingParam !== "skip" &&
            ifProcessingParam !== "requeue" &&
            ifProcessingParam !== "cancel_requeue"
          ) {
            throw new NodeOperationError(
              this.getNode(),
              `Unknown If Processing action "${ifProcessingParam}".`,
              { itemIndex: i },
            );
          }
          const ifProcessing: PublishIfProcessing = ifProcessingParam;
          const selfExecutionId = this.getExecutionId();
          // Cancel-and-requeue on a leased message must be able to stop
          // the holder, so validate the credential BEFORE publishing
          // settles anything. (New/waiting messages need no credential
          // in practice, but selecting the option is the user declaring
          // that capability is required.)
          const n8nApiBase =
            ifProcessing === "cancel_requeue" ? await requireN8nApiBase(this, i, "Publish") : "";
          const published = toDataObject(
            await publishMessage(
              this,
              queue,
              messageId,
              data,
              {
                ttlMs: ttlMs > 0 ? ttlMs : undefined,
                upsert,
                ifProcessing,
                ...(ifProcessing === "cancel_requeue" && selfExecutionId !== ""
                  ? { exceptExecutionId: selfExecutionId }
                  : {}),
              },
              { itemIndex: i, operation, queue, messageId },
            ),
          );
          // The server settled a lease under cancel_requeue and reported
          // exactly who held it. Stop that execution (never this one);
          // a WS holder that declared cancelExecution was already asked
          // by the server (cancelSignaled) and simply finishes here too.
          if (published["ifProcessingApplied"] === "cancel_requeue") {
            const savedExecutionId =
              typeof published["holderExecutionId"] === "string"
                ? published["holderExecutionId"]
                : "";
            const holderConsumerId =
              typeof published["holderConsumerId"] === "string"
                ? published["holderConsumerId"]
                : "";
            const outcome = await cancelHolderExecution(this, n8nApiBase, {
              messageId,
              queue,
              holderConsumerId,
              savedExecutionId,
              selfExecutionId,
            });
            published["holderExecutionId"] = outcome.holderExecutionId;
            published["executionCancelled"] = outcome.cancelled;
            published["currentWorkflowCancelled"] = false;
          }
          returnData.push({ json: published });
        } else if (operation === "ack") {
          let response: IDataObject = {};
          let alreadySettled = false;
          const fence = leaseFenceFromItem(toDataObject(items[i]?.json ?? {}), queue, messageId);
          const fenceBody =
            fence.consumerId !== undefined || fence.deliveryCount !== undefined
              ? { ...fence }
              : undefined;
          try {
            response = toDataObject(
              await request.call(
                this,
                "POST",
                messageActionPath(queue, messageId, "ack"),
                fenceBody,
                { itemIndex: i, operation, queue, messageId },
              ),
            );
          } catch (ackError) {
            if (apiCodeOf(ackError) === "VALIDATION_ERROR" && fenceBody !== undefined) {
              // Older server without fencing fields: retry unfenced.
              response = toDataObject(
                await request.call(
                  this,
                  "POST",
                  messageActionPath(queue, messageId, "ack"),
                  undefined,
                  { itemIndex: i, operation, queue, messageId },
                ),
              );
            } else if (apiCodeOf(ackError) === "NOT_FOUND") {
              alreadySettled = true;
            } else {
              throw ackError;
            }
          }
          // Resolve a waiting trigger fast (best-effort: the HTTP
          // acknowledgement above already settled).
          try {
            await Promise.resolve(
              this.sendResponse({
                ...(items[i]?.json ?? {}),
                queue,
                messageId,
                acked: true,
              }),
            ).catch(() => undefined);
          } catch {
            // ignore — standalone acknowledgement already succeeded
          }
          returnData.push({
            json: { queue, messageId, acked: true, alreadySettled, ...response },
            pairedItem: { item: i },
          });
        } else if (operation === "requeue") {
          const options = this.getNodeParameter("options", i, {}) as {
            messageData?: unknown;
            ttlMs?: number;
          };
          const hasReplacement = options.messageData !== undefined;
          const replacement = hasReplacement
            ? parseMessageData(this, options.messageData, i)
            : undefined;
          // Zero is an explicit "available now" release, not "no delay
          // given": the requeue fallback uses this to promote a delayed
          // message via the TTL endpoint. Invalid delays fail loudly
          // instead of silently becoming an immediate requeue.
          if (
            options.ttlMs !== undefined &&
            (typeof options.ttlMs !== "number" ||
              !Number.isFinite(options.ttlMs) ||
              options.ttlMs < 0 ||
              options.ttlMs > 2_592_000_000)
          ) {
            throw new NodeOperationError(
              this.getNode(),
              "Delay (Ms) must be a number between 0 and 2592000000.",
              { itemIndex: i },
            );
          }
          const delayMs = options.ttlMs !== undefined ? Math.floor(options.ttlMs) : undefined;
          const itemJson = toDataObject(items[i]?.json ?? {});
          const fence = leaseFenceFromItem(itemJson, queue, messageId);
          const requeueBody = buildRequeueBody(replacement, hasReplacement, delayMs, fence);
          const requestContext = { itemIndex: i, operation, queue, messageId };
          const notifyRequeued = async (): Promise<void> => {
            try {
              await Promise.resolve(
                this.sendResponse({
                  ...itemJson,
                  queue,
                  messageId,
                  requeued: true,
                  acked: false,
                }),
              ).catch(() => undefined);
            } catch {
              // ignore — standalone requeue already succeeded
            }
          };
          try {
            const response = await requeueMessage(
              this,
              queue,
              messageId,
              requeueBody,
              requestContext,
            );
            await notifyRequeued();
            returnData.push({ json: toDataObject(response) });
          } catch (requeueError) {
            if (
              apiCodeOf(requeueError) === "VALIDATION_ERROR" &&
              (fence.consumerId !== undefined || fence.deliveryCount !== undefined)
            ) {
              // Older server without fencing fields: retry unfenced before
              // falling back to the forgiving path.
              try {
                const retried = await requeueMessage(
                  this,
                  queue,
                  messageId,
                  buildRequeueBody(replacement, hasReplacement, delayMs),
                  requestContext,
                );
                await notifyRequeued();
                returnData.push({ json: toDataObject(retried) });
                continue;
              } catch {
                // Fall through to the forgiving path with the original error.
              }
            }
            // Forgiving requeue: the fast path above covers the normal
            // leased case in one call. Anything else (already waiting,
            // never published) is resolved into "queued" instead of
            // surfacing a state error.
            const ensured = await ensureQueued(this, {
              itemIndex: i,
              queue,
              messageId,
              replacement,
              hasReplacement,
              delayMs,
              itemJson,
              fence,
              requeueError,
            });
            await notifyRequeued();
            returnData.push({ json: ensured });
          }
        } else if (operation === "delete") {
          const notExistAction = strParam(
            this.getNodeParameter("notExistAction", i, "skip"),
            "skip",
          );
          const processingAction = strParam(
            this.getNodeParameter("processingAction", i, "skip"),
            "skip",
          );
          const requestContext = { itemIndex: i, operation, queue, messageId };
          try {
            await request.call(
              this,
              "DELETE",
              messagePath(queue, messageId),
              undefined,
              requestContext,
            );
            returnData.push({ json: { queue, messageId, deleted: true } });
          } catch (deleteError) {
            const errorCode = apiCodeOf(deleteError);

            // The message may already be gone (settled or never published).
            if (errorCode === "NOT_FOUND") {
              if (notExistAction === "error") throw deleteError;
              returnData.push({
                json: {
                  queue,
                  messageId,
                  deleted: false,
                  skipped: true,
                  state: "not_exist",
                },
                pairedItem: { item: i },
              });
              continue;
            }

            // TheMQ only deletes waiting messages. A leased message answers
            // with CONFLICT, so settle it according to the user's choice.
            if (errorCode !== "CONFLICT") throw deleteError;

            if (processingAction === "skip") {
              returnData.push({
                json: {
                  queue,
                  messageId,
                  deleted: false,
                  skipped: true,
                  state: "unacked",
                },
                pairedItem: { item: i },
              });
              continue;
            }

            const selfExecutionId = this.getExecutionId();
            // Cancel options stop the workflow that HOLDS this message,
            // never the workflow running this Delete node. The Delete node
            // does everything; the trigger stays simple. n8n cannot cancel
            // another execution in-process, so use the n8n public API with
            // an n8n API credential on THIS node.
            let holderExecutionId: string | undefined;
            if (processingAction === "cancel_ack" || processingAction === "cancel_requeue") {
              const n8nApiBase = await requireN8nApiBase(this, i, "Delete");

              // Find the holding execution BEFORE settling. Prefer the
              // id the trigger saved in TheMQ (real execution id inside
              // `execute`), then fall back to scanning n8n.
              let savedExecutionId = "";
              let holderConsumerId = "";
              let currentState = "";
              try {
                const current = await request.call(
                  this,
                  "GET",
                  messagePath(queue, messageId),
                  undefined,
                  { ...requestContext, operation: "get" },
                );
                const holder = asRecord(current["holder"]);
                holderConsumerId =
                  typeof current["consumerId"] === "string" ? current["consumerId"] : "";
                currentState = typeof current["state"] === "string" ? current["state"] : "";
                savedExecutionId =
                  holder["connected"] === true && typeof holder["executionId"] === "string"
                    ? holder["executionId"]
                    : "";
              } catch (err) {
                if (apiCodeOf(err) !== "NOT_FOUND") throw err;
              }

              if (savedExecutionId !== "" && savedExecutionId !== selfExecutionId) {
                holderExecutionId = savedExecutionId;
              } else if (
                holderConsumerId === "" &&
                (currentState === "ready" || currentState === "delayed")
              ) {
                if (processingAction === "cancel_requeue") {
                  // Already waiting again: that is the requested outcome.
                  returnData.push({
                    json: {
                      queue,
                      messageId,
                      deleted: false,
                      settled: "requeued",
                      currentWorkflowCancelled: false,
                      holderExecutionId: null,
                      executionCancelled: false,
                      alreadyQueued: true,
                    },
                    pairedItem: { item: i },
                  });
                  continue;
                }
                // cancel_ack: the lease vanished before the lookup and the
                // message is waiting again: a plain delete settles it.
                let removed = false;
                let deleteConflict = false;
                try {
                  await request.call(this, "DELETE", messagePath(queue, messageId), undefined, {
                    ...requestContext,
                    operation: "delete",
                  });
                  removed = true;
                } catch (deleteError) {
                  const code = apiCodeOf(deleteError);
                  if (code === "CONFLICT") {
                    deleteConflict = true;
                  } else if (code !== "NOT_FOUND") {
                    throw deleteError;
                  }
                }
                if (removed) {
                  returnData.push({
                    json: {
                      queue,
                      messageId,
                      deleted: true,
                      settled: "deleted",
                      currentWorkflowCancelled: false,
                      holderExecutionId: null,
                      executionCancelled: false,
                    },
                    pairedItem: { item: i },
                  });
                  continue;
                }
                if (deleteConflict) {
                  // Leased again between lookup and delete: refresh the
                  // holder before scanning instead of searching stale.
                  const refreshed = await fetchMessage(this, queue, messageId, {
                    ...requestContext,
                    operation: "get",
                  });
                  holderConsumerId =
                    refreshed !== undefined && typeof refreshed["consumerId"] === "string"
                      ? refreshed["consumerId"]
                      : "";
                  currentState =
                    refreshed !== undefined && typeof refreshed["state"] === "string"
                      ? refreshed["state"]
                      : "";
                }
                holderExecutionId = await findExecutionForMessage(
                  this,
                  n8nApiBase,
                  messageId,
                  selfExecutionId,
                  queue,
                  holderConsumerId,
                );
              } else {
                holderExecutionId = await findExecutionForMessage(
                  this,
                  n8nApiBase,
                  messageId,
                  selfExecutionId,
                  queue,
                  holderConsumerId,
                );
              }
              if (holderExecutionId === undefined) {
                throw new NodeOperationError(
                  this.getNode(),
                  `Cancel Workflow needs a running execution holding message "${messageId}", ` +
                    "but none was found through the n8n API. Use Skip, or enable n8n execution data.",
                  { itemIndex: i },
                );
              }

              // Settle the message; never cancel this workflow.
              let settledOutcome: "acked" | "requeued" | "deleted" | null =
                processingAction === "cancel_ack" ? "acked" : "requeued";
              let messageRemoved = processingAction === "cancel_ack";
              try {
                if (processingAction === "cancel_ack") {
                  await request.call(
                    this,
                    "POST",
                    messageActionPath(queue, messageId, "ack"),
                    {},
                    { ...requestContext, operation: "ack" },
                  );
                } else {
                  await request.call(
                    this,
                    "POST",
                    messageActionPath(queue, messageId, "requeue"),
                    {},
                    { ...requestContext, operation: "requeue" },
                  );
                }
              } catch (settleError) {
                const settleCode = apiCodeOf(settleError);
                if (settleCode === "NOT_FOUND") {
                  if (notExistAction === "error") throw settleError;
                  settledOutcome = null; // already gone; nothing to settle
                  messageRemoved = false;
                } else if (settleCode === "CONFLICT" && processingAction === "cancel_ack") {
                  // The lease vanished; remove the waiting message instead.
                  await request
                    .call(this, "DELETE", messagePath(queue, messageId), undefined, {
                      ...requestContext,
                      operation: "delete",
                    })
                    .catch((err: unknown) => {
                      if (apiCodeOf(err) === "NOT_FOUND") messageRemoved = false;
                      else throw err;
                    });
                  settledOutcome = messageRemoved ? "deleted" : null;
                } else if (settleCode === "CONFLICT" && processingAction === "cancel_requeue") {
                  // A concurrent requeue already put it back; never delete it.
                  settledOutcome = null;
                  messageRemoved = false;
                } else {
                  throw settleError;
                }
              }

              // Stop the holding execution; honestly report the outcome.
              const cancelled = await stopExecution(this, n8nApiBase, holderExecutionId);
              returnData.push({
                json: {
                  queue,
                  messageId,
                  deleted: messageRemoved,
                  settled: settledOutcome,
                  currentWorkflowCancelled: false,
                  holderExecutionId,
                  executionCancelled: cancelled,
                },
                pairedItem: { item: i },
              });
              continue;
            }

            // Unknown processing action: nothing was settled. Fail loudly.
            throw new NodeOperationError(
              this.getNode(),
              `Unknown If the Message Is Processing action "${processingAction}".`,
              { itemIndex: i },
            );
          }
        } else {
          throw new NodeOperationError(this.getNode(), `Unknown operation "${operation}".`, {
            itemIndex: i,
          });
        }
      } catch (error) {
        if (this.continueOnFail()) {
          returnData.push({
            json: { error: errorMessage(error) },
            pairedItem: { item: i },
          });
          continue;
        }
        throw error;
      }
    }
    return [returnData];
  }
}

function parseMessageData(context: IExecuteFunctions, value: unknown, itemIndex: number): unknown {
  if (typeof value !== "string") return value;
  try {
    return JSON.parse(value) as unknown;
  } catch {
    throw new NodeOperationError(context.getNode(), "Message Data is not valid JSON.", {
      itemIndex,
    });
  }
}

async function publishMessage(
  context: IExecuteFunctions,
  queue: string,
  messageId: string,
  data: unknown,
  options: PublishOptions,
  requestContext: RequestContext,
): Promise<IDataObject> {
  return request.call(
    context,
    "POST",
    messagesPath(queue),
    buildPublishBody(messageId, data, options),
    { ...requestContext },
  );
}

async function requeueMessage(
  context: IExecuteFunctions,
  queue: string,
  messageId: string,
  body: Record<string, unknown>,
  requestContext: RequestContext,
): Promise<IDataObject> {
  return request.call(context, "POST", messageActionPath(queue, messageId, "requeue"), body, {
    ...requestContext,
  });
}

/** GET a message; undefined when it does not exist. Other failures throw. */
async function fetchMessage(
  context: IExecuteFunctions,
  queue: string,
  messageId: string,
  requestContext: RequestContext,
): Promise<IDataObject | undefined> {
  try {
    return toDataObject(
      await request.call(context, "GET", messagePath(queue, messageId), undefined, {
        ...requestContext,
      }),
    );
  } catch (error) {
    if (apiCodeOf(error) === "NOT_FOUND") return undefined;
    throw error;
  }
}

interface EnsureQueuedInput {
  itemIndex: number;
  queue: string;
  messageId: string;
  replacement: unknown;
  hasReplacement: boolean;
  delayMs: number | undefined;
  itemJson: IDataObject;
  fence?: { consumerId?: string | undefined; deliveryCount?: number | undefined } | undefined;
  requeueError: unknown;
}

/**
 * Resolve a failed requeue into "queued". Only NOT_FOUND/CONFLICT enter
 * here; anything else (auth, transport, validation) rethrows at once.
 * At most one state-changing retry follows the GET, so races settle
 * instead of looping.
 */
async function ensureQueued(
  context: IExecuteFunctions,
  input: EnsureQueuedInput,
): Promise<IDataObject> {
  const { itemIndex, queue, messageId, replacement, hasReplacement, delayMs, itemJson, fence } =
    input;
  const code = apiCodeOf(input.requeueError);
  if (code !== "NOT_FOUND" && code !== "CONFLICT") throw input.requeueError;
  const requestContext: RequestContext = { itemIndex, operation: "requeue", queue, messageId };
  const requeueBody = buildRequeueBody(replacement, hasReplacement, delayMs, fence);
  const current = await fetchMessage(context, queue, messageId, requestContext);
  if (current === undefined) {
    // Never published (or already gone): publish it. The trigger item
    // carries the original payload, so workflows that requeue a
    // trigger-delivered id without explicit data still work.
    const payload = hasReplacement ? replacement : itemJson["data"];
    if (payload === undefined) {
      throw new NodeOperationError(
        context.getNode(),
        `TheMQ NOT_FOUND: message "${messageId}" does not exist in queue "${queue}" and no replacement payload was provided. Add Message Data to the Requeue Options to create it.`,
        { itemIndex },
      );
    }
    try {
      const published = await publishMessage(
        context,
        queue,
        messageId,
        payload,
        {
          ttlMs: delayMs,
          // Tolerate a race that created the message after the GET.
          upsert: true,
        },
        requestContext,
      );
      return { ...toDataObject(published), queued: true };
    } catch (publishError) {
      if (apiCodeOf(publishError) === "CONFLICT") {
        // Lost the race: the message is leased now, so the requeue
        // that just failed will succeed on the new terms.
        return toDataObject(
          await requeueMessage(context, queue, messageId, requeueBody, requestContext),
        );
      }
      throw publishError;
    }
  }
  if (current["state"] === "unacked") {
    // Changed under us between the requeue and the GET: one retry on
    // the current terms instead of reporting a stale state.
    return toDataObject(
      await requeueMessage(context, queue, messageId, requeueBody, requestContext),
    );
  }
  // Already waiting (ready/delayed): success without moving it, unless
  // replacement data or a real delay was given. Zero only promotes a
  // delayed message; an already-ready message stays where it is.
  const readyAlready = delayMs === 0 && current["state"] === "ready";
  if (!hasReplacement && (delayMs === undefined || readyAlready)) {
    return {
      queue,
      messageId,
      requeued: false,
      alreadyQueued: true,
      state: current["state"],
      availableAt: current["availableAt"],
      deliveryCount: current["deliveryCount"],
      // Raw payload passthrough (arbitrary JSON, not necessarily an object).
      data: current["data"],
    };
  }
  if (hasReplacement) {
    // Waiting messages hold no lease, so upsert is the data path; it
    // resets the delivery count. Without an explicit delay, preserve
    // the waiting message's remaining schedule instead of promoting it.
    const remainingTtl =
      delayMs ??
      (typeof current["availableAt"] === "number"
        ? Math.max(0, Math.floor(current["availableAt"] - Date.now()))
        : undefined);
    try {
      const published = await publishMessage(
        context,
        queue,
        messageId,
        replacement,
        { ttlMs: remainingTtl, upsert: true },
        requestContext,
      );
      return { ...toDataObject(published), alreadyQueued: true };
    } catch (publishError) {
      if (apiCodeOf(publishError) === "CONFLICT") {
        // Leased between the GET and the publish: requeue on the new
        // terms once instead of failing.
        return toDataObject(
          await requeueMessage(context, queue, messageId, requeueBody, requestContext),
        );
      }
      throw publishError;
    }
  }
  // Delay-only: the TTL endpoint moves the message without touching
  // the payload or the delivery count. If a consumer leases it between
  // the GET and the TTL call, retry the requeue once on the new terms.
  try {
    const moved = await request.call(
      context,
      "PUT",
      messageActionPath(queue, messageId, "ttl"),
      { ttl: delayMs },
      { ...requestContext },
    );
    return {
      queue,
      messageId,
      requeued: false,
      alreadyQueued: true,
      // Keep the waiting message's payload/count in the result, as the
      // no-op path does, while the TTL response supplies the new state.
      data: current["data"],
      deliveryCount: current["deliveryCount"],
      ...toDataObject(moved),
    };
  } catch (ttlError) {
    if (apiCodeOf(ttlError) === "CONFLICT") {
      return toDataObject(
        await requeueMessage(context, queue, messageId, requeueBody, requestContext),
      );
    }
    throw ttlError;
  }
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function request(
  this: IExecuteFunctions,
  method: IHttpRequestMethods,
  path: string,
  body: Record<string, unknown> | undefined,
  context: RequestContext,
): Promise<IDataObject> {
  let baseUrl = "";
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      const credentials = (await this.getCredentials("theMqApi")) as unknown as {
        baseUrl?: string;
      };
      baseUrl = normalizeBaseUrl((credentials.baseUrl ?? "").trim());
      return toDataObject(
        await this.helpers.requestWithAuthentication.call(this, "theMqApi", {
          method,
          baseURL: baseUrl,
          url: path,
          ...(body !== undefined ? { body } : {}),
          json: true,
        }),
      );
    } catch (error) {
      // Retry only idempotent-ish requests on 429; a blind publish retry
      // can duplicate or conflict if the first attempt actually landed.
      const retryable = method !== "POST" || /ack|requeue|execution/.test(path);
      if (retryable && isRateLimited(error) && attempt < 2) {
        await sleep(500 * 2 ** attempt);
        continue;
      }
      const wrapped = new NodeOperationError(
        this.getNode(),
        describeApiError(error, { ...context, baseUrl }),
        { itemIndex: context.itemIndex },
      );
      Object.assign(wrapped, { cause: error });
      throw wrapped;
    }
  }
  throw new NodeOperationError(this.getNode(), "TheMQ request failed.", {
    itemIndex: context.itemIndex,
  });
}

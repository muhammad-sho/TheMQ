"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { TheMq } = require("../dist/nodes/TheMq/TheMq.node.js");

function executionWith(id, consumerId) {
  return {
    id,
    status: "running",
    data: {
      resultData: {
        runData: {
          "TheMQ Trigger": [
            {
              data: {
                main: [
                  [
                    {
                      json: {
                        messageId: "msg",
                        queue: "q",
                        consumerId,
                        triggerNode: "TheMQ Trigger",
                      },
                    },
                  ],
                ],
              },
            },
          ],
        },
      },
    },
  };
}

function context(params, behavior = {}) {
  const calls = [];
  return {
    calls,
    getInputData: () => [{ json: {} }],
    getNodeParameter: (name, _index, fallback) => params[name] ?? fallback,
    getNode: () => ({
      name: "TheMQ",
      type: "theMq",
      typeVersion: 1,
      position: [0, 0],
      parameters: {},
    }),
    getCredentials: async (type) => {
      if (type === "n8nApi") {
        return behavior.n8nApi ?? { baseUrl: "http://n8n.local", apiKey: "secret" };
      }
      return { baseUrl: "http://127.0.0.1:1" };
    },
    getExecutionId: () => "exec-1",
    continueOnFail: () => false,
    sendResponse: () => {},
    logger: { warn: () => {} },
    helpers: {
      requestWithAuthentication: {
        call: async (_thisArg, credential, request) => {
          calls.push({ ...request, credential });

          if (credential === "n8nApi") {
            if (request.method === "GET" && request.url === "/executions") {
              if (behavior.noHoldingExecution) return { data: [], nextCursor: null };
              return {
                data: [executionWith(behavior.scanExecutionId ?? "holder-exec", "c1")],
                nextCursor: null,
              };
            }
            if (request.method === "POST" && request.url.endsWith("/stop")) {
              if (behavior.stopFails) throw new Error("stop failed");
              return {};
            }
            throw new Error(`Unexpected n8n API request: ${request.method} ${request.url}`);
          }

          if (request.method === "POST" && request.url === "/queues/q/messages") {
            return (
              behavior.publishResponse ?? {
                id: "msg",
                queue: "q",
                state: "ready",
                upserted: false,
                skipped: false,
                deliveryCount: 0,
              }
            );
          }

          throw new Error(`Unexpected request: ${request.method} ${request.url}`);
        },
      },
    },
  };
}

const base = {
  operation: "publish",
  queue: "q",
  messageId: "msg",
  messageData: '{"v":2}',
  ttlMs: 0,
  upsert: false,
};

function publishCall(ctx) {
  return ctx.calls.find((call) => call.credential === "theMqApi" && call.method === "POST");
}

test("node exposes If Processing instead of On Conflict for Publish", () => {
  const properties = new TheMq().description.properties;
  assert.ok(!properties.some((p) => p.name === "onConflict"));
  const field = properties.find((p) => p.name === "ifProcessing");
  assert.ok(field, "ifProcessing field exists");
  assert.deepEqual(
    field.options.map((o) => o.value),
    ["error", "skip", "requeue", "cancel_requeue"],
  );
});

test("publish sends ifProcessing skip and no legacy onConflict key", async () => {
  const ctx = context(
    { ...base, ifProcessing: "skip" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "unacked",
        upserted: false,
        skipped: true,
        deliveryCount: 1,
      },
    },
  );

  const result = await new TheMq().execute.call(ctx);

  const body = publishCall(ctx).body;
  assert.equal(body.ifProcessing, "skip");
  assert.ok(!("onConflict" in body));
  assert.equal(result[0][0].json.skipped, true);
  assert.ok(!ctx.calls.some((call) => call.credential === "n8nApi"));
});

test("publish omits ifProcessing for the default error policy", async () => {
  const ctx = context(base);

  await new TheMq().execute.call(ctx);

  assert.ok(!("ifProcessing" in publishCall(ctx).body));
});

test("publish requeue sends the policy and makes no n8n API calls", async () => {
  const ctx = context(
    { ...base, ifProcessing: "requeue" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "ready",
        upserted: true,
        skipped: false,
        deliveryCount: 0,
        ifProcessingApplied: "requeue",
        holderConsumerId: "c1",
        holderExecutionId: null,
      },
    },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(publishCall(ctx).body.ifProcessing, "requeue");
  assert.equal(result[0][0].json.ifProcessingApplied, "requeue");
  assert.ok(!ctx.calls.some((call) => call.credential === "n8nApi"));
});

test("publish cancel_requeue stops the saved holding execution", async () => {
  const ctx = context(
    { ...base, ifProcessing: "cancel_requeue" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "ready",
        upserted: true,
        skipped: false,
        deliveryCount: 2,
        ifProcessingApplied: "cancel_requeue",
        holderConsumerId: "c1",
        holderExecutionId: "holder-exec",
      },
      // Scan would return a different execution; the saved id must win
      // without any scan at all.
      scanExecutionId: "scan-exec",
    },
  );

  const result = await new TheMq().execute.call(ctx);

  const body = publishCall(ctx).body;
  assert.equal(body.ifProcessing, "cancel_requeue");
  assert.equal(body.exceptExecutionId, "exec-1");
  assert.equal(result[0][0].json.executionCancelled, true);
  assert.equal(result[0][0].json.holderExecutionId, "holder-exec");
  assert.equal(result[0][0].json.currentWorkflowCancelled, false);
  assert.ok(
    ctx.calls.some(
      (call) =>
        call.credential === "n8nApi" &&
        call.method === "POST" &&
        call.url === "/executions/holder-exec/stop",
    ),
  );
  assert.ok(!ctx.calls.some((call) => call.method === "GET" && call.url === "/executions"));
});

test("publish cancel_requeue falls back to scanning by holder consumer", async () => {
  const ctx = context(
    { ...base, ifProcessing: "cancel_requeue" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "delayed",
        upserted: true,
        skipped: false,
        deliveryCount: 1,
        ifProcessingApplied: "cancel_requeue",
        holderConsumerId: "c1",
        holderExecutionId: null,
      },
    },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.executionCancelled, true);
  assert.equal(result[0][0].json.holderExecutionId, "holder-exec");
});

test("publish cancel_requeue requires the n8n API credential before publishing", async () => {
  const ctx = context(
    { ...base, ifProcessing: "cancel_requeue" },
    { n8nApi: { baseUrl: "", apiKey: "" } },
  );

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error.message.includes("n8n API credential on this Publish node"),
  );
  // Nothing was published: the lease was never settled without a stop.
  assert.ok(!ctx.calls.some((call) => call.method === "POST"));
});

test("publish cancel_requeue never stops this execution", async () => {
  const ctx = context(
    { ...base, ifProcessing: "cancel_requeue" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "ready",
        upserted: true,
        skipped: false,
        deliveryCount: 1,
        ifProcessingApplied: "cancel_requeue",
        holderConsumerId: "c1",
        holderExecutionId: "exec-1",
      },
      // The only execution the scan can see is this one: it is skipped.
      scanExecutionId: "exec-1",
    },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.executionCancelled, false);
  assert.equal(result[0][0].json.currentWorkflowCancelled, false);
  assert.ok(!ctx.calls.some((call) => call.url === "/executions/exec-1/stop"));
});

test("publish cancel_requeue reports a failed stop honestly", async () => {
  const ctx = context(
    { ...base, ifProcessing: "cancel_requeue" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "ready",
        upserted: true,
        skipped: false,
        deliveryCount: 1,
        ifProcessingApplied: "cancel_requeue",
        holderConsumerId: "c1",
        holderExecutionId: "holder-exec",
      },
      stopFails: true,
    },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.ifProcessingApplied, "cancel_requeue");
  assert.equal(result[0][0].json.executionCancelled, false);
});

test("publish cancel_requeue still stops the holder when the copy dead-letters at the cap", async () => {
  const ctx = context(
    { ...base, ifProcessing: "cancel_requeue" },
    {
      publishResponse: {
        id: "msg",
        queue: "q",
        state: "ready",
        upserted: true,
        skipped: false,
        deliveryCount: 3,
        ifProcessingApplied: "cancel_requeue",
        holderConsumerId: "c1",
        holderExecutionId: "holder-exec",
        deadLettered: true,
        deadLetterQueue: "dead",
        deadLetteredId: "q:msg",
      },
    },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.deadLettered, true);
  assert.equal(result[0][0].json.deadLetteredId, "q:msg");
  assert.equal(result[0][0].json.executionCancelled, true);
  assert.ok(
    ctx.calls.some(
      (call) =>
        call.credential === "n8nApi" &&
        call.method === "POST" &&
        call.url === "/executions/holder-exec/stop",
    ),
  );
});

test("publish rejects an unknown If Processing action", async () => {
  const ctx = context({ ...base, ifProcessing: "replace" });

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error.message.includes('Unknown If Processing action "replace"'),
  );
  assert.ok(!ctx.calls.some((call) => call.method === "POST"));
});

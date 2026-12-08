"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { TheMq } = require("../dist/nodes/TheMq/TheMq.node.js");

function context(params, behavior = {}) {
  const calls = [];
  let deleteCalls = 0;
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
    continueOnFail: () => behavior.continueOnFail ?? false,
    sendResponse: () => {},
    logger: { warn: () => {} },
    helpers: {
      requestWithAuthentication: {
        call: async (_thisArg, credential, request) => {
          calls.push({ ...request, credential });

          // n8n public API (Delete-node-only cancellation).
          if (credential === "n8nApi") {
            if (request.method === "GET" && request.url === "/executions") {
              if (behavior.noHoldingExecution) return { data: [], nextCursor: null };
              return {
                data: [
                  {
                    id: "holder-exec",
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
                                        consumerId: "c1",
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
                  },
                ],
                nextCursor: null,
              };
            }
            if (request.method === "POST" && request.url === "/executions/holder-exec/stop") {
              if (behavior.stopFails) throw new Error("stop failed");
              return {};
            }
            throw new Error(`Unexpected n8n API request: ${request.method} ${request.url}`);
          }

          // TheMQ API.
          if (request.method === "DELETE") {
            deleteCalls += 1;
            if (behavior.notFound) {
              const error = new Error("Not found");
              error.response = { data: { error: { code: "NOT_FOUND", message: "not found." } } };
              throw error;
            }
            if (behavior.conflict && (behavior.settleConflict !== true || deleteCalls === 1)) {
              const error = new Error("Conflict");
              error.response = { data: { error: { code: "CONFLICT", message: "unacked." } } };
              throw error;
            }
            return {};
          }

          if (request.method === "GET") {
            return { id: "msg", queue: "q", state: "unacked", consumerId: "c1" };
          }

          if (
            behavior.settleConflict &&
            request.method === "POST" &&
            (request.url.endsWith("/ack") || request.url.endsWith("/requeue"))
          ) {
            const error = new Error("Conflict");
            error.response = { data: { error: { code: "CONFLICT", message: "ready now." } } };
            throw error;
          }

          if (request.method === "POST" && request.url.endsWith("/ack")) {
            return { id: "msg", queue: "q", acked: true };
          }

          if (request.method === "POST" && request.url.endsWith("/requeue")) {
            return { id: "msg", queue: "q", requeued: true };
          }

          throw new Error(`Unexpected request: ${request.method} ${request.url}`);
        },
      },
    },
  };
}

const base = { operation: "delete", queue: "q", messageId: "msg" };

test("deletes a waiting message", async () => {
  const ctx = context(base);
  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.deleted, true);
  assert.ok(ctx.calls.some((call) => call.method === "DELETE"));
});

test("skips a missing message by default", async () => {
  const ctx = context(base, { notFound: true });
  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.deleted, false);
  assert.equal(result[0][0].json.skipped, true);
  assert.equal(result[0][0].json.state, "not_exist");
});

test("can fail on a missing message when configured", async () => {
  const ctx = context({ ...base, notExistAction: "error" }, { notFound: true });

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error.message.includes("NOT_FOUND"),
  );
});

test("skips a processing message when configured", async () => {
  const ctx = context({ ...base, processingAction: "skip" }, { conflict: true });
  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.skipped, true);
  assert.equal(result[0][0].json.state, "unacked");
  assert.ok(!ctx.calls.some((call) => call.method === "POST"));
});

test("cancel_ack acknowledges and stops the holding execution", async () => {
  const ctx = context({ ...base, processingAction: "cancel_ack" }, { conflict: true });

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.settled, "acked");
  assert.equal(result[0][0].json.executionCancelled, true);
  assert.equal(result[0][0].json.holderExecutionId, "holder-exec");
  assert.equal(result[0][0].json.currentWorkflowCancelled, false);
  // Find execution, then ack, then stop. Plain ack (no cancelHolder).
  const ack = ctx.calls.find((call) => call.method === "POST" && call.url.endsWith("/ack"));
  assert.deepEqual(ack.body, {});
  assert.ok(
    ctx.calls.some(
      (call) =>
        call.credential === "n8nApi" &&
        call.method === "POST" &&
        call.url === "/executions/holder-exec/stop",
    ),
  );
  assert.ok(!ctx.calls.some((call) => call.method === "POST" && call.url.endsWith("/requeue")));
});

test("scan fallback never stops an execution that does not hold the lease", async () => {
  const ctx = context({ ...base, processingAction: "cancel_ack" }, { conflict: true });
  const original = ctx.helpers.requestWithAuthentication;
  ctx.helpers.requestWithAuthentication = {
    call: async (thisArg, credential, httpRequest) => {
      if (
        credential === "n8nApi" &&
        httpRequest.method === "GET" &&
        httpRequest.url === "/executions"
      ) {
        return {
          data: [
            {
              id: "other-exec",
              status: "running",
              workflowId: "other-workflow",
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
                                  consumerId: "someone-else",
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
            },
          ],
          nextCursor: null,
        };
      }
      return original.call(thisArg, credential, httpRequest);
    },
  };

  await assert.rejects(() => new TheMq().execute.call(ctx), /none was found/);
  assert.ok(!ctx.calls.some((call) => call.url === "/executions/other-exec/stop"));
});

test("cancel_requeue requeues and stops the holding execution", async () => {
  const ctx = context({ ...base, processingAction: "cancel_requeue" }, { conflict: true });

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.settled, "requeued");
  assert.equal(result[0][0].json.executionCancelled, true);
  const requeue = ctx.calls.find((call) => call.method === "POST" && call.url.endsWith("/requeue"));
  assert.deepEqual(requeue.body, {});
});

test("cancel_requeue does not delete a concurrently requeued message", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_requeue" },
    { conflict: true, settleConflict: true },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.deleted, false);
  assert.equal(result[0][0].json.settled, null);
  assert.equal(
    ctx.calls.filter((call) => call.method === "DELETE" && call.url === "/queues/q/messages/msg")
      .length,
    1,
  );
});

test("cancel options require an n8n API credential on the Delete node", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_ack" },
    { conflict: true, n8nApi: { baseUrl: "", apiKey: "" } },
  );

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error.message.includes("n8n API credential on this Delete node"),
  );
  assert.ok(!ctx.calls.some((call) => call.method === "POST"));
});

test("cancel options refuse when no holding execution is found", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_ack" },
    { conflict: true, noHoldingExecution: true },
  );

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error.message.includes("a running execution holding message"),
  );
  // Refused before settling.
  assert.ok(!ctx.calls.some((call) => call.method === "POST" && call.url.endsWith("/ack")));
});

test("cancel options never cancel the Delete execution", async () => {
  const ctx = context({ ...base, processingAction: "cancel_ack" }, { conflict: true });

  // A holding-execution scan that would match id "exec-1" (this execution)
  // must skip it; our mock returns "holder-exec", but assert no stop on exec-1.
  const result = await new TheMq().execute.call(ctx);
  assert.ok(
    !ctx.calls.some((call) => call.method === "POST" && call.url === "/executions/exec-1/stop"),
  );
  assert.equal(result[0][0].json.executionCancelled, true);
});

test("cancel reports a failed stop honestly after settlement", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_ack" },
    { conflict: true, stopFails: true },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.settled, "acked");
  assert.equal(result[0][0].json.executionCancelled, false);
});

test("continueOnFail does not swallow cancellation errors", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_ack" },
    { conflict: true, noHoldingExecution: true, continueOnFail: true },
  );

  const result = await new TheMq().execute.call(ctx);
  assert.ok(result[0][0].json.error.includes("a running execution holding message"));
});

test("cancel options delete the message when the lease vanished first", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_ack" },
    { conflict: true, settleConflict: true },
  );

  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.deleted, true);
  assert.equal(result[0][0].json.settled, "deleted");
  assert.ok(
    ctx.calls.some((call) => call.method === "DELETE" && call.url === "/queues/q/messages/msg"),
  );
  assert.equal(result[0][0].json.executionCancelled, true);
});

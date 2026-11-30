"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { ManualExecutionCancelledError } = require("n8n-workflow");
const { TheMq } = require("../dist/nodes/TheMq/TheMq.node.js");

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
    getCredentials: async () => ({ baseUrl: "http://127.0.0.1:1" }),
    getExecutionId: () => "exec-1",
    continueOnFail: () => behavior.continueOnFail ?? false,
    sendResponse: () => {},
    helpers: {
      requestWithAuthentication: {
        call: async (_thisArg, _credential, request) => {
          calls.push(request);

          if (request.method === "DELETE") {
            if (behavior.conflict) {
              const error = new Error("Conflict");
              error.response = {
                data: {
                  error: {
                    code: "CONFLICT",
                    message: "Cannot delete a message while it is unacked.",
                  },
                },
              };
              throw error;
            }
            return {};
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

test("skips a processing message when configured", async () => {
  const ctx = context({ ...base, processingAction: "skip" }, { conflict: true });
  const result = await new TheMq().execute.call(ctx);

  assert.equal(result[0][0].json.skipped, true);
  assert.equal(result[0][0].json.state, "unacked");
  assert.ok(!ctx.calls.some((call) => call.method === "POST"));
});

test("cancel_ack acknowledges and cancels the workflow", async () => {
  const ctx = context({ ...base, processingAction: "cancel_ack" }, { conflict: true });

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error instanceof ManualExecutionCancelledError,
  );

  assert.ok(ctx.calls.some((call) => call.method === "POST" && call.url.endsWith("/ack")));
  assert.ok(!ctx.calls.some((call) => call.method === "POST" && call.url.endsWith("/requeue")));
});

test("cancel_requeue requeues and cancels the workflow", async () => {
  const ctx = context({ ...base, processingAction: "cancel_requeue" }, { conflict: true });

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error instanceof ManualExecutionCancelledError,
  );

  assert.ok(ctx.calls.some((call) => call.method === "POST" && call.url.endsWith("/requeue")));
});

test("continueOnFail does not swallow workflow cancellation", async () => {
  const ctx = context(
    { ...base, processingAction: "cancel_ack" },
    { conflict: true, continueOnFail: true },
  );

  await assert.rejects(
    () => new TheMq().execute.call(ctx),
    (error) => error instanceof ManualExecutionCancelledError,
  );
});

"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { WebSocketServer } = require("ws");
const { TheMqTrigger } = require("../dist/nodes/TheMqTrigger/TheMqTrigger.node.js");

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** Start a tiny TheMQ-shaped WebSocket server. */
async function startServer() {
  const hellos = [];
  const settles = [];
  const wss = new WebSocketServer({ port: 0, host: "127.0.0.1" });
  wss.on("connection", (socket) => {
    socket.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }
      if (msg.action === "hello") {
        hellos.push(msg);
        // Deliver before ready so the trigger buffers it as "early".
        socket.send(
          JSON.stringify({
            type: "message",
            id: "m1",
            queue: "q",
            consumerId: msg.consumerId || "c1",
            data: { hello: "world" },
            deliveryCount: 1,
            redelivered: false,
            dependencyTimedOut: false,
            visibleAt: 0,
          }),
        );
        socket.send(
          JSON.stringify({
            type: "ready",
            queue: "q",
            consumerId: msg.consumerId || "c1",
            prefetch: msg.prefetch || 1,
          }),
        );
      } else if (msg.action === "ack" || msg.action === "requeue") {
        settles.push(msg);
        socket.send(
          JSON.stringify(
            msg.action === "ack"
              ? { type: "acked", id: msg.id, deliveries: 1 }
              : {
                  type: "requeued",
                  id: msg.id,
                  requeued: true,
                  deadLettered: false,
                  state: "ready",
                  availableAt: 0,
                  deliveries: 1,
                },
          ),
        );
      }
    });
  });
  await new Promise((resolve) => wss.once("listening", resolve));
  const address = wss.address();
  const port = typeof address === "object" && address ? address.port : 0;
  return { wss, port, hellos, settles };
}

function context(baseUrl, options, emitted, mode = "manual", extraParams = {}) {
  const httpCalls = [];
  return {
    httpCalls,
    getNodeParameter: (name, _index, fallback) => {
      if (name in extraParams) return extraParams[name];
      if (name === "queue") return "q";
      if (name === "options") return options;
      if (name === "waitForQueues") return {};
      return fallback;
    },
    getNode: () => ({
      name: "TheMQ Trigger",
      type: "theMqTrigger",
      typeVersion: 1,
      position: [0, 0],
      parameters: {},
    }),
    getWorkflow: () => ({ id: "wf1" }),
    getCredentials: async () => ({ baseUrl, apiToken: "0123456789abcdef" }),
    getMode: () => mode,
    emit: (items, hook, runPromise) => {
      emitted.push(items);
      // LaterMessageNode: no later settlement -> let execution end success.
      if (hook) hook.resolve({});
      if (runPromise) runPromise.resolve({ data: { resultData: {} } });
    },
    emitError: () => {},
    logger: { error: () => {}, warn: () => {} },
    helpers: {
      requestWithAuthentication: {
        call: async (_thisArg, _credential, request) => {
          httpCalls.push({ method: request.method ?? "GET", url: request.url });
          return {
            capabilities: {
              waitForQueues: true,
              waitForQueuesMatch: true,
              waitForQueuesMatchValueFrom: true,
              waitForQueuesTimeout: true,
            },
          };
        },
      },
      createDeferredPromise: deferred,
    },
  };
}

test("manual trigger emits one message and acknowledges it", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      { acknowledge: "immediately" },
      emitted,
      "manual",
    );
    const response = await trigger.trigger.call(ctx);
    await response.manualTriggerFunction();
    assert.equal(emitted.length, 1);
    assert.equal(emitted[0][0][0].json.messageId, "m1");
    assert.equal(
      server.settles.some((s) => s.action === "ack" && s.id === "m1"),
      true,
    );
  } finally {
    server.wss.close();
  }
});

test("waitForQueues is forwarded in hello", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      { acknowledge: "immediately", waitForQueues: "fallback, audit" },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    const hello = server.hellos[0];
    assert.ok(hello, "hello received");
    assert.deepEqual(hello.waitForQueues, ["fallback", "audit"]);
  } finally {
    server.wss.close();
  }
});

test("waitForQueues match key/value produces object form", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchValue: "V",
      },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    const hello = server.hellos[0];
    assert.deepEqual(hello.waitForQueues, [{ queue: "fallback", match: { key: "k", value: "V" } }]);
  } finally {
    server.wss.close();
  }
});

test("waitForQueues match key/value strings remain literal", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchValue: "42",
      },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, [
      { queue: "fallback", match: { key: "k", value: "42" } },
    ]);
  } finally {
    server.wss.close();
  }
});

test("waitForQueues match key/value number remains numeric", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchValue: 42,
      },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, [
      { queue: "fallback", match: { key: "k", value: 42 } },
    ]);
  } finally {
    server.wss.close();
  }
});

test("waitForQueues match valueFrom is forwarded", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchValueFrom: "data.id",
      },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, [
      { queue: "fallback", match: { key: "k", valueFrom: "data.id" } },
    ]);
  } finally {
    server.wss.close();
  }
});

test("match key alone defaults to matching this message's id", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "parentId",
      },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, [
      { queue: "fallback", match: { key: "parentId", valueFrom: "id" } },
    ]);
  } finally {
    server.wss.close();
  }
});

test("explicit match modes select the match value source", async () => {
  const cases = [
    {
      label: "messageId mode ignores stale literal/value fields",
      options: {
        waitForQueuesMatchKey: "parentId",
        waitForQueuesMatchMode: "messageId",
        waitForQueuesMatchValue: "stale",
        waitForQueuesMatchValueFrom: "data.stale",
      },
      expected: { key: "parentId", valueFrom: "id" },
    },
    {
      label: "literal mode uses Match Value",
      options: {
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchMode: "literal",
        waitForQueuesMatchValue: 7,
      },
      expected: { key: "k", value: 7 },
    },
    {
      label: "valueFrom mode uses Match Value From",
      options: {
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchMode: "valueFrom",
        waitForQueuesMatchValueFrom: "data.ref",
      },
      expected: { key: "k", valueFrom: "data.ref" },
    },
  ];
  for (const { label, options, expected } of cases) {
    const server = await startServer();
    const emitted = [];
    try {
      const trigger = new TheMqTrigger();
      const ctx = context(
        `http://127.0.0.1:${server.port}`,
        { acknowledge: "immediately", waitForQueues: "fallback", ...options },
        emitted,
        "production",
      );
      const response = await trigger.trigger.call(ctx);
      await new Promise((r) => setTimeout(r, 50));
      await response.closeFunction();
      assert.deepEqual(
        server.hellos[0].waitForQueues,
        [{ queue: "fallback", match: expected }],
        label,
      );
    } finally {
      server.wss.close();
    }
  }
});

test("match settings without a key or queues fail loudly instead of silently ungating", async () => {
  const trigger = new TheMqTrigger();
  const cases = [
    {
      options: { waitForQueuesMatchKey: "parentId" },
      pattern: /Match Key requires Wait for Queues/,
    },
    {
      options: { waitForQueues: "fallback", waitForQueuesMatchValueFrom: "id" },
      pattern: /Match Key is required/,
    },
    {
      options: {
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchMode: "literal",
      },
      pattern: /Match Value is required/,
    },
    {
      options: {
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchMode: "valueFrom",
      },
      pattern: /Match Value From is required/,
    },
    {
      options: {
        waitForQueues: "fallback",
        waitForQueuesMatchKey: "k",
        waitForQueuesMatchMode: "bogus",
      },
      pattern: /Unknown Match Mode "bogus"/,
    },
  ];
  for (const { options, pattern } of cases) {
    const ctx = context(
      "http://127.0.0.1:1",
      { acknowledge: "immediately", ...options },
      [],
      "production",
    );
    await assert.rejects(trigger.trigger.call(ctx), pattern);
  }
});

test("activation never probes dependency queues; the gate is evaluated at delivery", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "fallback, audit",
        waitForQueuesMatchKey: "parentId",
      },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.ok(server.hellos[0], "hello received");
    // Only the capabilities fetch and declaring the trigger's OWN queue
    // may precede the hello — never a GET of a dependency queue.
    assert.deepEqual(
      ctx.httpCalls.filter((c) => c.method === "GET" && c.url.startsWith("/queues/")),
      [],
    );
    assert.ok(ctx.httpCalls.some((c) => c.method === "PUT" && c.url === "/queues/q"));
  } finally {
    server.wss.close();
  }
});

test("Wait for Queues is one grouped setting; the Options collection no longer carries wait fields", () => {
  const properties = new TheMqTrigger().description.properties;
  const grouped = properties.find((p) => p.name === "waitForQueues");
  assert.ok(grouped, "grouped waitForQueues property exists");
  assert.equal(grouped.type, "fixedCollection");
  assert.deepEqual(
    grouped.options[0].values.map((v) => v.name),
    ["queues", "matchKey", "matchMode", "matchValue", "matchValueFrom", "timeoutMs"],
  );
  const collection = properties.find((p) => p.name === "options");
  assert.deepEqual(
    collection.options.map((o) => o.name),
    ["acknowledge", "maxConcurrentExecutions"],
  );
});

test("grouped Wait for Queues drives the hello on its own", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      { acknowledge: "immediately" },
      emitted,
      "production",
      {
        waitForQueues: {
          waitForQueues: {
            queues: "steps",
            matchKey: "parentId",
            matchMode: "messageId",
            matchValue: null,
            matchValueFrom: "",
            timeoutMs: 5000,
          },
        },
      },
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, [
      { queue: "steps", match: { key: "parentId", valueFrom: "id" } },
    ]);
    assert.equal(server.hellos[0].waitForQueuesTimeoutMs, 5000);
  } finally {
    server.wss.close();
  }
});

test("grouped Wait for Queues takes precedence over legacy Options fields; timeout 0 is omitted", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      {
        acknowledge: "immediately",
        waitForQueues: "legacy-q",
        waitForQueuesMatchKey: "legacyKey",
        waitForQueuesTimeoutMs: 9000,
      },
      emitted,
      "production",
      {
        waitForQueues: {
          waitForQueues: {
            queues: "grouped-q",
            matchKey: "",
            matchMode: "messageId",
            matchValue: null,
            matchValueFrom: "",
            timeoutMs: 0,
          },
        },
      },
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, ["grouped-q"]);
    assert.ok(!("waitForQueuesTimeoutMs" in server.hellos[0]));
  } finally {
    server.wss.close();
  }
});

test("grouped literal mode accepts an explicit null Match Value", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      { acknowledge: "immediately" },
      emitted,
      "production",
      {
        waitForQueues: {
          waitForQueues: {
            queues: "fallback",
            matchKey: "k",
            matchMode: "literal",
            matchValue: null,
            matchValueFrom: "",
            timeoutMs: 0,
          },
        },
      },
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.deepEqual(server.hellos[0].waitForQueues, [
      { queue: "fallback", match: { key: "k", value: null } },
    ]);
  } finally {
    server.wss.close();
  }
});

test("laterMessageNode acknowledges on a successful run", async () => {
  const server = await startServer();
  const emitted = [];
  try {
    const trigger = new TheMqTrigger();
    const ctx = context(
      `http://127.0.0.1:${server.port}`,
      { acknowledge: "laterMessageNode", maxConcurrentExecutions: 1 },
      emitted,
      "production",
    );
    const response = await trigger.trigger.call(ctx);
    await new Promise((r) => setTimeout(r, 50));
    await response.closeFunction();
    assert.ok(
      server.settles.some((s) => s.action === "ack" && s.id === "m1"),
      "acked",
    );
  } finally {
    server.wss.close();
  }
});

test("rejects a self dependency in Wait for Queues", async () => {
  const trigger = new TheMqTrigger();
  const ctx = context("http://127.0.0.1:1", { waitForQueues: "q" }, [], "production");
  await assert.rejects(trigger.trigger.call(ctx), /cannot include "q"/);
});

test("execute runs inside the workflow, exposes executionId, and saves it to TheMQ", async () => {
  const trigger = new TheMqTrigger();
  const calls = [];
  const ctx = {
    getInputData: () => [{ json: { queue: "q", messageId: "m1", consumerId: "cons_1", data: {} } }],
    getExecutionId: () => "exec-123",
    getWorkflow: () => ({ id: "wf1" }),
    getNode: () => ({
      name: "TheMQ Trigger",
      type: "theMqTrigger",
      typeVersion: 1,
      position: [0, 0],
      parameters: {},
    }),
    getCredentials: async () => ({ baseUrl: "http://themq.local", apiToken: "0123456789abcdef" }),
    logger: { error: () => {}, warn: () => {} },
    helpers: {
      requestWithAuthentication: {
        call: async (_thisArg, credential, request) => {
          calls.push({ credential, request });
          return {};
        },
      },
    },
  };

  const result = await trigger.execute.call(ctx);

  assert.equal(result[0][0].json.executionId, "exec-123");
  assert.equal(result[0][0].json.workflowId, "wf1");
  assert.equal(result[0][0].json.triggerNode, "TheMQ Trigger");
  const save = calls.find(
    (call) =>
      call.credential === "theMqApi" && call.request.url === "/queues/q/messages/m1/execution",
  );
  assert.ok(save, "execution id saved to TheMQ");
  assert.equal(save.request.body.executionId, "exec-123");
});

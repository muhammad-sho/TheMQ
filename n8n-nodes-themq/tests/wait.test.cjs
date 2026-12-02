"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { parseQueueNames, waitForQueues } = require("../dist/nodes/shared/wait.js");

test("parseQueueNames trims, drops blanks, and removes duplicates", () => {
  assert.deepEqual(parseQueueNames(" queue-a, queue-b ,, queue-a ,  "), ["queue-a", "queue-b"]);
  assert.deepEqual(parseQueueNames(""), []);
  assert.deepEqual(parseQueueNames(undefined), []);
  assert.deepEqual(parseQueueNames(42), []);
});

test("no wait queues returns immediately", async () => {
  let checks = 0;
  const outcome = await waitForQueues({
    messageId: "msg",
    queues: [],
    isPresent: async () => {
      checks += 1;
      return true;
    },
  });

  assert.equal(outcome, "clear");
  assert.equal(checks, 0);
});

test("waits until every dependency queue releases the message", async () => {
  const attempts = new Map();
  let sleeps = 0;
  const outcome = await waitForQueues({
    messageId: "msg",
    queues: ["a", "b"],
    isPresent: async (queue) => {
      const count = (attempts.get(queue) ?? 0) + 1;
      attempts.set(queue, count);
      // Queue a releases after 2 checks, b after 3.
      return count < (queue === "a" ? 2 : 3);
    },
    sleep: async () => {
      sleeps += 1;
    },
  });

  assert.equal(outcome, "clear");
  assert.equal(sleeps, 2);
});

test("waits while only one of several queues still holds the message", async () => {
  const outcomes = [
    { a: false, b: true },
    { a: false, b: true },
    { a: false, b: false },
  ];
  let round = 0;
  const outcome = await waitForQueues({
    messageId: "msg",
    queues: ["a", "b"],
    isPresent: async (queue) => outcomes[Math.min(round, outcomes.length - 1)][queue],
    sleep: async () => {
      round += 1;
    },
  });

  assert.equal(outcome, "clear");
  assert.equal(round, 2);
});

test("returns timeout when the dependency never clears", async () => {
  const outcome = await waitForQueues({
    messageId: "msg",
    queues: ["a"],
    isPresent: async () => true,
    timeoutMs: 15,
    pollIntervalMs: 1,
    maxPollIntervalMs: 1,
  });

  assert.equal(outcome, "timeout");
});

test("returns cancelled when the trigger is closing", async () => {
  let cancelled = false;
  let checks = 0;
  const outcome = await waitForQueues({
    messageId: "msg",
    queues: ["a"],
    isPresent: async () => {
      checks += 1;
      cancelled = true;
      return true;
    },
    isCancelled: () => cancelled,
    sleep: async () => {},
  });

  assert.equal(outcome, "cancelled");
  assert.equal(checks, 1);
});

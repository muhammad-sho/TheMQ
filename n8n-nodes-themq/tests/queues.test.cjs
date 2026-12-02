"use strict";

const assert = require("node:assert/strict");
const test = require("node:test");
const { parseQueueNames } = require("../dist/nodes/shared/queues.js");

test("parseQueueNames trims, drops blanks, and removes duplicates", () => {
  assert.deepEqual(parseQueueNames(" queue-a, queue-b ,, queue-a ,  "), ["queue-a", "queue-b"]);
  assert.deepEqual(parseQueueNames(""), []);
  assert.deepEqual(parseQueueNames(undefined), []);
  assert.deepEqual(parseQueueNames(42), []);
});

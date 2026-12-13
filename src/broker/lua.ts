/**
 * Atomic broker operations as Redis Lua scripts. Each operation runs
 * atomically, so competing consumers are safe. Headers document the
 * KEYS/ARGV contract each caller must honor.
 */

import { PENDING_SUFFIX } from "./keys.js";

/** Initialize the per-queue counters hash (createdAt supplied by caller). */
const META_HELPERS = `
local function init_meta(meta, createdAt)
  redis.call('HSET', meta, 'createdAt', createdAt, 'published', 0, 'delivered', 0, 'acked', 0, 'requeued', 0, 'deleted', 0, 'updated', 0, 'deadLettered', 0)
end
`;

/**
 * Move one message to the dead-letter queue when retries are exhausted.
 * The destination message keeps the payload and delivery count; its id
 * is namespaced with the source queue so one DLQ can serve many queues.
 * Assumes the source pending/unacked entries were already removed.
 */
const DEAD_LETTER_HELPER = `
local function dest_id_for(queue, id)
  local destId = queue .. ':' .. id
  if #destId <= 500 then return destId end
  local h1 = 5381
  local h2 = 2166136261
  for i = 1, #destId do
    local c = string.byte(destId, i)
    h1 = (h1 * 33 + c) % 4294967296
    h2 = (h2 * 16777619 + c) % 4294967296
  end
  local digits = '0123456789abcdef'
  local function hex8(x)
    local out = {}
    for _ = 1, 8 do
      local d = x % 16
      table.insert(out, 1, digits:sub(d + 1, d + 1))
      x = math.floor(x / 16)
    end
    return table.concat(out)
  end
  local prefix = ''
  local pos = 1
  while pos <= #destId do
    local b = string.byte(destId, pos)
    local len = 1
    if b >= 240 then len = 4 elseif b >= 224 then len = 3 elseif b >= 192 then len = 2 end
    if pos + len - 1 > 483 then break end
    prefix = prefix .. destId:sub(pos, pos + len - 1)
    pos = pos + len
  end
  return prefix .. ':' .. hex8(h1) .. hex8(h2)
end

local function dead_letter(msgKey, id, queue, meta, dlqRegistry, dlqMeta, dlqReady, dlqQueue, dlqMsgPrefix, now)
  if dlqQueue == '' or queue == dlqQueue then return end
  local data = redis.call('HGET', msgKey, 'data')
  local deliveries = redis.call('HGET', msgKey, 'deliveries') or '0'
  local createdAt = redis.call('HGET', msgKey, 'createdAt') or now
  local executionId = redis.call('HGET', msgKey, 'executionId') or ''
  local destId = dest_id_for(queue, id)
  local destKey = dlqMsgPrefix .. destId
  local destExists = redis.call('EXISTS', destKey) == 1
  if destExists then
    local destState = redis.call('HGET', destKey, 'state') or ''
    local destConsumer = redis.call('HGET', destKey, 'consumer') or ''
    if destState == 'unacked' or destConsumer ~= '' then
      -- A leased DLQ copy must not be overwritten. Park the newly
      -- exhausted source delayed briefly instead of hot-looping it
      -- back to ready while the DLQ copy is being processed.
      local sourcePrefix = msgKey:sub(1, #msgKey - #id)
      local sourceBase = sourcePrefix:sub(1, #sourcePrefix - 4)
      local retryAt = now + 60000
      redis.call('HSET', msgKey, 'state', 'delayed', 'consumer', '', 'visibleAt', 0,
        'availableAt', retryAt, 'updatedAt', now, 'waitSince', 0, 'executionId', '')
      redis.call('ZADD', sourceBase .. 'delayed', retryAt, id)
      return 'REQUEUED'
    end
  end
  if redis.call('SISMEMBER', dlqRegistry, dlqQueue) == 0 then
    redis.call('SADD', dlqRegistry, dlqQueue)
  end
  if redis.call('EXISTS', dlqMeta) == 0 then
    init_meta(dlqMeta, now)
  end
  if destExists then
    -- Waiting destination: the latest exhausted copy wins. Clean stale
    -- structural entries before replacing it.
    local qbase = dlqMsgPrefix:sub(1, #dlqMsgPrefix - 4)
    redis.call('LREM', dlqReady, 0, destId)
    redis.call('ZREM', qbase .. 'delayed', destId)
    redis.call('ZREM', qbase .. 'unacked', destId)
  end
  redis.call('HSET', destKey,
    'id', destId, 'queue', dlqQueue, 'data', data or 'null', 'state', 'ready',
    'consumer', '', 'deliveries', deliveries, 'availableAt', now, 'visibleAt', 0,
    'createdAt', createdAt, 'updatedAt', now, 'waitSince', 0, 'executionId', executionId)
  redis.call('LREM', dlqReady, 0, destId)
  redis.call('RPUSH', dlqReady, destId)
  if not destExists then redis.call('HINCRBY', dlqMeta, 'published', 1) end
  redis.call('DEL', msgKey)
  redis.call('HINCRBY', meta, 'deadLettered', 1)
  return 'MOVED'
end
`;

/** Move one message between the ready list and delayed zset. */
const WAITING_HELPERS = `
local function remove_waiting(ready, delayed, state, id)
  if state == 'ready' then
    redis.call('LREM', ready, 0, id)
  elseif state == 'delayed' then
    redis.call('ZREM', delayed, id)
  end
end
local function place_waiting(ready, delayed, id, availableAt, now)
  if tonumber(availableAt) <= tonumber(now) then
    redis.call('RPUSH', ready, id)
    return 'ready'
  end
  redis.call('ZADD', delayed, availableAt, id)
  return 'delayed'
end
`;

const WAITING_MATCH_HELPERS = `
-- JSON helpers for waitForQueues dynamic matching.
local function json_decode_safe(s)
  if type(s) ~= 'string' or s == '' then return false, nil end
  local ok, v = pcall(cjson.decode, s)
  if ok then return true, v end
  return false, nil
end
local function json_eq(a, b)
  if a == cjson.null or b == cjson.null then return a == b end
  if type(a) ~= type(b) then return false end
  if type(a) == 'table' then
    for k, v in pairs(a) do
      if not json_eq(v, b[k]) then return false end
    end
    for k, _ in pairs(b) do
      if a[k] == nil then return false end
    end
    return true
  end
  return a == b
end
local function parse_path(path)
  local segments = {}
  local i = 1
  local n = #path
  if path:sub(1, 1) == '$' then i = 2 end
  while i <= n do
    local c = path:sub(i, i)
    if c == '.' then
      i = i + 1
    elseif c == '[' then
      local close = i + 1
      while close <= n and path:sub(close, close) ~= ']' do close = close + 1 end
      local inside = path:sub(i + 1, close - 1)
      if inside:sub(1, 1) == '"' and inside:sub(-1) == '"' then
        inside = inside:sub(2, -2)
      elseif inside:sub(1, 1) == "'" and inside:sub(-1) == "'" then
        inside = inside:sub(2, -2)
      end
      table.insert(segments, inside)
      i = close + 1
    else
      local j = i
      while j <= n and path:sub(j, j) ~= '.' and path:sub(j, j) ~= '[' do j = j + 1 end
      table.insert(segments, path:sub(i, j - 1))
      i = j
    end
  end
  return segments
end
local function get_path(obj, path)
  if path == '' then
    if type(obj) == 'table' and obj[''] ~= nil then return true, obj[''] end
    return false, nil
  end
  local current = obj
  local tokens = parse_path(path)
  for _, key in ipairs(tokens) do
    if type(current) ~= 'table' then return false, nil end
    local value = current[key]
    if value == nil then
      local num = tonumber(key)
      if num ~= nil and current[num + 1] ~= nil then
        value = current[num + 1]
      else
        return false, nil
      end
    end
    if value == nil then return false, nil end
    current = value
  end
  return true, current
end
local function queue_has_match(ready, delayed, unacked, msgPrefix, key, matchValue)
  local function scan_ids(ids)
    for _, mid in ipairs(ids) do
      local msgKey = msgPrefix .. mid
      local state = redis.call('HGET', msgKey, 'state')
      if state == 'ready' or state == 'delayed' or state == 'unacked' then
        local ok, data = json_decode_safe(redis.call('HGET', msgKey, 'data'))
        if ok then
          local found, value = get_path(data, key)
          if found and json_eq(value, matchValue) then return true end
        end
      end
    end
    return false
  end
  local PAGE = 500
  local function scan_list(key)
    local start = 0
    while true do
      local ids = redis.call('LRANGE', key, start, start + PAGE - 1)
      if #ids == 0 then return false end
      if scan_ids(ids) then return true end
      if #ids < PAGE then return false end
      start = start + PAGE
    end
  end
  local function scan_zset(key)
    local start = 0
    while true do
      local ids = redis.call('ZRANGE', key, start, start + PAGE - 1)
      if #ids == 0 then return false end
      if scan_ids(ids) then return true end
      if #ids < PAGE then return false end
      start = start + PAGE
    end
  end
  if scan_list(ready) then return true end
  if scan_zset(delayed) then return true end
  if scan_zset(unacked) then return true end
  return false
end
`;

/** Promote due messages and reclaim expired leases (consume + sweep). */
const QUEUE_SCAN_HELPERS = `
local function promote_due(ready, delayed, msgPrefix, now, scan)
  local promoted = 0
  local due = redis.call('ZRANGEBYSCORE', delayed, 0, now, 'LIMIT', 0, scan)
  for _, id in ipairs(due) do
    redis.call('ZREM', delayed, id)
    local m = msgPrefix .. id
    if redis.call('EXISTS', m) == 1 and redis.call('HGET', m, 'state') == 'delayed' then
      redis.call('HSET', m, 'state', 'ready', 'availableAt', now, 'updatedAt', now, 'waitSince', 0)
      redis.call('RPUSH', ready, id)
      promoted = promoted + 1
    end
  end
  return promoted
end
local function reclaim_expired(meta, ready, unacked, msgPrefix, pendPrefix, now, scan,
    maxAttempts, dlqRegistry, dlqMeta, dlqReady, dlqQueue, dlqMsgPrefix, queue)
  local reclaimed = 0
  local dead = 0
  local expired = redis.call('ZRANGEBYSCORE', unacked, 0, now, 'LIMIT', 0, scan)
  for _, id in ipairs(expired) do
    redis.call('ZREM', unacked, id)
    local m = msgPrefix .. id
    local owner = redis.call('HGET', m, 'consumer')
    if owner and owner ~= '' then
      redis.call('SREM', pendPrefix .. owner .. '${PENDING_SUFFIX}', id)
    end
    if redis.call('EXISTS', m) == 1 and redis.call('HGET', m, 'state') == 'unacked' then
      local deliveries = tonumber(redis.call('HGET', m, 'deliveries')) or 0
      if maxAttempts > 0 and deliveries >= maxAttempts and dlqQueue ~= '' and queue ~= dlqQueue then
        local outcome = dead_letter(m, id, queue, meta, dlqRegistry, dlqMeta, dlqReady, dlqQueue, dlqMsgPrefix, now)
        if outcome == 'MOVED' then
          dead = dead + 1
        elseif outcome == 'REQUEUED' then
          reclaimed = reclaimed + 1
        end
      else
        redis.call('HSET', m, 'state', 'ready', 'consumer', '', 'visibleAt', 0,
          'updatedAt', now, 'waitSince', 0, 'executionId', '')
        redis.call('RPUSH', ready, id)
        reclaimed = reclaimed + 1
      end
    end
  end
  if reclaimed > 0 then
    redis.call('HINCRBY', meta, 'requeued', reclaimed)
  end
  return reclaimed, dead
end
`;

/**
 * Delete a queue and every message in it. Concurrent publishes land
 * fully before the script (removed) or fully after it (consistent queue).
 * KEYS: registry, meta, ready, delayed, unacked, consumers
 * ARGV: queue, msgMatch, pendMatch, scanCount, maxIters,
 *       msgCursor, pendCursor, phase(0 = messages, 1 = pending sets)
 * Returns {'OK'} | {'NOT_FOUND'} |
 *         {'PARTIAL', msgCursor, pendCursor, phase} (resume from cursors).
 */
export const DELETE_QUEUE_SCRIPT = `
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 0 then
  return {'NOT_FOUND'}
end
local function drain(match, cursor)
  local iters = 0
  repeat
    local res = redis.call('SCAN', cursor, 'MATCH', match, 'COUNT', tonumber(ARGV[4]))
    cursor = res[1]
    if #res[2] > 0 then
      redis.call('UNLINK', unpack(res[2]))
    end
    iters = iters + 1
  until cursor == '0' or iters >= tonumber(ARGV[5])
  return cursor
end
-- Messages and per-consumer pending sets are both discovered by SCAN,
-- never by loading an unbounded HKEYS/SMEMBERS reply. Cursors carry
-- across calls so a huge keyspace advances instead of restarting.
local phase = tonumber(ARGV[8]) or 0
if phase == 0 then
  local msgCursor = drain(ARGV[2], ARGV[6] or '0')
  if msgCursor ~= '0' then
    return {'PARTIAL', msgCursor, '0', 0}
  end
  phase = 1
end
local pendCursor = drain(ARGV[3], ARGV[7] or '0')
if pendCursor ~= '0' then
  return {'PARTIAL', '0', pendCursor, 1}
end
-- Final verification inside this same atomic invocation: a publish that
-- landed in an already-scanned bucket during earlier passes must be
-- drained too, or the unlink below would orphan its hash. If either
-- rescan runs out of budget, restart all phases from fresh cursors.
if drain(ARGV[2], '0') ~= '0' then
  return {'PARTIAL', '0', '0', 0}
end
if drain(ARGV[3], '0') ~= '0' then
  return {'PARTIAL', '0', '0', 0}
end
redis.call('UNLINK', KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6])
redis.call('SREM', KEYS[1], ARGV[1])
return {'OK'}
`;

/** SADD queue + initialise counters. Returns 1 when newly created. */
export const DECLARE_SCRIPT = `${META_HELPERS}
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
  return 0
end
redis.call('SADD', KEYS[1], ARGV[1])
init_meta(KEYS[2], ARGV[2])
return 1
`;

/**
 * Publish one message.
 * Waiting (ready/delayed) existing id: upsert updates data+TTL in place
 * (deliveries reset, createdAt kept, ready position kept when staying
 * ready); without upsert it conflicts. Leased (unacked) existing id is
 * governed only by ifProcessing: error -> {'LEASED'}, skip -> untouched
 * {'SKIPPED',...}, requeue -> settle the lease and queue the new
 * data/delay at delivery count 0, cancel_requeue -> same while keeping
 * the delivery count (the caller stops the holder workflow). Because
 * cancel_requeue preserves the count it shares the requeue operation's
 * dead-letter cap: at the cap the new data dead-letters instead
 * ({'DLQ',...}); plain requeue resets to 0 and never reaches the cap.
 * When maxQueueLength > 0 and the queue already holds that many messages
 * (ready + delayed + unacked), a new id is rejected: {'FULL'}.
 * KEYS: registry, meta, ready, delayed, msg, unacked,
 *       dlqRegistry, dlqMeta, dlqReady ('' disables DLQ handling)
 * ARGV: queue, id, dataJson, availableAt, now, upsert, ifProcessing,
 *       maxQueueLength, pendPrefix, maxAttempts, dlqQueue('' = disabled),
 *       dlqMsgPrefix
 * Returns {'OK', state, upserted, createdAt, deliveries, applied,
 * holderConsumer, holderExecution} | {'CONFLICT'} | {'LEASED'} |
 * {'FULL'} | {'SKIPPED', state, availableAt, createdAt, deliveries} |
 * {'DLQ', deliveries, applied, holderConsumer, holderExecution,
 *  createdAt, now}.
 */
export const PUBLISH_SCRIPT = `${META_HELPERS}${DEAD_LETTER_HELPER}${WAITING_HELPERS}
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 0 then
  redis.call('SADD', KEYS[1], ARGV[1])
end
if redis.call('EXISTS', KEYS[2]) == 0 then
  init_meta(KEYS[2], ARGV[5])
end
local function skipped()
  local info = redis.call('HMGET', KEYS[5], 'state', 'availableAt', 'createdAt', 'deliveries')
  return {'SKIPPED', info[1], info[2], info[3], info[4]}
end
local exists = redis.call('EXISTS', KEYS[5])
local upserted = 0
if exists == 0 then
  local maxLen = tonumber(ARGV[8]) or 0
  if maxLen > 0 then
    local depth = redis.call('LLEN', KEYS[3]) + redis.call('ZCARD', KEYS[4]) + redis.call('ZCARD', KEYS[6])
    if depth >= maxLen then
      return {'FULL'}
    end
  end
else
  local current = redis.call('HGET', KEYS[5], 'state')
  if current == 'unacked' then
    -- Leased = being processed. Only ifProcessing governs this state;
    -- upsert never touches a lease.
    local policy = ARGV[7]
    if policy == 'skip' then
      return skipped()
    end
    if policy ~= 'requeue' and policy ~= 'cancel_requeue' then
      return {'LEASED'}
    end
    -- Settle the lease and queue the new data/delay. 'requeue' starts
    -- at a fresh delivery count; 'cancel_requeue' keeps it (the caller
    -- stops the holding workflow and reports both holder fields).
    local holder = redis.call('HGET', KEYS[5], 'consumer') or ''
    local holderExecution = redis.call('HGET', KEYS[5], 'executionId') or ''
    local deliveries = tonumber(redis.call('HGET', KEYS[5], 'deliveries')) or 0
    local keptCreatedAt = redis.call('HGET', KEYS[5], 'createdAt') or ARGV[5]
    redis.call('ZREM', KEYS[6], ARGV[2])
    if holder ~= '' then
      redis.call('SREM', ARGV[9] .. holder .. '${PENDING_SUFFIX}', ARGV[2])
    end
    local nextDeliveries = deliveries
    if policy == 'requeue' then nextDeliveries = 0 end
    -- Dead-letter cap, shared with REQUEUE_SCRIPT: only cancel_requeue
    -- can reach it (its count is preserved). Store the replacement
    -- payload first so a DLQ copy carries the new data.
    local maxAttempts = tonumber(ARGV[10]) or 0
    local dlqQueue = ARGV[11]
    if policy == 'cancel_requeue' and maxAttempts > 0 and deliveries >= maxAttempts
        and dlqQueue ~= '' and ARGV[1] ~= dlqQueue then
      redis.call('HSET', KEYS[5], 'data', ARGV[3])
      local outcome = dead_letter(KEYS[5], ARGV[2], ARGV[1], KEYS[2], KEYS[7], KEYS[8], KEYS[9],
        dlqQueue, ARGV[12], ARGV[5])
      if outcome == 'MOVED' then
        return {'DLQ', deliveries, policy, holder, holderExecution, keptCreatedAt, ARGV[5]}
      end
      if outcome == 'REQUEUED' then
        -- A leased DLQ copy parked this one in delayed; place it on the
        -- publish terms instead (the explicit-delay path of REQUEUE_SCRIPT).
        redis.call('ZREM', KEYS[4], ARGV[2])
        local parkedState = place_waiting(KEYS[3], KEYS[4], ARGV[2], ARGV[4], ARGV[5])
        redis.call('HSET', KEYS[5],
          'state', parkedState, 'consumer', '', 'deliveries', nextDeliveries,
          'availableAt', ARGV[4], 'visibleAt', 0, 'updatedAt', ARGV[5], 'waitSince', 0,
          'executionId', '')
        redis.call('HINCRBY', KEYS[2], 'requeued', 1)
        return {'OK', parkedState, 1, keptCreatedAt, nextDeliveries, policy, holder, holderExecution}
      end
    end
    local leasedState = place_waiting(KEYS[3], KEYS[4], ARGV[2], ARGV[4], ARGV[5])
    redis.call('HSET', KEYS[5],
      'id', ARGV[2], 'queue', ARGV[1], 'data', ARGV[3], 'state', leasedState,
      'consumer', '', 'deliveries', nextDeliveries, 'availableAt', ARGV[4], 'visibleAt', 0,
      'updatedAt', ARGV[5], 'waitSince', 0, 'executionId', '')
    redis.call('HINCRBY', KEYS[2], 'requeued', 1)
    return {'OK', leasedState, 1, keptCreatedAt, nextDeliveries, policy, holder, holderExecution}
  end
  -- Waiting (ready/delayed): only upsert updates it, in place below.
  if ARGV[6] ~= '1' then
    return {'CONFLICT'}
  end
  upserted = 1
end
local state
if exists == 1 then
  local current = redis.call('HGET', KEYS[5], 'state')
  if tonumber(ARGV[4]) <= tonumber(ARGV[5]) then
    if current == 'ready' then
      -- Position preserved: this is the same message, not a new arrival.
      state = 'ready'
    else
      redis.call('ZREM', KEYS[4], ARGV[2])
      redis.call('RPUSH', KEYS[3], ARGV[2])
      state = 'ready'
    end
  else
    if current == 'ready' then
      redis.call('LREM', KEYS[3], 0, ARGV[2])
    end
    redis.call('ZADD', KEYS[4], ARGV[4], ARGV[2])
    state = 'delayed'
  end
else
  state = place_waiting(KEYS[3], KEYS[4], ARGV[2], ARGV[4], ARGV[5])
end
redis.call('HSET', KEYS[5],
  'id', ARGV[2], 'queue', ARGV[1], 'data', ARGV[3], 'state', state,
  'consumer', '', 'deliveries', 0, 'availableAt', ARGV[4], 'visibleAt', 0,
  'updatedAt', ARGV[5], 'waitSince', 0, 'executionId', '')
local createdAt = ARGV[5]
if exists == 1 then
  createdAt = redis.call('HGET', KEYS[5], 'createdAt')
  if not createdAt then
    createdAt = ARGV[5]
  end
else
  redis.call('HSET', KEYS[5], 'createdAt', ARGV[5])
end
redis.call('HINCRBY', KEYS[2], upserted == 1 and 'updated' or 'published', 1)
return {'OK', state, upserted, createdAt, 0, '', '', ''}
`;

/**
 * Consume up to `count` messages. Promotes due delayed messages and
 * reclaims expired leases first.
 * Leases without a deadline (visibilityMs < 0) are held RabbitMQ-style:
 * the message stays leased until it is acked, requeued, or its
 * consumer disconnects — it can never expire.
 * KEYS: registry, meta, ready, delayed, unacked, consumers, pending,
 *       dlqRegistry, dlqMeta, dlqReady
 * ARGV: queue, consumer, count, prefetch(-1 = keep), visibilityMs
 *       (-1 = no deadline), now, maxScan, msgPrefix, pendPrefix,
 *       defaultPrefetch, depCount, depTimeoutMs(0 = forever),
 *       maxAttempts, dlqQueue('' = disabled), dlqMsgPrefix,
 *       [depPrefix, hasMatch, matchKey, matchValueJson, valueFrom,
 *        depReady, depDelayed, depUnacked] * depCount
 * Returns {'NOT_FOUND'} | {'OK', delivered, outstanding, id, data, deliveries, timedOut, ...}.
 *
 * Gating is per message: a candidate whose dependency is still pending
 * is stashed and pushed back at the head (relative order preserved)
 * while later ungated candidates are delivered, so one gated message
 * never starves the queue behind it. The scan is bounded (at least
 * `allowed`, at most max(allowed, maxScan) candidates) like every other
 * consume scan. A gated message is never leased while it waits, so it
 * does not consume prefetch capacity and cannot expire. `depTimeoutMs`
 * optionally releases the gate (with timedOut=1) so a missing/cyclic
 * dependency can never wedge a message forever.
 *
 * When `hasMatch` is set for a dependency, instead of same-id `EXISTS`,
 * any pending (ready/delayed/unacked) message in that queue whose
 * `data` has `matchKey` (top-level key or JSON path) equal to the match
 * value holds the source. The value is a literal JSON `matchValueJson`
 * or derived from the source message via `valueFrom` (e.g. `id`,
 * `data.<key>`). Source id/data are not modified. `matchKey` is not
 * message id.
 */
export const CONSUME_SCRIPT = `${META_HELPERS}${DEAD_LETTER_HELPER}${WAITING_MATCH_HELPERS}${QUEUE_SCAN_HELPERS}
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 0 then
  return {'NOT_FOUND'}
end
local now = tonumber(ARGV[6])
local scan = tonumber(ARGV[7])
local vis = tonumber(ARGV[5])
local noExpiry = vis < 0
local depCount = tonumber(ARGV[11]) or 0
local depTimeout = tonumber(ARGV[12]) or 0
local maxAttempts = tonumber(ARGV[13]) or 0
local dlqQueue = ARGV[14]
local dlqMsgPrefix = ARGV[15]
-- Deadline-free leases score +inf so the reclaim scans below
-- (ZRANGEBYSCORE 0 now) can never match them.
local deadline = noExpiry and 'inf' or (now + vis)
local visibleAt = noExpiry and 0 or deadline
local requestedPrefetch = tonumber(ARGV[4])
local effPrefetch
if requestedPrefetch >= 0 then
  effPrefetch = requestedPrefetch
  redis.call('HSET', KEYS[6], ARGV[2], ARGV[4])
else
  -- One-off reads use the default cap without storing a registry entry.
  local current = redis.call('HGET', KEYS[6], ARGV[2])
  if current then
    effPrefetch = tonumber(current) or tonumber(ARGV[10])
  else
    effPrefetch = tonumber(ARGV[10])
  end
end
local promoted = promote_due(KEYS[3], KEYS[4], ARGV[8], now, scan)
local reclaimed, dead = reclaim_expired(KEYS[2], KEYS[3], KEYS[5], ARGV[8], ARGV[9], now, scan,
  maxAttempts, KEYS[8], KEYS[9], KEYS[10], dlqQueue, dlqMsgPrefix, ARGV[1])
local outstanding = redis.call('SCARD', KEYS[7])
local allowed = math.min(tonumber(ARGV[3]), effPrefetch - outstanding)
if allowed <= 0 then
  return {'OK', 0, outstanding, promoted, reclaimed, dead}
end
local delivered = 0
local depMatchCache = {}
local out = {'OK', 0, 0}
local stashed = {}
local candidateBound = allowed
if depCount > 0 and scan > candidateBound then candidateBound = scan end
local examined = 0
while delivered < allowed and examined < candidateBound do
  local id = redis.call('LPOP', KEYS[3])
  if not id then
    break
  end
  examined = examined + 1
  local m = ARGV[8] .. id
  if redis.call('EXISTS', m) == 1 and redis.call('HGET', m, 'state') == 'ready' then
    local sourceOk, sourceData = json_decode_safe(redis.call('HGET', m, 'data'))
    if not sourceOk then sourceData = cjson.null end
    local source = {
      id = id,
      queue = ARGV[1],
      data = sourceData,
      state = redis.call('HGET', m, 'state') or 'ready',
      consumer = redis.call('HGET', m, 'consumer') or '',
      deliveries = tonumber(redis.call('HGET', m, 'deliveries')) or 0,
      availableAt = tonumber(redis.call('HGET', m, 'availableAt')) or 0,
      visibleAt = tonumber(redis.call('HGET', m, 'visibleAt')) or 0,
      createdAt = tonumber(redis.call('HGET', m, 'createdAt')) or 0,
      updatedAt = tonumber(redis.call('HGET', m, 'updatedAt')) or 0,
    }
    local blocked = false
    for d = 1, depCount do
      local b = 16 + (d - 1) * 8
      local prefix = ARGV[b]
      local hasMatch = tonumber(ARGV[b + 1]) == 1
      if hasMatch then
        local matchKey = ARGV[b + 2]
        local matchValueJson = ARGV[b + 3]
        local valueFrom = ARGV[b + 4]
        local matchValue = cjson.null
        local hasValue = false
        if valueFrom ~= '' then
          local found, v = get_path(source, valueFrom)
          if found then hasValue = true; matchValue = v end
        else
          local ok, v = json_decode_safe(matchValueJson)
          if ok then hasValue = true; matchValue = v end
        end
        if hasValue then
          local cacheKey = d .. ':' .. (valueFrom == '' and matchValueJson or cjson.encode(matchValue))
          local cached = depMatchCache[cacheKey]
          if cached == nil then
            cached = queue_has_match(ARGV[b + 5], ARGV[b + 6], ARGV[b + 7], prefix, matchKey, matchValue)
            depMatchCache[cacheKey] = cached
          end
          blocked = cached
        end
      else
        blocked = redis.call('EXISTS', prefix .. id) == 1
      end
      if blocked then break end
    end
    local timedOut = 0
    local deliver = true
    if blocked then
      local since = tonumber(redis.call('HGET', m, 'waitSince')) or 0
      if since == 0 then
        since = now
        redis.call('HSET', m, 'waitSince', now)
      end
      if depTimeout > 0 and (now - since) >= depTimeout then
        timedOut = 1
        redis.call('HSET', m, 'waitSince', 0)
      else
        -- Per-message gate: stash it and keep scanning. Stashed ids go
        -- back at the head in their original relative order below, so
        -- later ungated messages deliver without reordering waiters.
        deliver = false
        table.insert(stashed, id)
      end
    else
      redis.call('HSET', m, 'waitSince', 0)
    end
    if deliver then
      local deliveries = redis.call('HINCRBY', m, 'deliveries', 1)
      redis.call('HSET', m, 'state', 'unacked', 'consumer', ARGV[2],
        'visibleAt', visibleAt, 'updatedAt', now, 'executionId', '')
      redis.call('ZADD', KEYS[5], deadline, id)
      redis.call('SADD', KEYS[7], id)
      delivered = delivered + 1
      local data = redis.call('HGET', m, 'data')
      table.insert(out, id)
      table.insert(out, data)
      table.insert(out, deliveries)
      table.insert(out, timedOut)
    end
  end
end
for i = #stashed, 1, -1 do
  redis.call('LPUSH', KEYS[3], stashed[i])
end
redis.call('HINCRBY', KEYS[2], 'delivered', delivered)
out[2] = delivered
out[3] = outstanding + delivered
table.insert(out, promoted)
table.insert(out, reclaimed)
table.insert(out, dead)
return out
`;

/**
 * Acknowledge one leased message (removes it permanently).
 * KEYS: meta, unacked, msg
 * ARGV: id, pendPrefix, expectedConsumer('' = any), expectedDeliveries(0 = any)
 * Returns {'OK', deliveries, owner} | {'NOT_FOUND'} | {'CONFLICT', state} | {'STALE'}.
 */
export const ACK_SCRIPT = `
if redis.call('EXISTS', KEYS[3]) == 0 then
  return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[3], 'state')
if state ~= 'unacked' then
  return {'CONFLICT', state or ''}
end
local owner = redis.call('HGET', KEYS[3], 'consumer')
local deliveries = redis.call('HGET', KEYS[3], 'deliveries')
if ARGV[3] ~= '' and ARGV[3] ~= nil and (owner or '') ~= ARGV[3] then
  return {'STALE'}
end
local expectedDeliveries = tonumber(ARGV[4]) or 0
if expectedDeliveries > 0 and (tonumber(deliveries) or 0) ~= expectedDeliveries then
  return {'STALE'}
end
redis.call('ZREM', KEYS[2], ARGV[1])
if owner and owner ~= '' then
  redis.call('SREM', ARGV[2] .. owner .. '${PENDING_SUFFIX}', ARGV[1])
end
redis.call('DEL', KEYS[3])
redis.call('HINCRBY', KEYS[1], 'acked', 1)
return {'OK', deliveries or '0', owner or ''}
`;

/**
 * Requeue one leased message. Plain callers get a tail requeue; passing
 * data and/or a later availableAt requeues on those terms instead (same
 * id, delivery count preserved for the next delivery). When the retry
 * cap is reached the message is moved to the dead-letter queue instead.
 * KEYS: meta, ready, delayed, unacked, msg, dlqRegistry, dlqMeta, dlqReady
 * ARGV: id, now, pendPrefix, dataOrEmpty, availableAt, queue,
 *       maxAttempts, dlqQueue('' = disabled), dlqMsgPrefix,
 *       expectedConsumer('' = any), expectedDeliveries(0 = any),
 *       explicitDelay(1 = caller supplied ttlMs)
 * Returns {'OK', deliveries, next, availableAt, owner} |
 *         {'DLQ', deliveries, owner} | {'NOT_FOUND'} | {'CONFLICT', state} | {'STALE'}.
 */
export const REQUEUE_SCRIPT = `${META_HELPERS}${DEAD_LETTER_HELPER}${WAITING_HELPERS}
if redis.call('EXISTS', KEYS[5]) == 0 then
  return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[5], 'state')
if state ~= 'unacked' then
  return {'CONFLICT', state or ''}
end
local owner = redis.call('HGET', KEYS[5], 'consumer')
local deliveries = tonumber(redis.call('HGET', KEYS[5], 'deliveries')) or 0
if ARGV[10] ~= '' and ARGV[10] ~= nil and (owner or '') ~= ARGV[10] then
  return {'STALE'}
end
local expectedDeliveries = tonumber(ARGV[11]) or 0
if expectedDeliveries > 0 and deliveries ~= expectedDeliveries then
  return {'STALE'}
end
redis.call('ZREM', KEYS[4], ARGV[1])
if owner and owner ~= '' then
  redis.call('SREM', ARGV[3] .. owner .. '${PENDING_SUFFIX}', ARGV[1])
end
local maxAttempts = tonumber(ARGV[7]) or 0
local dlqQueue = ARGV[8]
if ARGV[4] ~= '' then
  redis.call('HSET', KEYS[5], 'data', ARGV[4])
end
if maxAttempts > 0 and deliveries >= maxAttempts and dlqQueue ~= '' and ARGV[6] ~= dlqQueue then
  local outcome = dead_letter(KEYS[5], ARGV[1], ARGV[6], KEYS[1], KEYS[6], KEYS[7], KEYS[8],
    dlqQueue, ARGV[9], ARGV[2])
  if outcome == 'MOVED' then
    return {'DLQ', deliveries, owner or ''}
  end
  if outcome == 'REQUEUED' then
    redis.call('HINCRBY', KEYS[1], 'requeued', 1)
    local explicitDelay = tonumber(ARGV[12]) or 0
    if explicitDelay == 1 and tonumber(ARGV[5]) ~= nil and tonumber(ARGV[5]) > tonumber(ARGV[2]) then
      redis.call('LREM', KEYS[2], 0, ARGV[1])
      redis.call('ZADD', KEYS[3], ARGV[5], ARGV[1])
      redis.call('HSET', KEYS[5], 'state', 'delayed', 'availableAt', ARGV[5])
      return {'OK', deliveries, 'delayed', ARGV[5], owner or ''}
    end
    if explicitDelay == 1 then
      -- Explicit immediate requeue overrides the DLQ-collision parking delay.
      redis.call('ZREM', KEYS[3], ARGV[1])
      redis.call('RPUSH', KEYS[2], ARGV[1])
      redis.call('HSET', KEYS[5], 'state', 'ready', 'availableAt', ARGV[5])
      return {'OK', deliveries, 'ready', ARGV[5], owner or ''}
    end
    -- No explicit delay: keep the parking delay from dead_letter.
    return {'OK', deliveries, 'delayed', tonumber(ARGV[2]) + 60000, owner or ''}
  end
end
local next = place_waiting(KEYS[2], KEYS[3], ARGV[1], ARGV[5], ARGV[2])
redis.call('HSET', KEYS[5], 'state', next, 'consumer', '', 'visibleAt', 0,
  'availableAt', ARGV[5], 'updatedAt', ARGV[2], 'waitSince', 0, 'executionId', '')
redis.call('HINCRBY', KEYS[1], 'requeued', 1)
return {'OK', deliveries, next, ARGV[5], owner or ''}
`;

/**
 * Delete one waiting message (ready or delayed only).
 * KEYS: meta, ready, delayed, msg
 * ARGV: id
 * Returns {'OK', state} | {'NOT_FOUND'} | {'CONFLICT', state}.
 */
export const DELETE_MESSAGE_SCRIPT = `${WAITING_HELPERS}
if redis.call('EXISTS', KEYS[4]) == 0 then
  return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[4], 'state')
if state == 'unacked' then
  return {'CONFLICT', state}
end
remove_waiting(KEYS[2], KEYS[3], state, ARGV[1])
redis.call('DEL', KEYS[4])
redis.call('HINCRBY', KEYS[1], 'deleted', 1)
return {'OK', state or ''}
`;

/**
 * Change/reset one waiting message's TTL (availableAt = now + ttl).
 * Moves the message between ready and delayed as needed. A ready message
 * whose new TTL is still zero keeps its FIFO position; crossing between
 * ready and delayed necessarily re-places it.
 * KEYS: ready, delayed, msg
 * ARGV: id, availableAt, now
 * Returns {'OK', state} | {'NOT_FOUND'} | {'CONFLICT', state}.
 */
export const SET_TTL_SCRIPT = `${WAITING_HELPERS}
if redis.call('EXISTS', KEYS[3]) == 0 then
  return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[3], 'state')
if state == 'unacked' then
  return {'CONFLICT', state}
end
local next
if tonumber(ARGV[2]) <= tonumber(ARGV[3]) then
  if state == 'delayed' then
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('RPUSH', KEYS[1], ARGV[1])
  end
  next = 'ready'
else
  if state == 'ready' then
    redis.call('LREM', KEYS[1], 0, ARGV[1])
  end
  redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
  next = 'delayed'
end
redis.call('HSET', KEYS[3], 'state', next, 'availableAt', ARGV[2],
  'updatedAt', ARGV[3], 'waitSince', 0)
return {'OK', next}
`;

/**
 * Cancel a consumer: requeue its leased messages, page by page.
 * Idempotent — cancelling an unknown consumer returns zero.
 * KEYS: meta, ready, unacked, consumers, pending, dlqRegistry, dlqMeta, dlqReady
 * ARGV: consumer, now, msgPrefix, cursor, count, maxAttempts,
 *       dlqQueue('' = disabled), dlqMsgPrefix, queue
 * Returns {'OK', requeued, nextCursor}. When nextCursor is '0' the pass
 * finished and the pending set + consumer entry were removed.
 */
export const CANCEL_CONSUMER_SCRIPT = `${META_HELPERS}${DEAD_LETTER_HELPER}
local res = redis.call('SSCAN', KEYS[5], ARGV[4], 'COUNT', tonumber(ARGV[5]))
local next = res[1]
local requeued = 0
local dead = 0
local maxAttempts = tonumber(ARGV[6]) or 0
local dlqQueue = ARGV[7]
local dlqMsgPrefix = ARGV[8]
local queue = ARGV[9]
for _, id in ipairs(res[2]) do
  redis.call('ZREM', KEYS[3], id)
  local m = ARGV[3] .. id
  if redis.call('EXISTS', m) == 1 and redis.call('HGET', m, 'state') == 'unacked' then
    redis.call('SREM', KEYS[5], id)
    local deliveries = tonumber(redis.call('HGET', m, 'deliveries')) or 0
    if maxAttempts > 0 and deliveries >= maxAttempts and dlqQueue ~= '' and queue ~= dlqQueue then
      local outcome = dead_letter(m, id, queue, KEYS[1], KEYS[6], KEYS[7], KEYS[8], dlqQueue, dlqMsgPrefix, ARGV[2])
      if outcome == 'MOVED' then
        dead = dead + 1
      elseif outcome == 'REQUEUED' then
        requeued = requeued + 1
      end
    else
      redis.call('HSET', m, 'state', 'ready', 'consumer', '', 'visibleAt', 0,
        'updatedAt', ARGV[2], 'waitSince', 0, 'executionId', '')
      redis.call('RPUSH', KEYS[2], id)
      requeued = requeued + 1
    end
  else
    redis.call('SREM', KEYS[5], id)
  end
end
if requeued > 0 then
  redis.call('HINCRBY', KEYS[1], 'requeued', requeued)
end
if next == '0' then
  redis.call('DEL', KEYS[5])
  redis.call('HDEL', KEYS[4], ARGV[1])
end
return {'OK', requeued, next, dead}
`;

/**
 * Boot recovery: requeue every leased message of a queue. Only safe when
 * no consumer can be live (single-instance startup) — it drops the whole
 * consumer registry and all pending sets for the queue.
 * KEYS: registry, meta, ready, unacked, consumers, dlqRegistry, dlqMeta, dlqReady
 * ARGV: queue, now, msgPrefix, pendPrefix, cursor, count, maxAttempts,
 *       dlqQueue('' = disabled), dlqMsgPrefix
 * Returns {'NOT_FOUND'} | {'OK', requeued, nextCursor}.
 */
export const RECOVER_ORPHANS_SCRIPT = `${META_HELPERS}${DEAD_LETTER_HELPER}
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 0 then
  return {'NOT_FOUND'}
end
local res = redis.call('ZSCAN', KEYS[4], ARGV[5], 'COUNT', tonumber(ARGV[6]))
local next = res[1]
local requeued = 0
local dead = 0
local maxAttempts = tonumber(ARGV[7]) or 0
local dlqQueue = ARGV[8]
local dlqMsgPrefix = ARGV[9]
for i = 1, #res[2], 2 do
  local id = res[2][i]
  redis.call('ZREM', KEYS[4], id)
  local m = ARGV[3] .. id
  if redis.call('EXISTS', m) == 1 and redis.call('HGET', m, 'state') == 'unacked' then
    local owner = redis.call('HGET', m, 'consumer')
    if owner and owner ~= '' then
      local pend = ARGV[4] .. owner .. '${PENDING_SUFFIX}'
      redis.call('SREM', pend, id)
      redis.call('DEL', pend)
    end
    local deliveries = tonumber(redis.call('HGET', m, 'deliveries')) or 0
    if maxAttempts > 0 and deliveries >= maxAttempts and dlqQueue ~= '' and ARGV[1] ~= dlqQueue then
      local outcome = dead_letter(m, id, ARGV[1], KEYS[2], KEYS[6], KEYS[7], KEYS[8], dlqQueue, dlqMsgPrefix, ARGV[2])
      if outcome == 'MOVED' then
        dead = dead + 1
      elseif outcome == 'REQUEUED' then
        requeued = requeued + 1
      end
    else
      redis.call('HSET', m, 'state', 'ready', 'consumer', '', 'visibleAt', 0,
        'updatedAt', ARGV[2], 'waitSince', 0, 'executionId', '')
      redis.call('RPUSH', KEYS[3], id)
      requeued = requeued + 1
    end
  end
end
if requeued > 0 then
  redis.call('HINCRBY', KEYS[2], 'requeued', requeued)
end
if next == '0' then
  redis.call('DEL', KEYS[5])
end
return {'OK', requeued, next, dead}
`;

/**
 * Background sweep for one queue: promote due delayed messages and
 * reclaim expired unacked leases (retry/redelivery), dead-lettering
 * messages that exhausted their retry budget.
 * KEYS: meta, ready, delayed, unacked, dlqRegistry, dlqMeta, dlqReady
 * ARGV: now, maxScan, pendPrefix, msgPrefix, maxAttempts,
 *       dlqQueue('' = disabled), dlqMsgPrefix, queue
 * Returns {'OK', promoted, reclaimed, deadLettered}.
 */
export const SWEEP_SCRIPT = `${META_HELPERS}${DEAD_LETTER_HELPER}${QUEUE_SCAN_HELPERS}
local now = tonumber(ARGV[1])
local scan = tonumber(ARGV[2])
local promoted = promote_due(KEYS[2], KEYS[3], ARGV[4], now, scan)
local reclaimed, dead = reclaim_expired(KEYS[1], KEYS[2], KEYS[4], ARGV[4], ARGV[3], now, scan,
  tonumber(ARGV[5]) or 0, KEYS[5], KEYS[6], KEYS[7], ARGV[6], ARGV[7], ARGV[8])
return {'OK', promoted, reclaimed, dead}
`;

/**
 * Stats for one queue. Consumer details are paged in TypeScript so a
 * huge consumer registry never becomes one giant HGETALL reply.
 * KEYS: registry, meta, ready, delayed, unacked, consumers
 * ARGV: queue
 * Returns {'NOT_FOUND'} | {'OK', ready, delayed, unacked, consumerCount, metaFlat}.
 */
export const STATS_SCRIPT = `
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 0 then
  return {'NOT_FOUND'}
end
return {'OK',
  redis.call('LLEN', KEYS[3]),
  redis.call('ZCARD', KEYS[4]),
  redis.call('ZCARD', KEYS[5]),
  redis.call('HLEN', KEYS[6]),
  redis.call('HGETALL', KEYS[2])}
`;

/**
 * Convert a finite lease to a deadline-free hold for the same consumer
 * incarnation (used when a WebSocket consumer inherits a REST lease).
 * KEYS: unacked, msg
 * ARGV: id, consumerId, deliveryCount
 * Returns {'OK'} | {'NOT_FOUND'} | {'CONFLICT', state} | {'STALE'}.
 */
export const CLEAR_LEASE_DEADLINE_SCRIPT = `
if redis.call('EXISTS', KEYS[2]) == 0 then
  return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[2], 'state')
if state ~= 'unacked' then
  return {'CONFLICT', state or ''}
end
local consumer = redis.call('HGET', KEYS[2], 'consumer') or ''
local deliveries = tonumber(redis.call('HGET', KEYS[2], 'deliveries')) or 0
if consumer ~= ARGV[2] or deliveries ~= tonumber(ARGV[3]) then
  return {'STALE'}
end
redis.call('ZADD', KEYS[1], 'inf', ARGV[1])
redis.call('HSET', KEYS[2], 'visibleAt', 0)
return {'OK'}
`;

/**
 * Record which n8n execution is processing a held message. Consumers
 * call this once they know their execution id; community nodes cannot
 * read the emitted id from inside `emit`, but `execute` can.
 * KEYS: msg
 * ARGV: executionId, consumerId(optional; verify lease ownership)
 * Returns {'OK'} | {'NOT_FOUND'} | {'CONFLICT', state}.
 */
export const SET_EXECUTION_SCRIPT = `
if redis.call('EXISTS', KEYS[1]) == 0 then
  return {'NOT_FOUND'}
end
local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'unacked' then
  return {'CONFLICT', state or ''}
end
if ARGV[2] ~= nil and ARGV[2] ~= '' then
  local consumer = redis.call('HGET', KEYS[1], 'consumer') or ''
  if consumer ~= ARGV[2] then
    return {'CONFLICT', 'consumer'}
  end
end
redis.call('HSET', KEYS[1], 'executionId', ARGV[1])
return {'OK'}
`;

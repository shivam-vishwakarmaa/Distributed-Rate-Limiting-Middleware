-- Leaky bucket (queue-level formulation).
--   KEYS[1] = bucket hash key
--   ARGV[1] = now_ms           (integer)
--   ARGV[2] = capacity         (number, > 0)
--   ARGV[3] = leak_per_sec     (number, > 0)
-- Returns { allowed, whole_slots_remaining, reset_ms }
--
-- The queue drains at a constant rate regardless of arrival pattern, which
-- enforces a smooth outflow: unlike a token bucket, saved-up idle time does
-- not buy a burst beyond the queue depth.
local now      = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local leak     = tonumber(ARGV[3])

local bucket = redis.call("HMGET", KEYS[1], "level", "ts")
local level  = tonumber(bucket[1])
local last   = tonumber(bucket[2])

if level == nil or last == nil then
    level = 0
    last  = now
end

local elapsed = now - last
if elapsed < 0 then elapsed = 0 end
level = math.max(0, level - (elapsed / 1000.0) * leak)

local allowed = 0
if level + 1 <= capacity then
    level = level + 1
    allowed = 1
end

redis.call("HSET", KEYS[1], "level", level, "ts", now)
local full_drain_ms = math.ceil((capacity / leak) * 1000)
redis.call("PEXPIRE", KEYS[1], full_drain_ms + 1000)

-- Time until one slot frees up (when denied), else until the queue is empty.
local reset
if allowed == 0 then
    reset = math.ceil((((level + 1) - capacity) / leak) * 1000)
    if reset < 0 then reset = 0 end
else
    reset = math.ceil((level / leak) * 1000)
end
return { allowed, math.floor(capacity - level), reset }

-- Token bucket.
--   KEYS[1] = bucket hash key
--   ARGV[1] = now_ms           (integer)
--   ARGV[2] = capacity         (number, > 0)
--   ARGV[3] = refill_per_sec   (number, > 0)
-- Returns { allowed, whole_tokens_remaining, reset_ms }
--
-- Tokens are accrued lazily from the elapsed time since the last call, so no
-- background refill job is needed and an idle bucket costs nothing.
local now      = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local refill   = tonumber(ARGV[3])

local bucket      = redis.call("HMGET", KEYS[1], "tokens", "ts")
local tokens      = tonumber(bucket[1])
local last        = tonumber(bucket[2])

if tokens == nil or last == nil then
    tokens = capacity
    last   = now
end

local elapsed = now - last
if elapsed < 0 then elapsed = 0 end
tokens = math.min(capacity, tokens + (elapsed / 1000.0) * refill)

local allowed = 0
if tokens >= 1 then
    tokens = tokens - 1
    allowed = 1
end

redis.call("HSET", KEYS[1], "tokens", tokens, "ts", now)
-- Hold the key only as long as it takes an empty bucket to refill completely,
-- plus a small margin. An idle bucket refills to full anyway, so expiring it
-- early is indistinguishable from keeping it.
local full_refill_ms = math.ceil((capacity / refill) * 1000)
redis.call("PEXPIRE", KEYS[1], full_refill_ms + 1000)

-- Time until at least one whole token is available again.
local reset = 0
if tokens < 1 then
    reset = math.ceil(((1 - tokens) / refill) * 1000)
end
return { allowed, math.floor(tokens), reset }

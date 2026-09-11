-- Sliding window log.
--   KEYS[1] = sorted set key
--   ARGV[1] = now_ms          (integer)
--   ARGV[2] = window_ms       (integer, > 0)
--   ARGV[3] = limit           (integer, > 0)
--   ARGV[4] = member_suffix   (unique per request)
-- Returns { allowed, count, reset_ms }
--
-- Every admitted request is stored as one sorted-set member scored by its
-- timestamp. Evicting by score before counting gives an exact sliding window
-- with no boundary burst, at the cost of O(N) memory per active client.
local now       = tonumber(ARGV[1])
local window    = tonumber(ARGV[2])
local limit     = tonumber(ARGV[3])
local suffix    = ARGV[4]
local cutoff    = now - window

redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", cutoff)
local count = redis.call("ZCARD", KEYS[1])

if count < limit then
    redis.call("ZADD", KEYS[1], now, now .. "-" .. suffix)
    redis.call("PEXPIRE", KEYS[1], window)
    return { 1, count + 1, window }
end

-- Denied: the budget frees up when the oldest entry in the window expires.
local oldest = redis.call("ZRANGE", KEYS[1], 0, 0, "WITHSCORES")
local reset = window
if oldest[2] then
    reset = math.ceil((tonumber(oldest[2]) + window) - now)
    if reset < 0 then reset = 0 end
end
redis.call("PEXPIRE", KEYS[1], window)
return { 0, count, reset }

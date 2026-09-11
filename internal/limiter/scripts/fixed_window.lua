-- Fixed window counter.
--   KEYS[1] = counter key
--   ARGV[1] = limit            (integer, > 0)
--   ARGV[2] = window_seconds   (integer, > 0)
-- Returns { allowed, count, reset_ms }
--
-- INCR plus a first-write EXPIRE is the whole algorithm. Running both inside
-- one script removes the window where a crash between INCR and EXPIRE would
-- leak a key with no TTL.
local limit  = tonumber(ARGV[1])
local window = tonumber(ARGV[2])

local count = redis.call("INCR", KEYS[1])
if count == 1 then
    redis.call("EXPIRE", KEYS[1], window)
end

-- Report the real remaining TTL so clients get an honest Retry-After rather
-- than a constant full-window guess.
local ttl = redis.call("PTTL", KEYS[1])
if ttl < 0 then
    ttl = window * 1000
end

if count > limit then
    return { 0, count, ttl }
end
return { 1, count, ttl }

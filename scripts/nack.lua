local processingKey = KEYS[1]
local pendingKey    = KEYS[2]
local deadKey       = KEYS[3]
local jobKey        = KEYS[4]

local maxRetries = tonumber(ARGV[1])
local now        = tonumber(ARGV[2])

local removed = redis.call('ZREM', processingKey, jobKey)
if removed == 0 then
    return 0
end

-- If the hash expired (TTL), just drop the orphaned ZSET member.
local exists = redis.call('EXISTS', jobKey)
if exists == 0 then
    return 0
end

local retries = redis.call('HINCRBY', jobKey, 'retries', 1)
if retries > maxRetries then
    redis.call('ZADD', deadKey, now, jobKey)
    return 2
else
    redis.call('ZADD', pendingKey, now, jobKey)
    return 1
end

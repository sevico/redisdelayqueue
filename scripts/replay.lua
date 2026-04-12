local deadKey    = KEYS[1]
local pendingKey = KEYS[2]
local jobKey     = KEYS[3]

local now = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])

local removed = redis.call('ZREM', deadKey, jobKey)
if removed == 0 then
    return 0
end

redis.call('HSET', jobKey, 'retries', '0')
if ttl > 0 then
    redis.call('EXPIRE', jobKey, ttl)
end
redis.call('ZADD', pendingKey, now, jobKey)
return 1

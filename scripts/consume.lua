local pendingKey    = KEYS[1]
local processingKey = KEYS[2]

local now     = tonumber(ARGV[1])
local timeout = tonumber(ARGV[2])

local jobs = redis.call('ZRANGEBYSCORE', pendingKey, '-inf', tostring(now), 'LIMIT', 0, 1)
if #jobs == 0 then
    return nil
end

local jobKey = jobs[1]
redis.call('ZREM', pendingKey, jobKey)
redis.call('ZADD', processingKey, now + timeout, jobKey)
return jobKey

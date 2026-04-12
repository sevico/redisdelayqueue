local processingKey = KEYS[1]
local pendingKey    = KEYS[2]
local deadKey       = KEYS[3]

local now        = tonumber(ARGV[1])
local maxRetries = tonumber(ARGV[2])

local timedOut = redis.call('ZRANGEBYSCORE', processingKey, '-inf', tostring(now))
local count = 0

for i, jobKey in ipairs(timedOut) do
    redis.call('ZREM', processingKey, jobKey)
    local retries = redis.call('HINCRBY', jobKey, 'retries', 1)
    if retries <= maxRetries then
        redis.call('ZADD', pendingKey, now, jobKey)
    else
        redis.call('ZADD', deadKey, now, jobKey)
    end
    count = count + 1
end

return count

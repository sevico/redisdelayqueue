local pendingKey    = KEYS[1]
local jobKey        = KEYS[2]
local processingKey = KEYS[3]
local deadKey       = KEYS[4]

local payload    = ARGV[1]
local delay      = tonumber(ARGV[2])
local timestamp  = tonumber(ARGV[3])
local maxRetries = ARGV[4]
local ttl        = tonumber(ARGV[5])
local createdAt  = ARGV[6]

local old = redis.call('HGET', jobKey, 'timestamp')
if old and tonumber(old) >= timestamp then
    return 0
end

redis.call('HSET', jobKey,
    'payload',     payload,
    'delay',       ARGV[2],
    'timestamp',   ARGV[3],
    'retries',     '0',
    'max_retries', maxRetries,
    'created_at',  createdAt)
redis.call('EXPIRE', jobKey, ttl)
redis.call('ZREM', processingKey, jobKey)
redis.call('ZREM', deadKey, jobKey)
redis.call('ZADD', pendingKey, delay, jobKey)
return 1

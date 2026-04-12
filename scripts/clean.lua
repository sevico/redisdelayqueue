local deadKey = KEYS[1]
local cutoff  = ARGV[1]

local keys = redis.call('ZRANGEBYSCORE', deadKey, '-inf', cutoff)
for _, jobKey in ipairs(keys) do
    redis.call('ZREM', deadKey, jobKey)
    redis.call('DEL', jobKey)
end
return #keys

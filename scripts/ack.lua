local processingKey = KEYS[1]
local jobKey        = KEYS[2]

redis.call('ZREM', processingKey, jobKey)
redis.call('DEL', jobKey)
return 1

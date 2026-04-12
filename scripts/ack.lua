local processingKey = KEYS[1]
local jobKey        = KEYS[2]

-- Only delete the hash if we actually removed the job from processing.
-- If ZREM returns 0, another operation (Add, reaper) already moved it.
local removed = redis.call('ZREM', processingKey, jobKey)
if removed == 1 then
    redis.call('DEL', jobKey)
end
return removed

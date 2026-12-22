-- KEYS[1]: task hash (cs:task:{task_id})
-- KEYS[2]: ready ZSET (cs:ready:{queue})
-- KEYS[3]: delay ZSET (cs:delay:{shard})
-- KEYS[4]: dlq LIST (cs:dlq:{queue})
-- ARGV[1]: task_id
-- ARGV[2]: now_ms

local task_id = ARGV[1]
local status = redis.call("HGET", KEYS[1], "status")

if not status then
    redis.call("ZREM", KEYS[2], task_id)
    redis.call("ZREM", KEYS[3], task_id)
    redis.call("LREM", KEYS[4], 0, task_id)
    return "MISSING"
end

if status == "RUNNING" then
    return "SKIPPED_RUNNING"
end

redis.call("ZREM", KEYS[2], task_id)
redis.call("ZREM", KEYS[3], task_id)
redis.call("LREM", KEYS[4], 0, task_id)
redis.call("DEL", KEYS[1])

return "EVICTED"

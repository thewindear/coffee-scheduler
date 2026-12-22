-- KEYS[1]: task hash (cs:task:{task_id})
-- KEYS[2]: ready ZSET (cs:ready:{queue})
-- KEYS[3]: delay ZSET (cs:delay:{shard})
-- KEYS[4]: dlq LIST (cs:dlq:{queue})
-- ARGV[1]: Redis key prefix (e.g. cs)
-- ARGV[2]: task_id
-- ARGV[3]: optional mode ("ALL" | "DEAD" | "PENDING")

local prefix = ARGV[1]
local task_id = ARGV[2]
local mode = ARGV[3] or "ALL"
local status = redis.call("HGET", KEYS[1], "status")

if not status then
    redis.call("ZREM", KEYS[2], task_id)
    redis.call("ZREM", KEYS[3], task_id)
    redis.call("LREM", KEYS[4], 0, task_id)
    return "MISSING"
end

local allowed = false
if mode == "DEAD" then
    allowed = (status == "DEAD")
elseif mode == "PENDING" then
    allowed = (status == "DELAYED" or status == "READY")
else
    allowed = (status == "DELAYED" or status == "READY" or status == "DEAD")
end

if not allowed then
    return "STATUS_CONFLICT:" .. status
end

local idemp_scope = redis.call("HGET", KEYS[1], "idemp_scope_key")

redis.call("ZREM", KEYS[2], task_id)
redis.call("ZREM", KEYS[3], task_id)
redis.call("LREM", KEYS[4], 0, task_id)
redis.call("DEL", KEYS[1])

if idemp_scope and idemp_scope ~= "" then
    local idemp_key = prefix .. ":idemp:" .. idemp_scope
    if redis.call("GET", idemp_key) == task_id then
        redis.call("DEL", idemp_key)
    end
end

return "DELETED"

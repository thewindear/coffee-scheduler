-- KEYS[1]: cs:dlq:{queue}
-- KEYS[2]: cs:task:{task_id}
-- ARGV[1]: task_id
-- ARGV[2]: queue
-- ARGV[3]: mode ("stale" | "dedup")
-- ARGV[4]: excess_count (integer >= 1, used when mode == "dedup")

local task_id = ARGV[1]
local queue = ARGV[2]
local mode = ARGV[3]

if mode == "dedup" then
    local excess = tonumber(ARGV[4]) or 0
    if excess <= 0 then
        return 0
    end
    return redis.call("LREM", KEYS[1], -excess, task_id)
end

local st = redis.call("HGET", KEYS[2], "status")
local q = redis.call("HGET", KEYS[2], "queue")
if st == "DEAD" and q == queue then
    return 0
end
return redis.call("LREM", KEYS[1], 0, task_id)

-- tx_task_enqueue
redis.replicate_commands()

local RESULT_OK = "ok"
local RESULT_LEASED = "leased"
local RESULT_SCHEDULED = "scheduled"
local RESULT_PAYLOAD_RESTORED = "payload_restored"
local RESULT_UNCHANGED = "unchanged"
local RESULT_ORPHAN_PENDING = "orphan_pending"

local dueKey = KEYS[1]
local payloadKey = KEYS[2]
local busyKey = KEYS[3]
local pendingKey = KEYS[6]

local taskKey = ARGV[1]
-- 登记时载荷与排期共用一个 Unix 毫秒值。后续退避只更新排期。
local dueAt = ARGV[2]

if ARGV[3] == "missing" then
	-- Dirty 只提供任务身份和首次排期。已有排期或租约时只补载荷，不能提前重试或追加后续任务。
	local scheduled = redis.call("zscore", dueKey, taskKey) or redis.call("zscore", busyKey, taskKey)
	if not scheduled and redis.call("zscore", pendingKey, taskKey) then
		return RESULT_ORPHAN_PENDING
	end
	local added = redis.call("hsetnx", payloadKey, taskKey, dueAt)
	if not scheduled then
		redis.call("zadd", dueKey, dueAt, taskKey)
		return RESULT_SCHEDULED
	end
	if added == 1 then
		return RESULT_PAYLOAD_RESTORED
	end
	return RESULT_UNCHANGED
end

redis.call("hset", payloadKey, taskKey, dueAt)
if redis.call("zscore", busyKey, taskKey) then
	redis.call("zadd", pendingKey, dueAt, taskKey)
	return RESULT_LEASED
end
redis.call("zadd", dueKey, dueAt, taskKey)
return RESULT_OK

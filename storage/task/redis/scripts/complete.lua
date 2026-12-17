-- tx_task_complete
redis.replicate_commands()

local RESULT_OK = "ok"
local RESULT_STALE = "stale"

local dueKey = KEYS[1]
local payloadKey = KEYS[2]
local busyKey = KEYS[3]
local tokenKey = KEYS[4]
local attemptsKey = KEYS[5]
local pendingKey = KEYS[6]

local taskKey = ARGV[1]
local token = ARGV[2]
local followup = ARGV[3]

if redis.call("hget", tokenKey, taskKey) ~= token then
	return RESULT_STALE
end

redis.call("zrem", busyKey, taskKey)
redis.call("hdel", tokenKey, taskKey)
redis.call("hdel", attemptsKey, taskKey)
-- 执行期间的新登记已同时写入载荷和 pending，优先保留这对值。
local due = redis.call("zscore", pendingKey, taskKey)
if due then
	redis.call("zrem", pendingKey, taskKey)
elseif followup ~= "" then
	due = followup
	redis.call("hset", payloadKey, taskKey, due)
end
if due then
	redis.call("zadd", dueKey, due, taskKey)
else
	redis.call("zrem", dueKey, taskKey)
	redis.call("hdel", payloadKey, taskKey)
end
return RESULT_OK

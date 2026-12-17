-- KEYS 为主文档、子键、修订、记录锁、Dirty。
local n = #KEYS
if redis.call("get", KEYS[n-1]) ~= ARGV[1] then return "lock" end
local due = redis.call("zscore", KEYS[n], ARGV[3])
if not due then return "ok" end
-- 异常回收只移除原成员。记录锁不阻止正常热写，必须在本次脚本内复查整组键。
if ARGV[2] == "expired" then
  if due ~= ARGV[4] then return "stale" end
  for i = 1, n-2 do
    if redis.call("exists", KEYS[i]) ~= 0 then return "stale" end
  end
  redis.call("zrem", KEYS[n], ARGV[3])
  return "ok"
end
-- Mongo 写入期间也可能丢键。即使不缩短 TTL，也要先检查整组文档再清脏。
for i = 1, n-3 do
  if redis.call("type", KEYS[i]).ok ~= "string" then return "orphan" end
end
if redis.call("get", KEYS[n-2]) ~= ARGV[2] then return "stale" end
if ARGV[4] ~= "0" then
  for i = 1, n-2 do redis.call("pexpire", KEYS[i], ARGV[4]) end
end
redis.call("zrem", KEYS[n], ARGV[3])
return "ok"

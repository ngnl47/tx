-- KEYS 为主文档、子键、修订、记录锁、Dirty。ARGV 为令牌、成员、登记时的到期时间。
redis.replicate_commands()
local n = #KEYS
local root, index = KEYS[1], KEYS[n]
if redis.call("get", KEYS[n-1]) ~= ARGV[1] then return "lock" end
local kind = redis.call("type", index).ok
if (kind ~= "none" and kind ~= "zset") or redis.call("pttl", index) >= 0 then return "index" end

if ARGV[3] then
  -- 按记录身份修复，正文损坏也允许删除。已有的首次应写回时间保持不变。
  redis.call("zadd", index, "NX", ARGV[3], ARGV[2])
  redis.call("set", root, "@tx:deleted")
else
  -- 旧持有者、被替换的正文或缺失的意图均不得清理。
  if redis.call("get", root) ~= "@tx:deleted" or not redis.call("zscore", index, ARGV[2]) then return "stale" end
  redis.call("del", root)
  redis.call("zrem", index, ARGV[2])
end
for i = 2, n-2 do redis.call("del", KEYS[i]) end
return "ok"

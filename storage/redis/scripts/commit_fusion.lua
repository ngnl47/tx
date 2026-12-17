-- KEYS 依次为共享 Dirty 索引、各根的主键/子键/@v，条件插入另带末尾记录锁。
-- ARGV 为 TTL、锁令牌、插入修订起点，随后每根：文档数、预期修订、成员、到期时间、各文档的模式与补丁。
-- Redis 脚本出错不会回滚先前写入。所有条件、文档补丁和编码先通过，再进入写阶段。
redis.replicate_commands()
local ttl, token, seed = ARGV[1], ARGV[2], ARGV[3]
local inserting = token ~= ""
local last = #KEYS
if inserting then
  if redis.pcall("get", KEYS[last]) ~= token then return "lock" end
  last = last - 1
end
local index_type = redis.call("type", KEYS[1]).ok
if index_type ~= "none" and index_type ~= "zset" then return "type" end
if redis.call("pttl", KEYS[1]) >= 0 then return "volatile" end

local roots, staged = {}, {}
local i, a = 2, 4
while i <= last do
  local count, expected, member, due = tonumber(ARGV[a]), ARGV[a+1], ARGV[a+2], ARGV[a+3]
  local v = i + count
  a = a + 4
  local revision = redis.pcall("get", KEYS[v])
  if type(revision) == "table" then return "type" end
  for j = i, v - 1 do
    local mode, body = ARGV[a], ARGV[a+1]
    a = a + 2
    local raw
    if j ~= i and mode == PATCH_MODE_TTL_ONLY then
      -- 未改变的子键只核对类型和续期，不把整个文档复制到 Lua。
      local kind = redis.call("type", KEYS[j]).ok
      if kind == "none" then return "orphan" end
      if kind ~= "string" then return "type" end
    else
      raw = redis.pcall("get", KEYS[j])
      if type(raw) == "table" then return "type" end
    end
    if j == i then
      if raw == "@tx:deleted" then return "deleted" end
      if inserting then
        if raw then return "ex" end
        if revision or redis.call("zscore", KEYS[1], member) then return "orphan" end
      else
        if not raw then return "ne" end
        if revision ~= expected then return "conflict" end
      end
    elseif inserting then
      if raw then return "orphan" end
    elseif mode ~= PATCH_MODE_TTL_ONLY and (not raw or raw == "") then
      return "orphan"
    end
    local value, err = apply_patch(raw, body, mode)
    if err then return err end
    -- 所有声明的子键与主文档同时存在，省略最后一个字段时也写入 {}。
    staged[j] = value
  end
  roots[#roots+1] = {first=i, version=v, member=member, due=due}
  i = v + 1
end

local result = {"ok"}
for _, root in ipairs(roots) do
  local added = 0
  if root.due ~= "" then
    added = redis.call("zadd", KEYS[1], "NX", root.due, root.member)
  end
  result[#result+1] = tostring(added)
  for j = root.first, root.version - 1 do
    local value = staged[j]
    if value == "" then
      redis.call("pexpire", KEYS[j], ttl)
    else
      redis.call("psetex", KEYS[j], ttl, value)
    end
  end
  local v = root.version
  if inserting then
    redis.call("psetex", KEYS[v], ttl, seed)
  else
    redis.call("incr", KEYS[v])
    redis.call("pexpire", KEYS[v], ttl)
  end
end
return table.concat(result)

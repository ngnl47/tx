redis.replicate_commands()

local result = "{}"
local found = false
local count = #KEYS
local dirty = ARGV[2]
local due
if dirty then
  -- 基线读取期间租约可能已失效，旧任务不得再据此发起 Mongo 删除或回写。
  if redis.call("get", KEYS[count-1]) ~= ARGV[3] then return "lock" end
  due = redis.call("zscore", KEYS[count], dirty)
  if not due then return "" end
  count = count - 2
end
local last = count
local versioned = ARGV[1] == "revision"
local fixed = versioned or ARGV[1] == "fixed"
if versioned then count = count - 1 end
for i = 1, count do
  local subResult = redis.call("get", KEYS[i])
  if fixed and not subResult then
    -- 只有整条记录过期才允许冷加载，投影仅核对本次请求的子键。
    if i ~= 1 then return "orphan" end
    for j = 2, last do
      if redis.call("exists", KEYS[j]) ~= 0 then return "orphan" end
    end
    -- 保留首次排期供后台判断。读取本身绝不清理 Dirty。
    if dirty then return "missing:" .. due end
    return ""
  end
  if fixed and subResult == "" then return "orphan" end
  if subResult == "@tx:deleted" then
    -- 只有主文档可以授权后台删除 Mongo。子键损坏必须中止回写。
    if i ~= 1 then return redis.error_reply("ERR deletion marker in a subkey") end
    return subResult
  end
  if subResult ~= false and subResult ~= "" then
    found = true
    if result == "{}" then
      result = subResult
    elseif subResult ~= "{}" then
      result = string.sub(result, 1, -2) .. "," .. string.sub(subResult, 2)
    end
  end
end
if not found then
  return ""
end
if versioned then
  return (redis.call("get", KEYS[count+1]) or "") .. "\n" .. result
end
return result

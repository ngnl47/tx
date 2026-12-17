redis.replicate_commands()
local FLAG_TRUE = "1"
local RESULT_NOT_EXISTS = "ne"
local key = KEYS[1]
if redis.call("get", key) == "@tx:deleted" then return RESULT_NOT_EXISTS end
local arg_len = #ARGV
if arg_len <= 2 then
  return "ok"
end
local tail_len = 2
local upsert = ARGV[arg_len - tail_len + 1] == FLAG_TRUE

if not upsert then
  local exists = redis.call("exists", key)
  if exists == 0 then
    return RESULT_NOT_EXISTS
  end
end

local ttlMode = tonumber(ARGV[arg_len - tail_len + 2])
local ttl = ttlMode
if ttlMode == 0 then
  ttl = redis.call("pttl", key)
  if ttl == 0 then
    ttl = 1
  end
end

local save = {}
local keep_empty = {}
for i = 1, arg_len - tail_len, 3 do
  local suffix = ARGV[i]
  local body = ARGV[i + 1]
  local mode = ARGV[i + 2]
  local full_key = key
  if suffix ~= "" then
    full_key = key .. ":" .. suffix
  end

  local raw
  if mode ~= PATCH_MODE_REPLACE and mode ~= PATCH_MODE_KEEP_EMPTY and mode ~= PATCH_MODE_TTL_ONLY then
    raw = redis.call("get", full_key)
  end
  local value, err = apply_patch(raw, body, mode)
  if err then return err end
  save[full_key] = value
  if mode == PATCH_MODE_KEEP_EMPTY then
    keep_empty[full_key] = true
  end
end

for k, v in pairs(save) do
  if v == "" then
    if ttlMode > 0 then
      redis.call("pexpire", k, ttl)
    elseif ttlMode < 0 then
      redis.call("persist", k)
    end
  elseif v == "{}" and not keep_empty[k] then
    redis.call("del", k)
  else
    if ttl > 0 then
      redis.call("psetex", k, ttl, v)
    else
      redis.call("set", k, v)
    end
  end
end

local vkey = key .. "@v"
local revision = redis.call("incr", vkey)
if ttl > 0 then
  redis.call("pexpire", vkey, ttl)
else
  redis.call("persist", vkey)
end
return "ok"

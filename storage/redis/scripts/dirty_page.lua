-- 单一游标每次领取一段连续槽位。进程中途退出的区段下一轮再查。
if #ARGV == 0 then return redis.call("incr", KEYS[1]) end

-- 以未处理的首个成员续页。前页清脏会改变排名，不能把旧排名当成偏移量。
local start = 0
if ARGV[1] ~= "" then start = redis.call("zrank", KEYS[1], ARGV[1]) or 0 end
-- 时间上界在同一脚本内换算成排名，只返回候选和至多一个续页成员。
local last = redis.call("zcount", KEYS[1], "-inf", ARGV[3]) - 1
if last < start then return "[]" end
local rows = redis.call("zrange", KEYS[1], start, math.min(last, start + tonumber(ARGV[2])), "withscores")
return cjson.encode(rows)

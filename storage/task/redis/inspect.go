package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// QueueSnapshot 只统计 due 中的当前排期，不包含已领取的租约和租约期间的后续登记。
type QueueSnapshot struct {
	Buckets       int
	Pending       int64         // 等待调度的总量，含未来排期。
	Overdue       int64         // 到期未领取，含恰好到期的任务。
	OldestOverdue time.Duration // 最早排期的超时时长，退避后按新排期计算。
	OldestBucket  int           // 没有到期任务时为 -1。
}

// 同桶计数与最早排期一次读取，不把任务身份带出 Redis。
const inspectDue = `
local key = KEYS[1]
local pending = redis.call("zcard", key)
local overdue = redis.call("zcount", key, "-inf", ARGV[1])
local oldest
if overdue > 0 then
    oldest = redis.call("zrange", key, 0, 0, "withscores")[2]
end
return cjson.encode({pending=pending, overdue=overdue, oldest=oldest})`

// InspectQueue 供独立排查工具逐桶只读汇总。所有桶使用同一到期截止时间，
// 跨桶不保证瞬时一致。任一桶失败即丢弃整轮结果，不推进领取游标。
func (b *Backend) InspectQueue(ctx context.Context, at time.Time) (QueueSnapshot, error) {
	if err := b.checkClient(ctx); err != nil {
		return QueueSnapshot{}, err
	}
	result := QueueSnapshot{Buckets: b.bucketCount, OldestBucket: -1}
	cutoff := at.UnixMilli()
	for bucket := range b.bucketCount {
		if err := ctx.Err(); err != nil {
			return QueueSnapshot{}, err
		}
		raw, err := b.client.Eval(ctx, inspectDue, b.keysForBucket(bucket)[:1], cutoff)
		if err != nil {
			return QueueSnapshot{}, fmt.Errorf("redis task: inspect bucket %d: %w", bucket, err)
		}
		var row struct {
			Pending int64
			Overdue int64
			Oldest  int64 `json:"oldest,string"`
		}
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			return QueueSnapshot{}, fmt.Errorf("redis task: decode bucket %d: %w", bucket, err)
		}
		result.Pending += row.Pending
		result.Overdue += row.Overdue
		if row.Overdue > 0 {
			lag := time.Duration(cutoff-row.Oldest) * time.Millisecond
			if result.OldestBucket < 0 || lag > result.OldestOverdue {
				result.OldestBucket, result.OldestOverdue = bucket, lag
			}
		}
	}
	return result, nil
}

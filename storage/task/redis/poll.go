package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ngnl47/tx/storage/task"
)

// 每个空闲轮次最多检查一个区段。游标只分摊发现工作，处理权仍由各桶的租约决定。
const pollBlock = 8

// NewPoller 由单个后台循环持有。取到任务即返回，不让已签发的租约等待后续桶。
// 满页可继续取本桶，累计取得 batchSize 条后让出，避免持续到期的任务饿死后续桶。
func (b *Backend) NewPoller(batchSize int, now func() time.Time) task.PollFunc {
	var bucket, end, taken int
	return func(ctx context.Context, limit int) ([]task.DelayTaskLease, error) {
		if err := b.checkClient(ctx); err != nil {
			return nil, err
		}
		if limit <= 0 || batchSize <= 0 {
			return nil, nil
		}
		if bucket == end {
			var start int
			if b.bucketCount > pollBlock {
				raw, err := b.client.Eval(ctx, `return redis.call("incr", KEYS[1])`, []string{b.prefix + ":save:cursor"})
				if err != nil {
					return nil, fmt.Errorf("redis task: advance save cursor: %w", err)
				}
				next, err := strconv.ParseUint(raw, 10, 64)
				if err != nil {
					return nil, err
				}
				blocks := (b.bucketCount-1)/pollBlock + 1
				start = int((next-1)%uint64(blocks)) * pollBlock
			}
			bucket, end = start, min(start+pollBlock, b.bucketCount)
		}
		for bucket < end {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			n := min(limit, batchSize-taken)
			leases, err := b.claimBucket(ctx, now(), bucket, n, nil)
			taken += len(leases)
			if err != nil || len(leases) < n || taken == batchSize {
				bucket++
				taken = 0
			}
			if err != nil || len(leases) > 0 {
				return leases, err
			}
		}
		return nil, nil
	}
}

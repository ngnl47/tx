package redis

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/ngnl47/tx/internal/redisslot"
	"github.com/ngnl47/tx/storage/task"
)

// NextDirtyBlock 在同一数据后端和命名空间的消费者间分担槽位，不枚举热数据键。
func (f *FusionStore) NextDirtyBlock(ctx context.Context, size int) (int, error) {
	if size <= 0 || redisslot.Count%size != 0 {
		return 0, errors.New("redis: dirty block size must divide slot count")
	}
	raw, err := f.page(ctx, []string{f.namespace + ":dirty:v1:cursor"})
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, err
	}
	return int((n - 1) * uint64(size) % redisslot.Count), nil
}

// DirtyPage 限量读取到期成员。同分值时依靠成员定位，坏记录不能阻断同页其余任务。
func (f *FusionStore) DirtyPage(ctx context.Context, slot int, from string, through time.Time, limit int) ([]task.DelayTask, string, error) {
	if slot < 0 || slot >= redisslot.Count || limit <= 0 {
		return nil, "", errors.New("redis: invalid dirty page")
	}
	raw, err := f.page(ctx, []string{dirtyIndex(f.namespace, slot)}, from, limit, through.UnixMilli())
	if err != nil || raw == "[]" {
		return nil, "", err
	}
	var rows []string
	if err = json.Unmarshal([]byte(raw), &rows); err != nil {
		return nil, "", err
	}
	if len(rows)%2 != 0 {
		return nil, "", errors.New("redis: incomplete dirty page")
	}
	out := make([]task.DelayTask, 0, len(rows)/2)
	var bad error
	for i := 0; i < len(rows); i += 2 {
		if i/2 == limit {
			return out, rows[i], bad
		}
		ms, err := strconv.ParseInt(rows[i+1], 10, 64)
		if err != nil {
			bad = errors.Join(bad, err)
			continue
		}
		var item task.DelayTask
		if err = json.Unmarshal([]byte(rows[i]), &item); err != nil {
			bad = errors.Join(bad, err)
			continue
		}
		item.DueAt = time.UnixMilli(ms)
		out = append(out, item)
	}
	return out, "", bad
}

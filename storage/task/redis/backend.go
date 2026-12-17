package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ngnl47/tx/internal/redisslot"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/task"
)

var (
	ErrClientNotConfigured = errors.New("redis task: client is not configured")
	ErrInvalidOptions      = errors.New("redis task: invalid options")
)

type ScriptClient interface {
	Eval(context.Context, string, []string, ...any) (string, error)
}

type Options struct {
	Stats        *task.SaveStats
	Prefix       string
	BucketCount  int
	LeaseTimeout time.Duration
}

type Backend struct {
	stats        *task.SaveStats
	client       ScriptClient
	prefix       string
	bucketCount  int
	leaseTimeout time.Duration
	optionsErr   error

	seq         atomic.Uint64
	claimCursor atomic.Uint64
}

func NewBackend(client ScriptClient, options Options) *Backend {
	prefix := options.Prefix
	if prefix == "" {
		prefix = defaultPrefix
	}
	bucketCount := options.BucketCount
	if bucketCount <= 0 {
		bucketCount = defaultBucketCount
	}
	leaseTimeout := options.LeaseTimeout
	var optionsErr error
	if leaseTimeout == 0 {
		leaseTimeout = defaultLeaseTimeout
	} else if err := storage.ValidateMillisecondDuration(leaseTimeout); err != nil {
		optionsErr = fmt.Errorf("%w: lease timeout: %v", ErrInvalidOptions, err)
	}
	return &Backend{
		stats:        options.Stats,
		client:       client,
		prefix:       prefix,
		bucketCount:  bucketCount,
		leaseTimeout: leaseTimeout,
		optionsErr:   optionsErr,
	}
}

func (b *Backend) Enqueue(ctx context.Context, item task.DelayTask) error {
	return b.enqueue(ctx, item, "")
}

// EnqueueMissing 补发遗漏的任务或补齐缺失的载荷，保留既有排期、租约、后续登记和失败退避。
// 仅剩后续登记时无法判断原任务状态，保留现场并返回错误。
func (b *Backend) EnqueueMissing(ctx context.Context, item task.DelayTask) error {
	err := b.enqueue(ctx, item, "missing")
	if err != nil && b != nil && b.stats != nil {
		b.stats.RepairErrors.Add(1)
	}
	return err
}

func (b *Backend) enqueue(ctx context.Context, item task.DelayTask, mode string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := task.ValidateDelayTask(item); err != nil {
		return err
	}
	if b == nil || isNilScriptClient(b.client) {
		return ErrClientNotConfigured
	}
	if b.optionsErr != nil {
		return b.optionsErr
	}
	key := item.IdempotencyKey()
	result, err := b.client.Eval(ctx, enqueueScript, b.keysForTask(key), key, item.DueAt.UnixMilli(), mode)
	if err != nil {
		return fmt.Errorf("redis task: enqueue %s: %w", key, err)
	}
	if mode == "missing" {
		switch result {
		case scriptResultScheduled:
			if b.stats != nil {
				b.stats.RepairScheduled.Add(1)
			}
		case scriptResultPayloadRestored:
			if b.stats != nil {
				b.stats.RepairRestored.Add(1)
			}
		case scriptResultUnchanged:
			if b.stats != nil {
				b.stats.RepairUnchanged.Add(1)
			}
		case scriptResultOrphanPending:
			return fmt.Errorf("redis task: enqueue %s: pending without due or busy", key)
		default:
			return fmt.Errorf("redis task: enqueue %s: unexpected script result %q", key, result)
		}
		return nil
	}
	if result == scriptResultLeased || result == scriptResultOK {
		return nil
	}
	return fmt.Errorf("redis task: enqueue %s: unexpected script result %q", key, result)
}

func (b *Backend) checkClient(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil || isNilScriptClient(b.client) {
		return ErrClientNotConfigured
	}
	return b.optionsErr
}

func (b *Backend) ClaimDue(ctx context.Context, now time.Time, limit int) ([]task.DelayTaskLease, error) {
	if err := b.checkClient(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil
	}
	leases := make([]task.DelayTaskLease, 0, limit)
	start := int(b.claimCursor.Add(1) % uint64(b.bucketCount))
	for offset := 0; offset < b.bucketCount && len(leases) < limit; offset++ {
		bucket := (start + offset) % b.bucketCount
		var err error
		leases, err = b.claimBucket(ctx, now, bucket, limit-len(leases), leases)
		if err != nil {
			return leases, err
		}
	}
	return leases, nil
}

// 单轮跨桶领取和后台分段轮询共用租约签发、部分成功及缺载荷处理。
func (b *Backend) claimBucket(ctx context.Context, now time.Time, bucket, limit int, leases []task.DelayTaskLease) ([]task.DelayTaskLease, error) {
	tokenPrefix := strconv.FormatInt(now.UnixNano(), 10) + "-" + strconv.FormatUint(b.seq.Add(1), 10)
	body, err := b.client.Eval(
		ctx,
		claimScript,
		b.keysForBucket(bucket),
		now.UnixMilli(),
		limit,
		now.Add(b.leaseTimeout).UnixMilli(),
		tokenPrefix,
	)
	if err != nil {
		return leases, fmt.Errorf("redis task: claim due bucket %d: %w", bucket, err)
	}
	if body == "[]" {
		return leases, nil
	}
	rows, err := decodeLeaseRows(body)
	if err != nil {
		return leases, fmt.Errorf("redis task: decode leases from bucket %d: %w", bucket, err)
	}
	var rowErrors []error
	for index, row := range rows {
		if row.MissingPayload != "" {
			if b.stats != nil {
				b.stats.MissingPayload.Add(1)
			}
			rowErrors = append(rowErrors, fmt.Errorf("missing payload for task %q", row.MissingPayload))
			continue
		}
		if row.Token == "" || row.Attempts <= 0 {
			rowErrors = append(rowErrors, fmt.Errorf("row %d: invalid task lease", index))
			continue
		}
		item, err := task.ParseIdempotencyKey(row.Key)
		if err != nil {
			rowErrors = append(rowErrors, fmt.Errorf("row %d: decode task key %q: %w", index, row.Key, err))
			continue
		}
		dueAt, err := strconv.ParseInt(row.DueAt, 10, 64)
		if err != nil {
			rowErrors = append(rowErrors, fmt.Errorf("row %d: decode due time for %q: %w", index, row.Key, err))
			continue
		}
		item.DueAt = time.UnixMilli(dueAt).UTC()
		leases = append(leases, task.DelayTaskLease{
			Task:     item,
			Token:    row.Token,
			Attempts: row.Attempts,
		})
	}
	if err := errors.Join(rowErrors...); err != nil {
		return leases, fmt.Errorf("redis task: claim due bucket %d: %w", bucket, err)
	}
	return leases, nil
}

func (b *Backend) Complete(ctx context.Context, lease task.DelayTaskLease) error {
	return b.CompleteWithFollowup(ctx, lease, time.Time{})
}

// CompleteWithFollowup 在同一次令牌校验后优先接续已有登记，否则按非零 due 续排。
func (b *Backend) CompleteWithFollowup(ctx context.Context, lease task.DelayTaskLease, due time.Time) error {
	err := b.settle(ctx, lease, due, false)
	if err == task.ErrLeaseLost {
		return nil
	}
	return err
}

func (b *Backend) Retry(ctx context.Context, lease task.DelayTaskLease, next time.Time, _ error) error {
	return b.settle(ctx, lease, next, true)
}

// 旧租约完成沿用幂等返回，但统计必须保留 Lua 实际报告的失租。
func (b *Backend) settle(ctx context.Context, lease task.DelayTaskLease, due time.Time, retry bool) (err error) {
	if b != nil && b.stats != nil {
		defer func() {
			switch {
			case err == task.ErrLeaseLost:
				b.stats.LeaseLost.Add(1)
			case err != nil:
				b.stats.SettleErrors.Add(1)
			case retry:
				b.stats.Retried.Add(1)
			default:
				b.stats.Completed.Add(1)
			}
		}()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil || isNilScriptClient(b.client) {
		return ErrClientNotConfigured
	}
	if b.optionsErr != nil {
		return b.optionsErr
	}
	if err := task.ValidateDelayTaskLease(lease); err != nil {
		return err
	}
	key := lease.Task.IdempotencyKey()
	action, script := "complete", completeScript
	if retry {
		action, script = "retry", retryScript
	}
	dueAt := ""
	if retry || !due.IsZero() {
		dueAt = strconv.FormatInt(due.UnixMilli(), 10)
	}
	result, err := b.client.Eval(ctx, script, b.keysForTask(key), key, lease.Token, dueAt)
	if err != nil {
		return fmt.Errorf("redis task: %s %s: %w", action, key, err)
	}
	switch result {
	case scriptResultStale:
		return task.ErrLeaseLost
	case scriptResultOK:
		return nil
	default:
		return fmt.Errorf("redis task: %s %s: unexpected script result %q", action, key, result)
	}
}

func (b *Backend) keysForTask(key string) []string {
	return b.keysForBucket(b.bucketFor(key))
}

func (b *Backend) keysForBucket(bucket int) []string {
	// 取各等分区间的起始槽。桶号保留在标签外，同槽的桶也不会共用队列。
	slot := int(uint64(bucket) * redisslot.Count / uint64(b.bucketCount))
	prefix := b.prefix + ":" + strconv.Itoa(bucket) + ":{" + redisslot.Tag(slot) + "}"
	return []string{
		prefix + ":due",
		prefix + ":payload",
		prefix + ":busy",
		prefix + ":token",
		prefix + ":attempts",
		prefix + ":pending",
	}
}

func (b *Backend) bucketFor(key string) int {
	return int(stringHashCode(key) % uint32(b.bucketCount))
}

type leaseRow struct {
	Key            string `json:"key"`
	DueAt          string `json:"dueAt"`
	Token          string `json:"token"`
	Attempts       int    `json:"attempts"`
	MissingPayload string `json:"missingPayload"`
}

func decodeLeaseRows(body string) ([]leaseRow, error) {
	encoded := bytes.TrimSpace([]byte(body))
	if len(encoded) == 0 || encoded[0] != '[' {
		return nil, fmt.Errorf("expected JSON array")
	}
	var rows []leaseRow
	if err := json.Unmarshal(encoded, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func isNilScriptClient(client ScriptClient) bool {
	if client == nil {
		return true
	}
	value := reflect.ValueOf(client)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func stringHashCode(value string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(value))
	return h.Sum32()
}

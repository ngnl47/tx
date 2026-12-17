package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	redisclient "github.com/redis/go-redis/v9"

	"github.com/ngnl47/tx/internal/redisslot"
	"github.com/ngnl47/tx/storage"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/ngnl47/tx/storage/task"
	taskredis "github.com/ngnl47/tx/storage/task/redis"
)

func TestRedisTaskBackendClassifiesTransportError(t *testing.T) {
	transportErr := errors.New("redis unavailable")
	backend := taskredis.NewBackend(scriptedTaskRedis{err: storage.NewBackendError(storage.BackendRedis, "eval", transportErr)}, taskredis.Options{})
	item := task.DelayTask{Type: "role", ID: int64(1001), Action: "save"}

	err := backend.Enqueue(context.Background(), item)
	if !errors.Is(err, transportErr) {
		t.Fatalf("Enqueue error = %v, want transport error", err)
	}
	if dependency, ok := storage.BackendFromError(err); !ok || dependency != storage.BackendRedis {
		t.Fatalf("BackendFromError = %v, %t, want redis, true", dependency, ok)
	}
}

func TestRedisTaskBackendDoesNotClassifyUnmarkedClientError(t *testing.T) {
	backend := taskredis.NewBackend(scriptedTaskRedis{err: errors.New("invalid redis response")}, taskredis.Options{})
	item := task.DelayTask{Type: "role", ID: int64(1001), Action: "save"}

	err := backend.Enqueue(context.Background(), item)
	if _, ok := storage.BackendFromError(err); ok {
		t.Fatalf("BackendFromError classified unmarked client error: %v", err)
	}
}

func TestRedisTaskBackendRejectsMissingClient(t *testing.T) {
	backend := taskredis.NewBackend(nil, taskredis.Options{})
	item := task.DelayTask{Type: "data.GDRole", ID: int64(1001), Action: "save"}
	if err := backend.Enqueue(context.Background(), item); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("Enqueue error = %v, want ErrClientNotConfigured", err)
	}
	if _, err := backend.ClaimDue(context.Background(), time.Now(), 1); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("ClaimDue error = %v, want ErrClientNotConfigured", err)
	}
	lease := task.DelayTaskLease{Task: item}
	if err := backend.Complete(context.Background(), lease); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("Complete error = %v, want ErrClientNotConfigured", err)
	}
	if err := backend.Retry(context.Background(), lease, time.Now(), errors.New("retry")); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("Retry error = %v, want ErrClientNotConfigured", err)
	}
}

func TestRedisTaskBackendRejectsTypedNilClient(t *testing.T) {
	var client *scriptedTaskRedis
	backend := taskredis.NewBackend(client, taskredis.Options{})
	item := task.DelayTask{Type: "data.GDRole", ID: int64(1001), Action: "save"}
	if err := backend.Enqueue(context.Background(), item); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("Enqueue error = %v, want ErrClientNotConfigured", err)
	}
	if _, err := backend.ClaimDue(context.Background(), time.Now(), 1); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("ClaimDue error = %v, want ErrClientNotConfigured", err)
	}
	lease := task.DelayTaskLease{Task: item}
	if err := backend.Complete(context.Background(), lease); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("Complete error = %v, want ErrClientNotConfigured", err)
	}
	if err := backend.Retry(context.Background(), lease, time.Now(), errors.New("retry")); !errors.Is(err, taskredis.ErrClientNotConfigured) {
		t.Fatalf("Retry error = %v, want ErrClientNotConfigured", err)
	}
}

func TestRedisTaskBackendRejectsLeaseOutsideMillisecondPrecisionBeforeIO(t *testing.T) {
	for _, leaseTimeout := range []time.Duration{
		time.Nanosecond,
		1500*time.Millisecond + time.Nanosecond,
	} {
		t.Run(leaseTimeout.String(), func(t *testing.T) {
			client := &sequenceTaskRedis{}
			backend := taskredis.NewBackend(client, taskredis.Options{LeaseTimeout: leaseTimeout})
			item := task.DelayTask{Type: "data.GDRole", ID: int64(1001), Action: "save"}

			if err := backend.Enqueue(context.Background(), item); !errors.Is(err, taskredis.ErrInvalidOptions) {
				t.Fatalf("Enqueue error = %v, want ErrInvalidOptions", err)
			}
			if _, err := backend.ClaimDue(context.Background(), time.Now(), 1); !errors.Is(err, taskredis.ErrInvalidOptions) {
				t.Fatalf("ClaimDue error = %v, want ErrInvalidOptions", err)
			}
			if client.next != 0 {
				t.Fatalf("eval calls = %d, want no Redis I/O", client.next)
			}
		})
	}
}

func TestRedisDelayTaskBackendRejectsUnknownScriptResults(t *testing.T) {
	stats := new(task.SaveStats)
	backend := taskredis.NewBackend(scriptedTaskRedis{result: "unexpected"}, taskredis.Options{Stats: stats})
	item := task.DelayTask{Type: "role", ID: int64(1001), Action: "save"}
	lease := task.DelayTaskLease{Task: item, Token: "token", Attempts: 1}

	for _, tt := range []struct {
		name string
		run  func() error
	}{
		{name: "enqueue", run: func() error { return backend.Enqueue(context.Background(), item) }},
		{name: "complete", run: func() error { return backend.Complete(context.Background(), lease) }},
		{name: "retry", run: func() error { return backend.Retry(context.Background(), lease, time.Now(), errors.New("retry")) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := stats.SettleErrors.Load()
			err := tt.run()
			if err == nil || !strings.Contains(err.Error(), "unexpected script result") || !strings.Contains(err.Error(), "unexpected") {
				t.Fatalf("error = %v, want unexpected script result", err)
			}
			if tt.name != "enqueue" && (stats.SettleErrors.Load() != before+1 || stats.Completed.Load() != 0 || stats.Retried.Load() != 0) {
				t.Fatal("结算脚本返回未知结果不能记为成功")
			}
		})
	}
}

func TestRedisDelayTaskBackendClaimDueRejectsNonArrayResults(t *testing.T) {
	for _, result := range []string{"", "null", "{}", "unexpected"} {
		t.Run(fmt.Sprintf("%q", result), func(t *testing.T) {
			backend := taskredis.NewBackend(scriptedTaskRedis{result: result}, taskredis.Options{})
			_, err := backend.ClaimDue(context.Background(), time.Now(), 1)
			if err == nil || !strings.Contains(err.Error(), "decode leases") {
				t.Fatalf("ClaimDue error = %v, want decode leases error", err)
			}
		})
	}
}

func TestRedisDelayTaskBackendClaimDueAcceptsEmptyArray(t *testing.T) {
	backend := taskredis.NewBackend(scriptedTaskRedis{result: "[]"}, taskredis.Options{})
	leases, err := backend.ClaimDue(context.Background(), time.Now(), 1)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 0 {
		t.Fatalf("leases = %#v, want empty", leases)
	}
}

func TestRedisDelayTaskBackendClaimDueReturnsLeasesBeforeLaterBucketError(t *testing.T) {
	const leaseBody = `[{"key":"4:role8:string:13:nil4:save","dueAt":"1797307200000","token":"lease-1","attempts":1}]`
	bucketErr := errors.New("bucket unavailable")
	backend := taskredis.NewBackend(&sequenceTaskRedis{results: []scriptedTaskRedis{
		{result: leaseBody},
		{err: bucketErr},
	}}, taskredis.Options{BucketCount: 2})

	leases, err := backend.ClaimDue(context.Background(), time.Now(), 2)
	if !errors.Is(err, bucketErr) {
		t.Fatalf("ClaimDue error = %v, want bucket error", err)
	}
	if len(leases) != 1 || leases[0].Task.ID != "1" || leases[0].Token != "lease-1" {
		t.Fatalf("ClaimDue leases = %#v, want successfully claimed first bucket lease", leases)
	}
}

func TestRedisDelayTaskBackendClaimDueReturnsValidRowsWithInvalidLeaseError(t *testing.T) {
	const result = `[
		{"key":"4:role8:string:13:nil4:save","dueAt":"1797307200000","token":"lease-1","attempts":1},
		{"key":"4:role8:string:23:nil4:save","dueAt":"1797307200000","token":"","attempts":1}
	]`
	backend := taskredis.NewBackend(scriptedTaskRedis{result: result}, taskredis.Options{BucketCount: 1})

	leases, err := backend.ClaimDue(context.Background(), time.Now(), 2)
	if err == nil || !strings.Contains(err.Error(), "invalid task lease") {
		t.Fatalf("ClaimDue error = %v, want invalid task lease", err)
	}
	if len(leases) != 1 || leases[0].Token != "lease-1" {
		t.Fatalf("ClaimDue leases = %#v, want valid row", leases)
	}
}

func TestRedisDelayTaskBackendRejectsIncompleteTask(t *testing.T) {
	backend := taskredis.NewBackend(scriptedTaskRedis{result: "ok"}, taskredis.Options{})
	for _, item := range []task.DelayTask{
		{ID: "1", Action: "save"},
		{Type: "role", Action: "save"},
		{Type: "role", ID: "1"},
		{Type: "role", ID: "", Action: "save"},
		{Type: "role", ID: struct{ Value int }{Value: 1}, Action: "save"},
		{Type: "role", ID: "1", ShardKey: struct{ Value int }{Value: 1}, Action: "save"},
	} {
		if err := backend.Enqueue(context.Background(), item); err == nil {
			t.Fatalf("Enqueue(%#v) error = nil, want invalid task error", item)
		}
	}
}

func TestRedisDelayTaskBackendRejectsInvalidLease(t *testing.T) {
	backend := taskredis.NewBackend(scriptedTaskRedis{result: "ok"}, taskredis.Options{})
	for _, lease := range []task.DelayTaskLease{
		{},
		{Task: task.DelayTask{Type: "role", ID: "1", Action: "save"}},
		{Task: task.DelayTask{Type: "role", ID: "1", Action: "save"}, Token: "lease", Attempts: 0},
	} {
		if err := backend.Complete(context.Background(), lease); !errors.Is(err, task.ErrInvalidDelayTaskLease) {
			t.Fatalf("Complete(%#v) error = %v, want ErrInvalidDelayTaskLease", lease, err)
		}
		if err := backend.Retry(context.Background(), lease, time.Now(), context.Canceled); !errors.Is(err, task.ErrInvalidDelayTaskLease) {
			t.Fatalf("Retry(%#v) error = %v, want ErrInvalidDelayTaskLease", lease, err)
		}
	}
}

func TestDelayTaskJSONRejectsInvalidRecord(t *testing.T) {
	const fields = `"type":"role","id":{"kind":"int64","value":"1001"},"action":"save"`
	const valid = "{" + fields + "}"
	for _, body := range []string{valid + " {}", "{" + fields + `,"unknown":true}`} {
		var item task.DelayTask
		if err := item.UnmarshalJSON([]byte(body)); err == nil {
			t.Fatalf("不应接受非法任务 JSON %s", body)
		}
	}
}

func TestRedisDelayTaskBackendClaimDueRejectsInvalidTaskPayload(t *testing.T) {
	const key = "4:role10:int64:10013:nil4:save"
	const due = "1797307200000"
	for _, bad := range []struct{ key, due string }{
		{key, `{"type":"role","id":{"kind":"int64","value":"1001"},"action":"save","dueAt":"2026-12-15T04:00:00Z"}`},
		{key, "2026-12-15T04:00:00Z"},
		{key, ""},
		{"4:role99:int64:1", due},
		{"4:role11:int64:010013:nil4:save", due},
		{key + "1:x1:y", due},
	} {
		result := fmt.Sprintf(`[{"key":%q,"dueAt":%q,"token":"bad","attempts":1},{"key":%q,"dueAt":%q,"token":"ok","attempts":1}]`, bad.key, bad.due, key, due)
		backend := taskredis.NewBackend(scriptedTaskRedis{result: result}, taskredis.Options{BucketCount: 1})
		leases, err := backend.ClaimDue(t.Context(), time.Now(), 2)
		if err == nil || len(leases) != 1 || leases[0].Token != "ok" || leases[0].Task.ID != int64(1001) {
			t.Fatalf("应报告非法身份或时间 %v 并保留同批有效任务，leases=%v，err=%v", bad, leases, err)
		}
	}
}

func TestRedisDelayTaskBackendClaimDueKeepsTaskWithMissingPayload(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", BucketCount: 1})
	now := time.Unix(100, 0)
	items := []task.DelayTask{
		{Type: "role", ID: "1", Action: "save", DueAt: now},
		{Type: "role", ID: "2", Action: "save", DueAt: now},
		{Type: "role", ID: "3", Action: "save", DueAt: now},
	}

	for _, item := range items {
		if err := backend.Enqueue(ctx, item); err != nil {
			t.Fatalf("Enqueue returned error: %v", err)
		}
	}
	queue := client.queues["tx:test:0:{s7920}:due"]
	missingKey := items[1].IdempotencyKey()
	body := queue.payload[missingKey]
	delete(queue.payload, missingKey)

	leases, err := backend.ClaimDue(ctx, now, 3)
	if err == nil || !strings.Contains(err.Error(), "missing payload") || !strings.Contains(err.Error(), missingKey) {
		t.Fatalf("缺载荷错误未标明任务 %v", err)
	}
	if len(leases) != 2 || leases[0].Task.ID != "1" || leases[1].Task.ID != "3" {
		t.Fatalf("缺载荷前后的健康任务均应领取 %v", leases)
	}
	for _, lease := range leases {
		if err := backend.Complete(ctx, lease); err != nil {
			t.Fatal(err)
		}
	}
	if len(queue.due) != 1 || queue.due[missingKey] != now.UnixMilli() || len(queue.busy)+len(queue.token)+len(queue.attempts) != 0 {
		t.Fatalf("结算后应仅保留缺载荷任务的原排期 %+v", queue)
	}

	queue.payload[missingKey] = body
	leases, err = backend.ClaimDue(ctx, now, 3)
	if err != nil || len(leases) != 1 || leases[0].Task.ID != "2" || leases[0].Attempts != 1 {
		t.Fatalf("恢复后只应首次领取原缺载荷任务 %v %v", leases, err)
	}
}

func TestRedisDelayTaskBackendClaimDueRejectsIncompleteLeaseRows(t *testing.T) {
	for _, result := range []string{
		`[{"token":"","attempts":1}]`,
		`[{"token":"lease","attempts":0}]`,
	} {
		t.Run(result, func(t *testing.T) {
			backend := taskredis.NewBackend(scriptedTaskRedis{result: result}, taskredis.Options{})
			_, err := backend.ClaimDue(context.Background(), time.Now(), 1)
			if err == nil || !strings.Contains(err.Error(), "invalid task lease") {
				t.Fatalf("ClaimDue error = %v, want invalid task lease error", err)
			}
		})
	}
}

func TestRedisDelayTaskBackendClaimsAndCompletesDueTasks(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", LeaseTimeout: time.Minute})
	now := time.Unix(100, 0)

	items := []task.DelayTask{
		{Type: "role", ID: "2", ShardKey: "b", Action: "save", DueAt: now.Add(time.Second)},
		{Type: "role", ID: "1", ShardKey: "a", Action: "save", DueAt: now.Add(-time.Second)},
	}
	for _, item := range items {
		if err := backend.Enqueue(ctx, item); err != nil {
			t.Fatalf("Enqueue returned error: %v", err)
		}
	}

	leases, err := backend.ClaimDue(ctx, now, 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 1 || leases[0].Task.ID != "1" || leases[0].Attempts != 1 || leases[0].Token == "" {
		t.Fatalf("leases = %#v", leases)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}

	leases, err = backend.ClaimDue(ctx, now.Add(2*time.Second), 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 1 || leases[0].Task.ID != "2" {
		t.Fatalf("leases after complete = %#v", leases)
	}
}

func TestRedisDelayTaskBackendRetryReschedulesLease(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", LeaseTimeout: time.Minute})
	now := time.Unix(100, 0)

	if err := backend.Enqueue(ctx, task.DelayTask{Type: "role", ID: "1", Action: "save", DueAt: now}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("leases = %#v", leases)
	}
	if err := backend.Retry(ctx, leases[0], now.Add(time.Minute), context.Canceled); err != nil {
		t.Fatalf("Retry returned error: %v", err)
	}

	leases, err = backend.ClaimDue(ctx, now.Add(30*time.Second), 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 0 {
		t.Fatalf("leases before retry due = %#v", leases)
	}
	leases, err = backend.ClaimDue(ctx, now.Add(time.Minute), 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 1 || leases[0].Attempts != 2 || !leases[0].Task.DueAt.Equal(now) {
		t.Fatalf("leases after retry due = %#v", leases)
	}
}

func TestRedisDelayTaskBackendRequeuesEnqueueDuringLease(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", LeaseTimeout: time.Minute})
	now := time.Unix(100, 0)
	item := task.DelayTask{Type: "role", ID: "1", Action: "save", DueAt: now}

	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 1)
	if err != nil || len(leases) != 1 {
		t.Fatalf("ClaimDue leases = %#v, error = %v, want one", leases, err)
	}

	item.DueAt = now.Add(time.Minute)
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue during lease returned error: %v", err)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}

	if leases, err = backend.ClaimDue(ctx, now.Add(30*time.Second), 1); err != nil || len(leases) != 0 {
		t.Fatalf("ClaimDue before next due leases = %#v, error = %v, want none", leases, err)
	}
	if leases, err = backend.ClaimDue(ctx, now.Add(time.Minute), 1); err != nil || len(leases) != 1 || leases[0].Attempts != 1 {
		t.Fatalf("ClaimDue after next due leases = %#v, error = %v, want one", leases, err)
	}
}

func TestRedisDelayTaskBackendMergesEnqueueIntoRetryDuringLease(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", LeaseTimeout: time.Minute})
	now := time.Unix(100, 0)
	item := task.DelayTask{Type: "role", ID: "1", Action: "save", DueAt: now}

	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 1)
	if err != nil || len(leases) != 1 {
		t.Fatalf("ClaimDue leases = %#v, error = %v, want one", leases, err)
	}

	item.DueAt = now.Add(time.Minute)
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue during lease returned error: %v", err)
	}
	retryAt := now.Add(2 * time.Minute)
	if err := backend.Retry(ctx, leases[0], retryAt, context.Canceled); err != nil {
		t.Fatalf("Retry returned error: %v", err)
	}

	if leases, err = backend.ClaimDue(ctx, now.Add(time.Minute), 1); err != nil || len(leases) != 0 {
		t.Fatalf("ClaimDue before retry due leases = %#v, error = %v, want none", leases, err)
	}
	if leases, err = backend.ClaimDue(ctx, retryAt, 1); err != nil || len(leases) != 1 || leases[0].Attempts != 2 {
		t.Fatalf("ClaimDue after retry due leases = %#v, error = %v, want attempt two", leases, err)
	}
}

func TestRedisDelayTaskBackendRecoversExpiredLeases(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", LeaseTimeout: time.Second})
	now := time.Unix(100, 0)

	if err := backend.Enqueue(ctx, task.DelayTask{Type: "role", ID: "1", Action: "save", DueAt: now}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("leases = %#v", leases)
	}

	leases, err = backend.ClaimDue(ctx, now.Add(500*time.Millisecond), 10)
	if err != nil {
		t.Fatalf("ClaimDue before lease timeout returned error: %v", err)
	}
	if len(leases) != 0 {
		t.Fatalf("leases before timeout = %#v", leases)
	}

	leases, err = backend.ClaimDue(ctx, now.Add(2*time.Second), 10)
	if err != nil {
		t.Fatalf("ClaimDue after lease timeout returned error: %v", err)
	}
	if len(leases) != 1 || leases[0].Task.ID != "1" || leases[0].Attempts != 2 {
		t.Fatalf("leases after timeout recovery = %#v", leases)
	}
}

func TestRedisDelayTaskBackendRecoversLatestEnqueueAfterLeaseExpires(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", LeaseTimeout: time.Second})
	now := time.Unix(100, 0)
	item := task.DelayTask{Type: "role", ID: "1", Action: "save", DueAt: now}

	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 1)
	if err != nil || len(leases) != 1 {
		t.Fatalf("ClaimDue leases = %#v, error = %v, want one", leases, err)
	}

	item.DueAt = now.Add(time.Minute)
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue during lease returned error: %v", err)
	}
	if leases, err = backend.ClaimDue(ctx, now.Add(2*time.Second), 1); err != nil || len(leases) != 1 || leases[0].Attempts != 2 {
		t.Fatalf("ClaimDue after lease timeout leases = %#v, error = %v, want latest attempt two", leases, err)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatalf("Complete recovered lease returned error: %v", err)
	}
	if leases, err = backend.ClaimDue(ctx, now.Add(2*time.Minute), 1); err != nil || len(leases) != 0 {
		t.Fatalf("ClaimDue after recovered complete leases = %#v, error = %v, want none", leases, err)
	}
}

func testSaveBucket(t *testing.T, c redisclient.UniversalClient, prefix string, bucket, count int) string {
	t.Helper()
	base := fmt.Sprintf("%s:%d:{%s}:", prefix, bucket, redisslot.Tag(bucket*16384/count))
	t.Cleanup(func() {
		if err := c.Del(context.Background(), testSaveKeys(base)...).Err(); err != nil {
			t.Error(err)
		}
	})
	return base
}

func testSaveKeys(base string) []string {
	return []string{base + "due", base + "payload", base + "busy", base + "token", base + "attempts", base + "pending"}
}

func TestRedisDelayTaskBackendUsesBucketHashTagKeys(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", BucketCount: 8, LeaseTimeout: time.Minute})
	now := time.Unix(100, 0)
	item := task.DelayTask{Type: "role", ID: "1", Action: "save", DueAt: now}

	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	bucket := testBucketFor(item.IdempotencyKey(), 8)
	prefix := fmt.Sprintf("tx:test:%d:{%s}:", bucket, redisslot.Tag(bucket*2048))
	want := testSaveKeys(prefix)
	if fmt.Sprint(client.lastKeys) != fmt.Sprint(want) {
		t.Fatalf("keys = %#v, want %#v", client.lastKeys, want)
	}
}

func TestRedisDelayTaskBackendStoresOnlyDueAt(t *testing.T) {
	const key = "11:data.GDRole16:int64:10000000013:nil4:save"
	const dirty = `{"type":"data.GDRole","id":{"kind":"int64","value":"1000000001"}}`
	const timestamp = "2026-12-15T12:10:00.123456789+08:00"
	due, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil {
		t.Fatal(err)
	}
	item := task.DelayTask{Type: "data.GDRole", ID: int64(1000000001), Action: "save", DueAt: due}
	member, err := item.MarshalRecord()
	if err != nil || string(member) != dirty || item.IdempotencyKey() != key {
		t.Fatalf("Dirty 成员或任务标识改变 %s %q %v", member, item.IdempotencyKey(), err)
	}
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "txgame:task", BucketCount: 64})
	if err := backend.Enqueue(t.Context(), item); err != nil {
		t.Fatal(err)
	}
	// 64 桶时任务标识仍命中 17 号桶，对应 Slot 4352。
	queue := client.queues["txgame:task:17:{s16389}:due"]
	if queue == nil || queue.payload[key] != "1797307800123" || queue.due[key] != due.UnixMilli() {
		t.Fatalf("载荷和首次排期应使用同一个 Unix 毫秒值，实际 %+v", queue)
	}
}

func TestDelayTaskIdentityRoundTrip(t *testing.T) {
	for _, item := range []task.DelayTask{
		{Type: "区:服", ID: "玩家:1\n2", ShardKey: "", Action: "a:b", KeySuffix: "分区:01"},
		{Type: "role", ID: int64(-1 << 63), ShardKey: ^uint64(0), Action: "save"},
		{Type: "role", ID: "nil", Action: "save"},
	} {
		got, err := task.ParseIdempotencyKey(item.IdempotencyKey())
		if err != nil || got != item {
			t.Fatalf("任务身份往返不一致 %#v → %#v，错误 %v", item, got, err)
		}
	}
}

func TestRedisDelayTaskPayloadCutoverAndRollback(t *testing.T) {
	ctx, c := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:st10b:%d", time.Now().UnixNano())
	bucket := testSaveBucket(t, c, prefix, 0, 1)
	backend := taskredis.NewBackend(txgoredis.NewClient(c), taskredis.Options{Prefix: prefix, BucketCount: 1})
	const old = `{"type":"data.Role","id":{"kind":"uint64","value":"18446744073709551615"},"shardKey":{"kind":"string","value":"区:1"},"keySuffix":"x:y","action":"save","dueAt":"2026-12-15T12:10:00.123456789+08:00"}`
	const key = "9:data.Role27:uint64:1844674407370955161512:string:区:14:save3:x:y"
	// 停写后的旧队列中，退避分值与载荷时间不同。切换时只替换原字段的值。
	if err := c.HSet(ctx, bucket+"payload", key, old).Err(); err != nil {
		t.Fatal(err)
	}
	raw, err := c.HGet(ctx, bucket+"payload", key).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	var item task.DelayTask
	if err := json.Unmarshal(raw, &item); err != nil || item.IdempotencyKey() != key {
		t.Fatal("旧载荷与任务标识不一致", item, err)
	}
	retry := item.DueAt.Add(time.Minute)
	if err := c.ZAdd(ctx, bucket+"due", redisclient.Z{Score: float64(retry.UnixMilli()), Member: key}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, bucket+"attempts", key, 1).Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, bucket+"payload", key, item.DueAt.UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := backend.ClaimDue(ctx, item.DueAt, 1); err != nil || len(got) != 0 {
		t.Fatal("切换导致退避提前", got, err)
	}
	want := item
	want.DueAt = item.DueAt.UTC().Truncate(time.Millisecond)
	got, err := backend.ClaimDue(ctx, retry.UTC(), 1)
	if err != nil || len(got) != 1 || got[0].Attempts != 2 || got[0].Task != want {
		t.Fatalf("切换后应恢复精确身份、原始毫秒时间和尝试次数 %+v %v", got, err)
	}
	next := retry.Add(time.Minute)
	if err := backend.Retry(ctx, got[0], next, context.DeadlineExceeded); err != nil {
		t.Fatal(err)
	}
	if stamp, err := c.HGet(ctx, bucket+"payload", key).Int64(); err != nil || stamp != item.DueAt.UnixMilli() {
		t.Fatal("退避改写了原始到期时间", stamp, err)
	}
	// 旧 JSON 恢复为同一毫秒的 UTC 时间，不恢复时区偏移和亚毫秒部分。
	rollback, err := json.Marshal(got[0].Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.HSet(ctx, bucket+"payload", key, rollback).Err(); err != nil {
		t.Fatal(err)
	}
	raw, err = c.HGet(ctx, bucket+"payload", key).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	var restored task.DelayTask
	if err := json.Unmarshal(raw, &restored); err != nil || restored != want {
		t.Fatal("旧格式未恢复任务身份和原始毫秒时间", restored, err)
	}
	score, err := c.ZScore(ctx, bucket+"due", key).Result()
	if err != nil || score != float64(next.UnixMilli()) {
		t.Fatal("回退覆盖了新排期", score, err)
	}
	if count, err := c.HGet(ctx, bucket+"attempts", key).Int(); err != nil || count != 2 {
		t.Fatal("回退覆盖了尝试次数", count, err)
	}
}

func TestRedisDelayTaskBackendPreservesNumericRecordKey(t *testing.T) {
	values := []any{
		int(1), int8(2), int16(3), int32(4), int64(5),
		uint(6), uint8(7), uint16(8), uint32(9), uint64(10),
	}
	for _, value := range values {
		t.Run(fmt.Sprintf("%T", value), func(t *testing.T) {
			ctx := context.Background()
			client := newFakeTaskRedis()
			backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", BucketCount: 8, LeaseTimeout: time.Minute})
			now := time.Unix(100, 0)

			if err := backend.Enqueue(ctx, task.DelayTask{Type: "role", ID: value, ShardKey: value, Action: "save", DueAt: now}); err != nil {
				t.Fatalf("Enqueue returned error: %v", err)
			}
			leases, err := backend.ClaimDue(ctx, now, 10)
			if err != nil {
				t.Fatalf("ClaimDue returned error: %v", err)
			}
			if len(leases) != 1 {
				t.Fatalf("leases = %#v, want one", leases)
			}
			if leases[0].Task.ID != value || leases[0].Task.ShardKey != value {
				t.Fatalf("task key = %#v/%#v (%T/%T), want %#v (%T)", leases[0].Task.ID, leases[0].Task.ShardKey, leases[0].Task.ID, leases[0].Task.ShardKey, value, value)
			}
		})
	}
}

func TestRedisDelayTaskBackendPreservesUint64RecordKey(t *testing.T) {
	ctx := context.Background()
	client := newFakeTaskRedis()
	backend := taskredis.NewBackend(client, taskredis.Options{Prefix: "tx:test", BucketCount: 8, LeaseTimeout: time.Minute})
	now := time.Unix(100, 0)
	id := uint64(9223372036854775809)
	shardKey := uint64(9223372036854775811)

	if err := backend.Enqueue(ctx, task.DelayTask{Type: "role", ID: id, ShardKey: shardKey, Action: "save", DueAt: now}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 10)
	if err != nil {
		t.Fatalf("ClaimDue returned error: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("leases = %#v, want one", leases)
	}
	if leases[0].Task.ID != id || leases[0].Task.ShardKey != shardKey {
		t.Fatalf("task key = %#v/%#v, want uint64 values %d/%d", leases[0].Task.ID, leases[0].Task.ShardKey, id, shardKey)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}
	if leases, err = backend.ClaimDue(ctx, now.Add(2*time.Minute), 10); err != nil || len(leases) != 0 {
		t.Fatalf("leases after Complete = %#v, error = %v, want empty", leases, err)
	}
}

func TestRedisDelayTaskBackendRequeuesEnqueueDuringLeaseIntegration(t *testing.T) {
	endpoint := os.Getenv("TX_REDIS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_REDIS_ENDPOINT to run Redis delay task integration test")
	}
	ctx := context.Background()
	raw := redisclient.NewClient(&redisclient.Options{Addr: endpoint})
	t.Cleanup(func() { _ = raw.Close() })
	if err := raw.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis %q: %v", endpoint, err)
	}

	prefix := fmt.Sprintf("tx:test:task-followup:%d", time.Now().UnixNano())
	testSaveBucket(t, raw, prefix, 0, 1)
	backend := taskredis.NewBackend(txgoredis.NewClient(raw), taskredis.Options{
		Prefix:       prefix,
		BucketCount:  1,
		LeaseTimeout: time.Minute,
	})
	now := time.Unix(100, 0)
	item := task.DelayTask{Type: "role", ID: int64(1001), Action: "save", DueAt: now}

	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	leases, err := backend.ClaimDue(ctx, now, 1)
	if err != nil || len(leases) != 1 {
		t.Fatalf("ClaimDue leases = %#v, error = %v, want one", leases, err)
	}
	item.DueAt = now.Add(time.Minute)
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatalf("Enqueue during lease returned error: %v", err)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatalf("Complete returned error: %v", err)
	}
	if leases, err = backend.ClaimDue(ctx, now.Add(30*time.Second), 1); err != nil || len(leases) != 0 {
		t.Fatalf("ClaimDue before next due leases = %#v, error = %v, want none", leases, err)
	}
	if leases, err = backend.ClaimDue(ctx, now.Add(time.Minute), 1); err != nil || len(leases) != 1 || leases[0].Attempts != 1 {
		t.Fatalf("ClaimDue after next due leases = %#v, error = %v, want one", leases, err)
	}
}

func TestRedisDelayTaskBackendKeepsMissingPayloadTaskIntegration(t *testing.T) {
	endpoint := os.Getenv("TX_REDIS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_REDIS_ENDPOINT to run Redis delay task integration test")
	}
	ctx := context.Background()
	raw := redisclient.NewClient(&redisclient.Options{Addr: endpoint})
	t.Cleanup(func() { _ = raw.Close() })
	if err := raw.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis %q: %v", endpoint, err)
	}

	prefix := fmt.Sprintf("tx:test:task-missing-payload:%d", time.Now().UnixNano())
	keys := testSaveKeys(testSaveBucket(t, raw, prefix, 0, 1))
	backend := taskredis.NewBackend(txgoredis.NewClient(raw), taskredis.Options{Prefix: prefix, BucketCount: 1})
	now := time.Unix(100, 0)
	item := task.DelayTask{Type: "role", ID: int64(1<<53 + 1), ShardKey: uint32(1001), Action: "save", DueAt: now}
	// 模拟已经失败过一次的任务在退避期间丢失载荷。
	if err := backend.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	first, err := backend.ClaimDue(ctx, now, 1)
	if err != nil || len(first) != 1 || first[0].Attempts != 1 {
		t.Fatal("首次领取", first, err)
	}
	now = now.Add(time.Minute)
	if err := backend.Retry(ctx, first[0], now, errors.New("模拟回写失败")); err != nil {
		t.Fatal(err)
	}
	id := item.IdempotencyKey()
	if n, err := raw.HDel(ctx, keys[1], id).Result(); err != nil || n != 1 {
		t.Fatal("移除退避任务载荷", n, err)
	}
	peer := item
	peer.ID = int64(1002)
	peer.DueAt = now.Add(time.Millisecond)
	if err := backend.Enqueue(ctx, peer); err != nil {
		t.Fatal(err)
	}

	// 每轮只检查 limit 条候选，缺载荷不扩大领取范围。
	if leases, err := backend.ClaimDue(ctx, peer.DueAt, 1); len(leases) != 0 || err == nil || !strings.Contains(err.Error(), "missing payload") {
		t.Fatalf("整页缺失时不应越过候选范围 %v %v", leases, err)
	}
	leases, err := backend.ClaimDue(ctx, peer.DueAt, 2)
	if err == nil || !strings.Contains(err.Error(), id) || len(leases) != 1 || leases[0].Task.IdempotencyKey() != peer.IdempotencyKey() || leases[0].Attempts != 1 {
		t.Fatalf("同页健康任务应正常领取且报告缺失任务 %v %v", leases, err)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatal(err)
	}
	if score, err := raw.ZScore(ctx, keys[0], id).Result(); err != nil || int64(score) != now.UnixMilli() {
		t.Fatal("退避排期改变", score, err)
	}
	if attempts, err := raw.HGet(ctx, keys[4], id).Int(); err != nil || attempts != 1 {
		t.Fatal("缺载荷不应改变尝试次数", attempts, err)
	}
	if n, err := raw.Exists(ctx, keys[2], keys[3], keys[5]).Result(); err != nil || n != 0 {
		t.Fatal("健康任务结算后仍有租约或后续登记", n, err)
	}

	// 两个补漏者使用不同于既有排期的时间，不能推迟领取或重复投递。
	item.DueAt = now.Add(time.Hour)
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- backend.EnqueueMissing(ctx, item) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	leases, err = backend.ClaimDue(ctx, peer.DueAt, 2)
	if err != nil || len(leases) != 1 || leases[0].Task.IdempotencyKey() != id || leases[0].Attempts != 2 {
		t.Fatalf("补漏后只应按原排期再次领取退避任务 %v %v", leases, err)
	}
	if err := backend.Complete(ctx, leases[0]); err != nil {
		t.Fatal(err)
	}
	if n, err := raw.Exists(ctx, keys...).Result(); err != nil || n != 0 {
		t.Fatal("补漏结算后仍有队列状态", n, err)
	}
}

func TestRedisDelayTaskBackendReturnsCrossBucketPartialLeasesIntegration(t *testing.T) {
	endpoint := os.Getenv("TX_REDIS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set TX_REDIS_ENDPOINT to run Redis delay task integration test")
	}
	ctx := context.Background()
	raw := redisclient.NewClient(&redisclient.Options{Addr: endpoint})
	t.Cleanup(func() { _ = raw.Close() })
	if err := raw.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis %q: %v", endpoint, err)
	}

	prefix := fmt.Sprintf("tx:test:task-partial-claim:%d", time.Now().UnixNano())
	missingBucket := testSaveBucket(t, raw, prefix, 0, 2)
	testSaveBucket(t, raw, prefix, 1, 2)
	now := time.Unix(100, 0)
	valid := delayTaskForBucket(t, 1, 2, now)
	missing := delayTaskForBucket(t, 0, 2, now)
	backend := taskredis.NewBackend(txgoredis.NewClient(raw), taskredis.Options{Prefix: prefix, BucketCount: 2})
	if err := backend.Enqueue(ctx, valid); err != nil {
		t.Fatal(err)
	}
	if err := raw.ZAdd(ctx, missingBucket+"due", redisclient.Z{Score: float64(now.UnixMilli()), Member: missing.IdempotencyKey()}).Err(); err != nil {
		t.Fatalf("seed missing-payload due task: %v", err)
	}

	leases, err := backend.ClaimDue(ctx, now, 2)
	if err == nil || !strings.Contains(err.Error(), "missing payload") {
		t.Fatalf("ClaimDue error = %v, want later bucket missing payload", err)
	}
	if len(leases) != 1 || fmt.Sprint(leases[0].Task.ID) != fmt.Sprint(valid.ID) {
		t.Fatalf("ClaimDue leases = %#v, want valid first bucket lease", leases)
	}
}

func TestRedisDelayTaskPollerBoundsIdleScan(t *testing.T) {
	// 同一轮只领取一段。空队列也不能按每个实例遍历所有桶。
	client := &sequenceTaskRedis{results: []scriptedTaskRedis{{result: "1"}}}
	for range 8 {
		client.results = append(client.results, scriptedTaskRedis{result: "[]"})
	}
	unavailable := errors.New("游标不可用")
	client.results = append(client.results, scriptedTaskRedis{err: unavailable}, scriptedTaskRedis{result: "2"})
	client.results = append(client.results, client.results[1:9]...)
	poll := taskredis.NewBackend(client, taskredis.Options{BucketCount: 64}).NewPoller(100, time.Now)
	if leases, err := poll(t.Context(), 4); err != nil || len(leases) != 0 || client.next != 9 {
		t.Fatalf("空闲时应只用一次游标和八次领取，调用 %d，租约 %v，错误 %v", client.next, leases, err)
	}
	if _, err := poll(t.Context(), 4); !errors.Is(err, unavailable) {
		t.Fatal("游标错误不能被当作空队列", err)
	}
	if leases, err := poll(t.Context(), 4); err != nil || len(leases) != 0 || client.next != 19 {
		t.Fatalf("游标恢复后应重新取得区段，调用 %d，租约 %v，错误 %v", client.next, leases, err)
	}
}

func TestRedisDelayTaskPollerSharesBlocksAndYieldsHotBucket(t *testing.T) {
	ctx, raw := t.Context(), commitRedis(t)
	prefix := fmt.Sprintf("tx:test:poll:%d", time.Now().UnixNano())
	opts := taskredis.Options{Prefix: prefix, BucketCount: 17}
	a := taskredis.NewBackend(txgoredis.NewClient(raw), opts)
	b := taskredis.NewBackend(txgoredis.NewClient(raw), opts)
	now := time.Now().Truncate(time.Millisecond)
	clock := func() time.Time { return now }
	first, second := a.NewPoller(2, clock), b.NewPoller(2, clock)
	t.Cleanup(func() {
		if err := raw.Del(context.Background(), prefix+":save:cursor").Err(); err != nil {
			t.Error(err)
		}
	})
	for _, bucket := range []int{0, 1, 8, 16} {
		testSaveBucket(t, raw, prefix, bucket, opts.BucketCount)
		if err := a.Enqueue(ctx, delayTaskForBucket(t, bucket, opts.BucketCount, now)); err != nil {
			t.Fatal(err)
		}
	}
	claim := func(poll task.PollFunc, bucket int) task.DelayTask {
		t.Helper()
		leases, err := poll(ctx, 1)
		if err != nil || len(leases) != 1 || testBucketFor(leases[0].Task.IdempotencyKey(), opts.BucketCount) != bucket {
			t.Fatalf("应领取桶 %d，实际 %+v，错误 %v", bucket, leases, err)
		}
		if err := a.Complete(ctx, leases[0]); err != nil {
			t.Fatal(err)
		}
		return leases[0].Task
	}
	hot := claim(first, 0)
	claim(second, 8)
	if err := a.Enqueue(ctx, hot); err != nil {
		t.Fatal(err)
	}
	claim(first, 0)
	if err := a.Enqueue(ctx, hot); err != nil {
		t.Fatal(err)
	}
	claim(first, 1)
	// 第二个进程中途退出，不影响新进程领取末尾不足一段的桶并绕回首段。
	third := a.NewPoller(1, clock)
	claim(third, 16)
	claim(third, 0)
}

func TestRedisDelayTaskReleaseBuckets(t *testing.T) {
	ctx, raw := t.Context(), commitRedis(t)
	opts := taskredis.Options{Prefix: fmt.Sprintf("tx:st10c:%d", time.Now().UnixNano()), BucketCount: 512}
	writer := taskredis.NewBackend(txgoredis.NewClient(raw), opts)
	now := time.Now().UTC().Truncate(time.Millisecond)
	cursor := opts.Prefix + ":save:cursor"
	t.Cleanup(func() {
		if err := raw.Del(context.Background(), cursor).Err(); err != nil {
			t.Error(err)
		}
	})
	// 两个消费者依次取得最后一段和首段，避免为验证回绕而轮询全部空桶。
	if err := raw.Set(ctx, cursor, 63, 0).Err(); err != nil {
		t.Fatal(err)
	}
	for _, bucket := range []int{511, 0} {
		base := testSaveBucket(t, raw, opts.Prefix, bucket, opts.BucketCount)
		item := delayTaskForBucket(t, bucket, opts.BucketCount, now)
		if err := writer.Enqueue(ctx, item); err != nil {
			t.Fatal(err)
		}
		if due, err := raw.ZScore(ctx, base+"due", item.IdempotencyKey()).Result(); err != nil || due != float64(now.UnixMilli()) {
			t.Fatalf("桶 %d 未按原排期登记 %v %v", bucket, due, err)
		}
		poll := taskredis.NewBackend(txgoredis.NewClient(raw), opts).NewPoller(100, func() time.Time { return now })
		got, err := poll(ctx, 1)
		if err != nil || len(got) != 1 || got[0].Task != item {
			t.Fatalf("桶 %d 领取失败 %+v %v", bucket, got, err)
		}
		if err := writer.Complete(ctx, got[0]); err != nil {
			t.Fatal(err)
		}
		if n, err := raw.Exists(ctx, testSaveKeys(base)...).Result(); err != nil || n != 0 {
			t.Fatalf("桶 %d 结算后剩余 %d 个键 %v", bucket, n, err)
		}
	}
}

func TestRedisDelayTaskInspectQueue(t *testing.T) {
	ctx, raw := t.Context(), commitRedis(t)
	const buckets = 17
	prefix := fmt.Sprintf("tx:inspect:%d", time.Now().UnixNano())
	b := taskredis.NewBackend(txgoredis.NewClient(raw), taskredis.Options{Prefix: prefix, BucketCount: buckets})
	now := time.Now().Truncate(time.Millisecond)
	check := func(pending, overdue int64, oldest int, lag time.Duration) {
		t.Helper()
		got, err := b.InspectQueue(ctx, now)
		if err != nil || got.Pending != pending || got.Overdue != overdue || got.OldestBucket != oldest || got.OldestOverdue != lag {
			t.Fatalf("排期快照 %+v，错误 %v，期望等待 %d、到期 %d、最老桶 %d、超时 %v", got, err, pending, overdue, oldest, lag)
		}
	}
	check(0, 0, -1, 0)
	put := func(bucket int, offset time.Duration) task.DelayTask {
		t.Helper()
		testSaveBucket(t, raw, prefix, bucket, buckets)
		item := delayTaskForBucket(t, bucket, buckets, now.Add(offset))
		if err := b.Enqueue(ctx, item); err != nil {
			t.Fatal(err)
		}
		return item
	}
	item := put(0, -time.Hour)
	check(1, 1, 0, time.Hour)
	leases, err := b.ClaimDue(ctx, now, 1)
	if err != nil || len(leases) != 1 || leases[0].Attempts != 1 {
		t.Fatalf("只读检查后应能首次领取 %+v %v", leases, err)
	}
	// 租约和租约期间的新登记不占 due，退避后按新排期统计。
	if err := b.Enqueue(ctx, item); err != nil {
		t.Fatal(err)
	}
	check(0, 0, -1, 0)
	if err := b.Retry(ctx, leases[0], now.Add(time.Minute), errors.New("退避")); err != nil {
		t.Fatal(err)
	}
	check(1, 0, -1, 0)
	put(2, 0)
	check(2, 1, 2, 0)
	put(16, -1500*time.Millisecond)
	check(3, 2, 16, 1500*time.Millisecond)
	if n, err := raw.Exists(ctx, prefix+":save:cursor").Result(); err != nil || n != 0 {
		t.Fatalf("检查不得推进共享游标 %d %v", n, err)
	}
	// 尾桶读取失败，不能交付前面桶的局部数据。
	key := testSaveBucket(t, raw, prefix, 16, buckets) + "due"
	if err := raw.Set(ctx, key, "wrong-type", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := b.InspectQueue(ctx, now); err == nil || got != (taskredis.QueueSnapshot{}) {
		t.Fatalf("错误桶被掩盖或返回了部分快照 %+v %v", got, err)
	}
}

func delayTaskForBucket(t *testing.T, bucket int, bucketCount int, dueAt time.Time) task.DelayTask {
	t.Helper()
	for id := 1; id <= 10000; id++ {
		item := task.DelayTask{Type: "role", ID: id, Action: "save", DueAt: dueAt}
		if testBucketFor(item.IdempotencyKey(), bucketCount) == bucket {
			return item
		}
	}
	t.Fatalf("no task id found for bucket %d", bucket)
	return task.DelayTask{}
}

type fakeTaskRedis struct {
	queues   map[string]*fakeTaskRedisQueue
	seq      int
	lastKeys []string
}

type scriptedTaskRedis struct {
	result string
	err    error
}

func (r scriptedTaskRedis) Eval(context.Context, string, []string, ...any) (string, error) {
	return r.result, r.err
}

type sequenceTaskRedis struct {
	results []scriptedTaskRedis
	next    int
}

func (r *sequenceTaskRedis) Eval(context.Context, string, []string, ...any) (string, error) {
	if r.next >= len(r.results) {
		return "", fmt.Errorf("unexpected eval call %d", r.next+1)
	}
	result := r.results[r.next]
	r.next++
	return result.result, result.err
}

type fakeTaskRedisQueue struct {
	payload  map[string]string
	due      map[string]int64
	busy     map[string]int64
	token    map[string]string
	attempts map[string]int
	pending  map[string]int64
}

func newFakeTaskRedis() *fakeTaskRedis {
	return &fakeTaskRedis{
		queues: map[string]*fakeTaskRedisQueue{},
	}
}

func (r *fakeTaskRedis) Eval(_ context.Context, script string, keys []string, args ...any) (string, error) {
	r.lastKeys = append([]string(nil), keys...)
	queue := r.queue(keys)
	switch {
	case strings.Contains(script, "tx_task_enqueue"):
		return r.enqueue(queue, args...)
	case strings.Contains(script, "tx_task_claim"):
		return r.claim(queue, args...)
	case strings.Contains(script, "tx_task_complete"):
		return r.complete(queue, args...)
	case strings.Contains(script, "tx_task_retry"):
		return r.retry(queue, args...)
	default:
		return "", fmt.Errorf("unknown script")
	}
}

func (r *fakeTaskRedis) queue(keys []string) *fakeTaskRedisQueue {
	key := keys[0]
	queue := r.queues[key]
	if queue == nil {
		queue = &fakeTaskRedisQueue{
			payload:  map[string]string{},
			due:      map[string]int64{},
			busy:     map[string]int64{},
			token:    map[string]string{},
			attempts: map[string]int{},
			pending:  map[string]int64{},
		}
		r.queues[key] = queue
	}
	return queue
}

func (r *fakeTaskRedis) enqueue(queue *fakeTaskRedisQueue, args ...any) (string, error) {
	key := fmt.Sprint(args[0])
	score := mustInt64(args[1])
	queue.payload[key] = strconv.FormatInt(score, 10)
	if _, ok := queue.busy[key]; ok {
		queue.pending[key] = score
		return "leased", nil
	}
	queue.due[key] = score
	return "ok", nil
}

func (r *fakeTaskRedis) claim(queue *fakeTaskRedisQueue, args ...any) (string, error) {
	now := mustInt64(args[0])
	limit := int(mustInt64(args[1]))
	leaseUntil := mustInt64(args[2])
	tokenPrefix := fmt.Sprint(args[3])

	for key, until := range queue.busy {
		if until <= now {
			delete(queue.busy, key)
			delete(queue.token, key)
			delete(queue.pending, key)
			queue.due[key] = now
		}
	}

	keys := make([]string, 0, len(queue.due))
	for key, due := range queue.due {
		if due <= now {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if queue.due[keys[i]] == queue.due[keys[j]] {
			return keys[i] < keys[j]
		}
		return queue.due[keys[i]] < queue.due[keys[j]]
	})
	if len(keys) > limit {
		keys = keys[:limit]
	}
	type leaseJSON struct {
		Key            string `json:"key,omitempty"`
		DueAt          string `json:"dueAt,omitempty"`
		Token          string `json:"token,omitempty"`
		Attempts       int    `json:"attempts,omitempty"`
		MissingPayload string `json:"missingPayload,omitempty"`
	}
	out := make([]leaseJSON, 0, len(keys))
	for _, key := range keys {
		body, ok := queue.payload[key]
		if !ok {
			out = append(out, leaseJSON{MissingPayload: key})
			continue
		}
		r.seq++
		token := fmt.Sprintf("%s-%d", tokenPrefix, r.seq)
		queue.attempts[key]++
		delete(queue.due, key)
		queue.busy[key] = leaseUntil
		queue.token[key] = token
		out = append(out, leaseJSON{Key: key, DueAt: body, Token: token, Attempts: queue.attempts[key]})
	}
	encoded, err := json.Marshal(out)
	return string(encoded), err
}

func (r *fakeTaskRedis) complete(queue *fakeTaskRedisQueue, args ...any) (string, error) {
	key := fmt.Sprint(args[0])
	token := fmt.Sprint(args[1])
	if queue.token[key] != token {
		return "stale", nil
	}
	delete(queue.busy, key)
	delete(queue.token, key)
	if due, ok := queue.pending[key]; ok {
		delete(queue.pending, key)
		delete(queue.attempts, key)
		queue.due[key] = due
		return "ok", nil
	}
	delete(queue.payload, key)
	delete(queue.due, key)
	delete(queue.attempts, key)
	return "ok", nil
}

func (r *fakeTaskRedis) retry(queue *fakeTaskRedisQueue, args ...any) (string, error) {
	key := fmt.Sprint(args[0])
	token := fmt.Sprint(args[1])
	next := mustInt64(args[2])
	if queue.token[key] != token {
		return "stale", nil
	}
	delete(queue.busy, key)
	delete(queue.token, key)
	delete(queue.pending, key)
	queue.due[key] = next
	return "ok", nil
}

func mustInt64(value any) int64 {
	switch typed := value.(type) {
	case int64:
		return typed
	case int:
		return int64(typed)
	case string:
		parsed, err := strconv.ParseInt(typed, 10, 64)
		if err != nil {
			panic(err)
		}
		return parsed
	default:
		panic(fmt.Sprintf("unexpected int64 value %T", value))
	}
}

func testBucketFor(key string, bucketCount int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(bucketCount))
}

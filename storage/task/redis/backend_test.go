package redis

import (
	"testing"

	"github.com/ngnl47/tx/internal/redisslot"
)

func TestSaveBucketSlots(t *testing.T) {
	// 同时覆盖不整除槽数的尾段和两套部署桶数。
	for _, count := range []int{17, 64, 512} {
		b := NewBackend(nil, Options{BucketCount: count})
		for bucket := range count {
			want := bucket * 16384 / count
			for _, key := range b.keysForBucket(bucket) {
				if got := redisslot.Of(key); got != want {
					t.Fatalf("%d 桶下 %s 位于槽 %d，预期 %d", count, key, got, want)
				}
			}
		}
	}
	// 桶数超过槽数时，前两个桶同槽但仍必须各有自己的任务集合。
	b := NewBackend(nil, Options{BucketCount: 16385})
	if b.keysForBucket(0)[0] == b.keysForBucket(1)[0] {
		t.Fatal("同槽的逻辑桶共享了排期集合")
	}
}

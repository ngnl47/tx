package redis

import (
	"fmt"
	"testing"

	"github.com/ngnl47/tx/internal/redisslot"
)

func TestDirtyIndexSlots(t *testing.T) {
	for key, want := range map[string]int{"123456789": 0x31c3 % 16384, "role:{1001}": 15391, "legion:{1002}": 3196, "a{1001}{1002}": 15391} {
		if got := redisslot.Of(key); got != want {
			t.Fatalf("%s 槽 %d，预期 %d", key, got, want)
		}
	}
	for slot := range 16384 {
		if key := dirtyIndex("txgame", slot); redisslot.Of(key) != slot {
			t.Fatalf("槽 %d 错配 %s", slot, key)
		}
	}
	for slot, tag := range map[int]string{15391: "s21366", 3196: "s21365"} {
		if got := dirtyIndex("txgame", slot); got != fmt.Sprintf("txgame:dirty:v1:{%s}", tag) {
			t.Fatal(got)
		}
	}
}

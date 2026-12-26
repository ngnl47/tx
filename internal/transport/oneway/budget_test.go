package oneway

import (
	"strings"
	"testing"
)

func TestSlotBudget(t *testing.T) {
	const limit = 1 << 20
	for _, tc := range []struct {
		count int
		want  Budget
	}{
		{0, Budget{4, 256, 2 << 20}},
		{1, Budget{1, 1024, 8 << 20}},
		{2, Budget{2, 512, 4 << 20}},
		{5, Budget{5, 204, 1677721}},
	} {
		got, err := NewBudget(tc.count, limit, NodeToNode, NodeToGate)
		if err != nil || got != tc.want {
			t.Fatalf("连接数 %d，实际 %+v，预期 %+v，错误 %v", tc.count, got, tc.want, err)
		}
	}
	for _, n := range []int{-1, 257} {
		if _, err := NewBudget(n, limit, GateToNode); err == nil || !strings.Contains(err.Error(), "connectionsPerTarget") {
			t.Fatalf("连接数 %d 未得到配置诊断，错误 %v", n, err)
		}
	}
	// 六个槽时，上行和 Tell 仍可用，但下行的最大组播比单槽更大。
	if _, err := NewBudget(6, limit, GateToNode); err != nil {
		t.Fatal(err)
	}
	if _, err := NewBudget(6, limit, NodeToNode, NodeToGate); err == nil || !strings.Contains(err.Error(), "1572878") {
		t.Fatalf("未按下行最大整帧拒绝错误配置，错误 %v", err)
	}
}

func TestSlotFitsExactlyOneFrame(t *testing.T) {
	for dir, overhead := range map[Direction]int{GateToNode: 35, NodeToNode: 22, NodeToGate: 524302} {
		limit := (2 << 20) - overhead
		if _, err := NewBudget(4, limit, dir); err != nil {
			t.Fatalf("方向 %d 满额帧被拒绝，错误 %v", dir, err)
		}
		if _, err := NewBudget(4, limit+1, dir); err == nil {
			t.Fatalf("方向 %d 超出一字节仍通过装配", dir)
		}
	}
}

package instanceconn

import (
	"errors"
	"testing"
)

func TestPoolBudgetAndPartialOpen(t *testing.T) {
	n, err := Count(0)
	if err != nil || n != 5 {
		t.Fatalf("缺省连接数 %d, %v", n, err)
	}
	for _, count := range []int{1, 2, 5, 256} {
		for _, total := range []int{256, 1024, 8 << 20} {
			sum := 0
			for i := range count {
				size := Share(total, count, i)
				if size < 1 {
					t.Fatalf("连接 %d 没有额度", i)
				}
				sum += size
			}
			if sum != total {
				t.Fatalf("%d 路总额度 %d，预期 %d", count, sum, total)
			}
		}
	}
	for _, count := range []int{-1, 257} {
		if _, err := Count(count); err == nil {
			t.Fatalf("非法连接数 %d", count)
		}
	}
	first := new(testConnection)
	fail := errors.New("创建第二条连接失败")
	_, err = OpenPool(5, func(i int) (*testConnection, error) {
		if i == 1 {
			return nil, fail
		}
		return first, nil
	})
	if !errors.Is(err, fail) || !first.closed.Load() {
		t.Fatal("部分创建失败未释放连接", err)
	}
}

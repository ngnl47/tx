package instanceconn

import (
	"errors"
	"fmt"
	"sync"
)

// Count 解析每目标连接数。每条发布连接至少分得一个消息额度。
func Count(n int) (int, error) {
	if n == 0 {
		return 5, nil
	}
	if n < 1 || n > 256 {
		return 0, fmt.Errorf("connectionsPerTarget must be between 1 and 256: %d", n)
	}
	return n, nil
}

// Share 将目标的总额度均分给各连接，余数按连接下标依次分配。
func Share(total, count, index int) int {
	n := total / count
	if index < total%count {
		n++
	}
	return n
}

// Pool 按发送方提供的稳定标识选连接，每条连接独立排水。
type Pool[C interface{ Close() error }] []C

// OpenPool 创建一组连接，任一项失败即关闭本次已创建的连接。
func OpenPool[C interface{ Close() error }](count int, open func(int) (C, error)) (Pool[C], error) {
	pool := make(Pool[C], 0, count)
	for i := range count {
		c, err := open(i)
		if err != nil {
			return nil, errors.Join(err, pool.Close())
		}
		pool = append(pool, c)
	}
	return pool, nil
}

// Select 将同一标识固定映射到同一连接。
func (p Pool[C]) Select(id uint64) C { return p[id%uint64(len(p))] }

// Close 并发排水各连接并汇总关闭错误。
func (p Pool[C]) Close() error {
	errs := make([]error, len(p))
	var wg sync.WaitGroup
	for i, c := range p {
		wg.Go(func() { errs[i] = c.Close() })
	}
	wg.Wait()
	return errors.Join(errs...)
}

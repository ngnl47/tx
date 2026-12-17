// Package workstats 保存框架后台操作的进程累计次数，底层模块不依赖采集器。
package workstats

import "sync/atomic"

var (
	ReleaseErrors     atomic.Uint64
	DeadlockRetries   atomic.Uint64
	FlushErrors       atomic.Uint64
	Collapses         atomic.Uint64
	TaskRenewalErrors atomic.Uint64
	TaskProcessErrors atomic.Uint64
)

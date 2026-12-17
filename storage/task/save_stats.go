package task

import "sync/atomic"

// SaveStats 由一个索引式 Fusion 运行时持有，发布器、消费者和各数据后端的补漏循环共享。
// 各项独立读取，不构成同一时刻的队列快照。使用后不可复制。
type SaveStats struct {
	PublishPending  atomic.Int64
	PublishDeferred atomic.Uint64
	PublishExpired  atomic.Uint64
	PublishErrors   atomic.Uint64

	Claimed          atomic.Uint64
	PollErrors       atomic.Uint64
	HandlerErrors    atomic.Uint64
	LockTimeouts     atomic.Uint64
	VersionConflicts atomic.Uint64
	LastPollSuccess  atomic.Int64
	Inflight         atomic.Int64
	MissingPayload   atomic.Uint64

	Confirmed       atomic.Uint64
	RevisionChanged atomic.Uint64
	Completed       atomic.Uint64
	Retried         atomic.Uint64
	LeaseLost       atomic.Uint64
	SettleErrors    atomic.Uint64

	// 调度器按请求的结算操作计数，后端实际结果由上面的计数保留。
	CompleteErrors atomic.Uint64
	FollowupErrors atomic.Uint64
	RetryErrors    atomic.Uint64

	PagesOK          atomic.Uint64
	PageErrors       atomic.Uint64
	SlotsCompleted   atomic.Uint64
	CandidatesRecent atomic.Uint64
	CandidatesDay    atomic.Uint64
	RepairScheduled  atomic.Uint64
	RepairRestored   atomic.Uint64
	RepairUnchanged  atomic.Uint64
	RepairErrors     atomic.Uint64
	Expired          atomic.Uint64
	LastExpired      atomic.Int64 // 最近发现整组热键消失且超期的 Unix 秒，未发现时为零。
}

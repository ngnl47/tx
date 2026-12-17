// Package writeback 提供 Procedure 提交后的根对象登记与延迟写回管理。
//
// Manager 实现 txn.CommitParticipant：修改前预留，内存提交时登记待写根，
// Flush 在同一记录锁内将创建、变更或删除交给存储 Writer。失败保留待写状态。
// 它引用唯一 GD 的 Store，不负责对象加载、业务索引或 EntityCache 的淘汰策略。
//
// 宿主通过 Runtime SPI 启动后台任务，在 Procedure 排空后调用 Shutdown，
// 然后等待所属任务退出并关闭存储依赖。Shutdown 只刷空待写集合，不关闭资源。
// 完成边界取决于 Writer；Fusion 写成功不等于 Mongo 最终回写完成。
package writeback

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	goruntime "runtime"
	"sort"
	"sync"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/internal/storagefailure"
	"github.com/ngnl47/tx/internal/workstats"
	"github.com/ngnl47/tx/lifecycle"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/modules/txn"
	"github.com/ngnl47/tx/storage"
)

var (
	ErrIdentityConflict          = errors.New("writeback manager: record identity is bound to a different Store")
	ErrInvalidTarget             = errors.New("writeback manager: invalid store target")
	ErrPendingRootCapacity       = errors.New("writeback manager: pending root capacity reached")
	ErrChangeCollapseUnsupported = errors.New("writeback manager: persistent Store does not support change collapse")
)

// WriteAdmission 在 Procedure 修改内存对象前检查外部存储是否允许产生新的待刷状态。
type WriteAdmission interface {
	// RequireWritable 按本次 Procedure 实际涉及的持久化目标检查写入闸门。
	// targets 已去除纯内存对象和重复记录，调用方不得修改切片内容。
	RequireWritable(targets []txn.StoreTarget) error
}

// Dependencies 是写回运行时启动时注入的基础能力，不属于静态配置。
type Dependencies struct {
	// Writer 接收写回管理器最终刷出的根 Store 变更，通常由 Fusion 或 Mongo 能力提供。
	Writer storage.ChangeApplier
	// WriteAdmission 在 Procedure 修改内存对象前检查目标存储是否允许产生新的待刷状态；nil 表示不设置前置闸门。
	WriteAdmission WriteAdmission
}

// Runtime 是 CModProcedure 的写回 SPI；负责预留、待写登记及刷写，不承接业务对象生命周期。
// 宿主持有它及所借用的存储依赖；应用业务仍通过 Procedure 提交，不直接管理此运行时。
type Runtime interface {
	txn.CommitParticipant
	// Start 将后台刷写工作登记到宿主 Tasks；任务取消与退出等待由宿主负责。
	Start(lifecycle.Tasks) error
	// Shutdown 在新事务准入关闭且已接纳事务结束后刷空待写集合。
	// 实现应在 ctx 期限内有限重试未确认记录；失败保留待写对象并返回具体错误。
	// 不停止后台任务或关闭存储连接，入口不重新执行整个关闭流程。
	Shutdown(context.Context) error
	// TryRelease 在 Procedure 外检查写回身份能否安全释放；不刷盘、不删存储记录。
	// true 表示该写回身份已不存在或可以释放，不代表缓存对象已经回收。
	TryRelease(context.Context, txn.StoreTarget) (bool, error)
}

// Config 描述根对象的写回调度与资源边界。
type Config struct {
	// FlushInterval 是周期写回的目标轮长，逐批写入不追赶已错过的时间。
	FlushInterval time.Duration
	// ShutdownFlushTimeout 是优雅关闭阶段最终刷空 pending 根对象的最长等待时间。
	ShutdownFlushTimeout time.Duration
	// MaxPendingRoots 限制待刷根对象数量；0 表示不限制。
	MaxPendingRoots int
	// MaxRootChanges 限制单个根 Store 累积的变更数量；0 表示不触发变更折叠。
	MaxRootChanges int
	// HeapSoftLimitBytes 是只记录告警的进程堆内存软阈值；0 表示关闭该告警。
	HeapSoftLimitBytes uint64
	// HeapSampleInterval 是堆内存采样的最小间隔；0 表示每次新增 pending 根对象时都允许采样。
	HeapSampleInterval time.Duration
	// ReadHeapBytes 覆盖默认 Go 堆内存采集函数，主要用于测试和项目级监控适配；nil 使用 runtime.MemStats。
	ReadHeapBytes func() uint64
}

// Validate 校验写回管理器完整生命周期所需的配置。
func (config Config) Validate() error {
	if config.FlushInterval <= 0 {
		return errors.New("writeback manager: flush interval must be greater than 0")
	}
	if config.ShutdownFlushTimeout <= 0 {
		return errors.New("writeback manager: shutdown flush timeout must be greater than 0")
	}
	if config.MaxPendingRoots < 0 {
		return errors.New("writeback manager: pending root limit must be greater than or equal to 0")
	}
	if config.MaxRootChanges < 0 {
		return errors.New("writeback manager: root change limit must be greater than or equal to 0")
	}
	if config.HeapSampleInterval < 0 {
		return errors.New("writeback manager: heap sample interval must be greater than or equal to 0")
	}
	return nil
}

// Manager 维护当前进程内已经接纳的根 Store，以及等待持久化的根对象集合。
// 它不复制业务数据；Store 会继续引用唯一的 GD 根对象。
type Manager struct {
	writer         storage.ChangeApplier
	writeAdmission WriteAdmission
	config         Config

	// 根对象登记、待写回与创建预留共享一把锁。
	mu               sync.Mutex
	generation       uint64
	entries          map[txn.StoreKey]rootEntry
	pending          map[txn.StoreKey]pendingEntry
	reserved         map[txn.StoreKey]int
	creationResolver CreationCache

	// 堆采样与告警状态独立于写回目录。
	heapMu              sync.Mutex
	lastHeapSampleAt    time.Time
	lastHeapBytes       uint64
	heapSoftLimitWarned bool
}

var _ Runtime = (*Manager)(nil)

type rootEntry struct {
	target    txn.StoreTarget
	retained  bool
	creating  bool
	createKey storage.RecordKey
	removal   RemovalReservation
}

type pendingEntry struct {
	target     txn.StoreTarget
	generation uint64
}

// NewManager 创建根对象身份与延迟写回管理器。
func NewManager(dependencies Dependencies, config Config) *Manager {
	if config.ReadHeapBytes == nil {
		config.ReadHeapBytes = currentHeapBytes
	}
	if isNil(dependencies.WriteAdmission) {
		dependencies.WriteAdmission = nil
	}
	return &Manager{
		writer:         dependencies.Writer,
		writeAdmission: dependencies.WriteAdmission,
		config:         config,
		entries:        make(map[txn.StoreKey]rootEntry),
		pending:        make(map[txn.StoreKey]pendingEntry),
		reserved:       make(map[txn.StoreKey]int),
	}
}

// Prepare 在对应对象修改前校验身份并预留待刷容量；同一根事务可分批调用。
func (manager *Manager) Prepare(_ context.Context, targets []txn.StoreTarget) (txn.CommitReservation, error) {
	if manager == nil {
		return nil, errors.New("writeback manager: manager is nil")
	}
	for _, target := range targets {
		if target.TransactionLocal() || target.Key.Type == "" || target.Key.Key == "" || isNil(target.Store) {
			return nil, ErrInvalidTarget
		}
	}
	persistent := persistentTargets(targets)
	if len(persistent) == 0 {
		return &reservation{manager: manager}, nil
	}
	if manager.writeAdmission != nil {
		if err := manager.writeAdmission.RequireWritable(persistent); err != nil {
			return nil, fmt.Errorf("writeback manager: write admission rejected procedure: %w", err)
		}
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if err := manager.validateTargetsLocked(persistent); err != nil {
		return nil, err
	}
	if !manager.hasCapacityLocked(persistent) {
		return nil, ErrPendingRootCapacity
	}
	if manager.hasNewPendingRootLocked(persistent) {
		manager.warnHeapSoftLimitIfExceeded()
	}
	var result reservation
	result.manager = manager
	if len(persistent) == 1 {
		result.key = persistent[0].Key
	} else {
		result.keys = make([]txn.StoreKey, 0, len(persistent))
	}
	for _, target := range persistent {
		entry, exists := manager.entries[target.Key]
		if !exists {
			manager.entries[target.Key] = rootEntry{target: target}
		} else if !entry.retained {
			entry.target = target
			manager.entries[target.Key] = entry
		}
		manager.reserved[target.Key]++
		if len(persistent) > 1 {
			result.keys = append(result.keys, target.Key)
		}
	}
	return &result, nil
}

type reservation struct {
	once sync.Once

	manager *Manager
	key     txn.StoreKey
	keys    []txn.StoreKey
}

func (reservation *reservation) Commit(targets []txn.StoreTarget) {
	if reservation == nil || reservation.manager == nil {
		return
	}
	reservation.once.Do(func() {
		reservation.manager.commit(reservation.key, reservation.keys, targets)
	})
}

func (reservation *reservation) Abort() {
	if reservation == nil || reservation.manager == nil {
		return
	}
	reservation.once.Do(func() {
		reservation.manager.abort(reservation.key, reservation.keys)
	})
}

func (manager *Manager) commit(key txn.StoreKey, keys []txn.StoreKey, targets []txn.StoreTarget) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if key.Type != "" {
		manager.releaseReservationLocked(key)
		for _, target := range targets {
			if target.Key == key && isPersistentTarget(target) {
				manager.markPendingLocked(target)
				break
			}
		}
		manager.dropProvisionalEntryLocked(key)
		return
	}
	allowed := make(map[txn.StoreKey]struct{}, len(keys))
	for _, key := range keys {
		allowed[key] = struct{}{}
		manager.releaseReservationLocked(key)
	}
	for _, target := range persistentTargets(targets) {
		if _, ok := allowed[target.Key]; !ok {
			continue
		}
		manager.markPendingLocked(target)
	}
	manager.dropProvisionalEntriesLocked(keys)
}

func (manager *Manager) abort(key txn.StoreKey, keys []txn.StoreKey) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if key.Type != "" {
		manager.releaseReservationLocked(key)
		manager.dropProvisionalEntryLocked(key)
		return
	}
	for _, key := range keys {
		manager.releaseReservationLocked(key)
	}
	manager.dropProvisionalEntriesLocked(keys)
}

func (manager *Manager) markPendingLocked(target txn.StoreTarget) {
	entry := manager.entries[target.Key]
	entry.target = target
	entry.retained = true
	manager.entries[target.Key] = entry
	manager.generation++
	manager.pending[target.Key] = pendingEntry{target: target, generation: manager.generation}
}

func (manager *Manager) releaseReservationLocked(key txn.StoreKey) {
	if manager.reserved[key] <= 1 {
		delete(manager.reserved, key)
		return
	}
	manager.reserved[key]--
}

func (manager *Manager) dropProvisionalEntriesLocked(keys []txn.StoreKey) {
	for _, key := range keys {
		manager.dropProvisionalEntryLocked(key)
	}
}

func (manager *Manager) dropProvisionalEntryLocked(key txn.StoreKey) {
	entry, exists := manager.entries[key]
	if !exists || entry.retained || manager.reserved[key] > 0 {
		return
	}
	if _, pending := manager.pending[key]; !pending {
		delete(manager.entries, key)
	}
}

// Pending 返回当前等待 Flush 的持久化根对象数量。
func (manager *Manager) Pending() int {
	if manager == nil {
		return 0
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	return len(manager.pending)
}

// TryRelease 尝试释放一个已经干净且没有事务预留的写回根对象。
// 它会取得与 Procedure 相同的实体锁，因此必须在 Procedure 外调用。
// ctx 取消可以终止实体锁等待；取消失败不会解除对象的写回身份。
func (manager *Manager) TryRelease(ctx context.Context, target txn.StoreTarget) (bool, error) {
	if manager == nil {
		return false, errors.New("writeback manager: manager is nil")
	}
	if target.Key.Type == "" || target.Key.Key == "" || isNil(target.Store) {
		return false, ErrInvalidTarget
	}
	var released bool
	err := txn.WithLocks(ctx, txn.Lockeys{target.Lock}, func(context.Context) error {
		var err error
		released, err = manager.tryReleaseLocked(target)
		return err
	})
	return released, err
}

func (manager *Manager) tryReleaseLocked(target txn.StoreTarget) (bool, error) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	entry, exists := manager.entries[target.Key]
	if !exists {
		if store, ok := target.Store.(storage.ChangeStore); ok && store.HasChanges() {
			return false, nil
		}
		return true, nil
	}
	if !sameStore(entry.target.Store, target.Store) {
		return false, ErrIdentityConflict
	}
	if manager.reserved[target.Key] > 0 {
		return false, nil
	}
	if _, pending := manager.pending[target.Key]; pending {
		return false, nil
	}
	if store, ok := target.Store.(storage.ChangeStore); ok && store.HasChanges() {
		return false, nil
	}
	delete(manager.entries, target.Key)
	return true, nil
}

// Flush 取得本次 pending 快照，逐根在记录锁内交给 Writer，汇总错误并保留失败对象。
// 并发新提交可能仍留在 pending，成功不表示集合已经刷空；最终收尾使用 Shutdown。
// 成功只达到所选 Writer 的完成边界，Fusion 路径仍需异步完成 Mongo 回写。
func (manager *Manager) Flush(ctx context.Context) error {
	if manager == nil {
		return errors.New("writeback manager: manager is nil")
	}
	entries := manager.snapshotPending()
	if manager.writer == nil {
		return storage.ErrNilChangeApplier
	}
	var errs []error
	for _, entry := range entries {
		if err := manager.flushTarget(ctx, entry); err != nil {
			errs = append(errs, fmt.Errorf("writeback: root %s: %w", entry.target.Key.String(), err))
		}
	}
	return errors.Join(errs...)
}

func (manager *Manager) flushTarget(ctx context.Context, entry pendingEntry) error {
	err := txn.WithLocks(ctx, txn.Lockeys{entry.target.Lock}, func(ctx context.Context) error {
		store, ok := entry.target.Store.(storage.ChangeStore)
		manager.mu.Lock()
		root, present := manager.entries[entry.target.Key]
		if !present || !sameStore(root.target.Store, entry.target.Store) {
			manager.mu.Unlock()
			return nil
		}
		creating := root.creating
		manager.mu.Unlock()
		if root.removal != nil {
			return manager.deleteLocked(ctx, entry.target)
		}

		if !ok || (!creating && !store.HasChanges()) {
			manager.clearPending(entry)
			return nil
		}
		var err error
		if creating {
			if !reflect.DeepEqual(root.createKey, store.RecordKey()) {
				return errors.New("writeback: pending creation record key changed")
			}
			err = manager.insertStore(ctx, store)
		} else {
			err = manager.saveStore(ctx, entry.target, store)
		}
		if err != nil {
			return err
		}
		manager.mu.Lock()
		current := manager.entries[entry.target.Key]
		current.creating = false
		manager.entries[entry.target.Key] = current
		manager.mu.Unlock()
		manager.clearPending(entry)
		return nil
	})
	if err != nil {
		workstats.FlushErrors.Add(1)
	}
	return err
}

func (manager *Manager) snapshotPending() []pendingEntry {
	manager.mu.Lock()
	entries := make([]pendingEntry, 0, len(manager.pending))
	for _, entry := range manager.pending {
		entries = append(entries, entry)
	}
	manager.mu.Unlock()
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].target.Lock.Order != entries[j].target.Lock.Order {
			return entries[i].target.Lock.Order < entries[j].target.Lock.Order
		}
		return entries[i].target.Key.Key < entries[j].target.Key.Key
	})
	return entries
}

func (manager *Manager) clearPending(entry pendingEntry) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	current, exists := manager.pending[entry.target.Key]
	if exists && current.generation == entry.generation {
		delete(manager.pending, entry.target.Key)
	}
}

// Run 按轮取得待写快照并错峰写入。单次失败留待下一轮，显式 Flush 和 Shutdown 不限速。
// ctx 取消结束循环，但不会自动最终刷空；正在执行的存储调用须实际返回后才能退出。
func (manager *Manager) Run(ctx context.Context, interval time.Duration) error {
	if manager == nil {
		return errors.New("writeback manager: manager is nil")
	}
	if interval <= 0 {
		return errors.New("writeback manager: flush interval must be greater than 0")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	var entries []pendingEntry
	var batch int
	var delay time.Duration
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		if len(entries) == 0 {
			entries = manager.snapshotPending()
			if len(entries) == 0 {
				timer.Reset(interval)
				continue
			}
			// 小集合逐根写，大集合按约 32 批分散，单批最多 32 根。
			batch = min(32, 1+(len(entries)-1)/32)
			batches := 1 + (len(entries)-1)/batch
			delay = interval / time.Duration(batches)
		}
		n := min(batch, len(entries))
		manager.flushPeriodic(ctx, entries[:n])
		clear(entries[:n])
		entries = entries[n:]
		timer.Reset(delay)
	}
}

// 周期刷写没有等待结果的调用方。共享故障由存储健康边界取证，其他失败保留根身份。
func (manager *Manager) flushPeriodic(ctx context.Context, entries []pendingEntry) {
	if manager.writer == nil {
		txlog.ErrorContext(ctx, "writeback manager flush failed", "err", storage.ErrNilChangeApplier)
		return
	}
	for _, entry := range entries {
		err := manager.flushTarget(ctx, entry)
		if err != nil && !storagefailure.Shared(err) {
			key := entry.target.Key
			txlog.ErrorContext(ctx, "writeback manager flush failed", "recordType", key.Type, "key", key.Key, "err", err)
		}
	}
}

// Start 校验配置并将后台刷盘循环登记到宿主 Tasks；成功只表示任务登记成功。
// 宿主负责取消并等待任务实际退出，本方法不取得存储连接的关闭权。
func (manager *Manager) Start(ctx lifecycle.Tasks) error {
	if manager == nil {
		return errors.New("writeback manager: manager is nil")
	}
	if ctx == nil {
		return errors.New("writeback manager: lifecycle context is nil")
	}
	if err := manager.config.Validate(); err != nil {
		return err
	}
	return ctx.Go(func(ctx context.Context) {
		if err := manager.Run(ctx, manager.config.FlushInterval); err != nil {
			txlog.ErrorContext(ctx, "writeback manager stopped", "err", err)
		}
	})
}

// Shutdown 在调用期限与 ShutdownFlushTimeout 中较早的期限内，最多执行三轮 Flush。
// 调用前须关闭新事务准入并等待已接纳事务；已成功的记录不重复写入。
// 失败保留 pending 与对象并返回具体记录和写入原因；不关闭存储，也不重跑业务事务。
// ctx 是协作信号，底层写入实际返回前本方法不会完成。
// 成功只达到 Writer 的完成边界，Fusion 的 Mongo 回写仍由延迟任务完成。
func (manager *Manager) Shutdown(ctx context.Context) error {
	if manager == nil {
		return errors.New("writeback manager: manager is nil")
	}
	if err := manager.config.Validate(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, manager.config.ShutdownFlushTimeout)
	defer cancel()
	const maxAttempts = 3
	var lastErr error
	attempt := 0
	for manager.Pending() > 0 && ctx.Err() == nil && attempt < maxAttempts {
		attempt++
		lastErr = manager.Flush(ctx)
		if manager.Pending() == 0 {
			return nil
		}
		if attempt == maxAttempts {
			break
		}
		timer := time.NewTimer(manager.config.FlushInterval)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	if manager.Pending() == 0 {
		return nil
	}
	entries := manager.snapshotPending()
	keys := make([]string, 0, len(entries))
	for _, entry := range entries {
		keys = append(keys, entry.target.Key.String())
	}
	err := fmt.Errorf("writeback manager: final flush failed after %d attempts with pending roots %v: %w", attempt, keys, errors.Join(lastErr, ctx.Err()))
	txlog.ErrorContext(ctx, "写回排水失败，未确认数据仍保留在内存", "component", "writeback", "attempts", attempt, "pending", manager.Pending(), "error", err)
	return err
}

func (manager *Manager) validateTargetsLocked(targets []txn.StoreTarget) error {
	for _, target := range targets {
		if entry, exists := manager.entries[target.Key]; exists && !sameStore(entry.target.Store, target.Store) {
			return fmt.Errorf("%w: %s", ErrIdentityConflict, target.Key.String())
		}
		if manager.config.MaxRootChanges > 0 {
			if _, ok := target.Store.(storage.CollapsibleChangeStore); !ok {
				return fmt.Errorf("%w: %s", ErrChangeCollapseUnsupported, target.Key.String())
			}
		}
	}
	return nil
}

func (manager *Manager) hasCapacityLocked(targets []txn.StoreTarget) bool {
	if manager.config.MaxPendingRoots <= 0 {
		return true
	}
	occupied := len(manager.pending)
	for key := range manager.reserved {
		if _, pending := manager.pending[key]; !pending {
			occupied++
		}
	}
	additional := 0
	for _, target := range targets {
		if _, pending := manager.pending[target.Key]; pending || manager.reserved[target.Key] > 0 {
			continue
		}
		additional++
	}
	return occupied+additional <= manager.config.MaxPendingRoots
}

func (manager *Manager) hasNewPendingRootLocked(targets []txn.StoreTarget) bool {
	for _, target := range targets {
		if _, pending := manager.pending[target.Key]; pending || manager.reserved[target.Key] > 0 {
			continue
		}
		return true
	}
	return false
}

func (manager *Manager) warnHeapSoftLimitIfExceeded() {
	if manager.config.HeapSoftLimitBytes == 0 {
		return
	}
	now := time.Now()
	manager.heapMu.Lock()
	if manager.lastHeapSampleAt.IsZero() || manager.config.HeapSampleInterval <= 0 || now.Sub(manager.lastHeapSampleAt) >= manager.config.HeapSampleInterval {
		manager.lastHeapBytes = manager.config.ReadHeapBytes()
		manager.lastHeapSampleAt = now
	}
	exceeded := manager.lastHeapBytes >= manager.config.HeapSoftLimitBytes
	shouldWarn := exceeded && !manager.heapSoftLimitWarned
	manager.heapSoftLimitWarned = exceeded
	heapBytes := manager.lastHeapBytes
	limit := manager.config.HeapSoftLimitBytes
	manager.heapMu.Unlock()
	if shouldWarn {
		txlog.Warn("writeback manager heap soft limit exceeded", "heapBytes", heapBytes, "limitBytes", limit)
	}
}

func currentHeapBytes() uint64 {
	var stats goruntime.MemStats
	goruntime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

var errChangeBudgetExceeded = errors.New("writeback manager: change budget exceeded")

type changeBudgetStore struct {
	storage.ChangeStore
	limit int
}

func (store changeBudgetStore) VisitChanges(visitor change.Visitor) error {
	if visitor == nil {
		return change.ErrNilVisitor
	}
	return store.ChangeStore.VisitChanges(&changeBudgetVisitor{visitor: visitor, remaining: store.limit})
}

type changeBudgetVisitor struct {
	visitor change.Visitor

	remaining int
}

func (visitor *changeBudgetVisitor) VisitChange(path change.Path, op change.Op) error {
	if visitor.remaining == 0 {
		return errChangeBudgetExceeded
	}
	visitor.remaining--
	return visitor.visitor.VisitChange(path, op)
}

func (manager *Manager) saveStore(ctx context.Context, target txn.StoreTarget, store storage.ChangeStore) error {
	if manager.config.MaxRootChanges <= 0 {
		return storage.Save(ctx, manager.writer, store)
	}
	err := storage.Save(ctx, manager.writer, changeBudgetStore{ChangeStore: store, limit: manager.config.MaxRootChanges})
	if !errors.Is(err, errChangeBudgetExceeded) {
		return err
	}
	collapser, ok := store.(storage.CollapsibleChangeStore)
	if !ok {
		return fmt.Errorf("%w: %s", ErrChangeCollapseUnsupported, target.Key.String())
	}
	collapser.CollapseChanges()
	workstats.Collapses.Add(1)
	return storage.Save(ctx, manager.writer, store)
}

func persistentTargets(targets []txn.StoreTarget) []txn.StoreTarget {
	if len(targets) == 0 {
		return nil
	}
	if len(targets) == 1 {
		if isPersistentTarget(targets[0]) {
			return targets
		}
		return nil
	}
	result := make([]txn.StoreTarget, 0, len(targets))
	seen := make(map[txn.StoreKey]struct{}, len(targets))
	for _, target := range targets {
		if !isPersistentTarget(target) {
			continue
		}
		if _, exists := seen[target.Key]; exists {
			continue
		}
		seen[target.Key] = struct{}{}
		result = append(result, target)
	}
	return result
}

func isPersistentTarget(target txn.StoreTarget) bool {
	store, ok := target.Store.(storage.ChangeStore)
	return ok && !isNil(store) && store.TypeSpec().Storage.Mode != "" && target.Key.Type != "" && target.Key.Key != ""
}

func sameStore(left, right change.UndoBindable) bool {
	if isNil(left) || isNil(right) {
		return left == nil && right == nil
	}
	leftValue := reflect.ValueOf(left)
	rightValue := reflect.ValueOf(right)
	if leftValue.Type() != rightValue.Type() || !leftValue.Type().Comparable() {
		return false
	}
	return leftValue.Interface() == rightValue.Interface()
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}

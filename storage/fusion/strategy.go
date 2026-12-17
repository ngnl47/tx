// Package fusion 组合 Redis 热数据、Mongo 冷数据与延迟任务，不承担应用定时业务。
//
// Strategy 提供热写、回源和条件创建；DelayTaskDispatcher 合并本地待发布记录，
// 经 DelayedSaveQueue 持久发布后，由 Scheduler 调用 StorageTaskHandler 完成回写与修订检查。
// 保存成功、延迟任务发布完成、Mongo 回写完成是三个不同边界。
// 删除使用独立的同步完成路径，失败保留删除意图供延迟任务处理，不承诺跨后端原子性。
//
// 宿主提供连接、元数据和生命周期；本包不拥有借用连接的关闭权。
package fusion

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

const (
	defaultLoadLockTTL  = 10 * time.Second
	defaultLoadLockWait = 8 * time.Second
)

// LoadOptions 控制单次 Fusion 读取的回填行为。
type LoadOptions struct {
	// SkipRedisBackfill 只返回 Mongo 回源结果，不把结果写回 Redis。
	SkipRedisBackfill bool
}

// Strategy 实现 fusion 模式的变更落地策略。
//
// Redis 适配器负责即时写入热数据；DelaySubmitter 只把根记录登记到进程内
// 分发器，实际延迟任务发布不阻塞业务保存。
type Strategy struct {
	// Indexed 启用锁内条件写和同槽索引。未接入修订的旧写入口拒绝写入。
	Indexed IndexedStores
	Hints   *DelayTaskDispatcher
	// RedisApplier 把业务变更即时写入 Redis 热文档。
	RedisApplier storage.ChangeApplier
	// RedisLoader 供无索引策略读取热文档，缺省时复用 RedisApplier。索引模式使用对应后端的 Reader。
	RedisLoader storage.DocumentLoader
	// RedisBackfiller 把 Mongo 回源文档以版本保护方式写回 Redis。
	RedisBackfiller storage.DocumentBackfiller
	// RedisLocker 保护同一记录的并发 Mongo 回源与 Redis 回填。
	RedisLocker storage.RecordLocker
	// MongoLoader 在 Redis 未命中时读取 Mongo 冷数据。
	MongoLoader storage.DocumentLoader
	// DelaySubmitter 在 Redis 写成功后登记异步 Mongo 回写任务。
	DelaySubmitter DelayTaskSubmitter
	// DirtyTTL 保护尚未确认回写 Mongo 的 Redis 热文档。
	DirtyTTL time.Duration
	// LoadLockTTL 是并发回源锁的租约时长；零值使用默认值。
	LoadLockTTL time.Duration
	// LoadLockWait 是等待其他实例完成回填的最长时间；零值使用默认值。
	LoadLockWait time.Duration
}

// Validate 校验 Fusion 运行时的完整装配。项目启动时必须调用该方法，避免缺失
// Redis/Mongo/延迟队列组件的半装配实例进入业务服务。
func (s Strategy) Validate() error {
	missing := make([]string, 0, 8)
	if s.Indexed == nil && isNilFusionDependency(s.RedisApplier) {
		missing = append(missing, "redis change applier")
	}
	if s.Indexed == nil && isNilFusionDependency(s.redisLoader()) {
		missing = append(missing, "redis document loader")
	}
	if s.Indexed == nil && isNilFusionDependency(s.redisBackfiller()) {
		missing = append(missing, "redis document backfiller")
	}
	if isNilFusionDependency(s.redisLocker()) {
		missing = append(missing, "redis record locker")
	}
	if isNilFusionDependency(s.MongoLoader) {
		missing = append(missing, "mongo document loader")
	}
	if s.Indexed != nil {
		if s.Hints == nil || s.Hints.limit == 0 {
			missing = append(missing, "indexed dispatcher")
		}
	} else if !s.hasRequiredSubmitter() {
		missing = append(missing, "delay task submitter")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s", ErrStrategyDependenciesNotConfigured, strings.Join(missing, ", "))
	}
	return nil
}

// ApplyChangesWithOptions 应用规范化变更；有变更时，成功仅表示 Redis 热写和本地延迟登记完成。
// 不等待延迟任务持久发布或 Mongo 回写；无变更时不执行 I/O。
// dirtyTTL 保护尚未回写的热文档，后续任务完成 Mongo 回写与版本保护的 TTL 收敛。
func (s Strategy) ApplyChangesWithOptions(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, source change.Source, resolver change.FieldNameResolver, values change.ValueResolver, options storage.ApplyOptions) error {
	if s.Indexed != nil {
		return errors.New("fusion: indexed updates require a revision")
	}
	if err := change.ValidateSource(source); err != nil {
		return err
	}
	if !source.HasChanges() {
		return nil
	}
	if err := storage.ValidateRecordKey(spec, key); err != nil {
		return err
	}
	dirtyTTL, err := (Config{DirtyTTL: s.DirtyTTL}).DirtyTTLFor(spec)
	if err != nil {
		return err
	}
	redisWriter, err := s.writeDependencies()
	if err != nil {
		return err
	}
	// Fusion 使用独立的安全 TTL 保护尚未确认写入 Mongo 的热数据；业务传入的
	// TTL 不得缩短这段可靠回写窗口。
	options.TTL = dirtyTTL
	if err := redisWriter.ApplyChangesWithOptions(ctx, spec, key, source, resolver, values, options); err != nil {
		return err
	}
	s.DelaySubmitter.Submit(spec, key)
	return nil
}

// LoadDocument 优先从 Redis 读取，未命中时回源 Mongo。
func (s Strategy) LoadDocument(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, fields ...string) (map[string]any, bool, error) {
	return s.LoadDocumentWithOptions(ctx, spec, key, LoadOptions{}, fields...)
}

// BackfillOnMiss 在带修订的热读未命中后，直接取锁复查并按需回填。
// 返回 true 时调用方仍须同时读取正文和修订，不能把 Mongo 快照与新修订配对。
func (s Strategy) BackfillOnMiss(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) (bool, error) {
	loader, err := s.readDependencies(spec)
	if err != nil {
		return false, err
	}
	_, found, err := s.loadCold(ctx, loader, spec, key, LoadOptions{})
	return found, err
}

func (s Strategy) LoadDocumentWithOptions(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, options LoadOptions, fields ...string) (map[string]any, bool, error) {
	if err := storage.ValidateRecordKey(spec, key); err != nil {
		return nil, false, err
	}
	if err := storage.ValidateLoadFields(spec, fields); err != nil {
		return nil, false, err
	}
	redisLoader, err := s.readDependencies(spec)
	if err != nil {
		return nil, false, err
	}
	doc, exists, err := loadFusionDocument(ctx, redisLoader, "redis document loader", spec, key, fields...)
	if err == nil && !exists {
		if options.SkipRedisBackfill && s.Indexed == nil {
			return loadFusionDocument(ctx, s.MongoLoader, "mongo document loader", spec, key, fields...)
		}
		doc, exists, err = s.loadCold(ctx, redisLoader, spec, key, options, fields...)
	}
	if errors.Is(err, storage.ErrDeletionPending) {
		return nil, false, nil
	}
	return doc, exists, err
}

// LoadDocuments 批量读取文档，Redis 缺失的行再批量回源 Mongo。
func (s Strategy) LoadDocuments(ctx context.Context, spec meta.TypeSpec, keys []storage.RecordKey, fields ...string) ([]map[string]any, []bool, error) {
	return s.LoadDocumentsWithOptions(ctx, spec, keys, LoadOptions{}, fields...)
}

func (s Strategy) LoadDocumentsWithOptions(ctx context.Context, spec meta.TypeSpec, keys []storage.RecordKey, options LoadOptions, fields ...string) ([]map[string]any, []bool, error) {
	docs, exists, err := s.loadDocuments(ctx, spec, keys, options, fields...)
	if !errors.Is(err, storage.ErrDeletionPending) {
		return docs, exists, err
	}
	docs = make([]map[string]any, len(keys))
	exists = make([]bool, len(keys))
	for i, key := range keys {
		docs[i], exists[i], err = s.LoadDocumentWithOptions(ctx, spec, key, options, fields...)
		if err != nil {
			return nil, nil, err
		}
	}
	return docs, exists, nil
}

func (s Strategy) loadDocuments(ctx context.Context, spec meta.TypeSpec, keys []storage.RecordKey, options LoadOptions, fields ...string) ([]map[string]any, []bool, error) {
	docs := make([]map[string]any, len(keys))
	exists := make([]bool, len(keys))
	if err := storage.ValidateLoadFields(spec, fields); err != nil {
		return nil, nil, err
	}
	if len(keys) == 0 {
		return docs, exists, nil
	}
	if err := storage.ValidateRecordKeys(spec, keys); err != nil {
		return nil, nil, err
	}

	redisLoader, err := s.readDependencies(spec)
	if err != nil {
		return nil, nil, err
	}
	missingIndexes := make([]int, 0, len(keys))
	missingKeys := make([]storage.RecordKey, 0, len(keys))
	if redisBatch, ok := redisLoader.(storage.BatchDocumentLoader); ok {
		redisDocs, redisExists, err := redisBatch.LoadDocuments(ctx, spec, keys, fields...)
		if err != nil {
			return nil, nil, err
		}
		if err := validateFusionDocumentResults("redis batch loader", redisDocs, redisExists, len(keys)); err != nil {
			return nil, nil, err
		}
		copy(docs, redisDocs)
		copy(exists, redisExists)
		for i, ok := range redisExists {
			if ok {
				continue
			}
			missingIndexes = append(missingIndexes, i)
			missingKeys = append(missingKeys, keys[i])
		}
	} else {
		if err := s.loadRedisDocumentsOneByOne(ctx, spec, keys, redisLoader, docs, exists, &missingIndexes, &missingKeys, fields...); err != nil {
			return nil, nil, err
		}
	}

	if len(missingKeys) == 0 {
		return docs, exists, nil
	}
	if options.SkipRedisBackfill && s.Indexed == nil {
		return s.loadMongoMissingDocuments(ctx, spec, missingIndexes, missingKeys, docs, exists, fields...)
	}
	// 每条冷记录在同一记录锁内读取 Mongo，禁止使用锁外的旧批次快照。
	for pos, idx := range missingIndexes {
		doc, found, err := s.loadCold(ctx, redisLoader, spec, missingKeys[pos], options, fields...)
		if err != nil {
			return nil, nil, err
		}
		docs[idx], exists[idx] = doc, found
	}
	return docs, exists, nil
}

func (s Strategy) readDependencies(spec meta.TypeSpec) (storage.DocumentLoader, error) {
	var redisLoader storage.DocumentLoader
	if s.Indexed != nil {
		store, err := s.Indexed.lookup(spec)
		if err != nil {
			return nil, err
		}
		redisLoader = store.Reader()
	} else {
		redisLoader = s.redisLoader()
	}
	if isNilFusionDependency(redisLoader) {
		return nil, fmt.Errorf("%w: redis document loader", ErrStrategyDependenciesNotConfigured)
	}
	if isNilFusionDependency(s.MongoLoader) {
		return nil, fmt.Errorf("%w: mongo document loader", ErrStrategyDependenciesNotConfigured)
	}
	return redisLoader, nil
}

// 无索引的写入不能交给允许丢弃提示的发布器。
func (s Strategy) hasRequiredSubmitter() bool {
	if d, ok := s.DelaySubmitter.(*DelayTaskDispatcher); ok {
		return d != nil && d.limit == 0
	}
	return !isNilFusionDependency(s.DelaySubmitter)
}

func (s Strategy) writeDependencies() (storage.ChangeApplier, error) {
	if isNilFusionDependency(s.RedisApplier) {
		return nil, ErrRedisNotConfigured
	}
	if isNilFusionDependency(s.MongoLoader) {
		return nil, fmt.Errorf("%w: mongo document loader", ErrStrategyDependenciesNotConfigured)
	}
	if !s.hasRequiredSubmitter() {
		return nil, ErrDelayTaskSubmitterNotConfigured
	}
	return s.RedisApplier, nil
}

func isNilFusionDependency(value any) bool {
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

func (s Strategy) loadMongoMissingDocuments(ctx context.Context, spec meta.TypeSpec, missingIndexes []int, missingKeys []storage.RecordKey, docs []map[string]any, exists []bool, fields ...string) ([]map[string]any, []bool, error) {
	mongoBatch, ok := s.MongoLoader.(storage.BatchDocumentLoader)
	if !ok {
		for pos, key := range missingKeys {
			doc, found, err := loadFusionDocument(ctx, s.MongoLoader, "mongo document loader", spec, key, fields...)
			if err != nil {
				return nil, nil, err
			}
			idx := missingIndexes[pos]
			docs[idx] = doc
			exists[idx] = found
		}
		return docs, exists, nil
	}
	mongoDocs, mongoExists, err := mongoBatch.LoadDocuments(ctx, spec, missingKeys, fields...)
	if err != nil {
		return nil, nil, err
	}
	if err := validateFusionDocumentResults("mongo batch loader", mongoDocs, mongoExists, len(missingKeys)); err != nil {
		return nil, nil, err
	}
	for pos, idx := range missingIndexes {
		docs[idx] = mongoDocs[pos]
		exists[idx] = mongoExists[pos]
	}
	return docs, exists, nil
}

func (s Strategy) loadCold(ctx context.Context, redisLoader storage.DocumentLoader, spec meta.TypeSpec, key storage.RecordKey, options LoadOptions, fields ...string) (document map[string]any, exists bool, err error) {
	if err := s.requireRedisBackfillDependencies(); err != nil {
		return nil, false, err
	}
	locker := s.redisLocker()
	lock, err := locker.LockRecord(ctx, spec, key, storage.LockOptions{TTL: s.loadLockTTL(), Wait: s.loadLockWait()})
	if err != nil {
		return nil, false, err
	}
	if isNilFusionDependency(lock) {
		return nil, false, fmt.Errorf("%w: redis backfill received nil record lock", ErrStrategyDependenciesNotConfigured)
	}
	defer func() { releaseRecordLock(ctx, lock, &err) }()

	document, exists, err = loadFusionDocument(ctx, redisLoader, "redis document loader", spec, key, fields...)
	if err != nil || exists {
		return document, exists, err
	}
	var indexed IndexedStore
	if s.Indexed != nil {
		indexed, err = s.Indexed.lookup(spec)
		if err != nil {
			return nil, false, err
		}
		// 未确认的热记录丢失时，不能用较旧的 Mongo 快照掩盖缺口。
		if _, _, err = indexed.LoadDirty(ctx, spec, key, lock); err != nil {
			return nil, false, err
		}
		if options.SkipRedisBackfill {
			return loadFusionDocument(ctx, s.MongoLoader, "mongo document loader", spec, key, fields...)
		}
	}
	var ttl time.Duration
	if indexed == nil {
		ttl, err = (Config{DirtyTTL: s.DirtyTTL}).BackfillTTLFor(spec)
		if err != nil {
			return nil, false, err
		}
	}
	document, exists, err = loadFusionDocument(ctx, s.MongoLoader, "mongo document loader", spec, key)
	if err != nil {
		return document, exists, err
	}
	if !exists {
		return loadFusionDocument(ctx, redisLoader, "redis document loader after mongo miss", spec, key, fields...)
	}
	var inserted bool
	if indexed != nil {
		inserted, _, err = indexed.FillLocked(ctx, spec, key, document, lock, false)
	} else {
		inserted, err = s.redisBackfiller().BackfillDocumentWithOptions(ctx, spec, key, document, storage.ApplyOptions{Upsert: true, TTL: ttl})
	}
	if err != nil {
		return nil, false, err
	}
	if inserted {
		return projectDocument(spec, document, fields), true, nil
	}
	document, exists, err = loadFusionDocument(ctx, redisLoader, "redis document loader after concurrent backfill", spec, key, fields...)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return nil, false, fmt.Errorf("fusion: redis document disappeared after concurrent backfill: %w", storage.ErrNotExists)
	}
	return document, true, nil
}

func releaseRecordLock(ctx context.Context, lock storage.RecordLock, result *error) {
	if unlockErr := lock.Unlock(context.WithoutCancel(ctx)); unlockErr != nil {
		unlockErr = fmt.Errorf("fusion: unlock record lock: %w", unlockErr)
		if *result == nil {
			*result = unlockErr
			return
		}
		*result = errors.Join(*result, unlockErr)
	}
}

func (s Strategy) loadRedisDocumentsOneByOne(ctx context.Context, spec meta.TypeSpec, keys []storage.RecordKey, loader storage.DocumentLoader, docs []map[string]any, exists []bool, missingIndexes *[]int, missingKeys *[]storage.RecordKey, fields ...string) error {
	for i, key := range keys {
		if isNilFusionDependency(loader) {
			*missingIndexes = append(*missingIndexes, i)
			*missingKeys = append(*missingKeys, key)
			continue
		}
		doc, found, err := loadFusionDocument(ctx, loader, "redis document loader", spec, key, fields...)
		if err != nil {
			return err
		}
		if found {
			docs[i] = doc
			exists[i] = true
			continue
		}
		*missingIndexes = append(*missingIndexes, i)
		*missingKeys = append(*missingKeys, key)
	}
	return nil
}

func (s Strategy) redisLoader() storage.DocumentLoader {
	if !isNilFusionDependency(s.RedisLoader) {
		return s.RedisLoader
	}
	loader, _ := s.RedisApplier.(storage.DocumentLoader)
	if isNilFusionDependency(loader) {
		return nil
	}
	return loader
}

func loadFusionDocument(ctx context.Context, loader storage.DocumentLoader, source string, spec meta.TypeSpec, key storage.RecordKey, fields ...string) (map[string]any, bool, error) {
	document, exists, err := loader.LoadDocument(ctx, spec, key, fields...)
	if err != nil {
		return nil, false, err
	}
	if err := storage.ValidateDocumentResult(document, exists); err != nil {
		return nil, false, fmt.Errorf("fusion: %s: %w", source, err)
	}
	return document, exists, nil
}

func validateFusionDocumentResults(source string, documents []map[string]any, exists []bool, expected int) error {
	if len(documents) != expected || len(exists) != expected {
		return fmt.Errorf("fusion: %s returned docs=%d exists=%d for %d keys", source, len(documents), len(exists), expected)
	}
	if err := storage.ValidateDocumentResults(documents, exists); err != nil {
		return fmt.Errorf("fusion: %s: %w", source, err)
	}
	return nil
}

func (s Strategy) redisBackfiller() storage.DocumentBackfiller {
	if !isNilFusionDependency(s.RedisBackfiller) {
		return s.RedisBackfiller
	}
	backfiller, _ := s.RedisApplier.(storage.DocumentBackfiller)
	if isNilFusionDependency(backfiller) {
		return nil
	}
	return backfiller
}

func (s Strategy) requireRedisBackfillDependencies() error {
	if s.Indexed == nil && isNilFusionDependency(s.redisBackfiller()) {
		return fmt.Errorf("%w: redis document backfiller", ErrStrategyDependenciesNotConfigured)
	}
	if isNilFusionDependency(s.redisLocker()) {
		return fmt.Errorf("%w: redis record locker", ErrStrategyDependenciesNotConfigured)
	}
	return nil
}

func (s Strategy) redisLocker() storage.RecordLocker {
	if !isNilFusionDependency(s.RedisLocker) {
		return s.RedisLocker
	}
	locker, _ := s.RedisApplier.(storage.RecordLocker)
	if isNilFusionDependency(locker) {
		return nil
	}
	return locker
}

func (s Strategy) loadLockTTL() time.Duration {
	if s.LoadLockTTL > 0 {
		return s.LoadLockTTL
	}
	return defaultLoadLockTTL
}

func (s Strategy) loadLockWait() time.Duration {
	if s.LoadLockWait > 0 {
		return s.LoadLockWait
	}
	return defaultLoadLockWait
}

func projectDocument(spec meta.TypeSpec, doc map[string]any, fields []string) map[string]any {
	if len(fields) == 0 || doc == nil {
		return doc
	}
	out := make(map[string]any, len(fields))
	for _, field := range fields {
		name := spec.JSONName(field)
		if value, ok := doc[name]; ok {
			out[name] = value
		}
	}
	return out
}

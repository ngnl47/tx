package runtime

import (
	"context"
	"errors"
	"fmt"

	"github.com/ngnl47/tx/internal/storagefailure"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/txn"
	txstorage "github.com/ngnl47/tx/storage"
	txfusion "github.com/ngnl47/tx/storage/fusion"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txredis "github.com/ngnl47/tx/storage/redis"
	"github.com/ngnl47/tx/storage/task"
)

// WriteAdmission 是有状态缓存路径使用的写入准入适配器。
// 它按事务目标声明的存储模式检查健康状态，不向普通业务存储 API 暴露闸门细节。
type WriteAdmission struct {
	storage *Runtime
}

// NewWriteAdmission 创建按事务目标存储模式检查健康状态的写入闸门。
func NewWriteAdmission(storage *Runtime) WriteAdmission {
	return WriteAdmission{storage: storage}
}

// RequireWritable 检查本次事务涉及的全部持久化模式。
// 混合 Redis/Mongo 目标与 Fusion 目标都要求两个后端同时可写。
func (admission WriteAdmission) RequireWritable(targets []txn.StoreTarget) error {
	if admission.storage == nil {
		return ErrNotConfigured
	}
	var redisRequired bool
	var mongoRequired bool
	for _, target := range targets {
		store, ok := target.Store.(txstorage.ChangeStore)
		if !ok || isNil(store) {
			return fmt.Errorf("storage runtime: write admission target %s is not a persistent Store", target.Key.String())
		}
		switch mode := store.TypeSpec().Storage.Mode; mode {
		case meta.StorageModeRedis:
			redisRequired = true
		case meta.StorageModeMongo:
			mongoRequired = true
		case meta.StorageModeFusion:
			redisRequired = true
			mongoRequired = true
		default:
			return fmt.Errorf("storage runtime: write admission target %s has unsupported storage mode %q", target.Key.String(), mode)
		}
	}
	switch {
	case redisRequired && mongoRequired:
		var redisErr error
		var mongoErr error
		if admission.storage.redis == nil {
			redisErr = unavailableBackendError(txstorage.BackendRedis, ErrNotConfigured)
		}
		if admission.storage.mongo == nil {
			mongoErr = unavailableBackendError(txstorage.BackendMongo, ErrNotConfigured)
		}
		if err := errors.Join(redisErr, mongoErr); err != nil {
			return err
		}
		return admission.storage.requireStorageMode(meta.StorageModeFusion)
	case redisRequired:
		if admission.storage.redis == nil {
			return unavailableBackendError(txstorage.BackendRedis, ErrNotConfigured)
		}
		return admission.storage.requireStorageMode(meta.StorageModeRedis)
	case mongoRequired:
		if admission.storage.mongo == nil {
			return unavailableBackendError(txstorage.BackendMongo, ErrNotConfigured)
		}
		return admission.storage.requireStorageMode(meta.StorageModeMongo)
	default:
		return nil
	}
}

type healthAwareDelayHandler struct {
	storage *Runtime
	next    txfusion.DelayTaskHandler
}

func (handler healthAwareDelayHandler) HasDirtyIndex() bool {
	return handler.storage != nil && handler.storage.fusion.Indexed != nil
}

func (handler healthAwareDelayHandler) HandleDelayTask(ctx context.Context, item task.DelayTask) error {
	if handler.next == nil {
		return ErrWorkerNotConfigured
	}
	err := handler.next.HandleDelayTask(ctx, item)
	handler.storage.observeStorageError(err)
	return err
}

// ReportTaskFailure 只认领已有闸门取证或能按次计数的故障。独立宿主不能假设已有指标。
func (handler healthAwareDelayHandler) ReportTaskFailure(err error) bool {
	if _, ok := handler.storage.unavailableBackend(err); ok {
		return storagefailure.Shared(err)
	}
	stats := handler.storage.FusionStats()
	if stats == nil {
		return false
	}
	switch {
	case errors.Is(err, txredis.ErrRecordLockTimeout):
		stats.LockTimeouts.Add(1)
	case errors.Is(err, txmongo.ErrVersionConflict):
		stats.VersionConflicts.Add(1)
	default:
		return false
	}
	return true
}

// ObserveSaveError 仅将共享 Save 的续排结算故障计入业务存储健康状态。
func (handler healthAwareDelayHandler) ObserveSaveError(err error) {
	if handler.storage != nil && handler.storage.indexed != nil && handler.storage.indexed.dedicated != nil {
		return
	}
	handler.storage.observeStorageError(err)
}

type guardedReader struct {
	storage *Runtime
	mode    meta.StorageMode
	next    txstorage.DocumentLoader
}

// FindDocument 在 Mongo 健康准入后执行指定存储目标上的等值查询。
func (s *Runtime) FindDocument(ctx context.Context, spec meta.TypeSpec, shardKey any, filter txmongo.Filter, fields ...string) (map[string]any, bool, error) {
	if err := s.requireStorageMode(meta.StorageModeMongo); err != nil {
		return nil, false, err
	}
	document, exists, err := s.mongo.FindDocument(ctx, spec, shardKey, filter, fields...)
	s.observeStorageError(err)
	return document, exists, err
}

func (reader guardedReader) LoadDocument(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, fields ...string) (map[string]any, bool, error) {
	if err := reader.storage.requireStorageMode(reader.mode); err != nil {
		return nil, false, err
	}
	document, exists, err := reader.next.LoadDocument(ctx, spec, key, fields...)
	reader.storage.observeStorageError(err)
	return document, exists, err
}

type guardedBatchReader struct {
	guardedReader
	batch txstorage.BatchDocumentLoader
}

type guardedMongoBackfiller struct {
	storage *Runtime
	next    txstorage.DocumentBackfiller
}

func (backfiller guardedMongoBackfiller) BackfillDocumentWithOptions(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, doc map[string]any, options txstorage.ApplyOptions) (bool, error) {
	if err := backfiller.storage.requireStorageMode(meta.StorageModeMongo); err != nil {
		return false, err
	}
	inserted, err := backfiller.next.BackfillDocumentWithOptions(ctx, spec, key, doc, options)
	backfiller.storage.observeStorageError(err)
	return inserted, err
}

type guardedMongoCounters struct {
	storage *Runtime
	next    txmongo.CounterStore
}

func (counters guardedMongoCounters) Reserve(ctx context.Context, routeType string, shardKey any, collection, key string, size int64) (int64, error) {
	if err := counters.storage.requireStorageMode(meta.StorageModeMongo); err != nil {
		return 0, err
	}
	value, err := counters.next.Reserve(ctx, routeType, shardKey, collection, key, size)
	counters.storage.observeStorageError(err)
	return value, err
}

func (reader guardedBatchReader) LoadDocuments(ctx context.Context, spec meta.TypeSpec, keys []txstorage.RecordKey, fields ...string) ([]map[string]any, []bool, error) {
	if err := reader.storage.requireStorageMode(reader.mode); err != nil {
		return nil, nil, err
	}
	documents, exists, err := reader.batch.LoadDocuments(ctx, spec, keys, fields...)
	reader.storage.observeStorageError(err)
	return documents, exists, err
}

func (s *Runtime) guardReader(mode meta.StorageMode, next txstorage.DocumentLoader) txstorage.DocumentLoader {
	if s == nil || next == nil {
		return nil
	}
	reader := guardedReader{storage: s, mode: mode, next: next}
	if batch, ok := next.(txstorage.BatchDocumentLoader); ok {
		return guardedBatchReader{guardedReader: reader, batch: batch}
	}
	return reader
}

// AdmissionBlocked 读取已装配后端的准入状态，不执行探测，也不代表外部服务的存活状态。
func (s *Runtime) AdmissionBlocked(backend txstorage.Backend) bool {
	s.healthMu.RLock()
	defer s.healthMu.RUnlock()
	return backend == txstorage.BackendRedis && s.redisHealthErr != nil ||
		backend == txstorage.BackendMongo && s.mongoHealthErr != nil
}

func (s *Runtime) requireStorageMode(mode meta.StorageMode) error {
	if s == nil {
		return ErrNotConfigured
	}
	s.healthMu.RLock()
	redisErr := s.redisHealthErr
	mongoErr := s.mongoHealthErr
	s.healthMu.RUnlock()

	switch mode {
	case meta.StorageModeRedis:
		return unavailableBackendError(txstorage.BackendRedis, redisErr)
	case meta.StorageModeMongo:
		return unavailableBackendError(txstorage.BackendMongo, mongoErr)
	case meta.StorageModeFusion:
		return errors.Join(
			unavailableBackendError(txstorage.BackendRedis, redisErr),
			unavailableBackendError(txstorage.BackendMongo, mongoErr),
		)
	default:
		return fmt.Errorf("storage runtime: unsupported storage mode %q", mode)
	}
}

func unavailableBackendError(backend txstorage.Backend, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %s: %v", ErrStorageUnavailable, backend, err)
}

func (s *Runtime) unavailableBackend(err error) (txstorage.Backend, bool) {
	if s == nil || err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return txstorage.BackendUnknown, false
	}
	return txstorage.BackendFromError(err)
}

func (s *Runtime) observeStorageError(err error) {
	// 业务请求可能同时失败，只在首次阻断时取证。定期探测另行记录当前原因。
	if backend, ok := s.unavailableBackend(err); ok && s.markBackendUnavailable(backend, err) {
		txlog.Warn("storage backend became unavailable", "backend", backend.String(), "err", err)
	}
}

// markBackendUnavailable 返回本次失败是否刚刚关闭准入。
func (s *Runtime) markBackendUnavailable(backend txstorage.Backend, err error) bool {
	if s == nil || err == nil {
		return false
	}
	s.healthMu.Lock()
	var previous error
	switch backend {
	case txstorage.BackendRedis:
		previous = s.redisHealthErr
		s.redisHealthErr = err
		s.redisHealthGen++
	case txstorage.BackendMongo:
		previous = s.mongoHealthErr
		s.mongoHealthErr = err
		s.mongoHealthGen++
	default:
		s.healthMu.Unlock()
		return false
	}
	s.healthMu.Unlock()
	return previous == nil
}

func (s *Runtime) backendHealthGeneration(backend txstorage.Backend) uint64 {
	if s == nil {
		return 0
	}
	s.healthMu.RLock()
	defer s.healthMu.RUnlock()
	switch backend {
	case txstorage.BackendRedis:
		return s.redisHealthGen
	case txstorage.BackendMongo:
		return s.mongoHealthGen
	default:
		return 0
	}
}

func (s *Runtime) recoverBackendHealth(backend txstorage.Backend, observedGeneration uint64) {
	if s == nil {
		return
	}
	s.healthMu.Lock()
	var previous error
	switch backend {
	case txstorage.BackendRedis:
		if s.redisHealthGen != observedGeneration {
			s.healthMu.Unlock()
			return
		}
		previous = s.redisHealthErr
		s.redisHealthErr = nil
	case txstorage.BackendMongo:
		if s.mongoHealthGen != observedGeneration {
			s.healthMu.Unlock()
			return
		}
		previous = s.mongoHealthErr
		s.mongoHealthErr = nil
	default:
		s.healthMu.Unlock()
		return
	}
	s.healthMu.Unlock()
	if previous != nil {
		txlog.Info("storage backend recovered", "backend", backend.String())
	}
}

// ReadDocumentVersion 通过 Mongo 健康闸门读取条件更新基线。
func (s *Runtime) ReadDocumentVersion(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey) (txstorage.DocumentVersion, error) {
	if err := s.requireStorageMode(meta.StorageModeMongo); err != nil {
		return txstorage.DocumentVersion{}, err
	}
	version, err := s.mongo.ReadDocumentVersion(ctx, spec, key)
	s.observeStorageError(err)
	return version, err
}

// ReplaceDocumentAtVersion 使用既有 Mongo 条件写，不在冲突后自动覆盖。
func (s *Runtime) ReplaceDocumentAtVersion(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, doc map[string]any, version txstorage.DocumentVersion) error {
	if err := s.requireStorageMode(meta.StorageModeMongo); err != nil {
		return err
	}
	err := s.mongo.ReplaceDocumentAtVersion(ctx, spec, key, doc, version)
	s.observeStorageError(err)
	return err
}

package redis

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/internal/redisslot"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	"github.com/ngnl47/tx/storage/task"
)

var (
	ErrRevisionConflict = errors.New("redis: revision conflict")
	ErrRecordExists     = errors.New("redis: record exists")
	// ErrRecordLockTimeout 表示等待记录锁期间持续遇到已持有的锁。
	ErrRecordLockTimeout = errors.New("redis: lock timeout")
	ErrRecordLockLost    = errors.New("redis: record lock lost")
	ErrOrphanedRecord    = errors.New("redis: incomplete Fusion record")
)

// ScriptRunner 执行已准备的脚本。仅允许明确未执行的 NOSCRIPT 回退，不重放未知结果。
type ScriptRunner func(context.Context, []string, ...any) (string, error)

// FusionStore 只负责一个具名数据后端的热记录和同槽索引。Mongo 检查和 Save 发布由上层负责。
type FusionStore struct {
	name, namespace                  string
	config                           fusion.Config
	reader                           Adapter
	read, run, confirm, remove, page ScriptRunner
}

// Fusion 在装配时绑定路由和脚本。未支持单次发送的驱动不能承担条件提交。
func (s *Stores) Fusion(name, namespace string, config fusion.Config) (*FusionStore, error) {
	if s == nil || s.adapters[name] == nil || namespace == "" || strings.ContainsAny(namespace, "{}") {
		return nil, fmt.Errorf("redis: invalid Fusion store %q or namespace %q", name, namespace)
	}
	adapter := s.adapters[name]
	client, ok := adapter.client.(interface {
		PrepareScript(string) (ScriptRunner, error)
	})
	if !ok {
		return nil, errors.New("redis: single-attempt script driver required")
	}
	run, err := client.PrepareScript(commitFusionScript)
	if err != nil {
		return nil, err
	}
	read, err := client.PrepareScript(findDocumentScript)
	if err != nil {
		return nil, err
	}
	confirm, err := client.PrepareScript(confirmFusionScript)
	if err != nil {
		return nil, err
	}
	remove, err := client.PrepareScript(deleteFusionScript)
	if err != nil {
		return nil, err
	}
	page, err := client.PrepareScript(dirtyPageScript)
	if err != nil {
		return nil, err
	}
	redisslot.Tag(0) // 装配时建表，避免首次写入承担全槽计算。
	return &FusionStore{
		name: name, namespace: namespace, config: config,
		reader: Adapter{client: adapter.client, fixedSubKeys: true},
		read:   read, run: run, confirm: confirm, remove: remove, page: page,
	}, nil
}

// Reader 供快照和投影读取固定子键，不改变同一后端上普通 Redis 文档的稀疏语义。
func (f *FusionStore) Reader() storage.DocumentLoader {
	return &f.reader
}

func (f *FusionStore) validate(spec meta.TypeSpec, key storage.RecordKey) error {
	if spec.Storage.Mode != meta.StorageModeFusion || redisStoreName(spec) != f.name || spec.Type.Ref.FullName == "" || spec.Mongo == nil {
		return fmt.Errorf("redis: %s is not a Fusion root on %s", spec.Type.Ref.FullName, f.name)
	}
	return storage.ValidateRecordKey(spec, key)
}

// Load 一次读取完整热文档和对应修订。未命中返回 nil 和空修订，禁止事后补读版本。
func (f *FusionStore) Load(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) (map[string]any, string, error) {
	if err := f.validate(spec, key); err != nil {
		return nil, "", err
	}
	return f.load(ctx, redisRecordKeys(spec, redisKeyPrefix(spec, key)), "revision")
}

// LoadDirty 同次核对锁和索引并读取快照。迟到任务只能按当前记录状态执行。
func (f *FusionStore) LoadDirty(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock storage.RecordLock) (map[string]any, string, error) {
	keys, token, member, err := f.lockedRecord(spec, key, lock)
	if err != nil {
		return nil, "", err
	}
	return f.load(ctx, keys, "revision", member, token)
}

func (f *FusionStore) load(ctx context.Context, keys []string, args ...any) (map[string]any, string, error) {
	body, err := f.read(ctx, keys, args...)
	if err != nil || body == "" {
		return nil, "", err
	}
	if body == "@tx:deleted" {
		return nil, "", storage.ErrDeletionPending
	}
	if body == "lock" {
		return nil, "", ErrRecordLockLost
	}
	if body == "orphan" {
		return nil, "", ErrOrphanedRecord
	}
	if score, missing := strings.CutPrefix(body, "missing:"); missing {
		ms, err := strconv.ParseInt(score, 10, 64)
		if err != nil {
			return nil, "", err
		}
		due := time.UnixMilli(ms)
		if time.Since(due) >= f.config.EffectiveDirtyTTL() {
			return nil, "", errors.Join(ErrOrphanedRecord, &fusion.ExpiredDirtyError{RedisKey: keys[0], DueAt: due})
		}
		return nil, "", ErrOrphanedRecord
	}
	revision, data, ok := strings.Cut(body, "\n")
	if !ok || !isRecordRevision(revision) {
		return nil, "", ErrRevisionConflict
	}
	doc, err := decodeDocument(data)
	if err != nil {
		return nil, "", err
	}
	return doc, revision, nil
}

// Commit 支持单根保存和多根更新。调用方保持对象独占至返回。
// 同域、同后端且全部键在同槽才发送一个脚本。仅确认后清除标脏，返回首次变脏的任务。
// storage.ErrCommitUnknown 要求核对存储结果，禁止自动重试。条件创建和干净回填使用独立入口。
func (f *FusionStore) Commit(ctx context.Context, updates ...storage.FusionUpdate) ([]task.DelayTask, error) {
	batch := fusionBatch{now: time.Now()}
	var domain string
	var identity any
	for _, update := range updates {
		store := update.Store
		if err := change.ValidateSource(store); err != nil {
			return nil, err
		}
		if !store.HasChanges() {
			continue
		}
		spec, key := store.TypeSpec(), store.RecordKey()
		if err := f.validate(spec, key); err != nil {
			return nil, err
		}
		ttl, err := f.config.DirtyTTLFor(spec)
		if err != nil {
			return nil, err
		}
		rev, err := strconv.ParseInt(update.Revision, 10, 64)
		if err != nil || !isRecordRevision(update.Revision) || rev == math.MaxInt64 {
			return nil, ErrRevisionConflict
		}
		patches, err := buildDocumentPatches(spec, store, store.FieldNameResolver(), store)
		if err != nil {
			return nil, err
		}
		if len(patches) == 0 {
			return nil, storage.ErrNoEffectiveChanges
		}
		if err := batch.add(f.namespace, spec, key, patches, ttl, update.Revision, true); err != nil {
			return nil, err
		}
		// add 已验证 ID 和分片键都是可比较的任务标量。
		route, _ := storage.RedisRouteValue(spec, key)
		if domain == "" {
			domain, identity = update.Domain, route
		}
		if domain == "" || update.Domain != domain || identity != route {
			return nil, errors.New("redis: different or missing consistency domains")
		}
	}
	if len(batch.tasks) == 0 {
		return nil, nil
	}
	hints, err := batch.execute(ctx, f.run)
	if err != nil {
		return nil, err
	}
	for _, update := range updates {
		if update.Store.HasChanges() {
			update.Store.ClearChanges()
		}
	}
	return hints, nil
}

// Create 在持有记录锁并已核对 Mongo 不存在后条件创建，成功时返回首次延迟任务。
func (f *FusionStore) Create(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, doc map[string]any, lock storage.RecordLock) (task.DelayTask, error) {
	hints, err := f.insert(ctx, spec, key, doc, lock, true)
	if err != nil {
		return task.DelayTask{}, err
	}
	if len(hints) != 1 {
		return task.DelayTask{}, storage.ErrCommitUnknown
	}
	return hints[0], nil
}

// Backfill 在记录锁内回填 Mongo 基线，不产生 Dirty 成员。已有根返回 ErrRecordExists。
func (f *FusionStore) Backfill(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, doc map[string]any, lock storage.RecordLock) error {
	_, err := f.insert(ctx, spec, key, doc, lock, false)
	return err
}

func (f *FusionStore) insert(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, doc map[string]any, lock storage.RecordLock, dirty bool) ([]task.DelayTask, error) {
	if doc == nil {
		return nil, storage.ErrNilDocument
	}
	if err := f.validate(spec, key); err != nil {
		return nil, err
	}
	held, ok := lock.(*recordLock)
	if !ok || held == nil || held.key != redisKeyPrefix(spec, key)+"@lock" {
		return nil, ErrRecordLockLost
	}
	var ttl time.Duration
	var err error
	if dirty {
		ttl, err = f.config.DirtyTTLFor(spec)
	} else {
		ttl, err = f.config.BackfillTTLFor(spec)
	}
	if err != nil {
		return nil, err
	}
	batch := fusionBatch{now: time.Now()}
	if err := batch.add(f.namespace, spec, key, buildReplaceDocumentPatches(spec, doc), ttl, "", dirty); err != nil {
		return nil, err
	}
	// 每次热记录新建使用独立起点，避免过期回源从 1 重新计数。后续 INCR 留足有符号整数空间。
	var seed [8]byte
	rand.Read(seed[:])
	batch.keys = append(batch.keys, held.key)
	batch.args[1] = held.token
	batch.args[2] = strconv.FormatUint(binary.BigEndian.Uint64(seed[:])&((1<<62)-1)+1, 10)
	return batch.execute(ctx, f.run)
}

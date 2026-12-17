package storage

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/meta"
)

// ApplyOptions 描述变更落地时可选的通用写入语义。
type ApplyOptions struct {
	// Upsert 由 Create/Save 等框架入口收敛，业务调用方不应自行推断。
	Upsert bool
	// TTL 控制支持过期语义的后端：正数表示续期，零值保留默认策略，负数表示持久化。
	// 正数 TTL 必须至少为 1ms 且使用整毫秒。
	TTL time.Duration
}

// ChangeApplier 定义支持规范化变更流直连落地的适配器。
// TypeSpec 参数是只读元数据；适配器不得修改其中的 map、slice 或指针成员。
// nil Source 必须返回 change.ErrNilSource；只有有效 Source 明确报告无变更时
// 才能作为不执行 I/O 的成功 no-op。
// 适配器必须在第一次外部 I/O 前完整消费 Source 并处理遍历错误，不能把
// visitor 中途返回的错误变成部分写入。
type ChangeApplier interface {
	ApplyChangesWithOptions(context.Context, meta.TypeSpec, RecordKey, change.Source, change.FieldNameResolver, change.ValueResolver, ApplyOptions) error
}

// ChangeStore 描述一个可由 storage 通用写入入口落地的变更 Store。
type ChangeStore interface {
	change.Source
	change.ValueResolver
	TypeSpec() meta.TypeSpec
	RecordKey() RecordKey
	FieldNameResolver() change.FieldNameResolver
	DefaultApplyOptions() ApplyOptions
	AllTouch()
	ClearChanges()
}

// FusionUpdate 将本轮 Store 和加载时的修订成对交给存储。Domain 由应用声明。
type FusionUpdate struct {
	Domain   string
	Store    ChangeStore
	Revision string
}

// CollapsibleChangeStore 描述能把细粒度变更收敛为顶层字段替换的持久化 Store。
// writeback.Manager 启用 MaxRootChanges 时要求持久化 Store 实现该契约。
type CollapsibleChangeStore interface {
	ChangeStore
	CollapseChanges()
}

// StoreProvider 描述能暴露生成 Store 的数据对象。
type StoreProvider[S ChangeStore] interface {
	Store() S
}

// Create 将全部字段标记为变更并强制 Upsert=true，成功后清理 Store 变更。
// 已有记录可能被更新，不提供“存在则拒绝”的保证；条件创建使用 DocumentBackfiller。
// 不建立 Procedure 或记录锁，调用方须保证对象访问权；完成边界遵循 ChangeApplier。
func Create(ctx context.Context, applier ChangeApplier, store ChangeStore) error {
	return CreateWithOptions(ctx, applier, store, ApplyOptions{})
}

// CreateWithOptions 沿用 Create 的全字段 Upsert 语义，允许覆盖 TTL 等选项。
// 写入失败不清除已标记变更，但错误不证明后端未写入。
func CreateWithOptions(ctx context.Context, applier ChangeApplier, store ChangeStore, options ApplyOptions) error {
	if isNilChangeApplier(applier) {
		return ErrNilChangeApplier
	}
	if isNilChangeStore(store) {
		return ErrNilChangeStore
	}
	key := store.RecordKey()
	if err := ValidateRecordKey(store.TypeSpec(), key); err != nil {
		return err
	}
	store.AllTouch()
	options = mergeApplyOptions(store.DefaultApplyOptions(), options)
	options.Upsert = true
	if err := applier.ApplyChangesWithOptions(ctx, store.TypeSpec(), key, store, store.FieldNameResolver(), store, options); err != nil {
		return err
	}
	store.ClearChanges()
	return nil
}

// Save 强制 Upsert=false，保存当前规范化变更并在成功后清除变更标记；无变更时不执行 I/O。
// 不建立 Procedure 或记录锁，调用方须保证对象访问权；完成边界遵循 ChangeApplier。
func Save(ctx context.Context, applier ChangeApplier, store ChangeStore) error {
	return SaveWithOptions(ctx, applier, store, ApplyOptions{})
}

// SaveWithOptions 沿用 Save 的更新语义，允许覆盖 TTL 等选项。
// 写入失败不清除变更；这不代表后端没有发生写入，也不构成可无条件重试的保证。
func SaveWithOptions(ctx context.Context, applier ChangeApplier, store ChangeStore, options ApplyOptions) error {
	if isNilChangeApplier(applier) {
		return ErrNilChangeApplier
	}
	if isNilChangeStore(store) {
		return ErrNilChangeStore
	}
	if !store.HasChanges() {
		return nil
	}
	key := store.RecordKey()
	if err := ValidateRecordKey(store.TypeSpec(), key); err != nil {
		return err
	}
	options = mergeApplyOptions(store.DefaultApplyOptions(), options)
	options.Upsert = false
	if err := applier.ApplyChangesWithOptions(ctx, store.TypeSpec(), key, store, store.FieldNameResolver(), store, options); err != nil {
		return err
	}
	store.ClearChanges()
	return nil
}

func mergeApplyOptions(defaults ApplyOptions, explicit ApplyOptions) ApplyOptions {
	out := explicit
	if out.TTL == 0 {
		out.TTL = defaults.TTL
	}
	return out
}

func isNilChangeStore(store ChangeStore) bool {
	if store == nil {
		return true
	}
	value := reflect.ValueOf(store)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func isNilChangeApplier(applier ChangeApplier) bool {
	if applier == nil {
		return true
	}
	value := reflect.ValueOf(applier)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// DocumentLoader 定义按记录键读取单条文档的适配器。
//
// TypeSpec 参数是只读元数据；适配器不得修改其中的 map、slice 或指针成员。
// fields 为空表示读取完整文档；非空时只能使用 TypeSpec 中的 Go 字段名。
// 返回值必须满足：exists=true 时 document 非 nil；exists=false 时 document 为 nil。
type DocumentLoader interface {
	LoadDocument(context.Context, meta.TypeSpec, RecordKey, ...string) (map[string]any, bool, error)
}

// BatchDocumentLoader 定义按记录键批量读取文档的适配器。
// fields 为空表示读取完整文档；非空时只能使用 TypeSpec 中的 Go 字段名。
// 每个 documents[i] 与 exists[i] 都遵循 DocumentLoader 的结果约束。
type BatchDocumentLoader interface {
	LoadDocuments(context.Context, meta.TypeSpec, []RecordKey, ...string) ([]map[string]any, []bool, error)
}

// ValidateLoadFields 校验部分加载使用的 Go 字段名。
// 空列表表示完整加载；重复的合法字段允许保留，由具体读取器决定是否去重。
func ValidateLoadFields(spec meta.TypeSpec, fields []string) error {
	for index, field := range fields {
		if _, ok := spec.FieldByName(field); ok {
			continue
		}
		typeName := spec.Type.Ref.FullName
		if typeName == "" {
			typeName = spec.Type.Ref.Name
		}
		return fmt.Errorf("%w %q for type %q at index %d", ErrUnknownField, field, typeName, index)
	}
	return nil
}

// ValidateDocumentResult 校验 DocumentLoader 的单条结果是否满足接口约束。
func ValidateDocumentResult(document map[string]any, exists bool) error {
	if exists && document == nil {
		return fmt.Errorf("storage: document loader returned existing document without data")
	}
	if !exists && document != nil {
		return fmt.Errorf("storage: document loader returned missing document with data")
	}
	return nil
}

// ValidateDocumentResults 校验 BatchDocumentLoader 的批量结果是否满足接口约束。
func ValidateDocumentResults(documents []map[string]any, exists []bool) error {
	if len(documents) != len(exists) {
		return fmt.Errorf("storage: document loader returned documents=%d exists=%d", len(documents), len(exists))
	}
	for i, found := range exists {
		if err := ValidateDocumentResult(documents[i], found); err != nil {
			return fmt.Errorf("storage: document loader result at index %d: %w", i, err)
		}
	}
	return nil
}

// DocumentReplacerWithOptions 定义按记录键整文档替换且支持写入选项的适配器。
// document 必须非 nil；空 map 表示合法的空 JSON 对象。
type DocumentReplacerWithOptions interface {
	ReplaceDocumentWithOptions(context.Context, meta.TypeSpec, RecordKey, map[string]any, ApplyOptions) error
}

// DocumentBackfiller 定义仅在目标记录尚不存在时回填整文档的适配器。
// inserted=true 表示本次写入成功；false 表示目标已被并发写入，调用方必须读取当前值，不能覆盖。
type DocumentBackfiller interface {
	BackfillDocumentWithOptions(context.Context, meta.TypeSpec, RecordKey, map[string]any, ApplyOptions) (inserted bool, err error)
}

// DocumentReplacer 定义按记录键整文档替换的适配器。
// document 必须非 nil；空 map 表示合法的空 JSON 对象。
type DocumentReplacer interface {
	ReplaceDocument(context.Context, meta.TypeSpec, RecordKey, map[string]any) error
}

// LockOptions 描述记录级分布式锁的等待策略。
type LockOptions struct {
	TTL  time.Duration
	Wait time.Duration
}

// RecordLock 表示已持有的一条记录级锁。
type RecordLock interface {
	Unlock(context.Context) error
}

// RecordLocker 定义按记录键加锁的适配器。
type RecordLocker interface {
	LockRecord(context.Context, meta.TypeSpec, RecordKey, LockOptions) (RecordLock, error)
}

// DeleteApplier 定义按元数据和记录键删除存储记录的适配器。
type DeleteApplier interface {
	ApplyDelete(context.Context, meta.TypeSpec, RecordKey) error
}

// RevisionTTLApplier 仅在记录版本未变化时统一更新 Redis 文档键的 TTL。
type RevisionTTLApplier interface {
	ApplyTTLWithRevision(context.Context, meta.TypeSpec, RecordKey, string, time.Duration) (bool, string, error)
}

// RecordRevisionReader 定义读取存储记录生命周期版本的适配器。
type RecordRevisionReader interface {
	ReadRecordRevision(context.Context, meta.TypeSpec, RecordKey) (string, error)
}

package txn

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

// ErrProcedureRequired 表示必须在绑定同步存储的 Procedure 内访问或修改完整根。
var ErrProcedureRequired = errors.New("transaction: managed Fusion root requires Procedure")

// FusionParticipant 由宿主提供。读取同时返回正文和修订，更新只发送一次。
// 创建使用未绑定 undo 的全字段视图。无法判定提交结果时必须返回 storage.ErrCommitUnknown。
type FusionParticipant interface {
	LoadFusion(context.Context, meta.TypeSpec, storage.RecordKey) (map[string]any, string, error)
	CommitFusion(context.Context, string, ...storage.FusionUpdate) error
	CreateFusion(context.Context, storage.ChangeStore) error
}

// FusionRoot 由生成的事务私有根实现。创建视图独享标脏，仅读取原对象的字段值。
type FusionRoot interface {
	StoreProvider
	FusionDomain() string
	FusionCreateStore() storage.ChangeStore
}

// NewFusionRuntime 为本宿主绑定同步提交路径，不与延迟写回共享对象。
func NewFusionRuntime(store FusionParticipant) *Runtime {
	if isNil(store) {
		panic("txn runtime: nil Fusion participant")
	}
	return &Runtime{fusion: store}
}

type fusionScope struct {
	store         FusionParticipant
	domain, route string
	identity      any
}

// 即便查询未命中也可能参与后续创建判断，先限制读域，再发起加载。
func (s *fusionScope) bind(spec meta.TypeSpec, key storage.RecordKey, domain string) error {
	if s == nil {
		return ErrProcedureRequired
	}
	if spec.Storage.Mode != meta.StorageModeFusion || spec.Redis == nil || domain == "" {
		return errors.New("transaction: missing Fusion route or domain")
	}
	if err := storage.ValidateRecordKey(spec, key); err != nil {
		return err
	}
	identity, _ := storage.RedisRouteValue(spec, key)
	if !reflect.ValueOf(identity).Comparable() {
		return storage.ErrInvalidRecordKey
	}
	if s.domain == "" {
		s.domain, s.route, s.identity = domain, spec.Redis.Route.Type, identity
	}
	if s.domain != domain || s.route != spec.Redis.Route.Type || s.identity != identity {
		return errors.New("transaction: different Fusion consistency domains")
	}
	return nil
}

// revisionReader 只服务一次完整根解码，修订保留在本轮事务，不挂到 GD 上。
type revisionReader struct {
	store    FusionParticipant
	revision string
}

func (r *revisionReader) LoadDocument(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, _ ...string) (map[string]any, bool, error) {
	doc, rev, err := r.store.LoadFusion(ctx, spec, key)
	if err != nil || doc == nil {
		return nil, false, err
	}
	if rev == "" {
		return nil, false, errors.New("transaction: missing Fusion revision")
	}
	r.revision = rev
	return doc, true, nil
}

// FindFusion 复用生成的完整解码入口和本机锁，同根命中时不重复读存储。
func FindFusion[T FusionRoot](ctx context.Context, spec meta.TypeSpec, key storage.RecordKey, lock Lockey, domain string,
	load func(context.Context, storage.DocumentLoader, storage.RecordKey, ...string) (T, bool, error),
) (T, bool, error) {
	var zero T
	tx, active := FromContext(ctx)
	if !active {
		return zero, false, ErrProcedureRequired
	}
	if err := tx.fusion.bind(spec, key, domain); err != nil {
		return zero, false, err
	}
	return find(ctx, tx, spec, key, lock, func() (T, string, bool, error) {
		reader := &revisionReader{store: tx.fusion.store}
		root, found, err := load(ctx, reader, key)
		return root, reader.revision, found, err
	})
}

func (tx *Tx) commitFusion() error {
	if err := tx.ctx.Err(); err != nil {
		return err
	}
	var updates []storage.FusionUpdate
	for _, target := range tx.targets {
		if target.revision == "" {
			continue
		}
		store := target.Store.(storage.ChangeStore)
		if !store.HasChanges() {
			continue
		}
		current := target.localRoot.StoreTarget()
		if current.Key != target.Key || current.Lock != target.Lock || !sameStore(current.Store, target.Store) {
			return fmt.Errorf("transaction: Fusion identity changed: %s", target.Key)
		}
		updates = append(updates, storage.FusionUpdate{Domain: tx.fusion.domain, Store: store, Revision: target.revision})
	}
	if len(tx.creations) > 0 {
		if len(tx.creations) != 1 || len(updates) != 0 {
			return errors.New("transaction: Fusion creation must be the only write")
		}
		entry := tx.creations[0]
		if err := tx.fusion.store.CreateFusion(tx.ctx, entry.value.(FusionRoot).FusionCreateStore()); err != nil {
			return err
		}
		entry.target.Store.(storage.ChangeStore).ClearChanges()
		return nil
	}
	if len(updates) == 0 {
		return nil
	}
	return tx.fusion.store.CommitFusion(tx.ctx, tx.fusion.route, updates...)
}

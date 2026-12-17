package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"

	"github.com/ngnl47/tx/change"
	txlog "github.com/ngnl47/tx/log"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	storageconfig "github.com/ngnl47/tx/storage/config"
	"github.com/ngnl47/tx/storage/fusion"
	txredis "github.com/ngnl47/tx/storage/redis"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	"github.com/ngnl47/tx/storage/task"
	redis "github.com/redis/go-redis/v9"
)

type indexedRedis struct {
	stats               *task.SaveStats
	namespace, saveName string
	dedicated           *redis.Client
	recovery            []*fusion.Recovery
}

// FusionStats 返回索引式 Fusion 的进程内统计来源，未装配时为 nil。调用方只读。
func (s *Runtime) FusionStats() *task.SaveStats {
	if s == nil || s.indexed == nil {
		return nil
	}
	return s.indexed.stats
}

// StartIndexedRedis 仅供启用同槽索引的存储宿主使用，后续沿用 StartMongo、StartFusion 和原生命周期。
// saveName 独占端点时只可用于 Save。业务复用必须声明独立的业务名称，共用端点仍执行健康检查。
func (s *Runtime) StartIndexedRedis(ctx context.Context, cfg storageconfig.RedisConfig, namespace, saveName string) error {
	if saveName == "" {
		saveName = defaultDelayTaskRouteType
	}
	if namespace == "" || strings.ContainsAny(namespace, "{}") || cfg.Stores[saveName] == "" {
		return errors.New("storage runtime: invalid Dirty namespace or Save route")
	}
	return s.startRedis(ctx, cfg, &indexedRedis{namespace: namespace, saveName: saveName, stats: new(task.SaveStats)})
}

// 连接池按 URI 复用，Save 的故障边界按地址判断。同地址的别名或不同库号都属于共享后端。
func (i *indexedRedis) dedicatedSave(stores map[string]string, options map[string]*redis.Options) *redis.Options {
	if i == nil {
		return nil
	}
	save := options[stores[i.saveName]]
	for name, uri := range stores {
		if name != i.saveName && strings.EqualFold(options[uri].Addr, save.Addr) {
			return nil
		}
	}
	return save
}

func (i *indexedRedis) deferPing(ctx context.Context, client *redis.Client, err error) bool {
	if i == nil || i.dedicated != client || ctx.Err() != nil {
		return false
	}
	var op *net.OpError
	if !errors.As(err, &op) && !errors.Is(err, io.EOF) {
		return false
	}
	var dns *net.DNSError
	if errors.As(err, &dns) && dns.IsNotFound {
		return false
	}
	txlog.WarnContext(ctx, "dedicated fusion Save temporarily unavailable", "err", err)
	return true
}

func (s *Runtime) bindIndexed(opts Config, types meta.TypeRegistry, queue *fusion.TaskQueue) error {
	name := opts.DelayTaskRouteType
	if name == "" {
		name = defaultDelayTaskRouteType
	}
	if name != s.indexed.saveName {
		return errors.New("storage runtime: inconsistent Save routes")
	}
	config := fusion.Config{DirtyTTL: opts.FusionDirtyTTL}
	if err := config.Validate(types); err != nil {
		return err
	}
	stores := fusion.IndexedStores{}
	seen := map[txgoredis.Client]bool{}
	for _, spec := range types.TypeSpecs() {
		if spec.Redis != nil && s.indexed.dedicated != nil && spec.Redis.Route.Type == name {
			return fmt.Errorf("storage runtime: %s uses dedicated Save for data", spec.Type.Ref.FullName)
		}
		if spec.Storage.Mode != meta.StorageModeFusion {
			continue
		}
		if spec.Redis == nil || spec.Mongo == nil {
			return fmt.Errorf("storage runtime: incomplete Fusion routes for %s", spec.Type.Ref.FullName)
		}
		route := spec.Redis.Route.Type
		if stores[route] != nil {
			continue
		}
		store, err := s.redis.Fusion(route, s.indexed.namespace, config)
		if err != nil {
			return err
		}
		stores[route] = store
		client := s.redisByName[route]
		if !seen[client] {
			seen[client] = true
			s.indexed.recovery = append(s.indexed.recovery, &fusion.Recovery{Stats: s.FusionStats(), Source: store, Save: s.delayBackend})
		}
	}
	if len(stores) == 0 {
		return errors.New("storage runtime: missing indexed Fusion data routes")
	}
	s.delayDispatcher = fusion.NewIndexedDispatcher(queue)
	s.delayDispatcher.Stats = s.FusionStats()
	s.fusion.Indexed = stores
	s.fusion.Hints = s.delayDispatcher
	return nil
}

func (s *Runtime) indexedStore(route string) (*txredis.FusionStore, error) {
	if s == nil {
		return nil, ErrNotConfigured
	}
	store, ok := s.fusion.Indexed[route].(*txredis.FusionStore)
	if !ok {
		return nil, ErrNotConfigured
	}
	return store, s.requireStorageMode(meta.StorageModeFusion)
}

// LoadFusion 为带修订提交提供完整快照。冷加载后必须成对重读正文和修订。
func (s *Runtime) LoadFusion(ctx context.Context, spec meta.TypeSpec, key storage.RecordKey) (map[string]any, string, error) {
	if spec.Redis == nil {
		return nil, "", ErrNotConfigured
	}
	store, err := s.indexedStore(spec.Redis.Route.Type)
	if err != nil {
		return nil, "", err
	}
	doc, revision, err := store.Load(ctx, spec, key)
	if err == nil && doc == nil {
		var found bool
		found, err = s.fusion.BackfillOnMiss(ctx, spec, key)
		if err == nil && found {
			doc, revision, err = store.Load(ctx, spec, key)
			if err == nil && doc == nil {
				// 例如只剩子键，不能把缺少主文档的旧记录当成可创建的新根。
				err = txredis.ErrOrphanedRecord
			}
		}
	}
	if errors.Is(err, storage.ErrDeletionPending) {
		return nil, "", nil
	}
	s.observeStorageError(err)
	return doc, revision, err
}

// CreateFusion 使用独立的全字段视图条件创建，避免改写事务对象的标脏与回滚记录。
func (s *Runtime) CreateFusion(ctx context.Context, store storage.ChangeStore) error {
	spec := store.TypeSpec()
	if spec.Storage.Mode != meta.StorageModeFusion || spec.Redis == nil {
		return ErrNotConfigured
	}
	if _, err := s.indexedStore(spec.Redis.Route.Type); err != nil {
		return err
	}
	store.AllTouch()
	doc, err := change.BuildDocument(store, store.FieldNameResolver(), change.FieldNameJSON, store)
	if err != nil {
		return err
	}
	inserted, err := s.ChangeWriter().(storage.DocumentBackfiller).BackfillDocumentWithOptions(ctx, spec, store.RecordKey(), doc.Set, store.DefaultApplyOptions())
	if err == nil && !inserted {
		return txredis.ErrRecordExists
	}
	return err
}

// CommitFusion 在数据 Redis 确认后仅登记首次变脏的提示，不等待 Save 或 Mongo。
func (s *Runtime) CommitFusion(ctx context.Context, route string, updates ...storage.FusionUpdate) error {
	store, err := s.indexedStore(route)
	if err != nil {
		return err
	}
	hints, err := store.Commit(ctx, updates...)
	if err != nil {
		s.observeStorageError(err)
		return err
	}
	s.delayDispatcher.Publish(hints...)
	return nil
}

package framework

import (
	"context"
	"fmt"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/internal/transport/mesh"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
	txstorage "github.com/ngnl47/tx/storage"
	txmongo "github.com/ngnl47/tx/storage/mongo"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
	redis "github.com/redis/go-redis/v9"
	mongodriver "go.mongodb.org/mongo-driver/mongo"
	"google.golang.org/grpc"
)

var (
	_ lifecycle.Tasks          = taskAccess{}
	_ Storage                  = storageAccess{}
	_ ModeStorage              = modeStorageAccess{}
	_ txrpc.Registrar          = rpcAccess{}
	_ discovery.Directory      = directoryAccess{}
	_ txn.Executor             = transactionAccess{}
	_ Advanced                 = advancedAccess{}
	_ txgoredis.ClientProvider = redisClientsAccess{}
)

type taskAccess struct {
	context.Context
	root *lifecycle.WaitGroupContext
}

func (access taskAccess) Go(task func(context.Context)) error {
	return access.root.Go(func(context.Context) { task(access.Context) })
}

type storageAccess struct{ access *runtimeAccess }

func (s storageAccess) Context() context.Context {
	return readOnlyContext{Context: s.access.scope.storage.Context()}
}

func (s storageAccess) reader(mode meta.StorageMode) txstorage.DocumentLoader {
	if _, ok := s.access.direct[storageCMod(mode)]; !ok {
		return nil
	}
	return s.access.Reader(mode)
}

func (s storageAccess) RedisReader() txstorage.DocumentLoader {
	return s.reader(meta.StorageModeRedis)
}

func (s storageAccess) MongoReader() txstorage.DocumentLoader {
	return s.reader(meta.StorageModeMongo)
}

func (s storageAccess) FusionReader() txstorage.DocumentLoader {
	return s.reader(meta.StorageModeFusion)
}

func (s storageAccess) ChangeWriter() txstorage.ChangeApplier {
	return s.access.Writer()
}

type modeStorageAccess struct {
	runtime *instanceRuntime
	mode    meta.StorageMode
}

func (access modeStorageAccess) storage() *storageRuntime {
	access.runtime.requireOpen()
	return access.runtime.storage
}

func (access modeStorageAccess) mongo() *storageRuntime {
	if access.mode != meta.StorageModeMongo {
		return nil
	}
	return access.storage()
}

func (access modeStorageAccess) FindDocument(ctx context.Context, spec meta.TypeSpec, shardKey any, filter txmongo.Filter, fields ...string) (map[string]any, bool, error) {
	store := access.mongo()
	if store == nil {
		return nil, false, fmt.Errorf("framework: storage capability %q cannot query Mongo documents", access.mode)
	}
	return store.FindDocument(ctx, spec, shardKey, filter, fields...)
}

func (access modeStorageAccess) Context() context.Context {
	store := access.storage()
	if store == nil {
		return context.Background()
	}
	return readOnlyContext{Context: store.Context()}
}

func (access modeStorageAccess) Reader() txstorage.DocumentLoader {
	store := access.storage()
	var next txstorage.DocumentLoader
	switch access.mode {
	case meta.StorageModeRedis:
		next = store.RedisReader()
	case meta.StorageModeMongo:
		next = store.MongoReader()
	case meta.StorageModeFusion:
		next = store.FusionReader()
	}
	if next == nil {
		return nil
	}
	// 读取后端由借用时的模式固定，保留底层可选的批量读取能力。
	reader := documentReader{runtime: access.runtime, next: next}
	if batch, ok := next.(txstorage.BatchDocumentLoader); ok {
		return batchDocumentReader{documentReader: reader, batch: batch}
	}
	return reader
}

type documentReader struct {
	runtime *instanceRuntime
	next    txstorage.DocumentLoader
}

func (reader documentReader) LoadDocument(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, fields ...string) (map[string]any, bool, error) {
	reader.runtime.requireOpen()
	return reader.next.LoadDocument(ctx, spec, key, fields...)
}

type batchDocumentReader struct {
	documentReader
	batch txstorage.BatchDocumentLoader
}

func (reader batchDocumentReader) LoadDocuments(ctx context.Context, spec meta.TypeSpec, keys []txstorage.RecordKey, fields ...string) ([]map[string]any, []bool, error) {
	reader.runtime.requireOpen()
	return reader.batch.LoadDocuments(ctx, spec, keys, fields...)
}

func (access modeStorageAccess) ChangeWriter() txstorage.ChangeApplier {
	access.runtime.requireOpen()
	return modeChangeWriter{access: access}
}

func (access modeStorageAccess) BackfillDocumentWithOptions(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, doc map[string]any, options txstorage.ApplyOptions) (bool, error) {
	if access.mode != meta.StorageModeMongo {
		return false, fmt.Errorf("framework: storage capability %q cannot backfill Mongo documents", access.mode)
	}
	backfiller := access.storage().MongoBackfiller()
	if backfiller == nil {
		return false, fmt.Errorf("framework: storage capability %q backfiller is unavailable", access.mode)
	}
	return backfiller.BackfillDocumentWithOptions(ctx, spec, key, doc, options)
}

func (access modeStorageAccess) Reserve(ctx context.Context, routeType string, shardKey any, collection, key string, size int64) (int64, error) {
	if access.mode != meta.StorageModeMongo {
		return 0, fmt.Errorf("framework: storage capability %q cannot reserve Mongo counters", access.mode)
	}
	counters := access.storage().MongoCounters()
	if counters == nil {
		return 0, fmt.Errorf("framework: storage capability %q counters are unavailable", access.mode)
	}
	return counters.Reserve(ctx, routeType, shardKey, collection, key, size)
}

type modeChangeWriter struct{ access modeStorageAccess }

func (writer modeChangeWriter) ApplyChangesWithOptions(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, source change.Source, resolver change.FieldNameResolver, values change.ValueResolver, options txstorage.ApplyOptions) error {
	if spec.Storage.Mode != writer.access.mode {
		return fmt.Errorf("framework: storage capability %q cannot write type using %q mode", writer.access.mode, spec.Storage.Mode)
	}
	store := writer.access.storage()
	if store == nil {
		return fmt.Errorf("framework: storage capability %q writer is unavailable", writer.access.mode)
	}
	return store.ChangeWriter().ApplyChangesWithOptions(ctx, spec, key, source, resolver, values, options)
}

type readOnlyContext struct{ context.Context }

type rpcAccess struct {
	runtime  *runtime
	provider *runtimeAccess
}

func (access rpcAccess) Register(register func(grpc.ServiceRegistrar) error) error {
	if access.provider == nil || register == nil {
		return access.runtime.rpc.Register(register)
	}
	return access.runtime.rpc.Register(func(r grpc.ServiceRegistrar) error {
		return register(mesh.BindRegistrar(r, access.provider.bindIncoming))
	})
}

func (access rpcAccess) Endpoint() string {
	return access.runtime.rpc.Endpoint()
}

type directoryAccess struct{ directory *discovery.ServiceDirectory }

func (access directoryAccess) NextInstance(service string) (discovery.Instance, bool) {
	return access.directory.NextInstance(service)
}

func (access directoryAccess) RunningInstances(service string) []discovery.Instance {
	return access.directory.RunningInstances(service)
}

func (access directoryAccess) LookupInstance(id string) (discovery.Instance, bool) {
	return access.directory.LookupInstance(id)
}

func (access directoryAccess) LookupRouteInstance(id string) (discovery.RouteInstance, bool) {
	return access.directory.LookupRouteInstance(id)
}

func (access directoryAccess) Changes() <-chan struct{} {
	return access.directory.Changes()
}

func (access directoryAccess) IsRetired(id, endpoint string) bool {
	return access.directory.IsRetired(id, endpoint)
}

type transactionAccess struct{ runtime *instanceRuntime }

func (access transactionAccess) Call(ctx context.Context, procedure txn.Procedure) error {
	access.runtime.requireOpen()
	return access.runtime.transaction.Call(ctx, procedure)
}

func (access transactionAccess) Submit(ctx context.Context, procedure txn.Procedure) (*txn.Future, error) {
	access.runtime.requireOpen()
	return access.runtime.transaction.Submit(ctx, procedure)
}

type advancedAccess struct{ runtime *instanceRuntime }

func (access advancedAccess) Redis() txgoredis.ClientProvider {
	if access.runtime == nil || access.runtime.storage == nil {
		return nil
	}
	access.runtime.requireOpen()
	return redisClientsAccess{runtime: access.runtime}
}

type redisClientsAccess struct{ runtime *instanceRuntime }

func (access redisClientsAccess) Client(name string) (redis.Cmdable, error) {
	access.runtime.requireOpen()
	return access.runtime.storage.RedisClient(name)
}

func (access modeStorageAccess) ReadDocumentVersion(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey) (txstorage.DocumentVersion, error) {
	store := access.mongo()
	if store == nil {
		return txstorage.DocumentVersion{}, fmt.Errorf("framework: Mongo conditional storage is unavailable")
	}
	return store.ReadDocumentVersion(ctx, spec, key)
}

func (access modeStorageAccess) ReplaceDocumentAtVersion(ctx context.Context, spec meta.TypeSpec, key txstorage.RecordKey, doc map[string]any, version txstorage.DocumentVersion) error {
	store := access.mongo()
	if store == nil {
		return fmt.Errorf("framework: Mongo conditional storage is unavailable")
	}
	return store.ReplaceDocumentAtVersion(ctx, spec, key, doc, version)
}

// MongoDatabase 只允许 Mongo 能力视图取得共享原生句柄。
func (access modeStorageAccess) MongoDatabase(ctx context.Context, route string, key any) (*mongodriver.Database, error) {
	store := access.mongo()
	if store == nil {
		return nil, fmt.Errorf("framework: storage capability %q cannot access Mongo database", access.mode)
	}
	return store.MongoDatabase(ctx, route, key)
}

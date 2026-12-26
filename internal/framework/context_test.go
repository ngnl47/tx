package framework

import (
	"context"
	"strings"
	"testing"

	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/modules/discovery"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"github.com/ngnl47/tx/modules/txn"
	txstorage "github.com/ngnl47/tx/storage"
	txmongo "github.com/ngnl47/tx/storage/mongo"
)

type contextCommitParticipant struct{}

func (contextCommitParticipant) Prepare(context.Context, []txn.StoreTarget) (txn.CommitReservation, error) {
	return contextCommitReservation{}, nil
}

type contextCommitReservation struct{}

func (contextCommitReservation) Commit([]txn.StoreTarget) {}
func (contextCommitReservation) Abort()                   {}

func TestServiceContextExposesCModsWithoutLifecycleOwnership(t *testing.T) {
	root := lifecycle.NewWaitGroupContext(context.Background())
	ingress := lifecycle.NewIngress(root)
	runtime := &runtime{
		config:    Config{AppID: "context-test"},
		lifecycle: root,
		directory: discovery.NewServiceDirectory(),
		instance:  discovery.Instance{ID: "game-1", Services: []string{"game"}, Endpoint: "127.0.0.1:9000", Status: discovery.StatusRunning},
		selectedCMods: map[CModID]struct{}{
			CModRedisStorage: {},
			CModRPC:          {},
			CModDiscovery:    {},
			CModProcedure:    {},
		},
	}
	scope := fixtureInstance(runtime)
	scope.rpc = &txrpc.Host{}
	scope.id, scope.name = "service-a", "game"
	scope.storage = &storageRuntime{}
	scope.transaction = &txn.Runtime{}
	serviceContext := &serviceContext{runtime: runtime, scope: scope, admission: ingress}

	if got := serviceContext.AppID(); got != "context-test" {
		t.Fatalf("AppID() = %q", got)
	}
	instance := serviceContext.Instance()
	instance.Services[0] = "mutated"
	if got := serviceContext.Instance().Services[0]; got != "game" {
		t.Fatalf("Instance() leaked mutable services: %q", got)
	}
	if !serviceContext.HasCMod(CModProcedure) {
		t.Fatal("HasCMod(procedure) = false")
	}
	if serviceContext.Admission() == nil || serviceContext.Tasks() == nil || serviceContext.Storage() == nil || serviceContext.RPC() == nil || serviceContext.Transaction() == nil || serviceContext.Directory() == nil {
		t.Fatal("service context omitted an assembled capability")
	}

	if _, ok := any(serviceContext.Tasks()).(interface{ Cancel() bool }); ok {
		t.Fatal("Tasks exposes lifecycle cancellation")
	}
	if _, ok := any(serviceContext.RPC()).(interface{ Stop(context.Context) error }); ok {
		t.Fatal("RPC 借用方取得了实例宿主的关闭权")
	}
	if _, ok := any(serviceContext.Transaction()).(interface{ Shutdown(context.Context) error }); ok {
		t.Fatal("Transaction exposes runtime shutdown")
	}
	if _, ok := any(serviceContext.Directory()).(interface {
		Replace([]discovery.Instance) error
	}); ok {
		t.Fatal("Directory exposes discovery snapshot mutation")
	}
}

func TestAdvancedContextKeepsSharedResourceOwnershipPrivate(t *testing.T) {
	r := &runtime{}
	scope := fixtureInstance(r)
	scope.storage = &storageRuntime{}
	advanced := (&serviceContext{runtime: r, scope: scope}).Advanced()
	if advanced == nil || advanced.Redis() == nil {
		t.Fatal("Advanced().Redis() = nil")
	}
	if _, ok := any(advanced.Redis()).(interface{ Close(context.Context) error }); ok {
		t.Fatal("advanced storage exposes framework close ownership")
	}
}

func TestModeStorageRejectsWriterForDifferentMode(t *testing.T) {
	storage := modeStorageAccess{runtime: &instanceRuntime{runtime: &runtime{}, storage: &storageRuntime{}}, mode: meta.StorageModeRedis}
	err := storage.ChangeWriter().ApplyChangesWithOptions(
		context.Background(),
		meta.TypeSpec{Storage: meta.StorageSpec{Mode: meta.StorageModeMongo}},
		txstorage.RecordKey{},
		nil,
		nil,
		nil,
		txstorage.ApplyOptions{},
	)
	if err == nil {
		t.Fatal("Mongo write through Redis storage capability succeeded")
	}
	for _, fragment := range []string{"redis", "mongo"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("write error = %q, want fragment %q", err, fragment)
		}
	}
}

func TestModeStorageKeepsMongoAtomicCapabilitiesInsideMongoMode(t *testing.T) {
	storage := modeStorageAccess{runtime: &instanceRuntime{runtime: &runtime{}, storage: &storageRuntime{}}, mode: meta.StorageModeRedis}
	if _, _, err := storage.FindDocument(context.Background(), meta.TypeSpec{}, int64(1), txmongo.Filter{Field: "accountId", Value: int64(42)}); err == nil {
		t.Fatal("Mongo query through Redis storage capability succeeded")
	}
	_, err := storage.BackfillDocumentWithOptions(
		context.Background(),
		meta.TypeSpec{},
		txstorage.RecordKey{ID: int64(1001)},
		map[string]any{},
		txstorage.ApplyOptions{},
	)
	if err == nil {
		t.Fatal("Mongo backfill through Redis storage capability succeeded")
	}
	if _, err := storage.Reserve(context.Background(), "global", int64(1), "custom_counters", "example", 100); err == nil {
		t.Fatal("Mongo sequence through Redis storage capability succeeded")
	}
}

func TestCModContextBindsTransactionCommitParticipantWithoutExposingBusinessContext(t *testing.T) {
	runtime := &runtime{}
	fixtureInstance(runtime).transaction = txn.NewRuntime()
	service := newServiceContext(runtime, nil)
	if _, ok := any(service).(interface {
		BindTransactionCommitParticipant(txn.CommitParticipant) error
	}); ok {
		t.Fatal("business Context exposes transaction commit participant binding")
	}

	mod := fixtureContext(&Server{runtime: runtime})
	if err := mod.BindTransactionCommitParticipant(contextCommitParticipant{}); err != nil {
		t.Fatalf("BindTransactionCommitParticipant returned error: %v", err)
	}
	if err := mod.BindTransactionCommitParticipant(contextCommitParticipant{}); err == nil {
		t.Fatal("second BindTransactionCommitParticipant returned nil error")
	}
}

func TestMongoConditionalReplaceRejectsOtherStorageModes(t *testing.T) {
	for _, mode := range []meta.StorageMode{meta.StorageModeRedis, meta.StorageModeFusion} {
		view := modeStorageAccess{mode: mode}
		if _, err := view.ReadDocumentVersion(context.Background(), meta.TypeSpec{}, txstorage.RecordKey{}); err == nil {
			t.Fatal("非 Mongo 能力不能读取条件写版本")
		}
		if err := view.ReplaceDocumentAtVersion(context.Background(), meta.TypeSpec{}, txstorage.RecordKey{}, nil, txstorage.DocumentVersion{}); err == nil {
			t.Fatal("非 Mongo 能力不能执行条件写")
		}
	}
}

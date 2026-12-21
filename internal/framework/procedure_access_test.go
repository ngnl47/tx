package framework

import (
	"testing"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/internal/assembly"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
)

// WriteBack 属于本轮事务执行器。仅部署在同一进程的其他服务不能扩大它的写回范围。
func TestWriteBackStorageFollowsProcedureUsers(t *testing.T) {
	host := fixtureContext(&Server{runtime: &runtime{}})
	r := host.scope
	r.storage = newStorageRuntime(t.Context())
	writeBack := procedureContext{host}
	catalog := plannedAccessCatalog(t)
	consumer := func(name string, deps ...string) Spec {
		s := assembly.ServiceSpec{Name: name}
		for _, dep := range deps {
			s.Requires = append(s.Requires, cmod.Require(dep))
		}
		p, err := catalog.Resolve(s, nil)
		if err != nil {
			t.Fatal(err)
		}
		return ResolvedSpec(p)
	}
	r.writeBackModes = writeBackModes(consumer("game", "procedure"))
	if writeBack.Storage() != nil {
		t.Fatal("只选用事务的实例取得了存储")
	}
	r.writeBackModes = writeBackModes(consumer("game", "procedure", "fusion-storage"))
	store := writeBack.Storage()
	if store == nil || store.FusionReader() == nil || store.RedisReader() != nil || store.MongoReader() != nil {
		t.Fatal("写回范围应覆盖事务使用者，排除隐式后端和其他服务")
	}
	requireAccessRejected(t, "mongo", func() {
		spec := meta.TypeSpec{Storage: meta.StorageSpec{Mode: meta.StorageModeMongo}}
		store.ChangeWriter().ApplyChangesWithOptions(t.Context(), spec, storage.RecordKey{}, nil, nil, nil, storage.ApplyOptions{})
	})
}

package tests

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/ngnl47/tx/change"
	"github.com/ngnl47/tx/meta"
	"github.com/ngnl47/tx/storage"
	"github.com/ngnl47/tx/storage/fusion"
	txredis "github.com/ngnl47/tx/storage/redis"
	txgoredis "github.com/ngnl47/tx/storage/redis/goredis"
)

type fusionScriptProbe struct {
	client    *txgoredis.Client
	calls     int
	dropReply bool
}

func (p *fusionScriptProbe) Eval(context.Context, string, []string, ...any) (string, error) {
	return "", errors.New("普通热读写不应另行取锁或执行其他脚本")
}

func (p *fusionScriptProbe) PrepareScript(source string) (txredis.ScriptRunner, error) {
	var run txredis.ScriptRunner
	if p.client != nil {
		var err error
		run, err = p.client.PrepareScript(source)
		if err != nil {
			return nil, err
		}
	}
	return func(ctx context.Context, keys []string, args ...any) (string, error) {
		p.calls++
		if run == nil {
			return "", io.EOF
		}
		result, err := run(ctx, keys, args...)
		if p.dropReply && err == nil {
			// 真实 Redis 已经执行完毕，模拟调用方未拿到回包。
			return "", io.EOF
		}
		return result, err
	}, nil
}

func fusionRoot(prefix, kind string, id int64) *storageIntegrationStore {
	r := newStorageIntegrationStore(id)
	r.spec.Type.Ref.FullName = "data." + kind
	r.spec.Redis.Key = prefix + ":" + kind
	r.spec.Redis.Route = meta.RouteSpec{Type: "main", By: "RoleId"}
	r.spec.Mongo.Route = meta.RouteSpec{Type: "main", By: "RoleId"}
	return r
}

func fusionStore(t *testing.T, c txredis.LuaClient, prefix string) *txredis.FusionStore {
	t.Helper()
	stores, err := txredis.NewStores(map[string]txredis.LuaClient{"main": c})
	if err != nil {
		t.Fatal(err)
	}
	store, err := stores.Fusion("main", prefix, fusion.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestFusionCommitPreflightAndUnknown(t *testing.T) {
	probe := &fusionScriptProbe{}
	f := fusionStore(t, probe, "tx")
	first := fusionRoot("tx", "Role", 1001)
	a := storage.FusionUpdate{Domain: "role", Store: first, Revision: "1"}
	for _, invalid := range []storage.FusionUpdate{{}, {Store: (*storageIntegrationStore)(nil)}} {
		if _, err := f.Commit(t.Context(), a, invalid); !errors.Is(err, change.ErrNilSource) || probe.calls != 0 || !first.HasChanges() {
			t.Fatalf("空 Store 预检 err=%v，发送 %d，首根标脏 %t", err, probe.calls, first.HasChanges())
		}
	}
	for name, mutate := range map[string]func(*storageIntegrationStore, *storage.FusionUpdate){
		"不同域同槽":     func(_ *storageIntegrationStore, b *storage.FusionUpdate) { b.Domain = "legion" },
		"不同路由身份":    func(r *storageIntegrationStore, _ *storage.FusionUpdate) { r.key.ID = int64(1002) },
		"标签相同但类型不同": func(r *storageIntegrationStore, _ *storage.FusionUpdate) { r.key.ID = "1001" },
		"不同后端":      func(r *storageIntegrationStore, _ *storage.FusionUpdate) { r.spec.Redis.Route.Type = "other" },
		"不同槽":       func(r *storageIntegrationStore, _ *storage.FusionUpdate) { r.spec.Redis.Key = "bag:{1002}" },
		"重叠键":       func(r *storageIntegrationStore, _ *storage.FusionUpdate) { r.spec.Redis.Key = first.spec.Redis.Key },
		"非 Fusion":  func(r *storageIntegrationStore, _ *storage.FusionUpdate) { r.spec.Storage.Mode = meta.StorageModeMongo },
		"缺少修订":      func(_ *storageIntegrationStore, b *storage.FusionUpdate) { b.Revision = "" },
		"非规范修订":     func(_ *storageIntegrationStore, b *storage.FusionUpdate) { b.Revision = "01" },
		"修订递增溢出":    func(_ *storageIntegrationStore, b *storage.FusionUpdate) { b.Revision = "9223372036854775807" },
		"补丁错误": func(r *storageIntegrationStore, _ *storage.FusionUpdate) {
			r.changes = recordedChanges{{Op: change.OpSet}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			other := fusionRoot("tx", "Bag", 1001)
			b := storage.FusionUpdate{Domain: "role", Store: other, Revision: "1"}
			mutate(other, &b)
			if _, err := f.Commit(t.Context(), a, b); err == nil || errors.Is(err, storage.ErrCommitUnknown) || probe.calls != 0 || !first.HasChanges() {
				t.Fatalf("预检 err=%v，发送 %d", err, probe.calls)
			}
		})
	}
	t.Run("拒绝不可比较的路由值", func(t *testing.T) {
		bad := fusionRoot("tx", "Role", 1001)
		bad.key.ID = []byte("1001")
		if _, err := f.Commit(t.Context(), storage.FusionUpdate{Domain: "role", Store: bad, Revision: "1"}); err == nil || probe.calls != 0 {
			t.Fatalf("非法标识 %v", err)
		}
	})
	if _, err := f.Commit(t.Context(), a); !errors.Is(err, storage.ErrCommitUnknown) || !errors.Is(err, io.EOF) || probe.calls != 1 || !first.HasChanges() {
		t.Fatalf("未知结果 err=%v，发送 %d", err, probe.calls)
	}
	first.ClearChanges()
	if hints, err := f.Commit(t.Context(), a); err != nil || len(hints) != 0 || probe.calls != 1 {
		t.Fatalf("无变更仍写入 %v", err)
	}
	first.SetName("after")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.Commit(ctx, a); !errors.Is(err, context.Canceled) || errors.Is(err, storage.ErrCommitUnknown) || probe.calls != 1 {
		t.Fatalf("发送前取消 %v", err)
	}
}

package server

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/modules/entitycache"
	txruntime "github.com/ngnl47/tx/runtime"
)

type cacheOwner struct {
	cache *entitycache.Access
}

func (s *cacheOwner) Init(ctx context.Context) (err error) {
	s.cache, err = txruntime.EntityCache(ctx)
	return err
}

func TestAssemblySeparatesCacheAndConfiguration(t *testing.T) {
	a, b := new(cacheOwner), new(cacheOwner)
	var calls []string
	app, err := New(Config{AppID: "instances"}).Services(
		ServiceRegistration{Spec: ServiceSpec{Name: "a", Requires: []cmod.Requirement{cmod.Require("rpc")}}, Instance: a},
		ServiceRegistration{Spec: ServiceSpec{Name: "b"}, Instance: b},
	).ConfigProvider(func(sel AssemblySelection) (Config, error) {
		names := sel.ServiceNames()
		if len(names) != 1 || sel.HasCMod(CModRPC) != (names[0] == "a") {
			t.Errorf("配置混合了不同实例 %v %v", names, sel.CModIDs())
		}
		calls = append(calls, names...)
		return Config{AppID: "instances"}, nil
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Start(t.Context(), RunOptions{Services: []string{"b", "a"}}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := app.Stop(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	if !slices.Equal(calls, []string{"b", "a"}) || a.cache == nil || b.cache == nil || a.cache == b.cache {
		t.Fatalf("配置顺序 %v，缓存 %p %p", calls, a.cache, b.cache)
	}
}

func TestAssemblyRejectsReusedWriteBack(t *testing.T) {
	wb := &procedureWriteBackFake{events: &procedureEvents{}}
	makeService := func(name string) ServiceRegistration {
		opt, err := NewCModProcedureBuilder().WriteBack(wb).Build()
		if err != nil {
			t.Fatal(err)
		}
		return ServiceRegistration{Spec: ServiceSpec{Name: name, Requires: []cmod.Requirement{opt}}, Instance: &declaredService{}}
	}
	app, err := New(Config{AppID: "instances"}).Services(makeService("one"), makeService("two")).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"one", "two"}})
	if err == nil {
		_ = app.Stop(t.Context())
	}
	if err == nil || !strings.Contains(err.Error(), "复用同一实例") {
		t.Fatalf("写回所有者复用未在预检期拒绝 %v", err)
	}
}

func TestInstanceConfigFailurePrecedesResourceStart(t *testing.T) {
	failure := errors.New("实例配置不可用")
	starts := 0
	project := Project{CMods: []cmod.Registration{cmod.Define(cmod.Spec{Name: "local"}, func(cmod.Unit) (*declaredModule, error) {
		return &declaredModule{start: func() error { starts++; return nil }}, nil
	})}}
	app, err := project.New(Config{AppID: "batch"}).Services(
		ServiceRegistration{Spec: ServiceSpec{Name: "good", Requires: []cmod.Requirement{cmod.Require("local")}}, Instance: &declaredService{}},
		ServiceRegistration{Spec: ServiceSpec{Name: "bad"}, Instance: &declaredService{}},
	).ConfigProvider(func(sel AssemblySelection) (Config, error) {
		if sel.HasService("bad") {
			return Config{}, failure
		}
		return Config{AppID: "batch"}, nil
	}).Build()
	if err != nil {
		t.Fatal(err)
	}
	err = app.Start(t.Context(), RunOptions{Services: []string{"good", "bad"}})
	if !errors.Is(err, failure) || !strings.Contains(err.Error(), "bad") || starts != 0 {
		t.Fatalf("预检失败 %v，已启动 %d", err, starts)
	}
}

// 同一进程内的公共参数不能依赖服务排列顺序。冲突须在建立连接前暴露。
func TestInstanceProcessConfigConflict(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mod       string
		configure func(*Config)
		want      string
	}{
		{"关闭期限", "", func(c *Config) { c.Runtime.Lifecycle.DrainTimeout = time.Second }, "关闭期限"},
		{"日志", "", func(c *Config) { c.Log.Level = "error" }, "日志"},
		{"发现", "discovery", func(c *Config) { c.Discovery.Etcd.Prefix = "/unexpected" }, "发现"},
		{"事务检查", "procedure", func(c *Config) { c.Runtime.Transaction.Module.Debug.CheckCleanLockTargets = true }, "事务调试"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := func(name string) ServiceRegistration {
				spec := ServiceSpec{Name: name}
				if tc.mod != "" {
					spec.Requires = []cmod.Requirement{cmod.Require(tc.mod)}
				}
				return ServiceRegistration{Spec: spec, Instance: &declaredService{}}
			}
			app, err := New(Config{AppID: "config"}).Services(service("one"), service("two")).ConfigProvider(func(selection AssemblySelection) (Config, error) {
				cfg := Config{AppID: "config"}
				if selection.HasService("two") {
					tc.configure(&cfg)
				}
				return cfg, nil
			}).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(t.Context(), RunOptions{Services: []string{"one", "two"}})
			if err == nil {
				_ = app.Stop(t.Context())
			}
			if err == nil || !strings.Contains(err.Error(), "two") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("冲突未定位到具体实例 %v", err)
			}
		})
	}
}

// 后选实例的静态配置错误也必须在第一项资源启动前发现。
func TestInvalidInstancePreflight(t *testing.T) {
	proc, err := NewCModProcedureBuilder().WriteBack(&procedureWriteBackFake{events: &procedureEvents{}}).Build()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		require   cmod.Requirement
		configure func(*Config)
		want      string
	}{
		{"事务", proc, func(cfg *Config) { cfg.Runtime.Transaction.Module.Async.MaxConcurrent = -1 }, "async"},
		{"定位地址", cmod.Require("due-cluster"), func(cfg *Config) {
			cfg.Cluster.BufferBytes = 4096
			cfg.Cluster.Endpoints = []string{"127.0.0.1:2379"}
			cfg.Cluster.RedisURL = "bad://invalid"
		}, "redis"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var starts int
			project := Project{CMods: []cmod.Registration{cmod.Define(cmod.Spec{Name: "local"}, func(cmod.Unit) (*declaredModule, error) {
				return &declaredModule{start: func() error { starts++; return nil }}, nil
			})}}
			app, err := project.New(Config{AppID: "batch"}).Services(
				ServiceRegistration{Spec: ServiceSpec{Name: "first", Requires: []cmod.Requirement{cmod.Require("local")}}, Instance: &declaredService{}},
				ServiceRegistration{Spec: ServiceSpec{Name: "second", Requires: []cmod.Requirement{tc.require}}, Instance: &declaredService{}},
			).ConfigProvider(func(sel AssemblySelection) (Config, error) {
				cfg := Config{AppID: "batch"}
				if sel.HasService("second") {
					tc.configure(&cfg)
				}
				return cfg, nil
			}).Build()
			if err != nil {
				t.Fatal(err)
			}
			err = app.Start(t.Context(), RunOptions{Services: []string{"first", "second"}})
			if err == nil || !strings.Contains(err.Error(), "second") || !strings.Contains(err.Error(), tc.want) || starts != 0 {
				t.Fatalf("实例预检 %v，已启动 %d", err, starts)
			}
		})
	}
}

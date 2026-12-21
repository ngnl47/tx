package assembly_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/assembly"
	"github.com/ngnl47/tx/internal/assembly/testdata/consumer"
	"github.com/ngnl47/tx/modules/control"
	"github.com/ngnl47/tx/modules/network"
	"google.golang.org/grpc"
)

type source struct{ starts, gets, stops int }

func (m *source) Start(cmod.Context) error   { m.starts++; return nil }
func (m *source) Stop(context.Context) error { m.stops++; return nil }

func provide[T any](m *source, value T) cmod.Registration {
	return cmod.Define(cmod.Spec{Name: "source"},
		func(cmod.Unit) (*source, error) { return m, nil },
		cmod.Export("View", func(m *source) T { m.gets++; return value }))
}

type service[T any] struct {
	CMods       T
	initialized bool
}

func (s *service[T]) Init(context.Context) error { s.initialized = true; return nil }

func prepareOwnership(t *testing.T, s assembly.Service, root string, defs ...cmod.Registration) ([]component.Registration, error) {
	t.Helper()
	catalog, err := assembly.NewCatalog(defs)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := catalog.Resolve(assembly.ServiceSpec{Name: "game", Requires: []cmod.Requirement{cmod.Require(root)}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return assembly.Prepare(t.Context(), assembly.Instance{Plan: plan, Service: s})
}

func expectViewError(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "CMods.View") || !strings.Contains(err.Error(), "source") {
		t.Fatalf("错误未定位借用字段和提供方 %v", err)
	}
}

type writer func() int
type keyPtr *int
type reader struct{}

func (reader) ReadKey() int { return 42 }

type publisher[T ~func() int] struct {
	CMods struct{ View T }
	got   int
}

func (m *publisher[T]) Start(cmod.Context) error { m.got = m.CMods.View(); return nil }

func borrow[M cmod.Module](m M) cmod.Registration {
	return cmod.Define(cmod.Spec{Name: "publisher", Requires: []cmod.Requirement{cmod.Require("source")}},
		func(cmod.Unit) (M, error) { return m, nil })
}

func TestPrivateViewRequiresSamePackageModule(t *testing.T) {
	provider := new(source)
	def := provide(provider, writer(func() int { return 42 }))
	pub := new(publisher[writer])
	s := new(service[struct{}])
	entries, err := prepareOwnership(t, s, "publisher", def, borrow(pub))
	if err != nil {
		t.Fatal(err)
	}
	host := component.NewHost(nil, entries, time.Second)
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if pub.got != 42 || !s.initialized || *provider != (source{1, 1, 1}) {
		t.Fatalf("模组借用结果 %d，服务初始化 %v，资源操作 %+v", pub.got, s.initialized, provider)
	}
}

func TestPrivateViewCannotEscape(t *testing.T) {
	provider := new(source)
	def := provide(provider, writer(func() int { return 42 }))
	// 即使服务和提供者同包且声明了原类型，服务仍不能取得模组私有视图。
	_, err := prepareOwnership(t, new(service[struct{ View writer }]), "source", def)
	expectViewError(t, err)
	for _, tc := range []struct {
		name     string
		from, to cmod.Registration
	}{
		{"同包匿名函数", def, borrow(new(publisher[func() int]))},
		{"跨包原类型", def, borrow(new(consumer.Receiver[writer]))},
		{"跨包匿名函数", def, borrow(new(consumer.Receiver[func() int]))},
		{"结构接口", provide(provider, reader{}), borrow(new(consumer.Receiver[interface{ ReadKey() int }]))},
		{"私有具名指针", provide(provider, keyPtr(new(int))), borrow(new(consumer.Receiver[*int]))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := prepareOwnership(t, new(service[struct{}]), "publisher", tc.from, tc.to)
			expectViewError(t, err)
		})
	}
	if *provider != (source{}) {
		t.Fatalf("预检调用了提供方 %+v", provider)
	}
}

func TestBorrowRejectsDynamicCloserBeforeDelivery(t *testing.T) {
	provider := new(source)
	raw := io.NopCloser(strings.NewReader("data"))
	s := new(service[struct{ View io.Reader }])
	// 直接声明 ReadCloser 时，预检即可发现关闭权，无需启动资源。
	_, err := prepareOwnership(t, s, "source", provide(provider, raw))
	expectViewError(t, err)
	if *provider != (source{}) {
		t.Fatalf("静态检查调用了提供方 %+v", provider)
	}
	// getter 静态只声明 Reader，实际值仍能断言出 io.Closer。
	entries, err := prepareOwnership(t, s, "source", provide[io.Reader](provider, raw))
	if err != nil {
		t.Fatal(err)
	}
	host := component.NewHost(nil, entries, time.Second)
	expectViewError(t, host.Start(t.Context()))
	if s.initialized || s.CMods.View != nil || *provider != (source{1, 1, 1}) {
		t.Fatalf("已泄露关闭权或未正确回滚，服务 %+v，资源操作 %+v", s, provider)
	}
	if err := host.Stop(t.Context()); err != nil || provider.stops != 1 {
		t.Fatalf("回滚后关闭次数 %d，错误 %v", provider.stops, err)
	}
}

// 只交付注册或地址查询接口，实际值仍可能允许使用者通过类型断言停服。
func checkBorrowedServer[T any](t *testing.T, raw T) {
	t.Helper()
	provider := new(source)
	s := new(service[struct{ View T }])
	entries, err := prepareOwnership(t, s, "source", provide(provider, raw))
	if err != nil {
		t.Fatal(err)
	}
	host := component.NewHost(nil, entries, time.Second)
	defer host.Stop(t.Context())
	expectViewError(t, host.Start(t.Context()))
	if s.initialized || any(s.CMods.View) != nil || provider.stops != 1 {
		t.Fatal("直接交付了服务器或未正确回滚")
	}
}

func TestBorrowRejectsServersBehindNarrowInterfaces(t *testing.T) {
	t.Run("gRPC", func(t *testing.T) {
		raw := grpc.NewServer()
		defer raw.Stop()
		checkBorrowedServer[grpc.ServiceRegistrar](t, raw)
	})
	t.Run("Control", func(t *testing.T) {
		checkBorrowedServer[interface{ Endpoint() string }](t, new(control.Server))
	})
	t.Run("KCP", func(t *testing.T) {
		checkBorrowedServer[interface{ Addr() string }](t, new(network.KCPServer))
	})
}

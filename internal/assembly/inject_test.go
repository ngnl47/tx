package assembly

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ngnl47/tx/component"
)

// 公开接口允许调用方只声明所需的方法。具体实现保留在提供方。
type Reader interface {
	Read() string
	Version() int
}
type readView string

func (v readView) Read() string { return string(v) }
func (readView) Version() int   { return 1 }

type readSource struct {
	events   *[]string
	startErr error
	empty    bool
}

func (s *readSource) Start(ctx Context) error {
	*s.events = append(*s.events, "start")
	return s.startErr
}
func (s *readSource) Reader() Reader {
	*s.events = append(*s.events, "export")
	if s.empty {
		var nilView *readView
		return nilView
	}
	return readView("ready")
}
func (s *readSource) Drain(context.Context) error { *s.events = append(*s.events, "drain"); return nil }
func (s *readSource) Stop(context.Context) error  { *s.events = append(*s.events, "stop"); return nil }
func (s *readSource) define(name string) Registration {
	return Define(Spec{Name: name}, func(Unit) (*readSource, error) { return s, nil },
		Export("Reader", (*readSource).Reader),
		Export("Unused", func(*readSource) string { panic("未使用的能力不应导出") }))
}

type consumer struct {
	CMods  struct{ Reader interface{ Read() string } }
	events *[]string
}

func (o *consumer) Validate() error {
	if o.CMods.Reader != nil {
		return errors.New("预检提前取得能力")
	}
	*o.events = append(*o.events, "validate")
	return nil
}
func (o *consumer) Start(ctx Context) error {
	*o.events = append(*o.events, "consume:"+o.CMods.Reader.Read())
	return context.Cause(ctx)
}
func (o *consumer) Stop(context.Context) error {
	*o.events = append(*o.events, "release:"+o.CMods.Reader.Read())
	return nil
}

type game struct {
	CMods   struct{ Reader Reader }
	events  *[]string
	initErr error
}

func (g *game) Init(context.Context) error {
	*g.events = append(*g.events, "init:"+g.CMods.Reader.Read())
	return g.initErr
}
func (g *game) Stop(context.Context) error { *g.events = append(*g.events, "exit"); return nil }

func TestPrepareInjectionAndRollback(t *testing.T) {
	fail := errors.New("预期失败")
	for _, tc := range []struct {
		name              string
		startErr, initErr error
		empty             bool
		want              []string
	}{
		{"正常关闭", nil, nil, false, []string{"validate", "start", "export", "consume:ready", "init:ready", "drain", "exit", "release:ready", "stop"}},
		{"提供者失败", fail, nil, false, []string{"validate", "start", "stop"}},
		{"空导出", nil, nil, true, []string{"validate", "start", "export", "stop"}},
		{"业务初始化失败", nil, fail, false, []string{"validate", "start", "export", "consume:ready", "init:ready", "exit", "release:ready", "stop"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var events []string
			provider := &readSource{events: &events, empty: tc.empty, startErr: tc.startErr}
			listener := &consumer{events: &events}
			service := &game{events: &events, initErr: tc.initErr}
			catalog := graphCatalog(t, provider.define("db"), Define(Spec{Name: "listener", Requires: []Requirement{Unit("db")}}, func(Unit) (*consumer, error) { return listener, nil }))
			plan, err := catalog.Resolve(ServiceSpec{Name: "game", Requires: []Requirement{Unit("listener"), Unit("db")}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			entries, err := Prepare(t.Context(), Instance{Plan: plan, Service: service})
			if err != nil || len(events) != 0 || service.CMods.Reader != nil || listener.CMods.Reader != nil {
				t.Fatalf("预检 %v %v", err, events)
			}
			host := component.NewHost(nil, entries, time.Second)
			err = host.Start(t.Context())
			switch {
			case tc.empty:
				checkDiagnostic(t, err, "game", "db", "CMods.Reader", "空")
			case tc.startErr != nil || tc.initErr != nil:
				if !errors.Is(err, fail) {
					t.Fatalf("原始错误丢失 %v", err)
				}
				checkDiagnostic(t, err, "game")
			default:
				if err != nil {
					t.Fatal(err)
				}
				if err := host.Drain(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(events, tc.want) && err != nil {
				t.Fatalf("启动失败未完成回滚 %v", events)
			}
			if err := host.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(events, tc.want) {
				t.Fatalf("生命周期 %v，期望 %v", events, tc.want)
			}
		})
	}
}

func checkDiagnostic(t *testing.T, err error, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if err == nil || !strings.Contains(err.Error(), part) {
			t.Fatalf("诊断应包含 %q，实际 %v", part, err)
		}
	}
}

type simpleService struct{}

func (*simpleService) Init(context.Context) error { return nil }

type worker struct {
	tasks  context.Context
	exited bool
}

func (w *worker) Start(c Context) error {
	w.tasks = c.Tasks()
	return c.Tasks().Go(func(ctx context.Context) {
		<-ctx.Done()
		w.exited = true
	})
}

func (w *worker) Stop(context.Context) error {
	if !w.exited {
		return errors.New("后台任务未退出就释放了资源")
	}
	return nil
}

func TestPrepareEnableOnlyKeepsTasksPerOwner(t *testing.T) {
	var workers []*worker
	catalog := graphCatalog(t, Define(Spec{Name: "worker"}, func(Unit) (*worker, error) {
		w := new(worker)
		workers = append(workers, w)
		return w, nil
	}, Export("Unused", func(*worker) string { panic("仅启用时不应取得导出") })))
	plan, err := catalog.Resolve(ServiceSpec{Name: "game", Requires: []Requirement{Unit("worker")}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entries, err := Prepare(ctx, Instance{plan, new(simpleService)}, Instance{plan, new(simpleService)})
	if err != nil {
		t.Fatal(err)
	}
	host := component.NewHost(nil, entries, time.Second)
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if len(workers) != 2 || workers[0].tasks.Done() == workers[1].tasks.Done() ||
		workers[0].tasks.Err() != nil || workers[1].tasks.Err() != nil {
		t.Error("两个实例应各有独立于启动操作的后台任务作用域")
	}
	if err := host.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareStaticFieldMatching(t *testing.T) {
	var events []string
	source := &readSource{events: &events}
	second := &readSource{events: &events}
	other := Define(Spec{Name: "other"}, func(Unit) (*readSource, error) { return &readSource{events: &events}, nil },
		Export("Reader", func(*readSource) int { panic("不应调用未匹配类型") }))
	catalog := graphCatalog(t, source.define("db"), second.define("replica"), other)
	planFor := func(names ...string) *Plan {
		t.Helper()
		spec := ServiceSpec{Name: "game"}
		for _, n := range names {
			spec.Requires = append(spec.Requires, Unit(n))
		}
		p, err := catalog.Resolve(spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	db := planFor("db")
	filled := &game{}
	filled.CMods.Reader = readView("old")
	for _, tc := range []struct {
		name    string
		plan    *Plan
		service Service
		want    []string
	}{
		{"缺少直接依赖", planFor(), &game{}, []string{"CMods.Reader", "直接"}},
		{"歧义", planFor("db", "replica"), &game{}, []string{"CMods.Reader", "db", "replica", "歧义"}},
		{"类型错误", planFor("other"), &game{}, []string{"CMods.Reader", "other", "int", "Reader"}},
		{"已有值", db, filled, []string{"CMods.Reader", "已赋值"}},
		{"非结构体", db, &struct {
			simpleService
			CMods *struct{ Reader Reader }
		}{}, []string{"CMods", "结构"}},
		{"不可写", db, &struct {
			simpleService
			CMods struct{ reader Reader }
		}{}, []string{"CMods.reader", "设置"}},
		{"空接口", db, &struct {
			simpleService
			CMods struct{ Reader any }
		}{}, []string{"CMods.Reader", "空接口"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries, err := Prepare(t.Context(), Instance{Plan: tc.plan, Service: tc.service})
			checkDiagnostic(t, err, append(tc.want, "game")...)
			if entries != nil || len(events) != 0 {
				t.Fatalf("错误预检泄露登记项或打开资源 %v", events)
			}
		})
	}
	// 同名但类型不同，只匹配静态契约满足要求的提供者。
	app := &game{events: &events}
	entries, err := Prepare(t.Context(), Instance{Plan: planFor("other", "db"), Service: app})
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
	if !slices.Equal(events, []string{"start", "start", "export", "init:ready", "exit", "stop", "stop"}) {
		t.Fatal(events)
	}
}

func TestPrepareBatchRejectsSharedOwnerAndLateFailure(t *testing.T) {
	var events []string
	shared := &readSource{events: &events}
	failure := errors.New("参数不完整")
	catalog := graphCatalog(t, shared.define("shared"), Define(Spec{Name: "broken"}, func(Unit) (*readSource, error) { return nil, failure }))
	makeInstance := func(name string) Instance {
		t.Helper()
		p, err := catalog.Resolve(ServiceSpec{Name: "game", Requires: []Requirement{Unit(name)}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return Instance{Plan: p, Service: &game{events: &events}}
	}
	first := makeInstance("shared")
	for _, tc := range []struct {
		name   string
		second Instance
		want   string
	}{
		{"同一业务对象", first, "复用"},
		{"同一模组所有者", makeInstance("shared"), "复用"},
		{"后一个实例构造失败", makeInstance("broken"), "broken"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries, err := Prepare(t.Context(), first, tc.second)
			checkDiagnostic(t, err, tc.want, "game[1]")
			if tc.want == "broken" && !errors.Is(err, failure) {
				t.Fatal(err)
			}
			if entries != nil || len(events) > 0 {
				t.Fatal("预检未通过却已取得资源")
			}
		})
	}
}

func TestPrepareFactoryReportsActualOptionsSource(t *testing.T) {
	failure := errors.New("参数错误")
	catalog := graphCatalog(t,
		Define(Spec{Name: "report"}, func(reportOptions) (*reporter, error) { return nil, failure }),
		unitModule(Spec{Name: "analytics", Requires: []Requirement{Unit("report")}}),
	)
	p, err := catalog.Resolve(ServiceSpec{Name: "game", Requires: []Requirement{Unit("analytics")},
		Defaults: []Requirement{reportOptions{region: "private-value"}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Prepare(t.Context(), Instance{Plan: p, Service: &simpleService{}})
	checkDiagnostic(t, err, "game[0].Requires[0] → analytics.Requires[0] → report", "game[0].Defaults[0]")
	if !errors.Is(err, failure) || strings.Contains(err.Error(), "private-value") {
		t.Fatal(err)
	}
}

package server_test

import (
	"context"
	"strings"
	"testing"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/server"
)

type reportOptions struct {
	Region  string
	Collect func(context.Context) string
}

func (reportOptions) CModName() string { return "report" }

type reporting struct{ opts reportOptions }

func (*reporting) Start(cmod.Context) error               { panic("清单阶段不应启动模组") }
func (m *reporting) report() func(context.Context) string { return m.opts.Collect }

// 项目可复用定义。每次构建只做清单预检，不构造模组或解析未选中的依赖。
func TestProjectCatalog(t *testing.T) {
	report := cmod.Define(cmod.Spec{
		Name:     "report",
		Requires: []cmod.Requirement{cmod.Require("backend")},
	}, func(o reportOptions) (*reporting, error) {
		panic("清单阶段不应调用工厂")
	}, cmod.Export("Report", (*reporting).report))
	cfg := server.Config{AppID: "project"}
	p := server.Project{CMods: []cmod.Registration{report}}
	b := p.New(cfg)
	p.CMods[0] = cmod.Registration{}
	app, err := b.Services(server.ServiceRegistration{Spec: server.ServiceSpec{Name: "login"}, Instance: &initService{}}).Build()
	if err != nil {
		t.Fatalf("后续编辑清单影响已有构建器 %v", err)
	}
	if err := app.Start(t.Context(), server.RunOptions{Services: []string{"login"}}); err != nil {
		t.Fatal(err)
	}
	if err := app.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := p.New(cfg).Build(); err == nil {
		t.Fatal("零值登记未报错")
	}
	p.CMods = []cmod.Registration{report, report}
	if _, err := p.New(cfg).Build(); err == nil || !strings.Contains(err.Error(), "report") {
		t.Fatalf("未定位重复模组 %v", err)
	}
}

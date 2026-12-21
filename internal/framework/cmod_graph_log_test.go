package framework

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/internal/assembly"
	txlog "github.com/ngnl47/tx/log"
)

type graphOptions struct{ name, secret string }

func (o graphOptions) CModName() string { return o.name }
func (o graphOptions) String() string   { return o.secret }

type graphModule struct{}

func (*graphModule) Start(cmod.Context) error { panic("图诊断不应启动模组") }
func (*graphModule) Reader() func()           { panic("图诊断不应调用导出方法") }

// 宿主的两种输出都应保留一个事件，解码后得到同一份多行文本。
func TestCModGraphLog(t *testing.T) {
	factory := func(graphOptions) (*graphModule, error) { panic("图诊断不应调用工厂") }
	catalog, err := assembly.NewCatalog([]cmod.Registration{
		cmod.Define(cmod.Spec{Name: "analytics"}, factory),
		cmod.Define(cmod.Spec{Name: "task-stream"}, factory, cmod.Export("Reader", (*graphModule).Reader)),
		cmod.Define(cmod.Spec{Name: "rpc", Before: []string{"analytics"}}, func(cmod.Unit) (*graphModule, error) { panic("图诊断不应调用工厂") }),
		cmod.Define(cmod.Spec{Name: "task-consumer", Requires: []cmod.Requirement{cmod.Require("task-stream")}, After: []string{"rpc"}}, factory),
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := catalog.Resolve(assembly.ServiceSpec{
		Name:     "game",
		Requires: []cmod.Requirement{graphOptions{"task-consumer", "hidden"}, cmod.Require("analytics"), cmod.Require("rpc")},
		Defaults: []cmod.Requirement{graphOptions{"task-stream", "hidden"}},
	}, []cmod.Requirement{graphOptions{"analytics", "hidden"}})
	if err != nil {
		t.Fatal(err)
	}
	const want = `Service game  Requires [task-consumer, analytics, rpc]
  1. task-stream  Exports [Reader]  Options ← game.Defaults[0]
  2. rpc  Before [analytics]
  3. task-consumer  Requires [task-stream]  After [rpc]  Options ← game.Requires[0]
  4. analytics  Options ← game.FrameworkDefaults[0]`
	if got := plan.String(); got != want {
		t.Fatalf("依赖图有误\n%s", got)
	}
	t.Log("\n" + want)
	for _, format := range []string{"console", "json"} {
		t.Run(format, func(t *testing.T) {
			var out bytes.Buffer
			if err := configureLogger(LogConfig{Format: format, Output: &out}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { txlog.SetDefault(nil) })
			txlog.Info("CMod 依赖图", "graph", plan)
			line := out.String()
			start := strings.IndexByte(line, '{')
			if start < 0 || strings.Count(line, "\n") != 1 || strings.Contains(line, "hidden") {
				t.Fatalf("图事件格式或脱敏不符合约定 %q", line)
			}
			var event struct{ Attrs struct{ Graph string } }
			if err := json.Unmarshal([]byte(line[start:]), &event); err != nil || event.Attrs.Graph != want {
				t.Fatalf("日志未保留纯文本图 %q，错误 %v", line, err)
			}
		})
	}
}

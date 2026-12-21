package assembly

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

type reportOptions struct {
	region string
	handle func() string
}

func (reportOptions) CModName() string { return "report" }

type reporter struct{ cfg reportOptions }

func (*reporter) Start(Context) error     { return nil }
func (r *reporter) region() string        { return r.cfg.region }
func (r *reporter) handle() func() string { return r.cfg.handle }

func newReporter(cfg reportOptions) (*reporter, error) { return &reporter{cfg: cfg}, nil }

func TestDefinitionSnapshotAndIndependentFactories(t *testing.T) {
	// 接收者只作为泛型标记时，显式转换可以绕过编译器，直到导出时才因类型断言失败。
	if reflect.TypeFor[ExportSpec[*reporter]]().ConvertibleTo(reflect.TypeFor[ExportSpec[Module]]()) {
		t.Fatal("导出声明允许绕过接收者类型约束")
	}
	spec := Spec{Name: "report", Requires: []Requirement{Unit("db")}, Before: []string{"a"}, After: []string{"b"}}
	exports := []ExportSpec[*reporter]{Export("Region", (*reporter).region), Export("Handle", (*reporter).handle)}
	def := Define(spec, newReporter, exports...)
	spec.Requires[0], spec.Before[0], spec.After[0], exports[0] = nil, "", "", ExportSpec[*reporter]{}
	catalog, err := NewCatalog([]Registration{def})
	if err != nil {
		t.Fatal(err)
	}
	r := catalog["report"]
	if r.spec.Requires[0] != Unit("db") || r.spec.Before[0] != "a" || r.spec.After[0] != "b" {
		t.Fatal("定义受原声明切片修改影响")
	}
	if r.options != reflect.TypeFor[reportOptions]() || r.owner != reflect.TypeFor[*reporter]() ||
		r.exports[0].typ != reflect.TypeFor[string]() || r.exports[1].typ != reflect.TypeFor[func() string]() {
		t.Fatal("异构清单丢失了工厂或导出类型")
	}
	for _, name := range []string{"game", "pvp"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			def := catalog["report"]
			cfg := reportOptions{region: name, handle: func() string { return name + "-handler" }}
			m, err := def.create(cfg)
			if err != nil {
				t.Fatal(err)
			}
			other, err := def.create(reportOptions{})
			if err != nil || m == other || def.exports[0].get(m) != name || def.exports[1].get(m).(func() string)() != name+"-handler" {
				t.Fatalf("模组实例、配置或回调未隔离 %v", err)
			}
		})
	}
}

func TestDefinitionChecksFactoryBoundary(t *testing.T) {
	failure := errors.New("构造失败")
	calls := 0
	r := Define(Spec{Name: "report"}, func(o *reportOptions) (*reporter, error) {
		calls++
		if o.region == "" {
			return nil, nil
		}
		return nil, failure
	})
	var absent *reportOptions
	if _, ok := When(false, absent).(omitted); !ok {
		t.Fatal("禁用声明应与缺失参数区分")
	}
	for _, req := range []Requirement{nil, When(true, absent), reportOptions{}, Unit("report")} {
		if _, err := r.create(req); err == nil || calls != 0 {
			t.Fatalf("参数 %T 应在进入工厂前被拒绝", req)
		}
	}
	if m, err := r.create(&reportOptions{}); m != nil || err == nil {
		t.Fatal("工厂返回空实例应失败")
	}
	if _, err := r.create(&reportOptions{region: "game"}); !errors.Is(err, failure) || !strings.Contains(err.Error(), "report") {
		t.Fatalf("错误丢失模组名称或原始原因 %v", err)
	}
	unit := Define(Spec{Name: "plain"}, func(Unit) (*reporter, error) { return newReporter(reportOptions{}) })
	if _, err := unit.create(Unit("other")); err == nil {
		t.Fatal("不能将其他模组的同类型参数交给该工厂")
	}
	if _, err := unit.create(Unit("plain")); err != nil {
		t.Fatal(err)
	}
}

func TestCatalogValidatesDeclarationsWithoutConstruction(t *testing.T) {
	spec := Spec{Name: "report"}
	export := Export("Region", (*reporter).region)
	for name, d := range map[string]Registration{
		"无工厂":   Define[reportOptions, *reporter](spec, nil),
		"保留名":   Define(Spec{Name: "@service"}, newReporter),
		"路径分隔符": Define(Spec{Name: "a/b"}, newReporter),
		"抽象参数":  Define(spec, func(Requirement) (*reporter, error) { panic("不可调用") }),
		"抽象所有者": Define(spec, func(Unit) (Module, error) { panic("不可调用") }),
		"重复导出":  Define(spec, newReporter, export, export),
		"不可见字段": Define(spec, newReporter, Export("region", (*reporter).region)),
		"无效字段名": Define(spec, newReporter, Export("Region-1", (*reporter).region)),
		"无导出方法": Define(spec, newReporter, Export[*reporter, string]("Region", nil)),
	} {
		if _, err := NewCatalog([]Registration{d}); err == nil || !strings.Contains(err.Error(), d.spec.Name) {
			t.Errorf("%s 未准确报错 %v", name, err)
		}
	}
}

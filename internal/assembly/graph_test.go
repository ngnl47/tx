package assembly

import (
	"slices"
	"strings"
	"testing"
)

func unitModule(s Spec) Registration {
	return Define(s, func(Unit) (*reporter, error) { panic("解析依赖图不能调用工厂") })
}

func graphCatalog(t *testing.T, defs ...Registration) Catalog {
	t.Helper()
	catalog, err := NewCatalog(defs)
	if err != nil {
		t.Fatal(err)
	}
	return catalog
}

func orderOf(plan *Plan) []string {
	var names []string
	for _, m := range plan.order {
		names = append(names, m.def.spec.Name)
	}
	return names
}

func TestResolveActiveDependencies(t *testing.T) {
	catalog := graphCatalog(t,
		unitModule(Spec{Name: "dormant", Requires: []Requirement{Unit("unregistered")}}),
		unitModule(Spec{Name: "base"}),
		unitModule(Spec{Name: "later", Requires: []Requirement{Unit("base")}, After: []string{"base"}}),
		unitModule(Spec{Name: "first", After: []string{"later"}, Before: []string{"tail", "dormant"}}),
		unitModule(Spec{Name: "tail", After: []string{"dormant"}}),
	)
	spec := ServiceSpec{Name: "game", Requires: []Requirement{Unit("tail"), When(false, nil), Unit("first"), Unit("later")}}
	plan, err := catalog.Resolve(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := orderOf(plan); !slices.Equal(got, []string{"base", "later", "first", "tail"}) {
		t.Fatal(got)
	}
	if !plan.Allows("first") || plan.Allows("base") || plan.Allows("dormant") {
		t.Fatal("服务直接授权与启用集合混淆")
	}
	if !plan.order[1].direct.has("base") || plan.order[2].direct.has("later") || plan.order[2].direct.has("tail") {
		t.Fatal("模组的授权必须只取自 Requires")
	}
	if strings.Contains(plan.String(), "dormant") {
		t.Fatal("文本包含未生效的排序边")
	}
	// 冻结后原声明切片的编辑不能改变已有实例的直接授权。
	spec.Requires[0] = Unit("base")
	if plan.Allows("base") || !plan.Allows("tail") {
		t.Fatal("直接授权未冻结")
	}
}

// 声明顺序与清单顺序故意不同。按名与带参数的直接声明都应授权给本实例。
func TestResolveStableOrderAndDirectOptions(t *testing.T) {
	catalog := graphCatalog(t, unitModule(Spec{Name: "a"}), unitModule(Spec{Name: "z"}), Define(Spec{Name: "report"}, newReporter))
	spec := ServiceSpec{Name: "game", Requires: []Requirement{Unit("z"), reportOptions{region: "game"}, Unit("a")}}
	plan, err := catalog.Resolve(spec, []Requirement{wrongReport{}, wrongReport{}})
	if err != nil {
		t.Fatal(err)
	}
	if got := orderOf(plan); !slices.Equal(got, []string{"z", "report", "a"}) || !plan.Allows("report") {
		t.Fatalf("无额外约束时未按声明顺序授权\n%s", plan)
	}
	if !strings.Contains(plan.String(), "Options ← game.Requires[1]") {
		t.Fatal(plan)
	}
}

type wrongReport struct{}

func (wrongReport) CModName() string { return "report" }

func TestResolveOptionsByInstance(t *testing.T) {
	explicit := reportOptions{region: "explicit", handle: func() string { return "bound" }}
	catalog := graphCatalog(t,
		Define(Spec{Name: "report"}, newReporter),
		unitModule(Spec{Name: "left", Requires: []Requirement{Unit("report")}}),
		unitModule(Spec{Name: "right", Requires: []Requirement{explicit}}),
	)
	base := []Requirement{reportOptions{region: "framework"}}
	local := []Requirement{reportOptions{region: "local"}}
	for _, tc := range []struct {
		name               string
		requires, defaults []Requirement
		want               string
	}{
		{"game", []Requirement{Unit("left"), Unit("right")}, []Requirement{wrongReport{}, wrongReport{}}, "explicit"},
		{"pvp", []Requirement{Unit("left")}, local, "local"},
		{"sched", []Requirement{Unit("left")}, []Requirement{When(false, wrongReport{})}, "framework"},
		{"login", nil, local, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan, err := catalog.Resolve(ServiceSpec{Name: tc.name, Requires: tc.requires, Defaults: tc.defaults}, base)
			if err != nil {
				t.Fatal(err)
			}
			if plan.Allows("report") {
				t.Fatal("无直接依赖仍获得授权")
			}
			if tc.want == "" {
				if len(plan.order) != 0 {
					t.Fatal("默认值启用了模组")
				}
				return
			}
			if len(plan.order) != 1+len(tc.requires) {
				t.Fatal(orderOf(plan))
			}
			report := plan.order[0]
			m, err := report.def.create(report.options.value)
			if err != nil {
				t.Fatal(err)
			}
			got := m.(*reporter).cfg
			if got.region != tc.want || (tc.want == "explicit" && got.handle() != "bound") {
				t.Fatalf("工厂参数 %q", got.region)
			}
		})
	}
}

func TestResolveRejectsInvalidDeclarations(t *testing.T) {
	var missing *reportOptions
	opt := reportOptions{region: "hidden-value"}
	for _, tc := range []struct {
		name                          string
		a, b                          Spec
		requires, defaults, framework []Requirement
		want                          []string
	}{
		{
			name: "间接缺失",
			a:    Spec{Requires: []Requirement{Unit("typo")}},
			want: []string{"game.Requires[0]", "a.Requires[0]", "typo"},
		},
		{
			name:     "重复直接依赖",
			requires: []Requirement{Unit("report"), When(false, nil), opt},
			want:     []string{"重复", "Requires[0]", "Requires[2]", "report"},
		},
		{name: "空依赖", requires: []Requirement{missing}, want: []string{"Requires[0]", "空"}},
		{name: "空默认", defaults: []Requirement{missing}, want: []string{"Defaults[0]", "空"}},
		{name: "未知默认", defaults: []Requirement{Unit("typo")}, want: []string{"Defaults[0]", "typo"}},
		{name: "未知前序", a: Spec{After: []string{"typo"}}, want: []string{"a.After[0]", "typo"}},
		{name: "未知后序", a: Spec{Before: []string{"typo"}}, want: []string{"a.Before[0]", "typo"}},
		{name: "自环", a: Spec{Before: []string{"a"}}, want: []string{"环", "a.Before[0]"}},
		{
			name: "直接依赖环",
			a:    Spec{Requires: []Requirement{Unit("b")}},
			b:    Spec{Requires: []Requirement{Unit("a")}},
			want: []string{"环", "a.Requires[0]", "b.Requires[0]"},
		},
		{
			name: "混合环",
			a:    Spec{Requires: []Requirement{Unit("b")}},
			b:    Spec{After: []string{"a"}},
			want: []string{"环", "a.Requires[0]", "b.After[0]"},
		},
		{
			name: "反向声明环",
			a:    Spec{Requires: []Requirement{Unit("b")}, Before: []string{"b"}},
			want: []string{"环", "a ←[a.Requires[0]] b ←[a.Before[0]] a"},
		},
		{
			name: "缺参数",
			a:    Spec{Requires: []Requirement{Unit("report")}},
			want: []string{"缺少参数", "a.Requires[0]", "report"},
		},
		{
			name:     "显式来源冲突",
			a:        Spec{Requires: []Requirement{opt}},
			b:        Spec{Requires: []Requirement{opt}},
			requires: []Requirement{Unit("a"), Unit("b")},
			want:     []string{"冲突", "a.Requires[0]", "b.Requires[0]", "report"},
		},
		{
			name:     "实例默认冲突",
			requires: []Requirement{Unit("report")},
			defaults: []Requirement{opt, opt},
			want:     []string{"冲突", "Defaults[0]", "Defaults[1]", "report"},
		},
		{
			name:      "框架缺省冲突",
			requires:  []Requirement{Unit("report")},
			framework: []Requirement{opt, opt},
			want:      []string{"冲突", "FrameworkDefaults[0]", "FrameworkDefaults[1]", "report"},
		},
		{
			name:      "默认类型错误",
			requires:  []Requirement{Unit("report")},
			defaults:  []Requirement{wrongReport{}},
			framework: []Requirement{opt},
			want:      []string{"Defaults[0]", "wrongReport", "reportOptions"},
		},
		{
			name:     "后到显式类型错误",
			a:        Spec{Requires: []Requirement{Unit("report")}},
			b:        Spec{Requires: []Requirement{wrongReport{}}},
			requires: []Requirement{Unit("a"), Unit("b")},
			defaults: []Requirement{opt},
			want:     []string{"b.Requires[0]", "wrongReport", "reportOptions"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.a.Name, tc.b.Name = "a", "b"
			if tc.requires == nil {
				tc.requires = []Requirement{Unit("a")}
			}
			c := graphCatalog(t, unitModule(tc.a), unitModule(tc.b), Define(Spec{Name: "report"}, newReporter))
			plan, err := c.Resolve(ServiceSpec{Name: "game", Requires: tc.requires, Defaults: tc.defaults}, tc.framework)
			if plan != nil || err == nil || strings.Contains(err.Error(), opt.region) {
				t.Fatalf("应拒绝声明且隐藏配置值，得到 %v", err)
			}
			for _, part := range append(tc.want, "game") {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("诊断缺少 %q，实际 %v", part, err)
				}
			}
		})
	}
}

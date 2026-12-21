package cmod_test

import (
	"fmt"
	"regexp"

	"github.com/ngnl47/tx/cmod"
	"github.com/ngnl47/tx/server"
)

type reviewOptions struct{ Pattern string }

func (reviewOptions) CModName() string { return "content-review" }

type review struct {
	cfg     reviewOptions
	blocked *regexp.Regexp
}

func newReview(cfg reviewOptions) (*review, error) { return &review{cfg: cfg}, nil }

func (r *review) Start(cmod.Context) error {
	rule, err := regexp.Compile(r.cfg.Pattern)
	if err != nil {
		return err
	}
	r.blocked = rule
	return nil
}

func (r *review) Checker() func(string) bool { return r.blocked.MatchString }

// 项目模组只依赖 cmod。项目入口把可用定义交给 server，构建时不会执行工厂或取得导出。
func ExampleDefine() {
	contentReview := cmod.Define(
		cmod.Spec{Name: "content-review"},
		newReview,
		cmod.Export("Blocked", (*review).Checker),
	)
	project := server.Project{CMods: []cmod.Registration{contentReview}}
	_, err := project.New(server.Config{AppID: "sample"}).Build()
	fmt.Println(err)
	// Output: <nil>
}

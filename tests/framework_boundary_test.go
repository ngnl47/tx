package tests

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCorePackagesDoNotDependOnFrameworkFacade(t *testing.T) {
	patterns := []string{
		"./change",
		"./component",
		"./internal/framework",
		"./lifecycle",
		"./meta",
		"./modules/...",
		"./protocol/...",
		"./storage/...",
	}
	for _, pattern := range patterns {
		for _, imported := range packageImports(t, pattern) {
			if imported == "github.com/ngnl47/tx/server" || strings.HasPrefix(imported, "github.com/ngnl47/tx/server/") ||
				imported == "github.com/ngnl47/tx/bee" || strings.HasPrefix(imported, "github.com/ngnl47/tx/bee/") ||
				imported == "github.com/ngnl47/tx/ant" || strings.HasPrefix(imported, "github.com/ngnl47/tx/ant/") {
				t.Fatalf("Core package %s depends on framework facade %s", pattern, imported)
			}
		}
	}
}

// 统一门面承载声明策略，内部实现保持朝向低层的依赖方向。
func TestUnifiedFacadeDoesNotDependOnLegacyFacades(t *testing.T) {
	for _, imported := range packageImports(t, "./server") {
		if imported == "github.com/ngnl47/tx/bee" || imported == "github.com/ngnl47/tx/ant" {
			t.Fatalf("统一门面反向依赖旧入口 %s", imported)
		}
	}
}

func packageImports(t *testing.T, pattern string) []string {
	t.Helper()
	command := exec.Command("go", "list", "-deps", pattern)
	command.Dir = filepath.Clean("..")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("go list %s: %v\n%s", pattern, err, output)
	}
	return strings.Fields(string(output))
}

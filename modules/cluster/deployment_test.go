package cluster

import (
	"os"
	"path/filepath"
	"testing"

	core "github.com/ngnl47/tx/internal/cluster"
)

func TestDeploymentSettings(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("DUE_ETC", "")
	t.Setenv("DUE_MODE", "")
	if err := os.Unsetenv("DUE_MODE"); err != nil {
		t.Fatal(err)
	}
	check := func(want core.ListenAddresses, release bool) {
		t.Helper()
		got, enabled, err := loadDeployment()
		if err != nil || got != want || enabled != release {
			t.Fatalf("监听地址=%+v，启用冷却=%v，错误=%v", got, enabled, err)
		}
	}
	check(core.ListenAddresses{}, false)
	if err := os.Mkdir("etc", 0700); err != nil {
		t.Fatal(err)
	}
	check(core.ListenAddresses{}, false)
	path := filepath.Join("etc", "etc.toml")
	const config = `mode = "release"
[cluster.gate]
addr = "localhost:0"
[cluster.node]
addr = "127.0.0.1:0"
[transport.grpc.server]
addr = "[::1]:0"
`
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	want := core.ListenAddresses{Gate: "localhost:0", Node: "127.0.0.1:0", Mesh: "[::1]:0"}
	check(want, true)
	t.Setenv("DUE_ETC", "etc")
	t.Setenv("DUE_MODE", "test")
	check(want, false)
	t.Setenv("DUE_ETC", path)
	t.Setenv("DUE_MODE", "pre-release")
	check(want, true)
	t.Setenv("DUE_MODE", "")
	check(want, false)
	t.Setenv("DUE_MODE", "unknown")
	if _, _, err := loadDeployment(); err == nil {
		t.Fatal("未知通信模式未被拒绝")
	}
	t.Setenv("DUE_MODE", "debug")
	if err := os.WriteFile(path, []byte("[cluster."), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadDeployment(); err == nil {
		t.Fatal("损坏的部署文件静默回退了默认监听")
	}
}

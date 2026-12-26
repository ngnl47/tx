package cluster

import (
	"os"
	"path/filepath"
	"testing"

	core "github.com/ngnl47/tx/internal/cluster"
)

func TestDeploymentSettings(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("TX_CLUSTER_CONFIG", "")
	// 遗留的部署环境不能再改变本次监听地址或阻止启动。
	t.Setenv("DUE_MODE", "unknown")
	t.Setenv("DUE_ETC", "retired.toml")
	check := func(want core.ListenAddresses) {
		t.Helper()
		got, err := loadDeployment()
		if err != nil || got != want {
			t.Fatalf("监听地址=%+v，错误=%v", got, err)
		}
	}
	check(core.ListenAddresses{})
	if err := os.Mkdir("etc", 0700); err != nil {
		t.Fatal(err)
	}
	check(core.ListenAddresses{})
	path := filepath.Join("etc", "etc.toml")
	const config = `mode = "retired"
[cluster.gate]
addr = "localhost:0"
[cluster.node]
addr = "127.0.0.1:0"
`
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	want := core.ListenAddresses{Gate: "localhost:0", Node: "127.0.0.1:0"}
	check(want)
	t.Setenv("TX_CLUSTER_CONFIG", "etc")
	check(want)
	t.Setenv("TX_CLUSTER_CONFIG", path)
	check(want)
	t.Setenv("TX_CLUSTER_CONFIG", "missing.toml")
	if _, err := loadDeployment(); err == nil {
		t.Fatal("显式指定的配置不存在时应当报错")
	}
	t.Setenv("TX_CLUSTER_CONFIG", path)
	if err := os.WriteFile(path, []byte("[cluster."), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDeployment(); err == nil {
		t.Fatal("损坏的部署文件静默回退了默认监听")
	}
}

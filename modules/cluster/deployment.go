package cluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/BurntSushi/toml"
	core "github.com/ngnl47/tx/internal/cluster"
)

// loadDeployment 在打开集群资源时只读一次通信部署配置。应用的环境选择和对外监听独立。
func loadDeployment() (listen core.ListenAddresses, release bool, err error) {
	type endpoint struct{ Addr string }
	var cfg struct {
		Mode      string
		Cluster   struct{ Gate, Node endpoint }
		Transport struct{ GRPC struct{ Server endpoint } }
	}

	path := os.Getenv("DUE_ETC")
	if path == "" {
		path = filepath.Join("etc", "etc.toml")
	} else if info, e := os.Stat(path); e != nil {
		return listen, false, fmt.Errorf("cluster: DUE_ETC: %w", e)
	} else if info.IsDir() {
		path = filepath.Join(path, "etc.toml")
	}
	// 缺省目录和空目录均可直接启动，已有文件的配置错误不能静默回退到其他网卡。
	if _, err := toml.DecodeFile(path, &cfg); err != nil && !errors.Is(err, os.ErrNotExist) {
		return listen, false, fmt.Errorf("cluster: %s: %w", path, err)
	}
	if mode, ok := os.LookupEnv("DUE_MODE"); ok {
		cfg.Mode = mode
	}
	switch cfg.Mode {
	case "", "debug", "test":
	case "release", "pre-release":
		release = true
	default:
		return listen, false, fmt.Errorf("cluster: unknown communication mode %q", cfg.Mode)
	}
	return core.ListenAddresses{
		Gate: cfg.Cluster.Gate.Addr,
		Node: cfg.Cluster.Node.Addr,
		Mesh: cfg.Transport.GRPC.Server.Addr,
	}, release, nil
}

package cluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/BurntSushi/toml"
	core "github.com/ngnl47/tx/internal/cluster"
)

// loadDeployment 在首次需要监听时读取实例级部署配置。应用的环境选择和对外监听独立。
func loadDeployment() (listen core.ListenAddresses, err error) {
	type endpoint struct{ Addr string }
	var cfg struct {
		Cluster struct{ Gate, Node endpoint }
	}

	path := os.Getenv("TX_CLUSTER_CONFIG")
	if path == "" {
		path = filepath.Join("etc", "etc.toml")
	} else if info, e := os.Stat(path); e != nil {
		return listen, fmt.Errorf("cluster: TX_CLUSTER_CONFIG: %w", e)
	} else if info.IsDir() {
		path = filepath.Join(path, "etc.toml")
	}
	// 缺省目录和空目录均可直接启动，已有文件的配置错误不能静默回退到其他网卡。
	if _, err := toml.DecodeFile(path, &cfg); err != nil && !errors.Is(err, os.ErrNotExist) {
		return listen, fmt.Errorf("cluster: %s: %w", path, err)
	}
	return core.ListenAddresses{
		Gate: cfg.Cluster.Gate.Addr,
		Node: cfg.Cluster.Node.Addr,
	}, nil
}

// GateAddress 为同一次启动的 Gate 提供固定的内部投递地址。
func (w *OneWay) GateAddress() (string, error) {
	cfg, err := w.deployment()
	return cfg.Gate, err
}

package server

import (
	"context"
	"slices"

	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/cluster"
)

// clusterCMod 由一次 Build 创建。只有启动闭包选中 Cluster 时才打开共享资源。
type clusterCMod struct {
	config    cluster.Config
	unmarshal func([]byte, any) error
	failures  func(string) func(string)
	owner     *cluster.Owner
}

func (c *clusterCMod) configure(cfg Config) {
	c.config = cfg.Cluster
	c.config.Endpoints = slices.Clone(cfg.Cluster.Endpoints)
	c.unmarshal = cfg.NodeUnmarshal
	c.failures = cfg.NodeFailures
}

func (c *clusterCMod) Spec() CModSpec {
	// 联合部署先取得进程身份。独立宿主也可以只使用集群自己的成员登记。
	return CModSpec{ID: CModCluster, After: []CModID{CModDiscovery}}
}

func (c *clusterCMod) Start(runtime CModContext) error {
	owner, err := c.config.Open(runtime.Tasks())
	if err != nil {
		return err
	}
	c.owner = owner
	return nil
}

func (c *clusterCMod) Stop(context.Context) error {
	if c.owner == nil {
		return nil
	}
	err := c.owner.Close()
	c.owner = nil
	return err
}

func (view *contextView) CModCluster() *cluster.Resources {
	view.require(CModCluster)
	if view.cluster == nil || view.cluster.owner == nil {
		panic(framework.CapabilityError{Err: view.unavailable(CModCluster)})
	}
	return view.cluster.owner.Resources
}

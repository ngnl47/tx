package server

import (
	"context"
	"slices"

	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/cluster"
)

// clusterCMod 按服务实例创建，仅在该实例启用 Cluster 时打开资源。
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

func (c *clusterCMod) Spec() framework.CModSpec {
	// 联合部署先取得进程身份。独立宿主也可以只使用集群自己的成员登记。
	return framework.CModSpec{ID: toFrameworkCModID(CModCluster)}
}

func (c *clusterCMod) Validate(framework.CModContext) error {
	return c.config.Validate()
}

func (c *clusterCMod) Start(runtime framework.CModContext) error {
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

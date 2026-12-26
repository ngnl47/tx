package server

import (
	"context"
	"errors"
	"slices"

	"github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/framework"
	"github.com/ngnl47/tx/modules/cluster"
	"github.com/ngnl47/tx/modules/rpc"
)

// OneWayOptions 仅由接收 Actor 消息的服务显式配置。普通 oneway 依赖不创建 Actor 监听。
type OneWayOptions struct{ ReceiveActors bool }

func (OneWayOptions) CModName() string { return string(CModOneWay) }

type oneWayCMod struct {
	config      cluster.Config
	failures    func(string) func(string)
	owner       *cluster.OneWayOwner
	service     string
	failure     func(string)
	host        *entityHostCMod
	gateClient  func() rpc.Client
	shutdownErr error
}

func (c *oneWayCMod) configure(cfg Config) {
	c.config = cfg.Cluster
	c.config.Endpoints = slices.Clone(cfg.Cluster.Endpoints)
	c.failures = cfg.NodeFailures
}

func (c *oneWayCMod) Spec() framework.CModSpec {
	return framework.CModSpec{ID: framework.CModOneWay}
}

func (c *oneWayCMod) Validate(runtime framework.CModContext) error {
	directory, err := runtime.MemberDirectory()
	if err != nil {
		return err
	}
	// 联合宿主按首次公布使用的目录借用成员能力。
	c.config.DirectoryPrefix = directory.Prefix
	if directory.Prefix != "" {
		c.config.Endpoints = directory.Endpoints
	}
	return c.config.ValidateCommunication()
}

func (c *oneWayCMod) Start(runtime framework.CModContext) error {
	members := runtime.PrepareMembers()
	if c.failures != nil {
		c.failure = c.failures(c.service)
	}
	owner, err := c.config.OpenOneWay(runtime.Tasks(), members, runtime.Instance().ID, c.failure)
	if err != nil {
		if members != nil {
			return errors.Join(err, members.Close())
		}
		return err
	}
	if c.host != nil {
		var client rpc.Client
		if c.gateClient != nil {
			client = c.gateClient()
		}
		c.host.member, err = owner.AttachActors(c.host.actors.engine, c.host.locator.owner.Locations, client, c.failure)
		if err != nil {
			return errors.Join(err, owner.Close())
		}
	}
	c.owner = owner
	return nil
}

func (c *oneWayCMod) Open(ctx context.Context) error { return c.owner.Open(ctx) }

// 独立宿主只合并实际存在的 Actor 接收端点。受管实例随 Discovery 统一公布。
func publishActorInputs(ctx context.Context, selected []framework.Service) error {
	var inputs []*node.Node
	for _, svc := range selected {
		if input := svc.(*serviceAdapter).host.member; input != nil {
			inputs = append(inputs, input)
		}
	}
	if len(inputs) == 0 {
		return nil
	}
	return node.Publish(ctx, inputs...)
}

func (c *oneWayCMod) Stop(context.Context) error {
	if c.owner == nil {
		return nil
	}
	c.shutdownErr = errors.Join(c.ShutdownError(), c.owner.Close())
	c.owner = nil
	return nil
}

func (c *oneWayCMod) ShutdownError() error {
	if c.owner != nil && c.host != nil && c.host.member != nil {
		return c.host.member.HangError()
	}
	return c.shutdownErr
}

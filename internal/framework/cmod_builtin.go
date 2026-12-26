package framework

import (
	"context"

	"github.com/ngnl47/tx/cmod"
)

const (
	// CModLocator 独立提供权威绑定和正常退出记录。
	CModLocator      CModID = "locator"
	CModEntityHost   CModID = "entity-host"
	CModOneWay       CModID = "oneway"
	CModActorRuntime CModID = "actor-runtime"
	// CModRedisStorage 提供 Redis 文档读写与具名命令接口。
	CModRedisStorage CModID = "redis-storage"
	// CModMongoStorage 提供 Mongo 文档读写能力。
	CModMongoStorage CModID = "mongo-storage"
	// CModFusionStorage 组合 Redis 热数据、Mongo 冷数据与延迟回写能力。
	CModFusionStorage CModID = "fusion-storage"
	// CModRPC 提供本服务实例独占的 Unary 登记入口。
	CModRPC CModID = "rpc"
	// CModRPCClient 提供本服务实例的定向 Unary 调用能力。
	CModRPCClient CModID = "rpc-client"
	// CModDiscovery 提供 etcd 成员注册与发现。
	CModDiscovery CModID = "discovery"
	// CModSessionID 提供绑定 Discovery 运行身份的 SessionID 分配能力。
	CModSessionID CModID = "session-id"
)

type builtInCMod struct {
	spec     CModSpec
	validate func(CModContext) error
	start    func(CModContext) error
	drain    func(context.Context) error
	stop     func(context.Context) error
}

func (mod *builtInCMod) Spec() CModSpec { return mod.spec }

func (mod *builtInCMod) Validate(ctx CModContext) error {
	if mod.validate == nil {
		return nil
	}
	return mod.validate(ctx)
}

func (mod *builtInCMod) Start(ctx CModContext) error {
	if mod.start == nil {
		return nil
	}
	return mod.start(ctx)
}

func (mod *builtInCMod) Drain(ctx context.Context) error {
	if mod.drain == nil {
		return nil
	}
	return mod.drain(ctx)
}

func (mod *builtInCMod) Stop(ctx context.Context) error {
	if mod.stop == nil {
		return nil
	}
	return mod.stop(ctx)
}

// 进程统一协调发现租约与基于身份的发号器。
func (server *Server) processCMods(options RunOptions) map[CModID]CMod {
	return map[CModID]CMod{
		CModDiscovery: server.discoveryCMod(options.ObserveInstance),
		CModSessionID: server.sessionIDCMod(),
	}
}

func (inst *instanceRuntime) storageCMods() []CMod {
	return []CMod{inst.redisCMod(), inst.mongoCMod(), inst.fusionCMod()}
}

// BuiltinSpec 在实例声明和物理资源协调中使用同一套内置关系。
func BuiltinSpec(id CModID) cmod.Spec {
	spec := cmod.Spec{Name: string(id)}
	switch id {
	case CModOneWay:
		// 仅约束已启用的资源。发送 Tell 不需要主动选择定位、执行或 Unary。
		spec.After = []string{string(CModDiscovery), string(CModLocator), string(CModActorRuntime), string(CModEntityHost), string(CModRPCClient)}
	case CModEntityHost:
		spec.Requires = []cmod.Requirement{cmod.Require(string(CModLocator)), cmod.Require(string(CModActorRuntime))}
	case CModRPC:
		spec.After = []string{"discovery"}
	case CModFusionStorage:
		spec.Requires = []cmod.Requirement{cmod.Require("redis-storage"), cmod.Require("mongo-storage")}
	case CModRPCClient, CModSessionID:
		spec.Requires = []cmod.Requirement{cmod.Require("discovery")}
	case CModProcedure:
		spec.After = []string{"redis-storage", "mongo-storage", "fusion-storage"}
	}
	return spec
}

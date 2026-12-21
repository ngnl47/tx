package framework

import (
	"context"

	"github.com/ngnl47/tx/cmod"
)

const (
	// CModRedisStorage 提供 Redis 文档读写与具名命令接口。
	CModRedisStorage CModID = "redis-storage"
	// CModMongoStorage 提供 Mongo 文档读写能力。
	CModMongoStorage CModID = "mongo-storage"
	// CModFusionStorage 组合 Redis 热数据、Mongo 冷数据与延迟回写能力。
	CModFusionStorage CModID = "fusion-storage"
	// CModRPC 提供当前进程共享的 gRPC Host。
	CModRPC CModID = "rpc"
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

// 现有通信仍复用进程身份、RPC 监听和基于身份的发号器。
func (server *Server) processCMods(options RunOptions) map[CModID]CMod {
	return map[CModID]CMod{
		CModRPC:       server.rpcCMod(options),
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
	case "due-cluster":
		spec.After = []string{"discovery"}
	case "due-node":
		spec.Requires = []cmod.Requirement{cmod.Require("due-cluster")}
	case CModFusionStorage:
		spec.Requires = []cmod.Requirement{cmod.Require("redis-storage"), cmod.Require("mongo-storage")}
	case CModDiscovery:
		spec.After = []string{"rpc"}
	case CModSessionID:
		spec.Requires = []cmod.Requirement{cmod.Require("discovery")}
	case CModProcedure:
		spec.After = []string{"redis-storage", "mongo-storage", "fusion-storage"}
	}
	return spec
}

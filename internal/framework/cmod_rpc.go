package framework

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ngnl47/tx/component"
	"github.com/ngnl47/tx/internal/transport/grpctarget"
	"github.com/ngnl47/tx/internal/transport/grpcunary"
	"github.com/ngnl47/tx/lifecycle"
	"github.com/ngnl47/tx/modules/actor/call"
	txrpc "github.com/ngnl47/tx/modules/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 普通 Unary 与服务入口一起关闭。Actor 方法属于执行入口，已领取的输入
// 排空后，参与和 Node 相同的 Quiesce / WaitQuiesced 阶段。
type unaryHostCMod struct {
	inst    *instanceRuntime
	options RunOptions
	actors  *lifecycle.Ingress
}

func (m *unaryHostCMod) Spec() CModSpec { return CModSpec{ID: CModRPC} }

// admitUnary 只接纳已公布、指向本实例的业务方法。Handler 退出归还工作，
// 后续编码与响应发送由宿主独立等待。封闭入站不影响同实例的出站能力。
func (m *unaryHostCMod) admitUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	inst := m.inst
	if !grpctarget.Matches(ctx, inst.id) {
		return nil, status.Error(codes.Unavailable, "rpc: target instance changed")
	}
	gate := inst.rpcIngress.Load()
	if gate != nil && call.IsActorService(info.Server) {
		gate = m.actors
	}
	if gate == nil || gate.BeginWork() != nil {
		return nil, status.Error(codes.Unavailable, "rpc: instance not accepting requests")
	}
	defer gate.EndWork()
	return handler(inst.provider.bindIncoming(ctx), req)
}

func (m *unaryHostCMod) Start(CModContext) error {
	inst, options := m.inst, m.options
	address := strings.TrimSpace(options.InstanceEndpoint)
	if advertised := strings.TrimSpace(options.ServiceEndpoints[inst.name]["rpc"]); advertised != "" {
		address = advertised
	}
	listen := strings.TrimSpace(options.RPCListen)
	if listen == "" {
		listen = address
	}
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	_, opts := grpcunary.Options(inst.config.UnaryMetrics)
	opts = append(opts, grpc.ChainUnaryInterceptor(m.admitUnary, grpcunary.Recover))
	host, err := txrpc.NewHost(listen, opts...)
	if err != nil {
		return err
	}
	m.actors = lifecycle.NewIngress(inst.lifecycle)
	inst.rpc = host
	inst.instanceMu.Lock()
	inst.rpcEndpoint = publishedAddress(address, host.Endpoint())
	inst.instanceMu.Unlock()
	return nil
}

func (m *unaryHostCMod) Quiesce(context.Context) error {
	m.actors.BeginDrain()
	return nil
}

func (m *unaryHostCMod) WaitQuiesced(ctx context.Context) error {
	return m.actors.WaitContext(ctx)
}

func (m *unaryHostCMod) Stop(ctx context.Context) error {
	if m.inst.rpc == nil {
		return nil
	}
	return rpcStopResult(ctx, m.inst.rpc.Stop(ctx))
}

func (inst *instanceRuntime) rpcClientCMod() CMod {
	return &builtInCMod{
		spec: CModSpec{ID: CModRPCClient},
		start: func(CModContext) error {
			if inst.directory == nil {
				return fmt.Errorf("framework: %s 缺少 RPC 实例目录", inst.name)
			}
			opts, _ := grpcunary.Options(inst.config.UnaryMetrics)
			inst.rpcClient = txrpc.NewClient(inst.directory, opts...)
			return nil
		},
		// 逆依赖排水到达客户端时，调用者已完成最后一次合法出站。
		drain: func(ctx context.Context) error {
			return inst.rpcClient.Drain(ctx)
		},
		stop: func(ctx context.Context) error {
			if inst.rpcClient == nil {
				return nil
			}
			return rpcStopResult(ctx, inst.rpcClient.Close(ctx))
		},
	}
}

// 仅等待被中断时保留依赖。已完成的释放不因观察者随后超时而重做。
func rpcStopResult(ctx context.Context, err error) error {
	if err != nil && errors.Is(err, ctx.Err()) {
		return errors.Join(component.ErrStopDeferred, err)
	}
	return err
}

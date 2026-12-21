package mesh

import (
	"context"
	"slices"

	"google.golang.org/grpc"
)

// BindRegistrar 将 Unary 方法的接收上下文绑定到登记方。共享监听与独立 Node 使用同一规则。
// 生成的描述符会在连续启动及组合部署中复用，只包装本次登记的副本。
func BindRegistrar(r grpc.ServiceRegistrar, bind func(context.Context) context.Context) grpc.ServiceRegistrar {
	if bind == nil {
		return r
	}
	return scopedRegistrar{r, bind}
}

type scopedRegistrar struct {
	grpc.ServiceRegistrar
	bind func(context.Context) context.Context
}

func (r scopedRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	local := *desc
	local.Methods = slices.Clone(desc.Methods)
	for i, method := range local.Methods {
		local.Methods[i].Handler = func(s any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			return method.Handler(s, r.bind(ctx), dec, interceptor)
		}
	}
	r.ServiceRegistrar.RegisterService(&local, impl)
}

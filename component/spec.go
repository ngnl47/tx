package component

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ID 是组件在一个生命周期宿主内的稳定身份。
type ID string

func validateID(id ID) error {
	value := string(id)
	if strings.TrimSpace(value) == "" {
		return errors.New("component: ID is empty")
	}
	if strings.TrimSpace(value) != value {
		return fmt.Errorf("component: ID %q contains surrounding whitespace", value)
	}
	return nil
}

// Starter 是资源所有者的最小契约。依赖在构造时传入，后台任务通过 Context.Tasks 登记。
type Starter interface {
	Start(Context) error
}

// Validator 在任何资源启动前校验构造参数，不接收任务入口或运行时能力。
type Validator interface {
	Validate() error
}

// Drainer 在根生命周期仍有效时停止入口或冲刷状态。
type Drainer interface {
	Drain(context.Context) error
}

// Stopper 释放组件持有的物理资源。Stop 必须幂等。
// 只有实际未完成、需要保留依赖重试时返回包含 ErrStopDeferred 的错误；
// 其他错误表示关闭已结束但结果有误，宿主记录后继续关闭依赖。
type Stopper interface {
	Stop(context.Context) error
}

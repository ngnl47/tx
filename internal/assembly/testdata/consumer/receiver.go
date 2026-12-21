// Package consumer 提供位于另一个 Go 包的能力使用者。
package consumer

import "github.com/ngnl47/tx/cmod"

// Receiver 用不同字段类型尝试借用私有视图。
type Receiver[T any] struct {
	CMods struct{ View T }
}

func (*Receiver[T]) Start(cmod.Context) error {
	panic("跨包借用私有能力应在启动前被拒绝")
}

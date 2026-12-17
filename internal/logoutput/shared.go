// Package logoutput 让接入同一进程出口的日志适配器读取装配后才确定的资源字段。
package logoutput

import (
	"log/slog"
	"sync/atomic"
)

// Shared 绑定到本轮装配的原始 Handler，不跟随其他进程或测试替换的默认记录器。
type Shared struct {
	slog.Handler
	bound atomic.Pointer[slog.Handler]
}

// Bind 发布已经预绑定资源的根 Handler。旧清理不能撤掉后续装配。
func (s *Shared) Bind(root slog.Handler) func() {
	previous := s.bound.Swap(&root)
	return func() { s.bound.CompareAndSwap(&root, previous) }
}

// Current 返回当前根出口，登记实例前使用初始配置。
func (s *Shared) Current() slog.Handler {
	if h := s.bound.Load(); h != nil {
		return *h
	}
	return s.Handler
}

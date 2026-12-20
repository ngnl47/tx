// Package transport 定义接入帧和集群传输共用的错误，不依赖宿主及业务运行时。
package transport

import "errors"

var (
	ErrInvalidArgument = errors.New("invalid argument")
	ErrInvalidMessage  = errors.New("invalid message")
	ErrMessageTooLarge = errors.New("message too large")
	ErrRouteOverflow   = errors.New("route overflow")
	ErrSeqOverflow     = errors.New("seq overflow")
	ErrNotFoundSession = errors.New("not found session")
	ErrUnknownError    = errors.New("unknown error")
)

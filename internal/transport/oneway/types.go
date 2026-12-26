// Package oneway 定义集群单向投递的通信契约。
package oneway

import (
	"github.com/ngnl47/tx/internal/transport"
	"math"
)

// Session 标识下行目标使用物理连接 ID 还是用户 ID。
type Session byte

const (
	Conn Session = 1
	User Session = 2
)

// Event 是 Gate 向订阅方投递的连接事件。
type Event = transport.Event

const (
	Connected    Event = 1
	Reconnected  Event = 2
	Disconnected Event = 3
)

// 频道字节数和组播目标数量分别占一字节、两字节。
const (
	MaxChannelBytes = math.MaxUint8
	MaxTargets      = math.MaxUint16
)

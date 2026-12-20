package actor

import (
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/node"
	"github.com/ngnl47/tx/internal/transport/drpc"
)

// Node 由宿主按服务借出。装配阶段登记静态方法和服务，开放后使用寻址、投递和调用能力。
type Node = node.View
type Target = link.Target
type Session = drpc.Session
type GateSender = node.GateSender

const (
	Conn         = drpc.Conn
	User         = drpc.User
	Connected    = drpc.Connected
	Disconnected = drpc.Disconnected
)

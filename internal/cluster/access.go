package cluster

import (
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/cluster/locator"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/packet"
)

// ListenAddresses 是一次集群启动使用的内部监听地址。空地址由监听层分配动态端口。
type ListenAddresses struct{ Gate, Node string }

// Access 由实例资源的公开视图嵌入。原生句柄仅供 tx 内部装配，外部没有对应的访问方法。
type Access struct {
	oneway      *link.OneWay
	directory   *membership.Handle
	codec       *packet.Codec
	connections int
}

func NewAccess(w *link.OneWay, r *membership.Handle, c *packet.Codec, connections int) Access {
	return Access{oneway: w, directory: r, codec: c, connections: connections}
}

type borrower interface{ access() *Access }

func (a *Access) access() *Access { return a }

func OneWay(r borrower) *link.OneWay        { return r.access().oneway }
func Members(r borrower) *membership.Handle { return r.access().directory }
func ConnectionsPerTarget(r borrower) int   { return r.access().connections }
func Codec(r borrower) *packet.Codec        { return r.access().codec }

// Position 只嵌入 Locator 的借用视图。单向传输不隐式授予定位能力。
type Position struct{ native *locator.Locator }

func NewPosition(l *locator.Locator) Position                             { return Position{native: l} }
func (p *Position) position() *locator.Locator                            { return p.native }
func Locator(r interface{ position() *locator.Locator }) *locator.Locator { return r.position() }

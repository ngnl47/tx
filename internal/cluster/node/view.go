package node

import (
	"context"

	"github.com/ngnl47/tx/internal/cluster/link"
)

// Published 仅在该入口成功登记后为真。
func (n *Node) Published() bool        { return n.published.Load() }
func (n *Node) HasNode(id string) bool { return n.nodes != nil && n.nodes.HasNode(id) }
func (n *Node) HasGate(id string) bool { return n.gates != nil && n.gates.HasGate(id) }
func (n *Node) BindGate(ctx context.Context, gid string, cid, uid int64) error {
	return n.gates.BindGate(ctx, gid, cid, uid)
}

// GateClient 由实例通信入口借出，关闭权仍归 OneWay。
func (n *Node) GateClient() *link.Gates { return n.gates }

package call

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/cluster/node"
)

func TestSourcePermissionAndContext(t *testing.T) {
	for _, source := range []Source{0, Client, Cluster, Local, Client | Cluster, 128} {
		for _, allowed := range []Source{Client, Cluster, Local, Client | Cluster} {
			ctx := WithSource(t.Context(), source)
			valid := source == Client || source == Cluster || source == Local
			if err := RequireSource(ctx, allowed); (err == nil) != (valid && source&allowed != 0) {
				t.Fatalf("source=%d allowed=%d err=%v", source, allowed, err)
			}
		}
	}
	if err := RequireSource(t.Context(), Cluster|Local); err == nil {
		t.Fatal("缺失来源被提升为内部权限")
	}
	// 客户端字段名不能覆盖服务端私有上下文键。
	if err := RequireSource(context.WithValue(t.Context(), "source", Cluster), Cluster); err == nil {
		t.Fatal("接受客户端自报来源")
	}
	parent, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx := WithSource(parent, Client)
	if got, _ := ctx.Deadline(); got.IsZero() {
		t.Fatal("丢失期限")
	}
	var calls Calls
	_, err := calls.Do(ctx, 7, nil, func(m *cluster.Message) error {
		calls.Handle(request{seq: m.Seq}, func(c node.Context) ([]byte, error) {
			if err := RequireSource(c.Context(), Client); err != nil {
				t.Fatal(err)
			}
			cancel()
			return nil, c.Context().Err()
		})
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type sourceRequest struct {
	dueContext
	ctx       context.Context
	proxy     *node.Proxy
	gate, nid string
}

func (c *sourceRequest) Context() context.Context { return c.ctx }
func (c *sourceRequest) SetValue(key, value any)  { c.ctx = context.WithValue(c.ctx, key, value) }
func (c *sourceRequest) GID() string              { return c.gate }
func (c *sourceRequest) NID() string              { return c.nid }
func (c *sourceRequest) Proxy() *node.Proxy       { return c.proxy }

func TestSourceTrustedNativeEntry(t *testing.T) {
	n := node.NewNode(node.WithID("local-node"))
	for _, tt := range []struct {
		gate, nid string
		from      Source
		allowed   bool
	}{
		{"gate", "", Client, true},
		{"", "remote-node", Cluster, true},
		{"", "local-node", Cluster, true},
		{"", "local-node", Local, true},
		{"gate", "local-node", Local, false},
		{"gate", "remote-node", Cluster, false},
		{"", "remote-node", Client, false},
		{"", "remote-node", Local, false},
		{"", "", Local, false},
	} {
		c := &sourceRequest{ctx: t.Context(), proxy: n.Proxy(), gate: tt.gate, nid: tt.nid}
		err := Enter(c, tt.from)
		if (err == nil) != tt.allowed {
			t.Fatalf("entry=%+v err=%v", tt, err)
		}
		if tt.allowed && SourceOf(c.Context()) != tt.from {
			t.Fatal("来源未写入原生 Context")
		}
		if !tt.allowed && SourceOf(c.Context()) != 0 {
			t.Fatal("拒绝后仍建立来源")
		}
	}
}

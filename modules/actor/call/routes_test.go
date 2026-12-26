package call

import (
	"errors"
	"testing"

	"github.com/ngnl47/tx/internal/actorruntime"
	"github.com/ngnl47/tx/modules/actor"
)

type rejectionRequest struct {
	requestContext
	seq int32
	got actor.Message
}

func (r *rejectionRequest) Seq() int32 { return r.seq }
func (r *rejectionRequest) Reply(m actor.Message) error {
	r.got = m
	return nil
}

func TestPrepareGateRoutes(t *testing.T) {
	kind := new(actor.Kind)
	failed := errors.New("错误响应编码失败")
	if g, err := PrepareGateRoutes(kind, false, func(cause error) (actor.Message, error) {
		if cause == actorruntime.ErrActorMailboxFull {
			return actor.Message{}, failed
		}
		return actor.Message{Route: 9}, nil
	}); !errors.Is(err, failed) || g != nil {
		t.Fatalf("编码失败后仍可登记或丢失原因，routes=%v err=%v", g, err)
	}

	for _, tc := range []struct {
		bound   bool
		missing error
	}{{false, actorruntime.ErrNotFoundActor}, {true, actorruntime.ErrNotBindActor}} {
		buf := make([]byte, 0, 256)
		g, err := PrepareGateRoutes(kind, tc.bound, func(cause error) (actor.Message, error) {
			buf = append(buf[:0], cause.Error()...)
			return actor.Message{Route: 9, Data: buf}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		// 模拟项目编码器在装配后立即归还并复用缓冲。
		clear(buf[:cap(buf)])
		for _, seq := range []int32{41, 42} {
			r := &rejectionRequest{seq: seq}
			if err := g.reply(r, tc.missing); err != nil {
				t.Fatal(err)
			}
			if r.got.Seq != seq || r.got.Route != 9 || string(r.got.Data) != tc.missing.Error() || g.replies[tc.missing].Seq != 0 {
				t.Fatalf("bound=%t seq=%d 回复被覆盖或污染模板，got=%+v", tc.bound, seq, r.got)
			}
		}
	}
}

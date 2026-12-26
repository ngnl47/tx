package gate

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ngnl47/tx/internal/cluster/gatecmd"
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/discovery/membership"
	"github.com/ngnl47/tx/internal/transport/oneway"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Unary 确认命令在 Link 和 Gate 两端直接转换类型，枚举值必须与单向投递一致。
func TestGateCommandSessionKind(t *testing.T) {
	if gatecmd.Kind(oneway.Conn) != gatecmd.Kind_CONN || gatecmd.Kind(oneway.User) != gatecmd.Kind_USER {
		t.Fatal("确认命令与单向投递的 CID、UID 目标类型不一致")
	}
}

// 已进入邮箱委托的命令仍可能使用 Link。Gate 必须保留资源直至它真正返回。
func TestCloseWaitsForAdmittedCommand(t *testing.T) {
	f := setup(t)
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	f.Hooks.Push = func(context.Context, oneway.Session, int64, bool, []byte) (bool, error) {
		close(entered)
		<-release
		return true, nil
	}
	f.start(t)
	defer resume()
	target := link.Target{Kind: oneway.User, GID: f.ID, ID: 42}
	pushed, closed := make(chan error, 1), make(chan error, 1)
	go func() { pushed <- f.down.Push(f.ctx, target, link.Message{Route: 7}, false, true) }()
	wait(t, entered)
	go func() { closed <- f.g.Close() }()
	deadline := time.After(2 * time.Second)
	for f.g.current() != membership.Shut {
		select {
		case <-deadline:
			t.Fatal("物理接入未关闭")
		case <-time.After(time.Millisecond):
		}
	}
	if _, err := f.down.IsOnline(f.ctx, target); status.Code(err) != codes.Unavailable {
		t.Fatal("已关闭的 Gate 接纳了新命令", err)
	}
	select {
	case err := <-closed:
		t.Fatal("仍有在途命令时 Gate 已退出", err)
	default:
	}
	resume()
	check(t, wait(t, pushed))
	check(t, wait(t, closed))
}

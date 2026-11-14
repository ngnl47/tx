package agent

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ngnl47/tx/modules/msgq"
)

func TestConnectionCloseKeepsMailboxFailureVisible(t *testing.T) {
	if !normalConnectionClose(context.Background(), fmt.Errorf("read: %w", context.Canceled)) {
		t.Fatal("单纯取消应作为正常关闭")
	}
	err := fmt.Errorf("session: %w", errors.Join(context.Canceled, msgq.ErrRouteUnavailable))
	if normalConnectionClose(context.Background(), err) {
		t.Fatal("取消不能掩盖同时发生的邮箱传输失败")
	}
}

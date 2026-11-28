package msgq

import (
	"errors"
	"testing"
)

// Due 批量委托逐 SID 调用本地邮箱；部分溢出不能回滚或重投健康邮箱。
func TestBroadcastPreservesPartialDelivery(t *testing.T) {
	for _, budget := range []bool{false, true} {
		name := "单SID上限"
		if budget {
			name = "实例预算"
		}
		t.Run(name, func(t *testing.T) {
			o := ServerOptions{InstanceID: "gate", Store: &testSessionStore{}, MaxBacklogMessages: 1}
			if budget {
				o.MaxBacklogMessages = 10
				o.MaxTotalBacklogBytes = 256
			}
			box, err := NewServer(o)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := box.Stop(t.Context()); err != nil {
					t.Error(err)
				}
			})
			headers := []SessionHeader{{RoleID: 47, SessionID: 11, ConnectionID: 1}, {RoleID: 48, SessionID: 12, ConnectionID: 2}}
			for _, h := range headers {
				if err := box.Init(t.Context(), InitRequest{Header: h}); err != nil {
					t.Fatal(err)
				}
				if err := box.JoinTopics(t.Context(), TopicRequest{Header: h, Topics: []string{"both"}}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := box.PubSession(t.Context(), 11, make([]byte, 64)); err != nil {
				t.Fatal(err)
			}
			if budget {
				if _, err := box.PubSession(t.Context(), 12, make([]byte, 64)); err != nil {
					t.Fatal(err)
				}
			}
			body := make([]byte, 32)
			result, err := box.BroadcastTopic(t.Context(), BroadcastTopicRequest{Topic: "both", Payload: body})
			if !errors.Is(err, ErrDownMsgOverflow) || result != (BroadcastResult{Attempted: 2, Delivered: 1, Overflowed: 1}) {
				t.Fatalf("部分接纳: %+v %v", result, err)
			}
			survivors := 0
			for _, h := range headers {
				m, err := box.Fetch(t.Context(), FetchRequest{Header: h})
				if errors.Is(err, ErrSessionOffline) {
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				survivors++
				if budget {
					if err := box.Confirm(t.Context(), ConfirmRequest{Header: h, Ack: m.Seq}); err != nil {
						t.Fatal(err)
					}
					m, err = box.Fetch(t.Context(), FetchRequest{Header: h})
					if err != nil {
						t.Fatal(err)
					}
				}
				if string(m.Payload) != string(body) {
					t.Fatalf("健康邮箱消息: %+v", m)
				}
				if err := box.Confirm(t.Context(), ConfirmRequest{Header: h, Ack: m.Seq}); err != nil {
					t.Fatal(err)
				}
			}
			if survivors != 1 || box.ReplayBudgetUsed() != 0 {
				t.Fatalf("健康会话=%d 剩余额度=%d", survivors, box.ReplayBudgetUsed())
			}
		})
	}
}

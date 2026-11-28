package tests

import (
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"slices"
	"testing"
)

// 远端仅控制已有会话；业务发布、订阅和回放不得恢复独立邮箱传输。
func TestMsgQGRPCDescriptorOnlyControlsExistingSessions(t *testing.T) {
	methods := make([]string, len(msgqpb.SessionControlService_ServiceDesc.Methods))
	for i, m := range msgqpb.SessionControlService_ServiceDesc.Methods {
		methods[i] = m.MethodName
	}
	slices.Sort(methods)
	if !slices.Equal(methods, []string{"InspectSession", "TerminateLogicalSession"}) {
		t.Fatalf("远端邮箱仍开放非会话控制入口: %v", methods)
	}
	if len(msgqpb.SessionControlService_ServiceDesc.Streams) != 0 {
		t.Fatal("远端邮箱仍开放流式入口")
	}
}

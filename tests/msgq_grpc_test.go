package tests

import (
	"testing"

	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
)

// 查询直接读取权威许可。远端仅允许撤销指定 SID，不承载下行、订阅或回放。
func TestMsgQGRPCDescriptorOnlyControlsExistingSessions(t *testing.T) {
	desc := &msgqpb.SessionControlService_ServiceDesc
	if len(desc.Methods) != 1 || desc.Methods[0].MethodName != "TerminateLogicalSession" {
		t.Fatalf("远端邮箱控制方法不符合约定: %v", desc.Methods)
	}
	if len(desc.Streams) != 0 {
		t.Fatal("远端邮箱仍开放流式入口")
	}
}

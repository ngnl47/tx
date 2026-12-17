package redis

import (
	"strings"
	"testing"
)

func TestTaskLuaScriptsNameProtocolValues(t *testing.T) {
	for name, body := range map[string]string{
		"enqueue":  enqueueScript,
		"complete": completeScript,
		"retry":    retryScript,
	} {
		if !strings.Contains(body, `local RESULT_OK = "ok"`) {
			t.Fatalf("%s 脚本缺少成功结果", name)
		}
		if name != "enqueue" && !strings.Contains(body, `local RESULT_STALE = "stale"`) {
			t.Fatalf("%s 脚本缺少租约失效结果", name)
		}
	}
	if !strings.Contains(enqueueScript, `local RESULT_LEASED = "leased"`) {
		t.Fatal("登记脚本缺少已领取结果")
	}
	if !strings.Contains(claimScript, `return "[]"`) {
		t.Fatal("claim script must return an empty JSON array for an empty lease batch")
	}
	for name, body := range map[string]string{
		"enqueue":  enqueueScript,
		"claim":    claimScript,
		"complete": completeScript,
		"retry":    retryScript,
	} {
		if !strings.Contains(body, `local pendingKey = KEYS[6]`) {
			t.Fatalf("%s script missing leased follow-up key", name)
		}
	}
}

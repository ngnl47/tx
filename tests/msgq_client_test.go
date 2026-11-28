package tests

import (
	"reflect"

	"testing"

	"github.com/ngnl47/tx/modules/msgq"
)

func TestSessionClientDoesNotExposeConnectionClose(t *testing.T) {
	if _, exposed := reflect.TypeFor[msgq.SessionClient]().MethodByName("Close"); exposed {
		t.Fatal("借用的 SessionClient 不应暴露连接关闭权")
	}
}

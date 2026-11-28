package taskqueue

import (
	"encoding/json"
	"github.com/ngnl47/tx/modules/tasks"
	"reflect"
	"testing"
)

// 可靠任务保留实体与不透明业务正文，不携带易失的连接身份。
func TestTaskJSONPreservesMessage(t *testing.T) {
	want := tasks.Message{UID: 100000000001, Name: "role.Role.StorageProbe", Payload: []byte{0, 255, 42}}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got tasks.Message
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("got=%+v", got)
	}
}

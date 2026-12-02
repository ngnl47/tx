package tests

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"github.com/ngnl47/tx/protocol/bon"
)

// 有序 document 夹具允许重复字段；不借助 map 随机遍历制造输入。
func bonDocument(t *testing.T, fields ...any) []byte {
	t.Helper()
	out := []byte{8, byte(len(fields) / 2)}
	for _, v := range fields {
		b, err := bon.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b...)
	}
	return out
}

func TestBONDecodeDuplicateLastValue(t *testing.T) {
	type item struct {
		Count int32
		Name  string
	}
	var got struct{ Item *item }
	payload := bonDocument(t, "item", struct{ Count int32 }{1}, "item", struct{ Name string }{"A"})
	if err := bon.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got.Item == nil || *got.Item != (item{Name: "A"}) {
		t.Fatalf("重复字段不得合并: %+v", got.Item)
	}
	// 第一次类型不匹配被最后一次覆盖，不能提前返回错误。
	var scalar struct{ Count int32 }
	if err := bon.Unmarshal(bonDocument(t, "count", "bad", "count", int32(2)), &scalar); err != nil || scalar.Count != 2 {
		t.Fatalf("last wins: %+v %v", scalar, err)
	}
}

func TestBONDecodeUnknownStringReference(t *testing.T) {
	// unknown 字段引入的字符串索引 1 被后面的 known 引用。
	payload := []byte{8, 2, 5, 7, 'u', 'n', 'k', 'n', 'o', 'w', 'n', 5, 6, 's', 'h', 'a', 'r', 'e', 'd', 5, 5, 'k', 'n', 'o', 'w', 'n', 99, 1}
	var got struct{ Known string }
	if err := bon.Unmarshal(payload, &got); err != nil || got.Known != "shared" {
		t.Fatalf("引用丢失: %+v %v", got, err)
	}
	bad := bytes.Clone(payload)
	bad[len(bad)-1] = 99
	if err := bon.Unmarshal(bad, &got); err == nil {
		t.Fatal("未知字段仍须维护并校验引用表")
	}
}

func TestBONDecodeReuseBoundaries(t *testing.T) {
	type item struct {
		Count int32
		Name  string
	}
	ptr := &item{Count: 7, Name: "keep"}
	oldMap := map[string]int32{"old": 1}
	oldSlice := []int32{9}
	got := struct {
		Item    *item
		Values  map[string]int32
		List    []int32
		Missing int32
	}{ptr, oldMap, oldSlice, 8}
	payload := bonDocument(t, "item", struct{ Count int32 }{2}, "values", map[string]int32{}, "list", []int32{})
	if err := bon.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got.Item != ptr || ptr.Count != 2 || ptr.Name != "keep" || got.Missing != 8 {
		t.Fatalf("复用语义变化: %+v", got)
	}
	if got.Values == nil || len(got.Values) != 0 || got.List == nil || len(got.List) != 0 || oldMap["old"] != 1 || oldSlice[0] != 9 {
		t.Fatal("容器替换语义变化")
	}
	if err := bon.Unmarshal(bonDocument(t, "item", nil), &got); err != nil || got.Item != nil {
		t.Fatalf("null: %v", err)
	}
}

func TestBONDecodeFailureBoundaries(t *testing.T) {
	valid := bonDocument(t, "count", int32(2))
	for _, payload := range [][]byte{valid[:len(valid)-1], append(bytes.Clone(valid), 0)} {
		for _, count := range []int32{0, 9} {
			got := struct{ Count int32 }{count}
			if err := bon.Unmarshal(payload, &got); err == nil || got.Count != count {
				t.Fatalf("解析失败修改目标: %+v %v", got, err)
			}
		}
	}
	// 结构转换阶段可部分修改：数组第一个元素成功，第二个越界。
	payload, err := bon.Marshal([]int32{2, 300})
	if err != nil {
		t.Fatal(err)
	}
	got := [2]int8{}
	if err := bon.Unmarshal(payload, &got); err == nil || got != [2]int8{2, 0} {
		t.Fatalf("转换失败边界: %v %v", got, err)
	}
	// slice 在完整转换后替换；失败保留旧值。
	slice := []int8{9}
	if err := bon.Unmarshal(payload, &slice); err == nil || !reflect.DeepEqual(slice, []int8{9}) {
		t.Fatalf("slice 失败: %v %v", slice, err)
	}
}

func TestBONDecodeOwnsInput(t *testing.T) {
	payload, err := bon.Marshal(struct {
		Text string
		Raw  []byte
	}{"hello", []byte{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Text string
		Raw  []byte
	}
	if err := bon.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	clear(payload)
	if got.Text != "hello" || !bytes.Equal(got.Raw, []byte{1, 2, 3}) {
		t.Fatal("结果借用了输入")
	}
}

func TestBONDecodeTypedMatchesGeneric(t *testing.T) {
	// 与仍服务动态目标/复用目标的通用解析、赋值路径比较成功结果。
	for name, value := range bonBaselineSamples() {
		t.Run(name, func(t *testing.T) {
			payload, err := bon.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			var generic any
			if err := bon.Unmarshal(payload, &generic); err != nil {
				t.Fatal(err)
			}
			want := reflect.New(reflect.TypeOf(value))
			if err := bon.DecodeValue(generic, want.Interface()); err != nil {
				t.Fatal(err)
			}
			got := reflect.New(reflect.TypeOf(value))
			if err := bon.Unmarshal(payload, got.Interface()); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Interface(), want.Interface()) {
				t.Fatal("强类型路径与通用路径不一致")
			}
		})
	}
}

func TestBONDecodeEmbeddedPointerAndUnknownValidation(t *testing.T) {
	type Fields struct {
		A int32
		B int32
	}
	var got struct{ *Fields }
	if err := bon.Unmarshal(bonDocument(t, "a", int32(1), "b", int32(2)), &got); err != nil || got.Fields == nil || *got.Fields != (Fields{1, 2}) {
		t.Fatalf("嵌入指针: %+v %v", got.Fields, err)
	}
	// 未知字段里有非法值类型，不能因为不赋值而接受它。
	payload := []byte{8, 1, 5, 1, 'x', 255}
	var target struct{ Count int32 }
	if err := bon.Unmarshal(payload, &target); err == nil {
		t.Fatal("接受了未知字段中的非法类型")
	}
}

func TestBONDecodeMissingPreservesNegativeZero(t *testing.T) {
	got := struct{ Value float64 }{math.Copysign(0, -1)}
	if err := bon.Unmarshal([]byte{8, 0}, &got); err != nil {
		t.Fatal(err)
	}
	if !math.Signbit(got.Value) {
		t.Fatal("缺失字段丢失负零符号")
	}
}

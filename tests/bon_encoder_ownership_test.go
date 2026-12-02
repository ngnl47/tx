package tests

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"github.com/ngnl47/tx/protocol/bon"
)

func TestBONMarshalOwnsOutput(t *testing.T) {
	for _, size := range []int{0, 3, 4096} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			input := bytes.Repeat([]byte{42}, size)
			first, err := bon.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			snapshot := bytes.Clone(first)
			for i := range input {
				input[i] = 7
			}
			second, err := bon.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(first, snapshot) {
				t.Fatal("后续编码或输入修改污染了已返回字节")
			}
			secondSnapshot := bytes.Clone(second)
			first[0] ^= 0xff
			first = append(first, bytes.Repeat([]byte{9}, 8192)...)
			if !bytes.Equal(second, secondSnapshot) {
				t.Fatal("修改前次输出污染了后次输出")
			}
			for _, value := range input {
				if value != 7 {
					t.Fatal("输出与输入共享内存")
				}
			}
		})
	}
}

func TestBONBinaryNamedTypesAndArrays(t *testing.T) {
	type octet uint8
	type blob []octet
	array := [3]octet{0, 1, 255}
	for _, value := range []any{[]byte{0, 1, 255}, blob{0, 1, 255}, array, &array} {
		encoded, err := bon.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(encoded, []byte{7, 3, 0, 1, 255}) {
			t.Fatalf("%T: binary layout %v", value, encoded)
		}
	}
	for _, value := range []any{[]byte(nil), blob(nil)} {
		encoded, err := bon.Marshal(value)
		if err != nil || !bytes.Equal(encoded, []byte{0}) {
			t.Fatalf("%T: nil %v, %v", value, encoded, err)
		}
	}
}

func TestBONMapIterationKeepsKeyAndStringReferences(t *testing.T) {
	type key int32
	type label string
	for _, value := range []any{
		map[key]string{-1: "重复", 2: "重复", 3: "2"},
		map[label]string{"重复": "重复", "second": "重复"},
		map[string]int32{}, map[key]string(nil), map[bool]int{true: 1},
	} {
		encoded, err := bon.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		target := reflect.New(reflect.TypeOf(value))
		if err := bon.Unmarshal(encoded, target.Interface()); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(target.Elem().Interface(), value) {
			t.Fatalf("%T: map 语义不一致", value)
		}
	}
	if _, err := bon.Marshal(map[float64]int{1.5: 1}); err == nil {
		t.Fatal("不支持的 map key 应报错")
	}
}

func BenchmarkBONBytesEncode(b *testing.B) {
	for _, size := range []int{32, 4096} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			value := bytes.Repeat([]byte{42}, size)
			b.ReportAllocs()
			for b.Loop() {
				var err error
				benchmarkBONPayload, err = bon.Marshal(value)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

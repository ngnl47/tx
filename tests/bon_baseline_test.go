package tests

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/ngnl47/tx/protocol/bon"
)

// 基线夹具只描述通信数据，不依赖应用工程或持久化运行时。
type baselineItem struct {
	ItemID   int32 `msgpack:"itemId"`
	Quantity int64 `msgpack:"quantity"`
}
type baselineBag struct {
	Reward *baselineItem           `msgpack:"reward"`
	Items  map[int32]*baselineItem `msgpack:"items"`
}
type baselineMember struct {
	RoleID int64  `msgpack:"roleId"`
	Rank   int32  `msgpack:"rank"`
	Score  int64  `msgpack:"score"`
	Name   string `msgpack:"name"`
}
type baselineRank struct {
	List   []*baselineMember `msgpack:"list"`
	MyRank *baselineMember   `msgpack:"myRank"`
}
type baselinePVP struct {
	RoomID int64 `msgpack:"roomId"`
}
type baselineEdge struct {
	Zero    int32           `msgpack:"zero"`
	Limit   int64           `msgpack:"limit"`
	Raw     []byte          `msgpack:"raw"`
	Nil     *baselineItem   `msgpack:"nil"`
	Empty   []*baselineItem `msgpack:"empty"`
	Missing []*baselineItem `msgpack:"missing"`
	Text    string          `msgpack:"text"`
	Again   string          `msgpack:"again"`
}

func bonBaselineSamples() map[string]any {
	samples := map[string]any{"PVP": baselinePVP{470001}, "Edge": baselineEdge{Limit: 9007199254740991, Raw: []byte{0, 1, 255}, Empty: []*baselineItem{}, Text: "重复中文", Again: "重复中文"}}
	for _, n := range []int{1, 100} {
		items := make(map[int32]*baselineItem, n)
		list := make([]*baselineMember, n)
		for i := 0; i < n; i++ {
			items[int32(1001+i)] = &baselineItem{int32(1001 + i), int64(i + 1)}
			list[i] = &baselineMember{int64(470001 + i), int32(i + 1), int64(10000 - i), "重复名称"}
		}
		samples[fmt.Sprintf("Bag%d", n)] = baselineBag{items[1001], items}
		samples[fmt.Sprintf("Rank%d", n)] = baselineRank{list, list[0]}
	}
	return samples
}

// TestBONCrossLanguageBaseline 与 txclient 的独立 TS 编解码器交换字节。
// 默认不依赖 Node；跨语言入口显式传临时文件与方向，不向仓库写运行产物。
func TestBONCrossLanguageBaseline(t *testing.T) {
	path := os.Getenv("TX_BON_EXCHANGE_FILE")
	if path == "" {
		t.Skip("由 txclient BON 跨语言测试提供临时交换文件")
	}
	samples := bonBaselineSamples()
	if os.Getenv("TX_BON_EXCHANGE_MODE") == "encode" {
		out := map[string]string{}
		for name, value := range samples {
			b, err := bon.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			out[name] = hex.EncodeToString(b)
		}
		b, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var input map[string]string
	if err = json.Unmarshal(raw, &input); err != nil {
		t.Fatal(err)
	}
	if len(input) != len(samples) {
		t.Fatalf("样本数不符：%d", len(input))
	}
	for name, want := range samples {
		b, err := hex.DecodeString(input[name])
		if err != nil {
			t.Fatal(err)
		}
		got := reflect.New(reflect.TypeOf(want))
		if err = bon.Unmarshal(b, got.Interface()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !reflect.DeepEqual(got.Elem().Interface(), want) {
			t.Fatalf("%s: TS→Go 语义不一致", name)
		}
	}
}

func BenchmarkBONBaseline(b *testing.B) {
	for _, name := range []string{"PVP", "Bag1", "Bag100", "Rank1", "Rank100", "Edge"} {
		value := bonBaselineSamples()[name]
		payload, err := bon.Marshal(value)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name+"/Encode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var err error
				benchmarkBONPayload, err = bon.Marshal(value)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(payload)), "body-B")
		})
		b.Run(name+"/Decode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				target := reflect.New(reflect.TypeOf(value))
				if err := bon.Unmarshal(payload, target.Interface()); err != nil {
					b.Fatal(err)
				}
				bonBaselineDecoded = target.Interface()
			}
			b.ReportMetric(float64(len(payload)), "body-B")
		})
	}
}

var bonBaselineDecoded any

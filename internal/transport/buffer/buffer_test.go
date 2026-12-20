package buffer

import (
	"bytes"
	"sync"
	"testing"
)

func TestReservedHeadroom(t *testing.T) {
	for _, args := range [][2]int{{-1, 1}, {1, -1}, {int(^uint(0) >> 1), 1}, {0, 0}} {
		if Alloc(args[0], args[1]) != nil {
			t.Fatalf("接受了非法分配 %v", args)
		}
	}
	b := Alloc(16, 8)
	defer b.Release()
	if !b.Resize(4) || !b.Resize(16) || b.Resize(17) || b.Resize(-1) {
		t.Fatal("池容量或预留区错误")
	}
	copy(b.Bytes(), "body")
	if !b.Resize(4) {
		t.Fatal("缩短失败")
	}
	copy(b.Prepend(4), "head")
	if string(b.Bytes()) != "headbody" || b.Prepend(13) != nil {
		t.Fatal("回填破坏正文或越界")
	}
	if !b.Slide(4) || b.Prepend(1) != nil || b.Slide(-1) || b.Slide(5) || string(b.Bytes()) != "body" {
		t.Fatal("移动后的视图被覆盖")
	}
}

func TestSegmentedView(t *testing.T) {
	raw := []byte("abcdefgh")
	for split := 0; split <= len(raw); split++ {
		tail := Wrap(raw[split:])
		// 人工切在任意位置，包含空首段。
		b := Wrap(raw[:split])
		b.tail = tail
		for i := 0; i <= len(raw); i++ {
			for j := i; j <= len(raw); j++ {
				v := b.Slice(i, j)
				if !bytes.Equal(v, raw[i:j]) {
					t.Fatalf("切点 %d 范围 %d..%d 得到 %q", split, i, j, v)
				}
				if i < j && (j <= split || i >= split) && &v[0] != &raw[i] {
					t.Fatal("连续区间发生复制")
				}
			}
		}
		if b.Slice(-1, 1) != nil || b.Slice(0, 9) != nil || b.Slice(2, 1) != nil {
			t.Fatal("越界读取")
		}
		if b.VisitBytes(func([]byte) bool { return false }) {
			t.Fatal("分段访问没有及时停止")
		}
		if !b.Slide(5) || b.Len() != 3 || string(b.Bytes()) != "fgh" {
			t.Fatal("跨段移动错误")
		}
		var after []byte
		b.VisitBytes(func(v []byte) bool { after = append(after, v...); return true })
		if !bytes.Equal(after, raw[5:]) || !bytes.Equal(tail.Bytes(), raw[split:]) {
			t.Fatal("移动影响内层视图")
		}
		b.Release()
	}
}

// 用非池化正文检查引用交接，避免在最后一个使用者归还池化对象后读取它。
func TestConcurrentFanOut(t *testing.T) {
	const n = 16
	payload := Wrap([]byte("data"))
	message, h := Prefix(4, payload)
	copy(h, "head")
	message.Share(n + 1)
	if message.Slide(1) || message.Resize(1) {
		t.Fatal("共享帧发生写入")
	}
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			request, header := Prefix(1, message)
			header[0] = byte(i)
			defer request.Release()
			if data := request.Bytes(); data[0] != byte(i) || string(data[1:]) != "headdata" {
				t.Errorf("并发投递内容错误 %x", data)
			}
		})
	}
	wg.Wait()
	if payload.owners.Load() != 1 || message.owners.Load() != 1 || string(message.Bytes()) != "headdata" {
		t.Fatal("提前回收或遗漏释放")
	}
	message.Release()
	if payload.owners.Load() != 0 {
		t.Fatal("最后一份未释放下层正文")
	}
}

func TestSharedHeadroom(t *testing.T) {
	b := Alloc(8, 3)
	copy(b.Bytes(), "abc")
	b.Share(2)
	if b.Prepend(1) != nil {
		t.Fatal("共享缓冲不允许前插")
	}
	a, h := Prefix(4, b)
	copy(h, "head")
	if a == b || string(b.Bytes()) != "abc" {
		t.Fatal("覆盖共享正文")
	}
	a.Release()
	if string(b.Bytes()) != "abc" {
		t.Fatal("共享正文提前释放")
	}
	b.Release()
}

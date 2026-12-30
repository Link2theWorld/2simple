package wire

import (
	"bytes"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
)

func TestPack(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		var p []byte
		for len(p) < 300 {
			if n := 1 + r.IntN(200); r.IntN(2) == 0 {
				for range n {
					p = append(p, byte(r.Uint32()))
				}
			} else {
				i := r.IntN(len(helloDict))
				p = append(p, helloDict[i:min(i+n, len(helloDict))]...)
			}
		}
		q, err := unpack(pack(p))
		if err != nil || !bytes.Equal(p, q) {
			t.Fatal("压缩后还原不对", err)
		}
		var b bytes.Buffer
		w := NewRequestWriter(&b)
		w.Write(p)
		w.Write([]byte("后面的数据"))
		w.CloseWrite()
		got, err := io.ReadAll(NewReader(iotest.OneByteReader(&b)))
		if err != nil || !bytes.Equal(got, append(p, "后面的数据"...)) {
			t.Fatal("走一遍帧格式不对", err)
		}
	}
}

func TestUnpackGarbage(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for range 20000 {
		b := make([]byte, r.IntN(400))
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		if out, _ := unpack(b); len(out) > packMax {
			t.Fatal("解压出来太长")
		}
	}
}

// 设了 HELLO_DIR 就量一下真实握手能压到多少。
func TestPackRatio(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join(os.Getenv("HELLO_DIR"), "*.bin"))
	for _, f := range files {
		b, _ := os.ReadFile(f)
		t.Logf("%s %d -> %d", filepath.Base(f), len(b), len(pack(b)))
	}
}

package wire

import (
	"bytes"
	"crypto/rand"
	"io"
	mr "math/rand/v2"
	"testing"
	"testing/iotest"
)

func TestRoundTrip(t *testing.T) {
	for i := range 300 {
		src := make([]byte, mr.IntN(300<<10))
		rand.Read(src)
		var net bytes.Buffer
		w := NewWriter(&net)
		if i%2 == 0 {
			w = NewRequestWriter(&net)
		}
		for p := src; len(p) > 0; {
			n := min(len(p), 1+mr.IntN(40<<10))
			if m, err := w.Write(p[:n]); err != nil || m != n {
				t.Fatal(m, err)
			}
			p = p[n:]
		}
		w.CloseWrite()
		var in io.Reader = &net
		if i%3 == 0 && len(src) < 20<<10 {
			in = iotest.OneByteReader(in)
		}
		got, err := io.ReadAll(NewReader(in))
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("第 %d 轮对不上: %v %d/%d", i, err, len(got), len(src))
		}
	}
}

func TestTruncated(t *testing.T) {
	var net bytes.Buffer
	w := NewWriter(&net)
	w.Write([]byte("hello"))
	full := net.Len()
	w.CloseWrite()
	b := net.Bytes()
	for _, n := range []int{0, 1, 3, 6, full - 1, full, full + 2, len(b) - 1} {
		if _, err := io.ReadAll(NewReader(bytes.NewReader(b[:n]))); err == nil {
			t.Errorf("截断到 %d 字节居然没报错", n)
		}
	}
}

func TestHello(t *testing.T) {
	early := make([]byte, 1500)
	rand.Read(early)
	for _, e := range [][]byte{nil, early[:1], early} {
		h, err := Hello("example.com:443", e)
		if err != nil {
			t.Fatal(err)
		}
		target, got, err := ParseHello(h)
		if err != nil || target != "example.com:443" || !bytes.Equal(got, e) {
			t.Fatal(target, err)
		}
	}
	for _, h := range []string{"", "AA", "BWFi", "!!", "AWEA", "AWH__w"} {
		if _, _, err := ParseHello(h); err == nil {
			t.Errorf("%q 居然没报错", h)
		}
	}
}

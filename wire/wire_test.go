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

func TestTarget(t *testing.T) {
	h, _ := Hello("example.com:443", []byte("early"))
	r := bytes.NewReader(h)
	got, err := ReadTarget(r)
	rest, _ := io.ReadAll(r)
	if err != nil || got != "example.com:443" || string(rest) != "early" {
		t.Fatal(got, err, rest)
	}
}

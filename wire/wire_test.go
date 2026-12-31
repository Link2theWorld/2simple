package wire

import (
	"bytes"
	"crypto/rand"
	"io"
	mr "math/rand/v2"
	"slices"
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
	for _, h := range []Hello{{Target: "example.com:443", ID: [8]byte{1, 2, 3}, Room: 8}, {ID: [8]byte{9}, Up: true}} {
		got, err := ParseHello(h.String())
		if err != nil || got != h {
			t.Fatal(got, err)
		}
	}
	for _, h := range []string{"", "AA", "BWFi", "!!", "AWEA", "AAAAAAAAAAAA_w"} {
		if _, err := ParseHello(h); err == nil {
			t.Errorf("%q 居然没报错", h)
		}
	}
}

func TestExt(t *testing.T) {
	var net bytes.Buffer
	w := NewWriter(&net)
	w.Write([]byte("one"))
	w.Ext(Chunk, 7, []byte("two"), false)
	w.Write([]byte("three"))
	if !w.Keep() {
		t.Fatal("还没结束")
	}
	w.CloseWrite()
	w.Ext(Ack, 9, nil, true)
	if w.Ext(Ack, 10, nil, false) == nil || w.Keep() {
		t.Fatal("已经结束了还能发")
	}
	r := NewReader(&net)
	var seen []uint64
	r.OnExt = func(kind byte, at uint64, d []byte) error {
		seen = append(seen, uint64(kind), at, uint64(len(d)))
		return nil
	}
	got, err := io.ReadAll(r)
	if string(got) != "onethree" || err != nil {
		t.Fatalf("%q %v", got, err)
	}
	if err := r.Rest(); err != io.ErrUnexpectedEOF {
		t.Fatal(err)
	}
	if !slices.Equal(seen, []uint64{Chunk, 7, 3, Ack, 9, 0}) {
		t.Fatal(seen)
	}
}

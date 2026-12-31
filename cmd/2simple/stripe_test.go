package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"io"
	mr "math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Link2theWorld/2simple/wire"
)

type failAfter struct {
	net.Conn
	mu    sync.Mutex
	n     int
	delay int // 每次写最多等多少微秒
}

func (f *failAfter) Write(p []byte) (int, error) {
	f.mu.Lock()
	f.n -= len(p)
	bad := f.n < 0
	f.mu.Unlock()
	if bad {
		f.Conn.Close()
		return 0, errors.New("断了")
	}
	time.Sleep(time.Duration(mr.IntN(f.delay)) * time.Microsecond)
	return f.Conn.Write(p)
}

type slowReader struct{ r io.Reader }

func (s slowReader) Read(p []byte) (int, error) { return s.r.Read(p[:1+mr.IntN(len(p))]) }

// 一条隧道中途改成分路，帮忙的几条连接传到一半断掉，数据仍然要一字节不差。
func TestStripes(t *testing.T) {
	for i := range 8 {
		src := make([]byte, 8<<20+mr.IntN(16<<20))
		rand.Read(src)
		var tx, rx stripes
		a, b := net.Pipe()
		up, down := net.Pipe() // 收的一方往回报告用
		go func() {
			r := wire.NewReader(down)
			r.OnExt = func(kind byte, at uint64, d []byte) error { return tx.ext(&tx.main, kind, at, d) }
			io.Copy(io.Discard, r)
		}()
		go func() {
			w := wire.NewWriter(&failAfter{Conn: a, n: 1 << 30, delay: 6000})
			err := tx.forward(w, slowReader{bytes.NewReader(src)}, health{lossy: func() bool { return true }}, func(*sender) {
				for k := range 3 {
					x, y := net.Pipe()
					f := &failAfter{Conn: x, n: 1 << 30, delay: 300}
					if k > 0 && i%2 == 0 {
						f.n = mr.IntN(4 << 20)
					}
					go func() { tx.carry(wire.NewWriter(f), wire.NewReader(x), true); x.Close() }()
					go func() { rx.carry(wire.NewWriter(y), wire.NewReader(y), false); y.Close() }()
				}
			})
			if err != nil {
				t.Error(err)
			}
			w.CloseWrite()
			a.Close()
		}()
		var got bytes.Buffer
		split := false
		err := rx.collect(wire.NewReader(b), &got, func(in *receiver) { split = true; go in.acks(&rx.main, wire.NewWriter(up)) })
		if err != nil || !split || !bytes.Equal(got.Bytes(), src) {
			t.Fatalf("第 %d 轮：%v 分路 %v 收到 %d 应该 %d", i, err, split, got.Len(), len(src))
		}
		tx.wg.Wait()
	}
}

// 不管从 TCP 还是 UDP 进来的隧道，都要能知道线路丢不丢包，不然就不会分路。
func TestHealthOf(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	tcp := context.WithValue(t.Context(), connKey{}, newServConn(tls.Server(a, &tls.Config{})))
	udp := context.WithValue(t.Context(), lossKey{}, func() bool { return true })
	if f := healthOf(tcp); f.lossy == nil || f.lossy() || f.enough == 0 {
		t.Error("TCP 进来的不对")
	}
	if f := healthOf(udp); f.lossy == nil || !f.lossy() {
		t.Error("UDP 进来的不对")
	}
	if healthOf(t.Context()).lossy != nil {
		t.Error("不知道的应该留空")
	}
}

// 线路太慢时一次写入会堵很久，不能当成对方停下不收；对方真停下时不该分路。
func TestBulkPause(t *testing.T) {
	for _, bad := range []bool{true, false} {
		b := &bulk{r: bytes.NewReader(make([]byte, 1<<20)), health: health{lossy: func() bool { return bad }}}
		p := make([]byte, 64<<10)
		b.Read(p)
		b.start, b.last = b.start.Add(-2*pausedFor), b.last.Add(-2*pausedFor)
		if _, err := b.Read(p); (err == errSplit) != bad {
			t.Errorf("丢包 %v 时得到 %v", bad, err)
		}
	}
}

// 平常浏览网页时，小东西传得慢一点不该分路。
func TestBulkSmall(t *testing.T) {
	for _, c := range []struct {
		lossy func() bool
		least int
		total int
		want  bool
	}{
		{func() bool { return false }, slowAtLeast, 300 << 10, false}, {func() bool { return false }, slowAtLeast, 2 << 20, false}, {func() bool { return false }, slowAtLeast, 5 << 20, true},
		{func() bool { return true }, slowAtLeast, 300 << 10, true}, {nil, 0, 300 << 10, false}, {nil, 0, 2 << 20, true},
	} {
		now := time.Now()
		b := &bulk{health: health{lossy: c.lossy, least: c.least}, total: c.total, n: c.total, start: now.Add(-3 * time.Second), last: now}
		if got := b.due(now); got != c.want {
			t.Errorf("%d 字节：得到 %v 应该 %v", c.total, got, c.want)
		}
	}
}

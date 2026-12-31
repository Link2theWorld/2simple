package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Link2theWorld/2simple/wire"
)

// 分路下载到一半、数据都卡在路上时客户端走了，服务端要马上放手，不能一直占着内存。
func TestAbort(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				for b := make([]byte, 64<<10); err == nil; {
					_, err = c.Write(b)
				}
			}()
		}
	}()
	s := &server{dialer: &net.Dialer{}, tunnels: map[[8]byte]*stripes{}}
	left := make(chan struct{})
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(left)
		s.tunnel(w, r.WithContext(context.WithValue(r.Context(), lossKey{}, func() bool { return true })))
	}))
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()
	body, up := io.Pipe()
	r, _ := http.NewRequestWithContext(t.Context(), "POST", ts.URL, body)
	r.AddCookie(&http.Cookie{Name: "s", Value: wire.Hello{Target: l.Addr().String(), Room: room}.String()})
	res, err := ts.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan int, 1<<10)
	go func() {
		b := make([]byte, 64<<10)
		for {
			n, err := res.Body.Read(b)
			if err != nil {
				return
			}
			got <- n
		}
	}()
	total := 0
	for stuck := false; !stuck; { // 只收不报告，等到服务端发满了停下
		select {
		case n := <-got:
			total += n
		case <-time.After(time.Second):
			stuck = true
		}
	}
	if total < room<<20 {
		t.Fatalf("只收到 %d，没有分路", total)
	}
	res.Body.Close()
	up.Close()
	select {
	case <-left:
	case <-time.After(3 * time.Second):
		t.Error("客户端走了，服务端还占着")
	}
}

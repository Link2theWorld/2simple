package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	mr "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/http2/hpack"
	"golang.org/x/net/proxy"
)

func testServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, func(context.Context) (*h2conn, error)) {
	s := httptest.NewUnstartedServer(h)
	s.EnableHTTP2 = true
	s.StartTLS()
	t.Cleanup(s.Close)
	return s, func(context.Context) (*h2conn, error) {
		c, err := tls.Dial("tcp", s.Listener.Addr().String(), &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2"}})
		if err != nil {
			return nil, err
		}
		return newH2(c)
	}
}

func get(path string) []hpack.HeaderField {
	return []hpack.HeaderField{{Name: ":method", Value: "POST"}, {Name: ":authority", Value: "x"}, {Name: ":scheme", Value: "https"}, {Name: ":path", Value: path}}
}

func echo(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/big" {
		w.Write(make([]byte, 40<<20))
		return
	}
	w.WriteHeader(200)
	rc := http.NewResponseController(w)
	rc.Flush()
	pump(w, r.Body, rc.Flush)
}

// 很多流同时上下行，大小超过窗口，内容要对得上。
func TestH2Echo(t *testing.T) {
	_, dial := testServer(t, echo)
	p := &pool{dial: dial, max: 2}
	var wg sync.WaitGroup
	for i := range 60 {
		wg.Go(func() {
			src := make([]byte, mr.IntN(200<<10))
			if i%10 == 0 {
				src = make([]byte, 9<<20)
			}
			rand.Read(src)
			h, err := p.get(t.Context())
			if err != nil {
				t.Error(err)
				return
			}
			s, err := h.open(get("/"))
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Close()
			go func() { s.Write(src); s.WriteLast([]byte{7}) }()
			if c, err := s.waitStatus(); c != 200 {
				t.Error(c, err)
				return
			}
			got, err := io.ReadAll(s)
			if err != nil || !bytes.Equal(got, append(src, 7)) {
				t.Errorf("第 %d 个对不上: %v %d/%d", i, err, len(got), len(src)+1)
			}
		})
	}
	wg.Wait()
	for _, h := range p.conns {
		if len(h.streams)+h.reserved != 0 {
			t.Error("有流没收掉")
		}
	}
}

// 几个下载不读数据，不能卡住别人；取消后连接照样能用。
func TestH2SlowReaders(t *testing.T) {
	_, dial := testServer(t, echo)
	h, err := dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	open := func(path string) *h2stream {
		if !h.reserve() {
			t.Fatal("开不了新流")
		}
		s, err := h.open(get(path))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	var slow []*h2stream
	for range 5 {
		slow = append(slow, open("/big"))
	}
	time.Sleep(300 * time.Millisecond)
	s := open("/")
	s.WriteLast([]byte("hi"))
	if b, err := io.ReadAll(s); string(b) != "hi" || err != nil {
		t.Fatal(string(b), err)
	}
	for i, x := range slow {
		if i == 0 {
			if n, err := io.Copy(io.Discard, x); n != 40<<20 || err != nil {
				t.Error(n, err)
			}
		}
		x.Close()
	}
	if _, err := slow[1].Read(make([]byte, 1)); err == nil {
		t.Error("关掉的流还能读")
	}
}

// 服务端突然没了，所有人都要马上得到错误，之后能重新拨。
func TestH2Broken(t *testing.T) {
	s, dial := testServer(t, echo)
	p := &pool{dial: dial, max: 1}
	h, _ := p.get(t.Context())
	st, err := h.open(get("/"))
	if err != nil {
		t.Fatal(err)
	}
	st.Write([]byte("x"))
	st.waitStatus()
	st.Read(make([]byte, 1))
	time.AfterFunc(50*time.Millisecond, s.CloseClientConnections)
	if _, err := st.Read(make([]byte, 1)); err == nil || errors.Is(err, io.EOF) {
		t.Fatal("断线被当成正常结束: ", err)
	}
	if h2, err := p.get(t.Context()); err != nil || h2 == h {
		t.Fatal("没有重新拨号", err)
	}
	p.dial = func(context.Context) (*h2conn, error) { return nil, &net.OpError{Op: "dial", Err: errReset} }
	p.conns = nil
	if _, err := p.get(t.Context()); err == nil {
		t.Fatal("拨不通居然没报错")
	}
}

// 真服务端、真客户端走一遍：大上传不能因为窗口更新被攒着而卡住。
func TestTunnel(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	runCert(nil)
	t.Setenv("TS_PASSWORD", "0123456789abcdef")
	sink, _ := net.Listen("tcp", "127.0.0.1:0")
	go func() {
		for {
			c, err := sink.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.(*net.TCPConn).CloseWrite(); c.Close() }()
		}
	}()
	free := func() string {
		l, _ := net.Listen("tcp", "127.0.0.1:0")
		defer l.Close()
		return l.Addr().String()
	}
	srv, cli := free(), free()
	pem, _ := tls.LoadX509KeyPair("cert.pem", "key.pem")
	pin := fmt.Sprintf("%x", sha256.Sum256(pem.Certificate[0]))
	go runServer([]string{"-listen", srv, "-allow", sink.Addr().String()})
	go runClient([]string{"-listen", cli, "-server", srv, "-pin", pin})
	d, _ := proxy.SOCKS5("tcp", cli, nil, proxy.Direct)
	for range 50 {
		if c, err := net.Dial("tcp", cli); err == nil {
			c.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	var wg sync.WaitGroup
	for i, n := range []int{0, 1, 500, 5000, 100 << 10, 12 << 20, 30 << 20} {
		wg.Go(func() {
			src := make([]byte, n)
			rand.Read(src)
			c, err := d.Dial("tcp", sink.Addr().String())
			if err != nil {
				t.Error(err)
				return
			}
			go func() { c.Write(src); c.(interface{ CloseWrite() error }).CloseWrite() }()
			got, err := io.ReadAll(c)
			if err != nil || !bytes.Equal(got, src) {
				t.Errorf("第 %d 个对不上: %v %d/%d", i, err, len(got), n)
			}
		})
	}
	wg.Wait()
}

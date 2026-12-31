package main

import (
	"bytes"
	"crypto/tls"
	"net"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	"github.com/Link2theWorld/2simple/wire"
)

// opening 手工连上服务端，要一次填充，返回收到的帧类型。
func opening(t *testing.T, addr, auth string) (kinds []http2.FrameType) {
	c, err := tls.Dial("tcp", addr, &tls.Config{RootCAs: roots, ServerName: testName, NextProtos: []string{"h2"}})
	if err != nil {
		t.Error(err)
		return
	}
	defer c.Close()
	var out, hb bytes.Buffer
	out.WriteString(http2.ClientPreface)
	fr := http2.NewFramer(&out, c)
	fr.WriteSettings()
	enc := hpack.NewEncoder(&hb)
	hello := wire.Hello{Target: "127.0.0.1:1"}.String()
	for _, h := range append(get(tunnelPath), hpack.HeaderField{Name: "authorization", Value: auth}, hpack.HeaderField{Name: "cookie", Value: "s=" + hello}) {
		enc.WriteField(h)
	}
	fr.WriteRawFrame(wire.FrameAsk, 0, 0, []byte{0, 0})
	fr.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: hb.Bytes(), EndHeaders: true, EndStream: true})
	c.Write(out.Bytes())
	c.SetReadDeadline(time.Now().Add(700 * time.Millisecond))
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			return
		}
		kinds = append(kinds, f.Header().Type)
	}
}

func TestServerOpening(t *testing.T) {
	t.Chdir(t.TempDir())
	testCert(t, ".")
	t.Setenv("TS_PASSWORD", "0123456789abcdef")
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	go runServer([]string{"-listen", addr, "-name", testName})
	time.Sleep(200 * time.Millisecond)
	var wg sync.WaitGroup
	limit := make(chan struct{}, 40)
	for i := range 400 {
		wg.Go(func() {
			limit <- struct{}{}
			defer func() { <-limit }()
			auth, want := "Bearer x", false
			if i%4 == 0 {
				auth, want = "Bearer "+token("0123456789abcdef"), true
			}
			k := opening(t, addr, auth)
			if len(k) == 0 || k[0] != http2.FrameSettings {
				t.Errorf("第一个帧必须是设置帧: %v", k)
			}
			pad, reply := false, false
			for _, x := range k {
				pad = pad || x == wire.FramePad
				reply = reply || x == http2.FrameHeaders
			}
			if !reply {
				t.Errorf("没有回应: %v", k)
			}
			if pad != want {
				t.Errorf("凭证正确=%v，却收到填充=%v", want, pad)
			}
		})
	}
	wg.Wait()
}

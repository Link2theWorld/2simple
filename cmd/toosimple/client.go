package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	utls "github.com/refraction-networking/utls"
	"golang.org/x/net/http2/hpack"

	"toosimple/wire"
)

type client struct {
	server, name, pin string
	dialer            *net.Dialer
	headers           []hpack.HeaderField
	pool              pool
}

func (c *client) dial(ctx context.Context) (*h2conn, error) {
	raw, err := c.dialer.DialContext(ctx, "tcp", c.server)
	if err != nil {
		return nil, err
	}
	conf := &utls.Config{ServerName: c.name}
	if c.pin != "" { // 测试用自签证书，按指纹认
		conf.InsecureSkipVerify = true
		conf.VerifyConnection = func(cs utls.ConnectionState) error {
			h := sha256.Sum256(cs.PeerCertificates[0].Raw)
			if hex.EncodeToString(h[:]) != c.pin {
				return errors.New("证书指纹不对")
			}
			return nil
		}
	}
	u := utls.UClient(raw, conf, utls.HelloChrome_Auto)
	if err := u.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, err
	}
	if p := u.ConnectionState().NegotiatedProtocol; p != "h2" {
		raw.Close()
		return nil, fmt.Errorf("服务端没用 HTTP/2: %q", p)
	}
	h, err := newH2(u)
	if err != nil {
		raw.Close()
	}
	return h, err
}

func requestHeaders(name, token string) []hpack.HeaderField {
	origin := "https://" + name
	return []hpack.HeaderField{
		{Name: ":method", Value: "POST"}, {Name: ":authority", Value: name},
		{Name: ":scheme", Value: "https"}, {Name: ":path", Value: tunnelPath},
		{Name: "authorization", Value: "Bearer " + token},
		{Name: "content-type", Value: "application/octet-stream"},
		{Name: "user-agent", Value: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"},
		{Name: "accept", Value: "*/*"}, {Name: "origin", Value: origin},
		{Name: "sec-fetch-site", Value: "same-origin"}, {Name: "sec-fetch-mode", Value: "cors"}, {Name: "sec-fetch-dest", Value: "empty"},
		{Name: "referer", Value: origin + "/"},
		{Name: "accept-encoding", Value: "gzip, deflate, br, zstd"}, {Name: "accept-language", Value: "en-US,en;q=0.9"},
		{Name: "priority", Value: "u=1, i"},
	}
}

func (c *client) serve(l *net.TCPConn) {
	defer l.Close()
	target, err := socks(l)
	if err != nil {
		return
	}
	// 等一小会儿，把目标地址和应用的第一段数据放进同一个请求头，省一个来回。
	early := make([]byte, wire.MaxEarly)
	l.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	n, rerr := l.Read(early)
	l.SetReadDeadline(time.Time{})
	var ne net.Error
	ended := rerr != nil && !(errors.As(rerr, &ne) && ne.Timeout())
	first := min(n, wire.RequestSize())
	hello, err := wire.Hello(target, early[:first])
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	h, err := c.pool.get(ctx)
	cancel()
	if err != nil {
		log.Print("连不上服务端: ", err)
		l.SetLinger(0)
		return
	}
	s, err := h.open(append(c.headers[:len(c.headers):len(c.headers)],
		hpack.HeaderField{Name: "cookie", Value: "s=" + hello, Sensitive: true}))
	if err != nil {
		log.Print("隧道没建成: ", err)
		l.SetLinger(0)
		return
	}
	defer s.Close()
	upDone := make(chan struct{})
	go func() {
		defer close(upDone)
		w := wire.NewRequestWriter(s)
		var err error
		if first < n {
			_, err = w.Write(early[first:n])
		}
		if err == nil && !ended {
			_, err = pump(w, l, nil)
		}
		if err != nil {
			s.Close()
			return
		}
		w.CloseWrite()
	}()
	code, err := s.waitStatus()
	if err != nil || code != http.StatusOK {
		log.Printf("隧道没建成: 状态 %d %v", code, err)
		l.SetLinger(0)
		return
	}
	if _, err := pump(l, wire.NewReader(s), nil); err != nil {
		l.SetLinger(0)
		return
	}
	l.CloseWrite()
	select {
	case <-upDone:
		io.Copy(io.Discard, s)
	case <-time.After(halfCloseWait):
	}
}

func socks(c net.Conn) (string, error) {
	c.SetDeadline(time.Now().Add(10 * time.Second))
	defer c.SetDeadline(time.Time{})
	var b [262]byte
	if _, err := io.ReadFull(c, b[:2]); err != nil || b[0] != 5 {
		return "", errors.New("不是 SOCKS5")
	}
	if _, err := io.ReadFull(c, b[:b[1]]); err != nil {
		return "", err
	}
	c.Write([]byte{5, 0})
	if _, err := io.ReadFull(c, b[:4]); err != nil {
		return "", err
	}
	if b[1] != 1 {
		c.Write([]byte{5, 7, 0, 1, 0, 0, 0, 0, 0, 0})
		return "", errors.New("只支持 TCP")
	}
	var host string
	switch b[3] {
	case 1, 4:
		n := 4
		if b[3] == 4 {
			n = 16
		}
		if _, err := io.ReadFull(c, b[:n]); err != nil {
			return "", err
		}
		host = net.IP(b[:n]).String()
	case 3:
		if _, err := io.ReadFull(c, b[:1]); err != nil {
			return "", err
		}
		n := int(b[0])
		if _, err := io.ReadFull(c, b[:n]); err != nil {
			return "", err
		}
		host = string(b[:n])
	default:
		return "", errors.New("地址类型不对")
	}
	if _, err := io.ReadFull(c, b[:2]); err != nil {
		return "", err
	}
	port := binary.BigEndian.Uint16(b[:2])
	_, err := c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
	return net.JoinHostPort(host, strconv.Itoa(int(port))), err
}

func runClient(args []string) {
	f := flag.NewFlagSet("client", flag.ExitOnError)
	listen := f.String("listen", "127.0.0.1:1090", "本地 SOCKS5 地址")
	srv := f.String("server", "", "服务端 主机:端口")
	name := f.String("name", "localhost", "证书上的域名")
	pin := f.String("pin", "", "自签证书的指纹")
	conns := f.Int("conns", 2, "最多同时开几条连接")
	cc := f.String("cc", "bbr", "拥塞控制")
	lowat := f.Int("lowat", 256, "系统里最多堆多少 KB 待发数据，0 是不限")
	f.Parse(args)

	c := &client{server: *srv, name: *name, pin: *pin, headers: requestHeaders(*name, token(password())),
		dialer: &net.Dialer{Control: tune(*cc, *lowat), Timeout: 10 * time.Second}}
	c.pool = pool{dial: c.dial, max: max(1, *conns)}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("客户端已启动 %s", ln.Addr())
	for {
		l, err := ln.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go c.serve(l.(*net.TCPConn))
	}
}

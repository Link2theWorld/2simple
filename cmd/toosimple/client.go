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
	"sync"
	"time"

	utls "github.com/refraction-networking/utls"
	"golang.org/x/net/http2"

	"toosimple/wire"
)

type client struct {
	server, name, pin, token string
	dialer                   *net.Dialer
	h2                       *http2.Transport
	slots                    []*slot
	mu                       sync.Mutex
	next                     int
}

type slot struct {
	mu sync.Mutex
	cc *http2.ClientConn
}

func (c *client) dial(ctx context.Context) (*http2.ClientConn, error) {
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
	return c.h2.NewClientConn(u)
}

// conn 轮流用几条连接：一条丢包卡住时，别的不受影响。
func (c *client) conn(ctx context.Context) (*http2.ClientConn, error) {
	c.mu.Lock()
	s := c.slots[c.next%len(c.slots)]
	c.next++
	c.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cc != nil && s.cc.CanTakeNewRequest() {
		return s.cc, nil
	}
	cc, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}
	s.cc = cc
	return cc, nil
}

func (c *client) serve(l *net.TCPConn) {
	defer l.Close()
	target, err := socks(l)
	if err != nil {
		return
	}
	// 等一小会儿，把目标地址和应用的第一段数据合在一起发，省一个来回。
	early := make([]byte, 8<<10)
	l.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	n, rerr := l.Read(early)
	l.SetReadDeadline(time.Time{})
	var ne net.Error
	ended := rerr != nil && !(errors.As(rerr, &ne) && ne.Timeout())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dctx, dcancel := context.WithTimeout(ctx, 15*time.Second)
	cc, err := c.conn(dctx)
	dcancel()
	if err != nil {
		log.Print("连不上服务端: ", err)
		return
	}
	hello, err := wire.Hello(target, early[:n])
	if err != nil {
		return
	}
	pr, pw := io.Pipe()
	upDone := make(chan struct{})
	go func() {
		defer close(upDone)
		w := wire.NewWriter(pw)
		_, err := w.Write(hello)
		if err == nil && !ended {
			_, err = pump(w, l, nil)
		}
		if err == nil {
			err = w.CloseWrite()
		}
		pw.CloseWithError(err)
	}()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+c.name+tunnelPath, pr)
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/octet-stream")
	res, err := cc.RoundTrip(req)
	if err != nil {
		log.Print("隧道没建成: ", err)
		l.SetLinger(0)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		log.Printf("服务端回了 %d", res.StatusCode)
		l.SetLinger(0)
		return
	}
	if _, err := pump(l, wire.NewReader(res.Body), nil); err != nil {
		l.SetLinger(0)
		return
	}
	l.CloseWrite()
	select {
	case <-upDone:
		io.Copy(io.Discard, res.Body)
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
	conns := f.Int("conns", 3, "同时开几条连接")
	cc := f.String("cc", "bbr", "拥塞控制")
	lowat := f.Int("lowat", 256, "系统里最多堆多少 KB 待发数据，0 是不限")
	f.Parse(args)

	c := &client{server: *srv, name: *name, pin: *pin, token: token(password()),
		dialer: &net.Dialer{Control: tune(*cc, *lowat), Timeout: 10 * time.Second},
		h2:     &http2.Transport{ReadIdleTimeout: 30 * time.Second, PingTimeout: 15 * time.Second}}
	for range max(1, *conns) {
		c.slots = append(c.slots, &slot{})
	}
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

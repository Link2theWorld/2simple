package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"strconv"
	"time"

	"golang.org/x/net/http2/hpack"

	"github.com/Link2theWorld/2simple/wire"
)

type client struct {
	server, name, cc string
	lowat            int
	headers          []hpack.HeaderField
	pool             pool
	route            router
	helpers          []*helper
	group            group
}

func (c *client) dial(ctx context.Context) (*h2conn, error) {
	t, err := c.secure(ctx)
	if err != nil {
		return nil, err
	}
	h, err := newH2(t)
	if err != nil {
		t.Close()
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
		{Name: "user-agent", Value: userAgent},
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
	hello := wire.Hello{Target: target, Room: room}
	rand.Read(hello.ID[:])
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	s, err := c.tunnel(ctx, hello, early[:n], ended)
	cancel()
	if err != nil {
		log.Print("隧道没建成: ", err)
		l.SetLinger(0)
		return
	}
	defer s.Close()
	st := &stripes{}
	defer st.stop()
	upDone := make(chan struct{})
	go func() {
		defer close(upDone)
		if ended {
			return
		}
		if err := st.forward(s.w, l, health{lossy: c.pool.bad}, func(out *sender) { c.help(st, s.id, true, out.done) }); err != nil {
			s.Close()
			return
		}
		s.w.CloseWrite()
	}()
	if err := st.collect(wire.NewReader(s), l, func(in *receiver) {
		if s.w.Keep() {
			go in.acks(&st.main, s.w)
		}
		go c.help(st, s.id, false, in.done)
	}); err != nil {
		l.SetLinger(0)
		return
	}
	l.CloseWrite()
	select {
	case <-upDone:
		s.w.Finish()
		if st.rest != nil {
			<-st.rest
		} else {
			io.Copy(io.Discard, s)
		}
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
	name := f.String("name", "", "证书上的网站域名，不写就用 -server 里的")
	conns := f.Int("conns", 2, "最多同时开几条连接")
	cc := f.String("cc", "bbr", "拥塞控制")
	lowat := f.Int("lowat", 256, "系统里最多堆多少 KB 待发数据，0 是不限")
	udp := f.String("udp", udpDefault, "什么时候用 UDP：auto 线路丢包或者 TCP 连不上时，always 总是优先，off 不用")
	f.Parse(args)

	host, err := domain(*name, *srv)
	if err != nil {
		log.Fatal(err)
	}
	c := &client{server: *srv, name: host, cc: *cc, lowat: *lowat,
		headers: requestHeaders(host, token(password())), helpers: newHelpers()}
	c.pool = pool{dial: c.dial, max: max(1, *conns)}
	switch *udp {
	case "auto":
		c.route.dial, c.route.want = c.dialUDP, c.pool.bad
	case "always":
		c.route.dial, c.route.want = c.dialUDP, func() bool { return true }
	case "off":
	default:
		log.Fatal("-udp 只能是 auto、always 或者 off")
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

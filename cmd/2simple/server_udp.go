package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/apernet/quic-go"
	"github.com/apernet/quic-go/http3"
)

// serveUDP 在同一个端口上收 HTTP/3，处理请求的还是同一套。
func (s *server) serveUDP(addr net.Addr, pair *certs, idle time.Duration) error {
	c, err := net.ListenPacket("udp", addr.String())
	if err != nil {
		return err
	}
	ln, err := quic.Listen(c, http3.ConfigureTLSConfig(&tls.Config{GetCertificate: pair.get}), &quic.Config{
		MaxIdleTimeout:                 idle,
		MaxIncomingStreams:             250,
		InitialStreamReceiveWindow:     2 << 20,
		MaxStreamReceiveWindow:         16 << 20,
		InitialConnectionReceiveWindow: 4 << 20,
		MaxConnectionReceiveWindow:     32 << 20,
	})
	if err != nil {
		return err
	}
	s.alt = fmt.Sprintf(`h3=":%d"; ma=86400`, addr.(*net.TCPAddr).Port)
	var pacers sync.Map
	var groups groups
	h := &http3.Server{Handler: s, IdleTimeout: idle, ConnContext: func(ctx context.Context, q *quic.Conn) context.Context {
		if p, ok := pacers.LoadAndDelete(q); ok {
			ctx = context.WithValue(ctx, lossKey{}, p.(*pacer).lossy.Load)
		}
		return ctx
	}}
	go func() {
		for {
			q, err := ln.Accept(context.Background())
			if err != nil {
				log.Print("UDP 停了: ", err)
				return
			}
			g := groups.of(q.RemoteAddr())
			p := newPacer(q.InitialPacketSize(), g)
			q.SetCongestionControl(p)
			pacers.Store(q, p)
			go func() {
				defer groups.leave(g)
				defer pacers.Delete(q)
				h.ServeQUICConn(q)
			}()
		}
	}()
	return nil
}

// groups 按客户的地址分组。连接都断了也记一阵，下次来可以接着原来的速度。
type groups struct {
	mu sync.Mutex
	m  map[netip.Addr]*group
}

func (g *groups) of(a net.Addr) *group {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.m == nil {
		g.m = map[netip.Addr]*group{}
	}
	for ip, p := range g.m {
		if p.users == 0 && time.Since(p.left) > recallFor {
			delete(g.m, ip)
		}
	}
	ip := a.(*net.UDPAddr).AddrPort().Addr()
	if g.m[ip] == nil {
		g.m[ip] = &group{}
	}
	g.m[ip].users++
	return g.m[ip]
}

func (g *groups) leave(p *group) {
	g.mu.Lock()
	defer g.mu.Unlock()
	p.users--
	p.left = time.Now()
}

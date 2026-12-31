package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/apernet/quic-go"
	"github.com/apernet/quic-go/http3"
)

// serveUDP 在同一个端口上收 HTTP/3，处理请求的还是同一套。
func (s *server) serveUDP(addr net.Addr, pair tls.Certificate, idle time.Duration) error {
	c, err := net.ListenPacket("udp", addr.String())
	if err != nil {
		return err
	}
	ln, err := quic.Listen(c, http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{pair}}), &quic.Config{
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
	h := &http3.Server{Handler: s, IdleTimeout: idle}
	go func() {
		for {
			q, err := ln.Accept(context.Background())
			if err != nil {
				log.Print("UDP 停了: ", err)
				return
			}
			q.SetCongestionControl(newPacer(q.InitialPacketSize()))
			go h.ServeQUICConn(q)
		}
	}()
	return nil
}

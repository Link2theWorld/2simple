//go:build !appletls

package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"io"
	"time"

	"github.com/apernet/quic-go"
)

// 没有系统组件可用的平台上只拿来测试，握手的样子和浏览器不同，所以默认不开。
const udpDefault = false

func (c *client) dialUDP(ctx context.Context) (*h3conn, error) {
	t := &tls.Config{ServerName: c.name, NextProtos: []string{"h3"}}
	if c.pin != "" {
		t.InsecureSkipVerify = true
		t.VerifyConnection = func(cs tls.ConnectionState) error {
			h := sha256.Sum256(cs.PeerCertificates[0].Raw)
			if hex.EncodeToString(h[:]) != c.pin {
				return errors.New("证书指纹不对")
			}
			return nil
		}
	}
	start := time.Now()
	q, err := quic.DialAddr(ctx, c.server, t, &quic.Config{MaxIdleTimeout: 5 * time.Minute,
		InitialStreamReceiveWindow: 2 << 20, MaxStreamReceiveWindow: 16 << 20,
		InitialConnectionReceiveWindow: 16 << 20, MaxConnectionReceiveWindow: 32 << 20})
	if err != nil {
		return nil, err
	}
	rtt := time.Since(start)
	q.SetCongestionControl(newPacer(q.InitialPacketSize()))
	go func() { // 服务端开的控制流，读掉就行
		for {
			s, err := q.AcceptUniStream(context.Background())
			if err != nil {
				return
			}
			go io.Copy(io.Discard, s)
		}
	}()
	return newH3(ctx, goConn{q}, rtt)
}

type goConn struct{ q *quic.Conn }

func (g goConn) open(ctx context.Context) (quicStream, error) {
	s, err := g.q.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return goStream{s, s}, nil
}

func (g goConn) openUni(ctx context.Context) (quicStream, error) {
	s, err := g.q.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return goStream{nil, s}, nil
}

func (g goConn) gone() <-chan struct{} { return g.q.Context().Done() }
func (g goConn) close()                { g.q.CloseWithError(0x100, "") }

type goStream struct {
	r *quic.Stream
	w interface {
		io.WriteCloser
		CancelWrite(quic.StreamErrorCode)
	}
}

func (s goStream) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s goStream) Write(p []byte) (int, error) { return s.w.Write(p) }

func (s goStream) WriteLast(p []byte) error {
	if _, err := s.w.Write(p); err != nil {
		return err
	}
	return s.w.Close()
}

func (s goStream) cancel(down, up bool) {
	if up {
		s.w.CancelWrite(0x10c)
	}
	if down && s.r != nil {
		s.r.CancelRead(0x10c)
	}
}

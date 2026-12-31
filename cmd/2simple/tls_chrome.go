//go:build !appletls

package main

import (
	"context"
	"fmt"
	"net"
	"time"

	utls "github.com/refraction-networking/utls"
)

const userAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36"

// connExtra 是一条连接上所有流一共最多多给多少窗口。
const connExtra = 30 << 20

// secure 连上服务端并完成 TLS 握手。
func (c *client) secure(ctx context.Context) (net.Conn, error) {
	d := net.Dialer{Control: tune(c.cc, c.lowat), Timeout: 10 * time.Second}
	raw, err := race(ctx, 250*time.Millisecond, func(ctx context.Context) (net.Conn, error) {
		return d.DialContext(ctx, "tcp", c.server)
	})
	if err != nil {
		return nil, err
	}
	u := utls.UClient(raw, &utls.Config{ServerName: c.name, RootCAs: roots}, utls.HelloChrome_Auto)
	if err := u.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, err
	}
	if p := u.ConnectionState().NegotiatedProtocol; p != "h2" {
		raw.Close()
		return nil, fmt.Errorf("服务端没用 HTTP/2: %q", p)
	}
	return u, nil
}

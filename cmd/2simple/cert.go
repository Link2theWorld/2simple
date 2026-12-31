package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// 证书只有一种：受信任的机构给网站域名签发的。自签的、域名对不上的、过期的，服务端不启动，客户端不连。

// roots 是信任哪些签发机构，空的就是系统自带的那些。只有测试会改它。
var roots *x509.CertPool

const certEvery = time.Minute // 隔多久看一次证书文件有没有续期

// certs 是服务端的证书，文件换了会自动用新的。
type certs struct {
	cert, key, name string

	mu   sync.Mutex
	pair *tls.Certificate
	mod  time.Time
	next time.Time
}

// load 读证书并核对。要先锁 c.mu。
func (c *certs) load() error {
	st, err := os.Stat(c.cert)
	if err != nil {
		return err
	}
	pair, err := tls.LoadX509KeyPair(c.cert, c.key)
	if err != nil {
		return err
	}
	more := x509.NewCertPool()
	for _, der := range pair.Certificate[1:] {
		if x, err := x509.ParseCertificate(der); err == nil {
			more.AddCert(x)
		}
	}
	if _, err := pair.Leaf.Verify(x509.VerifyOptions{DNSName: c.name, Roots: roots, Intermediates: more}); err != nil {
		return fmt.Errorf("证书不能用，只接受受信任的机构给 %s 签发的证书: %w", c.name, err)
	}
	c.pair, c.mod = &pair, st.ModTime()
	return nil
}

func (c *certs) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if now := time.Now(); now.After(c.next) {
		c.next = now.Add(certEvery)
		if st, err := os.Stat(c.cert); err == nil && !st.ModTime().Equal(c.mod) {
			if err := c.load(); err != nil {
				log.Print("新证书没换上，先用原来的: ", err)
			}
		}
	}
	return c.pair, nil
}

// domain 核对网站域名。没写的话用 server（主机:端口）里的主机名。
func domain(name, server string) (string, error) {
	if name == "" {
		name, _, _ = net.SplitHostPort(server)
	}
	if net.ParseIP(name) != nil || !strings.Contains(name, ".") {
		return "", errors.New("请用 -name 写出证书上的网站域名")
	}
	return name, nil
}

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

const testName = "test.example.com"

// 子进程从环境变量知道测试用的机构是哪个。
func init() {
	if der, err := os.ReadFile(os.Getenv("TS_TEST_CA")); err == nil {
		if ca, err := x509.ParseCertificate(der); err == nil {
			roots = x509.NewCertPool()
			roots.AddCert(ca)
		}
	}
}

func issue(name string, ca bool, parent *x509.Certificate, by *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey) {
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	n, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	c := &x509.Certificate{SerialNumber: n, Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(0, 0, 14),
		BasicConstraintsValid: true, IsCA: ca}
	if ca {
		c.KeyUsage = x509.KeyUsageCertSign
	} else {
		c.DNSNames, c.KeyUsage, c.ExtKeyUsage = []string{name}, x509.KeyUsageDigitalSignature, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	if parent == nil {
		parent, by = c, k
	}
	der, err := x509.CreateCertificate(rand.Reader, c, parent, &k.PublicKey, by)
	if err != nil {
		panic(err)
	}
	x, _ := x509.ParseCertificate(der)
	return x, k
}

func save(dir string, c *x509.Certificate, k *ecdsa.PrivateKey) {
	kd, _ := x509.MarshalPKCS8PrivateKey(k)
	os.WriteFile(filepath.Join(dir, "fullchain.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw}), 0o600)
	os.WriteFile(filepath.Join(dir, "privkey.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kd}), 0o600)
}

var testCA = sync.OnceValues(func() (*x509.Certificate, *ecdsa.PrivateKey) {
	ca, k := issue("test ca", true, nil, nil)
	roots = x509.NewCertPool()
	roots.AddCert(ca)
	return ca, k
})

// testCert 在 dir 里放一份测试机构给 testName 签发的证书。
func testCert(t *testing.T, dir string) {
	ca, k := testCA()
	c, ck := issue(testName, false, ca, k)
	save(dir, c, ck)
	os.WriteFile(filepath.Join(dir, "ca.der"), ca.Raw, 0o600)
	t.Setenv("TS_TEST_CA", filepath.Join(dir, "ca.der"))
}

// 自签的、别的域名的、别的机构签的，服务端都不能启动。
func TestServerCert(t *testing.T) {
	dir := t.TempDir()
	testCert(t, dir)
	load := func(name string) error {
		c := &certs{cert: filepath.Join(dir, "fullchain.pem"), key: filepath.Join(dir, "privkey.pem"), name: name}
		return c.load()
	}
	if err := load(testName); err != nil {
		t.Fatal(err)
	}
	if load("other.example.com") == nil {
		t.Error("域名对不上居然能用")
	}
	self, sk := issue(testName, false, nil, nil)
	save(dir, self, sk)
	if load(testName) == nil {
		t.Error("自签证书居然能用")
	}
	other, k := issue("other ca", true, nil, nil)
	c, ck := issue(testName, false, other, k)
	save(dir, c, ck)
	if load(testName) == nil {
		t.Error("不受信任的机构签的居然能用")
	}
}

// 证书文件续期后自动换上；换进来的不合格就继续用原来的。
func TestCertRenew(t *testing.T) {
	dir := t.TempDir()
	testCert(t, dir)
	c := &certs{cert: filepath.Join(dir, "fullchain.pem"), key: filepath.Join(dir, "privkey.pem"), name: testName}
	if err := c.load(); err != nil {
		t.Fatal(err)
	}
	serial := func() string {
		c.next = time.Time{}
		p, _ := c.get(nil)
		return p.Leaf.SerialNumber.String()
	}
	first := serial()
	testCert(t, dir)
	os.Chtimes(c.cert, time.Time{}, time.Now().Add(time.Second))
	second := serial()
	if first == second {
		t.Error("续期的证书没换上")
	}
	self, sk := issue(testName, false, nil, nil)
	save(dir, self, sk)
	os.Chtimes(c.cert, time.Time{}, time.Now().Add(2*time.Second))
	if serial() != second {
		t.Error("自签证书被换上了")
	}
}

// 客户端遇到自签的、域名对不上的，TCP 和 UDP 都不能连。
func TestClientCert(t *testing.T) {
	testCert(t, t.TempDir())
	ca, k := testCA()
	good, gk := issue(testName, false, ca, k)
	other, ok := issue("other.example.com", false, ca, k)
	self, sk := issue(testName, false, nil, nil)
	for _, c := range []struct {
		name string
		x    *x509.Certificate
		k    *ecdsa.PrivateKey
		want bool
	}{{"正常", good, gk, true}, {"域名不对", other, ok, false}, {"自签", self, sk, false}} {
		pair := &certs{pair: &tls.Certificate{Certificate: [][]byte{c.x.Raw}, PrivateKey: c.k, Leaf: c.x}, next: time.Now().Add(time.Hour)}
		l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{GetCertificate: pair.get, NextProtos: []string{"h2"}})
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		go func() {
			for {
				x, err := l.Accept()
				if err != nil {
					return
				}
				go func() { x.(*tls.Conn).Handshake(); time.Sleep(time.Second); x.Close() }()
			}
		}()
		s := &server{token: "x"}
		if err := s.serveUDP(l.Addr(), pair, time.Minute); err != nil {
			t.Fatal(err)
		}
		cl := &client{server: l.Addr().String(), name: testName, cc: "cubic"}
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		x, err := cl.secure(ctx)
		if err == nil {
			x.Close()
		}
		if (err == nil) != c.want || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s，TCP：%v", c.name, err)
		}
		h, err := cl.dialUDP(ctx)
		if err == nil {
			h.close()
		}
		// 苹果系统遇到不对的证书不报错，自己反复重试，所以那边只会等到超时
		if (err == nil) != c.want || errors.Is(err, context.DeadlineExceeded) && udpDefault == "off" {
			t.Errorf("%s，UDP：%v", c.name, err)
		}
		stop()
	}
}

func TestDomain(t *testing.T) {
	for _, c := range [][3]string{{"", "a.example.com:443", "a.example.com"}, {"b.example.com", "192.0.2.1:443", "b.example.com"},
		{"", "192.0.2.1:443", ""}, {"", "localhost:443", ""}, {"192.0.2.1", "x:1", ""}, {"", "", ""}} {
		if got, err := domain(c[0], c[1]); got != c[2] || (err == nil) != (c[2] != "") {
			t.Errorf("%v 得到 %q %v", c, got, err)
		}
	}
}

// udpPair 在本进程里起一个只收 UDP 的服务端，返回连它的客户端。
func udpPair(t *testing.T) *client {
	testCert(t, t.TempDir())
	ca, k := testCA()
	x, xk := issue(testName, false, ca, k)
	pair := &certs{pair: &tls.Certificate{Certificate: [][]byte{x.Raw}, PrivateKey: xk, Leaf: x}, next: time.Now().Add(time.Hour)}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	s := &server{token: "x"}
	if err := s.serveUDP(l.Addr(), pair, time.Minute); err != nil {
		t.Fatal(err)
	}
	return &client{server: l.Addr().String(), name: testName, cc: "cubic"}
}

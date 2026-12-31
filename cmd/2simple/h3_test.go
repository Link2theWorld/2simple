//go:build !appletls

package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	mr "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/proxy"
)

// startPair 在本机起一对服务端和客户端，返回客户端的 SOCKS5 地址。
func startPair(t *testing.T, server, client []string) string {
	t.Setenv("TS_PASSWORD", "0123456789abcdef")
	dir := t.TempDir()
	run := func(args ...string) *exec.Cmd {
		c := exec.Command(os.Args[0], "-test.run=TestHelper")
		c.Env = append(os.Environ(), "TS_HELPER="+strings.Join(args, "\n"))
		c.Dir = dir
		return c
	}
	testCert(t, dir)
	free := func() string {
		l, _ := net.Listen("tcp", "127.0.0.1:0")
		defer l.Close()
		return l.Addr().String()
	}
	srv, sock := free(), free()
	for _, a := range [][]string{append([]string{"server", "-name", testName, "-listen", srv, "-allow", "*"}, server...),
		append([]string{"client", "-server", srv, "-listen", sock, "-name", testName}, client...)} {
		c := run(a...)
		c.Stderr = os.Stderr
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Process.Kill(); c.Wait() })
		for range 100 {
			if x, err := net.Dial("tcp", map[string]string{"server": srv, "client": sock}[a[0]]); err == nil {
				x.Close()
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	return sock
}

func TestHelper(t *testing.T) {
	a := os.Getenv("TS_HELPER")
	if a == "" {
		t.Skip()
	}
	os.Args = append(os.Args[:1], strings.Split(a, "\n")...)
	main()
	os.Exit(0)
}

// 上行收完再回同样的内容：核对两个方向和半关闭。
func echoServer(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				b, _ := io.ReadAll(c)
				c.Write(b)
			}()
		}
	}()
	return l.Addr().String()
}

func roundTrips(t *testing.T, sock, target string, n int) {
	d, _ := proxy.SOCKS5("tcp", sock, nil, proxy.Direct)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			src := make([]byte, mr.IntN(300<<10))
			rand.Read(src)
			if i%2 == 0 && len(src) > 0 {
				src[0] = 0x16
			}
			c, err := d.Dial("tcp", target)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(20 * time.Second))
			go func() {
				c.Write(src)
				c.(interface{ CloseWrite() error }).CloseWrite()
			}()
			got, err := io.ReadAll(c)
			if err != nil || sha256.Sum256(got) != sha256.Sum256(src) {
				t.Errorf("第 %d 条：%v，收到 %d，应该是 %d，相同 %v", i, err, len(got), len(src), bytes.Equal(got, src))
			}
		})
	}
	wg.Wait()
}

func TestUDPTunnel(t *testing.T) {
	roundTrips(t, startPair(t, nil, []string{"-udp=always"}), echoServer(t), 60)
}

// 服务端不收 UDP 时要自动退回 TCP，而且不能让应用等太久。
func TestUDPFallback(t *testing.T) {
	sock := startPair(t, []string{"-udp=false"}, []string{"-udp=always"})
	start := time.Now()
	roundTrips(t, sock, echoServer(t), 20)
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("退回 TCP 花了 %v", d)
	}
}

// relay 把 TCP 和 UDP 都转给 to；cut 之后 UDP 只进不出。
func relay(t *testing.T, to string) (addr string, cut func()) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u, err := net.ListenPacket("udp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close(); u.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				s, err := net.Dial("tcp", to)
				if err != nil {
					return
				}
				defer s.Close()
				go io.Copy(s, c)
				io.Copy(c, s)
			}()
		}
	}()
	var off atomic.Bool
	go func() {
		out := map[string]net.Conn{}
		for b := make([]byte, 2<<10); ; {
			n, from, err := u.ReadFrom(b)
			if err != nil {
				return
			}
			if off.Load() {
				continue
			}
			s := out[from.String()]
			if s == nil {
				if s, err = net.Dial("udp", to); err != nil {
					return
				}
				defer s.Close()
				out[from.String()] = s
				go func() {
					for b := make([]byte, 2<<10); ; {
						n, err := s.Read(b)
						if err != nil {
							return
						}
						if !off.Load() {
							u.WriteTo(b[:n], from)
						}
					}
				}()
			}
			s.Write(b[:n])
		}
	}()
	return l.Addr().String(), func() { off.Store(true) }
}

// UDP 用到一半突然不通：新的请求换 TCP，原来卡住的也要早点断开，好让应用重连。
func TestUDPCut(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	srv := l.Addr().String()
	l.Close()
	addr, cut := relay(t, srv)
	sock := startPair(t, []string{"-listen", srv}, []string{"-server", addr, "-udp=always"})
	e, _ := net.Listen("tcp", "127.0.0.1:0")
	defer e.Close()
	go func() {
		for {
			c, err := e.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	d, _ := proxy.SOCKS5("tcp", sock, nil, proxy.Direct)
	ask := func(c net.Conn) error {
		c.SetDeadline(time.Now().Add(12 * time.Second))
		c.Write([]byte{0x16, 3, 1})
		_, err := io.ReadFull(c, make([]byte, 3))
		return err
	}
	open := func() net.Conn {
		c, err := d.Dial("tcp", e.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	old := open()
	if err := ask(old); err != nil {
		t.Fatal(err)
	}
	cut()
	for range 3 {
		start := time.Now()
		if err := ask(open()); err != nil || time.Since(start) > 3*time.Second {
			t.Errorf("UDP 断了之后新的请求：%v，花了 %v", err, time.Since(start))
		}
	}
	start := time.Now()
	if err := ask(old); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("原来那条过了 %v 还卡着：%v", time.Since(start), err)
	}
}

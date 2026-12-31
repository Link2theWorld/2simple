//go:build !appletls

package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"io"
	mr "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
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
	out, err := run("cert").Output()
	if err != nil {
		t.Fatal(err)
	}
	pin := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	free := func() string {
		l, _ := net.Listen("tcp", "127.0.0.1:0")
		defer l.Close()
		return l.Addr().String()
	}
	srv, sock := free(), free()
	for _, a := range [][]string{append([]string{"server", "-listen", srv, "-allow", "*"}, server...),
		append([]string{"client", "-server", srv, "-listen", sock, "-pin", pin}, client...)} {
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
	roundTrips(t, startPair(t, nil, []string{"-udp"}), echoServer(t), 60)
}

// 服务端不收 UDP 时要自动退回 TCP，而且不能让应用等太久。
func TestUDPFallback(t *testing.T) {
	sock := startPair(t, []string{"-udp=false"}, []string{"-udp"})
	start := time.Now()
	roundTrips(t, sock, echoServer(t), 20)
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("退回 TCP 花了 %v", d)
	}
}

// Command tsbench is the benchmark tool for 2Simple.
//
// tsbench 是测试工具：serve 地址 [拥塞控制] 是目标端，其余命令经 SOCKS5（或直连）去测。
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/proxy"
)

var block = func() []byte { b := make([]byte, 1<<20); rand.Read(b); return b }()

func serve(addr, cc string) {
	lc := net.ListenConfig{Control: setCC(cc)}
	ln, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			defer c.Close()
			r := bufio.NewReader(c)
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			var n int64
			switch {
			case line == "echo\n":
				io.Copy(c, r)
			case strings.HasPrefix(line, "down "): // 发 n 字节，最后跟摘要
				fmt.Sscan(line[5:], &n)
				h := sha256.New()
				w := io.MultiWriter(c, h)
				for n > 0 {
					m, err := w.Write(block[:min(n, 64<<10)])
					if err != nil {
						return
					}
					n -= int64(m)
				}
				c.Write(h.Sum(nil))
			case strings.HasPrefix(line, "push "): // 收满 n 字节就回摘要，不靠半关闭
				fmt.Sscan(line[5:], &n)
				h := sha256.New()
				io.CopyN(h, r, n)
				c.Write(h.Sum(nil))
			case line == "hash\n": // 收到对方关闭写方向为止，再回摘要：顺便测半关闭
				h := sha256.New()
				io.Copy(h, r)
				c.Write(h.Sum(nil))
			}
		}()
	}
}

type dialer func() (net.Conn, error)

func down(d dialer, n int64) (time.Duration, error) {
	t := time.Now()
	c, err := d()
	if err != nil {
		return 0, err
	}
	defer c.Close()
	fmt.Fprintf(c, "down %d\n", n)
	h := sha256.New()
	if _, err := io.CopyN(h, c, n); err != nil {
		return 0, err
	}
	el := time.Since(t)
	sum := make([]byte, 32)
	if _, err := io.ReadFull(c, sum); err != nil {
		return 0, err
	}
	if !bytes.Equal(sum, h.Sum(nil)) {
		return 0, fmt.Errorf("内容不对")
	}
	return el, nil
}

func up(d dialer, n int64) (time.Duration, error)   { return send(d, n, true) }
func push(d dialer, n int64) (time.Duration, error) { return send(d, n, false) }

// send 发 n 字节并核对对方回的摘要。half 为真时靠关闭写方向告诉对方发完了。
func send(d dialer, n int64, half bool) (time.Duration, error) {
	t := time.Now()
	c, err := d()
	if err != nil {
		return 0, err
	}
	defer c.Close()
	if half {
		fmt.Fprint(c, "hash\n")
	} else {
		fmt.Fprintf(c, "push %d\n", n)
	}
	h := sha256.New()
	w := io.MultiWriter(c, h)
	for left := n; left > 0; {
		m, err := w.Write(block[:min(left, 64<<10)])
		if err != nil {
			return 0, err
		}
		left -= int64(m)
	}
	if half {
		c.(interface{ CloseWrite() error }).CloseWrite()
	}
	sum := make([]byte, 32)
	if _, err := io.ReadFull(c, sum); err != nil {
		return 0, err
	}
	if !bytes.Equal(sum, h.Sum(nil)) {
		return 0, fmt.Errorf("内容不对 %s", hex.EncodeToString(sum[:4]))
	}
	return time.Since(t), nil
}

func pct(v []time.Duration, p float64) time.Duration {
	if len(v) == 0 {
		return 0
	}
	slices.Sort(v)
	return v[int(float64(len(v)-1)*p)].Round(10 * time.Microsecond)
}

func main() {
	if len(os.Args) > 2 && os.Args[1] == "serve" {
		cc := ""
		if len(os.Args) > 3 {
			cc = os.Args[3]
		}
		serve(os.Args[2], cc)
	}
	mode := os.Args[1]
	f := flag.NewFlagSet(mode, flag.ExitOnError)
	via := f.String("socks", "", "SOCKS5 地址，空就是直连")
	target := f.String("target", "127.0.0.1:5201", "目标端")
	mb := f.Float64("mb", 100, "每条多少兆字节")
	par := f.Int("p", 1, "并发")
	count := f.Int("n", 100, "次数")
	skip := f.Duration("skip", 3*time.Second, "rate：起步多久不算")
	each := f.Bool("v", false, "rate：每秒打印一次")
	gap := f.Duration("gap", 0, "many：两次之间歇多久")
	dur := f.Duration("t", 20*time.Second, "时长")
	f.Parse(os.Args[2:])
	d := dialer(func() (net.Conn, error) { return net.DialTimeout("tcp", *target, 10*time.Second) })
	if *via != "" {
		sd, _ := proxy.SOCKS5("tcp", *via, nil, proxy.Direct)
		d = func() (net.Conn, error) { return sd.Dial("tcp", *target) }
	}
	n := int64(*mb * 1e6)
	var fail atomic.Int64
	switch mode {
	case "down", "up", "push":
		fn := map[string]func(dialer, int64) (time.Duration, error){"down": down, "up": up, "push": push}[mode]
		t := time.Now()
		var wg sync.WaitGroup
		for range *par {
			wg.Go(func() {
				if _, err := fn(d, n); err != nil {
					fail.Add(1)
					log.Print(err)
				}
			})
		}
		wg.Wait()
		el := time.Since(t).Seconds()
		fmt.Printf("%s %d条x%.0f兆字节 %.1f 秒 %.0f 兆比特每秒 失败 %d\n", mode, *par, *mb, el, float64(n)*8*float64(int64(*par)-fail.Load())/el/1e6, fail.Load())
	case "rate": // 固定时长量下载速度，起步那几秒不算
		var got atomic.Int64
		for range *par {
			go func() {
				c, err := d()
				if err != nil {
					log.Fatal(err)
				}
				fmt.Fprintf(c, "down %d\n", int64(1)<<50)
				b := make([]byte, 64<<10)
				for {
					m, err := c.Read(b)
					got.Add(int64(m))
					if err != nil {
						log.Fatal("中途断了: ", err)
					}
				}
			}()
		}
		time.Sleep(*skip)
		a, t := got.Load(), time.Now()
		for last := a; time.Since(t) < *dur-*skip; {
			time.Sleep(time.Second)
			if now := got.Load(); *each {
				fmt.Printf("%.0f ", float64(now-last)*8/1e6)
				last = now
			}
		}
		fmt.Printf("%.1f\n", float64(got.Load()-a)*8/time.Since(t).Seconds()/1e6)
	case "slow": // 开始下载后故意不读，看两端会不会越堆越多
		c, err := d()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Fprintf(c, "down %d\n", int64(1)<<50)
		time.Sleep(*dur)
		c.Close()
	case "echo": // 一条长连接上反复一问一答
		c, err := d()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Fprint(c, "echo\n")
		b := make([]byte, 100)
		var v []time.Duration
		for range *count {
			t := time.Now()
			c.Write(block[:100])
			c.SetReadDeadline(time.Now().Add(10 * time.Second))
			if _, err := io.ReadFull(c, b); err != nil {
				log.Fatal("回声断了: ", err)
			}
			v = append(v, time.Since(t))
			time.Sleep(5 * time.Millisecond)
		}
		fmt.Printf("echo %d次 中位 %v 九五 %v 最慢 %v\n", len(v), pct(v, .5), pct(v, .95), pct(v, 1))
	case "many": // 不停开新的小连接，模拟浏览网页
		end := time.Now().Add(*dur)
		var mu sync.Mutex
		var v []time.Duration
		var wg sync.WaitGroup
		for range *par {
			wg.Go(func() {
				for time.Now().Before(end) {
					el, err := down(d, n)
					if err != nil {
						fail.Add(1)
						log.Print(err)
						time.Sleep(50 * time.Millisecond)
						continue
					}
					mu.Lock()
					v = append(v, el)
					mu.Unlock()
					time.Sleep(*gap)
				}
			})
		}
		wg.Wait()
		fmt.Printf("many 成功 %d 失败 %d 中位 %v 九五 %v 最慢 %v\n", len(v), fail.Load(), pct(v, .5), pct(v, .95), pct(v, 1))
	}
}

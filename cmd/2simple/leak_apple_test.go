//go:build appletls && darwin && testca

package main

import (
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"testing"
	"time"
)

func countNW(t *testing.T) int {
	out, err := exec.Command("/usr/bin/heap", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		t.Skip("heap 用不了: ", err)
	}
	n := 0
	for _, m := range regexp.MustCompile(`(?m)^\s*(\d+)\s+\d+\s+[\d.]+\s+(\S*nw_connection\S*)`).FindAllStringSubmatch(string(out), -1) {
		v, _ := strconv.Atoi(m[1])
		n += v
	}
	return n
}

// UDP 连接关掉或者断掉之后，连同它开的控制流都要释放，不然开得久了内存只涨不落。
func TestAppleRelease(t *testing.T) {
	cl := udpPair(t)
	open := func(n int) {
		for range n {
			h, err := cl.dialUDP(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for range 3 {
				if s, err := h.start(t.Context(), requestHeaders(testName, "x")); err == nil {
					s.waitStatus()
					s.Close()
				}
			}
			h.close()
		}
		time.Sleep(time.Second)
	}
	open(5)
	before := countNW(t)
	open(40)
	if after := countNW(t); after > before+10 {
		t.Errorf("开关 40 次之后，系统里的连接从 %d 个涨到 %d 个", before, after)
	}
}

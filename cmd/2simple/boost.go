package main

import (
	"net"
	"sync/atomic"
	"syscall"
	"time"
)

// booster 盯着一条正在传大流量的连接。BBR 只在开头快速提速一次，那时要是碰上丢包或者对方
// 窗口还没长大，会把线路估得太低，之后每来回八次才加两成多；一次丢得太多时，补发也会越来越慢。
// 发现这两种情况，就让它重新提速。
type booster struct {
	raw  syscall.RawConn
	sum  int
	on   atomic.Bool
	seen atomic.Int64 // 最近一次有大流量的时间

	since time.Time // 这一小段时间从什么时候算起、写了多少
	burst int
	full  time.Time // 看到线路满了，在这之前不再试
}

const (
	boostEvery = 100 * time.Millisecond
	boostIdle  = 2 * time.Second // 这么久没有大流量就不盯了
	boostBytes = 256 << 10
	burstBytes = 8 << 10
	quick      = 5e6 // 估计的带宽到了这么多（字节每秒）就不用催
)

// link 是从系统读到的状态。
type link struct {
	startup bool    // 还在开头的快速提速
	rate    float64 // 估计的带宽，字节每秒
	rtt     time.Duration
	window  float64 // 允许在途的字节数
	lost    int     // 等着补发的包
	backlog bool    // 还有数据等着发
	queued  bool    // 来回时间明显变长，线路上在排队
}

// judge 决定要不要重新提速，只看状态，不碰系统，方便测试。
type judge struct {
	base   float64   // 比较用的带宽
	since  time.Time // base 是什么时候记的
	slow   time.Time // 从什么时候开始窗口过小
	last   time.Time // 上次重新提速
	before float64   // 上次重新提速之前的带宽
	wait   time.Duration
}

func (j *judge) look(now time.Time, l link) bool {
	if l.startup || l.rtt <= 0 || l.rate <= 0 {
		j.since, j.slow = time.Time{}, time.Time{}
		return false
	}
	if j.since.IsZero() { // 刚提完速
		if j.before > 0 {
			if l.rate > j.before*1.2 {
				j.wait = 0
			} else {
				j.wait = min(max(2*j.wait, 4*time.Second), time.Minute)
			}
			j.before = 0
		}
		j.base, j.since = l.rate, now
	}
	if !l.backlog && l.lost == 0 {
		j.slow = time.Time{}
		return false
	}
	// 补发时窗口远小于线路该有的量
	if l.lost > 0 && l.window < l.rate*l.rtt.Seconds()/2 {
		if j.slow.IsZero() {
			j.slow = now
		}
	} else {
		j.slow = time.Time{}
	}
	stuck := !j.slow.IsZero() && now.Sub(j.slow) > 2*l.rtt
	climbing := now.Sub(j.since) > 4*l.rtt && l.rate > j.base*1.12
	if !climbing && now.Sub(j.since) > 24*l.rtt { // 涨得很慢就不算，重新开始比
		j.base, j.since = l.rate, now
	}
	if !stuck && !climbing || now.Sub(j.last) < max(j.wait, 8*l.rtt) {
		return false
	}
	j.before, j.last = l.rate, now
	j.since, j.slow = time.Time{}, time.Time{}
	return true
}

// rawConn 找出最里面的系统连接，没有就返回 nil。
func rawConn(c any) syscall.RawConn {
	if n, ok := c.(interface{ NetConn() net.Conn }); ok {
		c = n.NetConn()
	}
	if sc, ok := c.(syscall.Conn); ok {
		if raw, err := sc.SyscallConn(); err == nil {
			return raw
		}
	}
	return nil
}

// newBooster 在这个平台或这种连接上用不了时返回 nil，nil 也可以照常调用 note。
func newBooster(c any) *booster {
	raw := rawConn(c)
	if raw == nil || !canBoost() {
		return nil
	}
	return &booster{raw: raw}
}

// widener 在收到的数据够多之后把系统的接收缓冲一次放大。系统自己也会慢慢放大，但丢包留下缺口时
// 会停住不长，对方就被挡着发不出新数据，缺口也就迟迟补不上。
type widener struct {
	raw syscall.RawConn
	sum int
}

const (
	widenAfter = 128 << 10
	widenTo    = 8 << 20 // 只是上限，用到多少才占多少
)

// got 记下刚收到多少，同一条连接不能同时调用。
func (w *widener) got(n int) {
	if w.raw == nil {
		return
	}
	if w.sum += n; w.sum >= widenAfter {
		widen(w.raw)
		w.raw = nil
	}
}

// note 记下刚写了多少；攒到一定量才算大流量，平时不花任何代价。同一条连接不能同时调用。
func (b *booster) note(n int) {
	if b == nil {
		return
	}
	if now := time.Now(); now.Sub(b.since) > boostEvery {
		b.since, b.burst = now, n
	} else {
		b.burst += n
	}
	if b.burst >= burstBytes {
		b.burst = -1 << 40 // 这一小段时间里只看一次
		b.hurry()
	}
	if b.sum += n; b.sum < boostBytes {
		return
	}
	b.sum = 0
	b.seen.Store(time.Now().UnixNano())
	if !b.on.Swap(true) {
		go b.run()
	}
}

// hurry 在突然有一批数据要发时调用。小文件太短，BBR 量不出线路真正有多快，会按低得多的速度慢慢送，
// 这时让它重新提速。来回时间变长说明线路真的满了，过一阵再说。
func (b *booster) hurry() {
	l, ok := readLink(b.raw)
	if !ok || l.startup || l.rate >= quick {
		return
	}
	now := time.Now()
	if l.queued {
		b.full = now.Add(10 * time.Second)
	}
	if now.After(b.full) {
		restart(b.raw)
	}
}

func (b *booster) run() {
	defer b.on.Store(false)
	var j judge
	t := time.NewTicker(boostEvery)
	defer t.Stop()
	for now := range t.C {
		l, ok := readLink(b.raw)
		if !ok {
			return
		}
		if l.backlog || l.lost > 0 {
			b.seen.Store(now.UnixNano())
		} else if now.UnixNano()-b.seen.Load() > int64(boostIdle) {
			return
		}
		if j.look(now, l) && !restart(b.raw) {
			return
		}
	}
}

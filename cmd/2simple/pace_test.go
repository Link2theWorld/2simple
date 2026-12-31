package main

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/apernet/quic-go/congestion"
	"github.com/apernet/quic-go/monotime"
)

type fakeRTT struct{ latest, smooth time.Duration }

func (f *fakeRTT) MinRTT() time.Duration                  { return f.latest }
func (f *fakeRTT) LatestRTT() time.Duration               { return f.latest }
func (f *fakeRTT) SmoothedRTT() time.Duration             { return f.smooth }
func (f *fakeRTT) MeanDeviation() time.Duration           { return 0 }
func (f *fakeRTT) MaxAckDelay() time.Duration             { return 25 * time.Millisecond }
func (f *fakeRTT) PTO(bool) time.Duration                 { return f.latest * 2 }
func (f *fakeRTT) UpdateRTT(time.Duration, time.Duration) {}
func (f *fakeRTT) SetMaxAckDelay(time.Duration)           {}
func (f *fakeRTT) SetInitialRTT(time.Duration)            {}

// line 是一条假线路：rate 字节每秒，来回 rtt，队列最多 buf 字节，另外随机丢 loss。
type line struct {
	rate, buf, loss float64
	rtt             time.Duration
}

type result struct {
	used  float64       // 送达速度占线路的比例
	wait  time.Duration // 平均排队多久
	waste float64       // 被挤掉的占多少，不算线路自己丢的
	p     []*pacer
}

// simulate 让几条连接一起在 l 上一直发，后面的每隔一秒加入一条。只统计后一半时间。
func simulate(l line, flows int, length time.Duration) result {
	const size = 1250
	r := rand.New(rand.NewPCG(1, 2))
	type ev struct {
		n    congestion.PacketNumber
		at   monotime.Time // 确认回来或者认定丢失的时间
		sent monotime.Time
		lost bool
	}
	type flow struct {
		p   *pacer
		f   *fakeRTT
		fly []ev
		n   congestion.PacketNumber
	}
	g := &group{}
	var fs []*flow
	var res result
	var got, wait, sent, squeezed float64
	begin := monotime.Time(time.Second)
	free := begin
	half := begin.Add(length / 2)
	for now := begin; now < begin.Add(length); now = now.Add(100 * time.Microsecond) {
		if len(fs) < flows && now >= begin.Add(time.Duration(len(fs))*time.Second) {
			f := &flow{p: newPacer(size, g), f: &fakeRTT{l.rtt, l.rtt}}
			f.p.SetRTTStatsProvider(f.f)
			fs = append(fs, f)
			res.p = append(res.p, f.p)
		}
		for _, i := range r.Perm(len(fs)) {
			f := fs[i]
			for len(f.fly) > 0 && f.fly[0].at <= now {
				e := f.fly[0]
				f.fly = f.fly[1:]
				in := congestion.ByteCount(size * (len(f.fly) + 1))
				if e.lost {
					f.p.OnCongestionEventEx(in, now, nil, []congestion.LostPacketInfo{{PacketNumber: e.n, BytesLost: size}})
					continue
				}
				f.f.latest = now.Sub(e.sent)
				f.f.smooth = (f.f.smooth*7 + f.f.latest) / 8
				if now > half {
					got += size
				}
				f.p.OnCongestionEventEx(in, now, []congestion.AckedPacketInfo{{PacketNumber: e.n, BytesAcked: size}}, nil)
			}
			for f.p.CanSend(congestion.ByteCount(size*len(f.fly))) && f.p.HasPacingBudget(now) {
				f.p.OnPacketSent(now, congestion.ByteCount(size*(len(f.fly)+1)), f.n, size, true)
				q := max(0, free.Sub(now)).Seconds() * l.rate
				drop := q+size > l.buf
				if now > half {
					sent++
					if drop {
						squeezed++
					} else {
						wait += q / l.rate
					}
				}
				if !drop {
					free = max(free, now).Add(time.Duration(size / l.rate * 1e9))
				}
				f.fly = append(f.fly, ev{f.n, max(free, now).Add(l.rtt), now, drop || r.Float64() < l.loss})
				f.n++
			}
		}
	}
	res.used = got / (l.rate * length.Seconds() / 2)
	res.wait = time.Duration(wait / max(1, sent-squeezed) * 1e9)
	res.waste = squeezed / max(1, sent)
	return res
}

func TestPacer(t *testing.T) {
	const mbit = 125000
	for _, c := range []struct {
		name  string
		l     line
		flows int
		want  float64
	}{
		{"干净", line{100 * mbit, 4 << 20, 0, 150 * time.Millisecond}, 1, 0.93},
		{"丢百分之一", line{100 * mbit, 4 << 20, 0.01, 150 * time.Millisecond}, 1, 0.92},
		{"丢百分之五", line{100 * mbit, 4 << 20, 0.05, 150 * time.Millisecond}, 1, 0.88},
		{"丢百分之二十", line{100 * mbit, 4 << 20, 0.2, 150 * time.Millisecond}, 1, 0.68},
		{"缓冲很浅", line{100 * mbit, 100 << 10, 0, 150 * time.Millisecond}, 1, 0.88},
		{"慢线路", line{5 * mbit, 256 << 10, 0.02, 80 * time.Millisecond}, 1, 0.88},
		{"很近", line{300 * mbit, 1 << 20, 0, 2 * time.Millisecond}, 1, 0.88},
		{"三条，干净", line{100 * mbit, 4 << 20, 0, 150 * time.Millisecond}, 3, 0.93},
		{"三条，丢百分之一", line{100 * mbit, 4 << 20, 0.01, 150 * time.Millisecond}, 3, 0.92},
		{"三条，丢百分之五", line{100 * mbit, 4 << 20, 0.05, 150 * time.Millisecond}, 3, 0.88},
		{"三条，缓冲很浅", line{100 * mbit, 100 << 10, 0, 150 * time.Millisecond}, 3, 0.85},
		{"三条，缓冲很浅又丢", line{100 * mbit, 100 << 10, 0.02, 150 * time.Millisecond}, 3, 0.82},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := simulate(c.l, c.flows, 20*time.Second)
			var est []string
			for _, p := range r.p {
				est = append(est, fmt.Sprintf("%.0f兆 丢%.1f%% 算丢包线路%v", p.rate()/mbit, p.loss()*100, p.lossy.Load()))
			}
			t.Logf("用上 %.0f%%，排队 %v，挤掉 %.1f%% %v", r.used*100, r.wait.Round(time.Millisecond/10), r.waste*100, est)
			if r.used < c.want {
				t.Errorf("只用上 %.0f%%，应该有 %.0f%%", r.used*100, c.want*100)
			}
			if r.wait > c.l.rtt/4+20*time.Millisecond {
				t.Errorf("排队 %v，太久了", r.wait)
			}
			if r.waste > 0.1 {
				t.Errorf("挤掉 %.1f%%，太浪费了", r.waste*100)
			}
			for _, p := range r.p {
				if c.l.loss == 0 && p.loss() > 0.02 {
					t.Errorf("没有丢包却按 %.1f%% 来补", p.loss()*100)
				}
				if c.flows == 1 && p.lossy.Load() != (c.l.loss > 0) {
					t.Errorf("线路丢包 %v，判断成 %v", c.l.loss, p.lossy.Load())
				}
			}
		})
	}
}

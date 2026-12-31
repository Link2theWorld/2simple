package main

import (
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

// simulate 在一条假线路上一直发：rate 字节每秒，来回 rtt，队列最多 buf 字节，另外随机丢 loss。
// 返回送达速度占线路的比例，以及最后的平均排队时间。
func simulate(rate float64, rtt time.Duration, buf, loss float64, length time.Duration) (float64, time.Duration, *pacer) {
	const size = 1250
	r := rand.New(rand.NewPCG(1, 2))
	f := &fakeRTT{rtt, rtt}
	p := newPacer(size)
	p.SetRTTStatsProvider(f)
	type ev struct {
		n    congestion.PacketNumber
		at   monotime.Time // 确认回来或者认定丢失的时间
		sent monotime.Time
		lost bool
	}
	var fly []ev
	var n congestion.PacketNumber
	var got, wait float64
	var waits int
	begin := monotime.Time(time.Second)
	free := begin
	half := begin.Add(length / 2)
	for now := begin; now < begin.Add(length); now = now.Add(100 * time.Microsecond) {
		for len(fly) > 0 && fly[0].at <= now {
			e := fly[0]
			fly = fly[1:]
			in := congestion.ByteCount(size * (len(fly) + 1))
			if e.lost {
				p.OnCongestionEventEx(in, now, nil, []congestion.LostPacketInfo{{PacketNumber: e.n, BytesLost: size}})
				continue
			}
			f.latest = now.Sub(e.sent)
			f.smooth = (f.smooth*7 + f.latest) / 8
			if now > half {
				got += size
			}
			p.OnCongestionEventEx(in, now, []congestion.AckedPacketInfo{{PacketNumber: e.n, BytesAcked: size}}, nil)
		}
		for p.CanSend(congestion.ByteCount(size*len(fly))) && p.HasPacingBudget(now) {
			p.OnPacketSent(now, congestion.ByteCount(size*(len(fly)+1)), n, size, true)
			q := max(0, free.Sub(now)).Seconds() * rate
			drop := q+size > buf
			if !drop {
				free = max(free, now).Add(time.Duration(size / rate * 1e9))
				if now > half {
					wait += q / rate
					waits++
				}
			}
			at := max(free, now).Add(rtt)
			fly = append(fly, ev{n, at, now, drop || r.Float64() < loss})
			n++
		}
	}
	return got / (rate * length.Seconds() / 2), time.Duration(wait / float64(max(1, waits)) * 1e9), p
}

func TestPacer(t *testing.T) {
	const mbit = 125000
	for _, c := range []struct {
		name      string
		rate      float64
		rtt       time.Duration
		buf, loss float64
		want      float64
	}{
		{"干净", 100 * mbit, 150 * time.Millisecond, 4 << 20, 0, 0.93},
		{"丢百分之一", 100 * mbit, 150 * time.Millisecond, 4 << 20, 0.01, 0.92},
		{"丢百分之五", 100 * mbit, 150 * time.Millisecond, 4 << 20, 0.05, 0.88},
		{"丢百分之二十", 100 * mbit, 150 * time.Millisecond, 4 << 20, 0.2, 0.68},
		{"缓冲很浅", 100 * mbit, 150 * time.Millisecond, 100 << 10, 0, 0.88},
		{"慢线路", 5 * mbit, 80 * time.Millisecond, 256 << 10, 0.02, 0.88},
		{"很近", 300 * mbit, 2 * time.Millisecond, 1 << 20, 0, 0.88},
	} {
		got, wait, p := simulate(c.rate, c.rtt, c.buf, c.loss, 20*time.Second)
		t.Logf("%s：用上 %.0f%%，排队 %v，估计丢包 %.1f%%，估计速度 %.0f 兆", c.name, got*100, wait.Round(time.Millisecond/10), p.loss()*100, p.rate()/mbit)
		if got < c.want {
			t.Errorf("%s：只用上 %.0f%%，应该有 %.0f%%", c.name, got*100, c.want*100)
		}
		if wait > c.rtt/4+20*time.Millisecond {
			t.Errorf("%s：排队 %v，太久了", c.name, wait)
		}
		if c.loss == 0 && p.loss() > 0.02 {
			t.Errorf("%s：没有丢包却按 %.1f%% 来补", c.name, p.loss()*100)
		}
	}
}

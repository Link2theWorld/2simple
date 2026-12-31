package main

import (
	"time"

	"github.com/apernet/quic-go/congestion"
	"github.com/apernet/quic-go/monotime"
)

// pacer 决定 UDP 连接发多快。思路和 BBR 一样：量出线路实际送达的速度和最短的来回时间，照着这个速度匀速发，
// 不因为丢了几个包就降速。和 BBR 不同的是会把线路本来就有的丢包补上：
// 只看自己发得比线路慢的那几轮丢了多少，那时的丢包不是我们挤出来的。
type pacer struct {
	rtt congestion.RTTStatsProvider
	mss float64

	pkts  []pkt // 还没有下文的包，按包号排，第一个是 first 号
	first congestion.PacketNumber

	delivered   float64 // 一共送达多少字节
	deliveredAt monotime.Time
	firstSent   monotime.Time // 当前这批里最早发出的时间

	round     int
	roundEnd  float64 // 送达量到这么多就算过了一轮
	roundAck  float64
	roundLost float64
	roundIdle float64 // 这一轮送达的里面，有多少是手头没数据时发的

	bw      [bwRounds]float64 // 最近几轮各自的最大送达速度，字节每秒
	minRTT  time.Duration
	minAt   monotime.Time
	mode    int
	full    float64 // 判断提速到头用的
	fullN   int
	phase   int
	phaseAt monotime.Time
	quiet   monotime.Time // 量最短来回时间量到什么时候
	low     time.Duration // 这次量到的

	ownAck, ownLost float64 // 慢发的那几轮里送达和丢掉的，逐渐淡忘

	tokens  float64
	tokenAt monotime.Time
	choked  bool // 最近是被在途的量卡住的，不是没数据可发
}

type pkt struct {
	bytes       float64
	sent        monotime.Time
	first       monotime.Time
	delivered   float64
	deliveredAt monotime.Time
	idle        bool // 发它的时候手头没有更多数据，量出来的速度偏低
	calm        bool // 发它的时候比线路慢，它要是丢了，就是线路自己丢的
}

const (
	bwRounds  = 10
	startPkts = 32
	startGain = 2.77
	rttFor    = 10 * time.Second
	maxLoss   = 0.3 // 最多按这么多丢包来补

	modeStart = iota
	modeDrain
	modeCruise
	modeQuiet
)

var gains = [...]float64{1.25, 0.75, 1, 1, 1, 1, 1, 1}

func newPacer(size congestion.ByteCount) *pacer { return &pacer{mss: float64(size), mode: modeStart} }

func (p *pacer) rate() float64 {
	var m float64
	for _, v := range p.bw {
		m = max(m, v)
	}
	return m
}

// loss 是线路自己的丢包率。
func (p *pacer) loss() float64 {
	if p.ownAck+p.ownLost < 50*p.mss {
		return 0
	}
	return min(p.ownLost/(p.ownAck+p.ownLost), maxLoss)
}

func (p *pacer) gain() float64 {
	switch p.mode {
	case modeStart:
		return startGain
	case modeDrain:
		return 1 / startGain
	case modeQuiet:
		return 0.75
	}
	return gains[p.phase]
}

func (p *pacer) base() time.Duration {
	if p.minRTT > 0 {
		return p.minRTT
	}
	if p.rtt != nil {
		if r := p.rtt.SmoothedRTT(); r > 0 {
			return r
		}
	}
	return 100 * time.Millisecond
}

// pace 是现在的发送速度，字节每秒。
func (p *pacer) pace() float64 {
	r := p.rate()
	if p.mode == modeStart {
		r = max(r, startPkts*p.mss/p.base().Seconds())
	}
	return max(p.gain()*r/(1-p.loss()*p.spare()), 2*p.mss/p.base().Seconds())
}

// spare 看线路上排队多不多：没排队是 1，排到来回时间的四分之一就是 0，那时不再补丢包。
func (p *pacer) spare() float64 {
	if p.rtt == nil || p.minRTT == 0 {
		return 1
	}
	q := p.rtt.SmoothedRTT() - p.minRTT
	return 1 - min(1, max(0, q.Seconds()/(p.minRTT/4+5*time.Millisecond).Seconds()))
}

func (p *pacer) window() float64 {
	r := p.rate() / (1 - p.loss())
	if r == 0 {
		return startPkts * p.mss
	}
	w := r * p.base().Seconds()
	g := 2.0
	switch p.mode {
	case modeStart:
		g = startGain
	case modeQuiet:
		return max(w/2, 4*p.mss)
	}
	delay := 25 * time.Millisecond // 对方可能攒一会儿才确认
	if p.rtt != nil {
		delay = min(p.rtt.MaxAckDelay(), delay)
	}
	return max(g*w+r*delay.Seconds(), startPkts*p.mss)
}

func (p *pacer) burst() float64 { return max(10*p.mss, p.pace()*0.002) }

func (p *pacer) refill(now monotime.Time) {
	b := p.burst()
	if p.tokenAt.IsZero() {
		p.tokens = b
	} else if d := now.Sub(p.tokenAt); d > 0 {
		p.tokens = min(b, p.tokens+p.pace()*d.Seconds())
	}
	p.tokenAt = now
}

func (p *pacer) SetRTTStatsProvider(r congestion.RTTStatsProvider) { p.rtt = r }
func (p *pacer) SetMaxDatagramSize(n congestion.ByteCount)         { p.mss = float64(n) }
func (p *pacer) GetCongestionWindow() congestion.ByteCount {
	return congestion.ByteCount(p.window())
}
func (p *pacer) CanSend(inFlight congestion.ByteCount) bool {
	ok := float64(inFlight) < p.window()
	p.choked = p.choked || !ok
	return ok
}
func (p *pacer) InSlowStart() bool            { return p.mode == modeStart }
func (p *pacer) InRecovery() bool             { return false }
func (p *pacer) MaybeExitSlowStart()          {}
func (p *pacer) OnRetransmissionTimeout(bool) {}

func (p *pacer) HasPacingBudget(now monotime.Time) bool {
	p.refill(now)
	return p.tokens >= p.mss
}

func (p *pacer) TimeUntilSend(congestion.ByteCount) monotime.Time {
	if p.tokenAt.IsZero() || p.tokens >= p.mss {
		return 0
	}
	d := time.Duration((p.mss - p.tokens) / p.pace() * float64(time.Second))
	return p.tokenAt.Add(max(d, congestion.MinPacingDelay))
}

func (p *pacer) OnPacketSent(now monotime.Time, inFlight congestion.ByteCount, n congestion.PacketNumber, size congestion.ByteCount, tracked bool) {
	p.refill(now)
	p.choked = p.choked && float64(inFlight) > p.window()/2
	idle := p.tokens >= p.burst() && !p.choked
	p.tokens -= float64(size)
	if !tracked {
		return
	}
	if inFlight <= size || p.firstSent.IsZero() {
		p.firstSent, p.deliveredAt = now, now
	}
	if len(p.pkts) == 0 {
		p.first = n
	}
	for p.first+congestion.PacketNumber(len(p.pkts)) < n {
		p.pkts = append(p.pkts, pkt{})
	}
	p.pkts = append(p.pkts, pkt{float64(size), now, p.firstSent, p.delivered, p.deliveredAt, idle, p.mode == modeCruise && gains[p.phase] < 1})
}

// take 取出一个包的记录；没有的话返回空的。
func (p *pacer) take(n congestion.PacketNumber) pkt {
	i := int(n - p.first)
	if n < p.first || i >= len(p.pkts) {
		return pkt{}
	}
	k := p.pkts[i]
	p.pkts[i] = pkt{}
	return k
}

func (p *pacer) OnPacketAcked(congestion.PacketNumber, congestion.ByteCount, congestion.ByteCount, monotime.Time) {
}
func (p *pacer) OnCongestionEvent(congestion.PacketNumber, congestion.ByteCount, congestion.ByteCount) {
}

func (p *pacer) OnCongestionEventEx(inFlight congestion.ByteCount, now monotime.Time, acked []congestion.AckedPacketInfo, lost []congestion.LostPacketInfo) {
	left := float64(inFlight)
	for _, l := range lost {
		k := p.take(l.PacketNumber)
		p.roundLost += k.bytes
		if k.calm {
			p.ownLost += k.bytes
		}
		left -= float64(l.BytesLost)
	}
	var newest pkt
	for _, a := range acked {
		k := p.take(a.PacketNumber)
		left -= float64(a.BytesAcked)
		if k.bytes == 0 {
			continue
		}
		p.delivered += k.bytes
		p.roundAck += k.bytes
		if k.calm {
			p.ownAck += k.bytes
		}
		if k.idle {
			p.roundIdle += k.bytes
		}
		if k.sent >= newest.sent {
			newest = k
		}
	}
	i := 0
	for i < len(p.pkts) && p.pkts[i].bytes == 0 {
		i++
	}
	p.pkts, p.first = p.pkts[i:], p.first+congestion.PacketNumber(i)
	if newest.bytes == 0 {
		return
	}
	p.deliveredAt, p.firstSent = now, newest.sent
	p.seeRTT(now)
	if newest.delivered >= p.roundEnd {
		p.nextRound()
	}
	span := max(newest.sent.Sub(newest.first), now.Sub(newest.deliveredAt))
	if span >= p.minRTT && span > 0 {
		if v := (p.delivered - newest.delivered) / span.Seconds(); !newest.idle || v > p.rate() {
			i := p.round % bwRounds
			p.bw[i] = max(p.bw[i], v)
		}
	}
	p.step(now, left)
}

func (p *pacer) seeRTT(now monotime.Time) {
	if p.rtt == nil {
		return
	}
	r := p.rtt.LatestRTT()
	if r <= 0 {
		return
	}
	if p.minRTT == 0 || r <= p.minRTT {
		p.minRTT, p.minAt = r, now
	} else if now.Sub(p.minAt) > rttFor && p.mode == modeCruise {
		// 太久没见到更短的：少发一会儿，等排队的都走完再量一次
		p.mode, p.quiet, p.low = modeQuiet, now.Add(2*p.minRTT+100*time.Millisecond), r
	}
	if p.mode == modeQuiet {
		p.low = min(p.low, r)
	}
}

func (p *pacer) nextRound() {
	bad := p.roundLost > 0.3*(p.roundAck+p.roundLost)
	idle := p.roundIdle > p.roundAck/2 // 数据不够多，看不出到没到头
	p.roundAck, p.roundLost, p.roundIdle = 0, 0, 0
	p.roundEnd = p.delivered
	if p.mode == modeStart && !idle {
		if r := p.rate(); r > p.full*1.25 {
			p.full, p.fullN = r, 0
		} else if p.fullN++; p.fullN >= 3 || bad && p.fullN >= 2 {
			p.mode = modeDrain
		}
	}
	p.round++
	p.bw[p.round%bwRounds] = 0
}

func (p *pacer) step(now monotime.Time, inFlight float64) {
	bdp := p.rate() * p.base().Seconds()
	switch p.mode {
	case modeDrain:
		if inFlight <= bdp {
			p.mode, p.phase, p.phaseAt = modeCruise, 2, now
		}
	case modeQuiet:
		if now > p.quiet {
			p.minRTT, p.minAt = p.low, now
			p.mode, p.phase, p.phaseAt = modeCruise, 0, now
		}
	case modeCruise:
		if now.Sub(p.phaseAt) > p.base() || gains[p.phase] < 1 && inFlight <= bdp {
			if gains[p.phase] < 1 {
				p.ownAck, p.ownLost = p.ownAck*0.8, p.ownLost*0.8
			}
			p.phase, p.phaseAt = (p.phase+1)%len(gains), now
		}
	}
}

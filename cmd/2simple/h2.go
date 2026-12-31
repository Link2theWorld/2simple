package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// 这里只实现客户端用得到的那部分 HTTP/2。窗口攒够一大段才补一次，大流量时上行几乎没有额外的小包。
// 丢包时要等缺口补齐才轮到补窗口，所以窗口要比补的步子大得多，不然对方会停下来等。
const (
	connWindow   = 64 << 20
	connStep     = 7680 << 10
	streamWindow = 6 << 20
	streamStep   = 3 << 20
	streamMore   = 5 << 20 // 应用读得快的流，每次补窗口时多给这么多
	streamExtra  = 2 * streamMore
	pingAfter    = 10 * time.Second // 发了东西却这么久没有任何回音，就问一声
	pingWait     = 10 * time.Second
)

var (
	errConnClosed = errors.New("连接已断开")
	errReset      = errors.New("请求被对方中断")
)

type h2conn struct {
	c  net.Conn
	fr *http2.Framer

	sh   *shaper
	wide widener

	wmu  sync.Mutex // 管编码
	wbuf bytes.Buffer
	henc *hpack.Encoder
	hbuf bytes.Buffer
	next uint32

	mu         sync.Mutex // 管下面这些和每个流的状态
	streams    map[uint32]*h2stream
	reserved   int // 占了名额、还没登记的流
	opened     int // 一共开过多少流
	limit      int // 开到这么多就不再接新的，线路丢包时放宽，见 quota
	long       bool
	born       time.Time
	sendWin    int
	peerWin    int
	maxFrame   int
	maxStreams int
	draining   bool
	err        error
	unacked    int
	extra      int // 所有流一共多给了多少窗口

	lastRead, lastWrite atomic.Int64
	busy                meter
}

type h2stream struct {
	h      *h2conn
	id     uint32
	cond   *sync.Cond // 用 h.mu
	win    int        // 还能发多少
	bufs   []*[]byte
	off    int
	status int
	recvd  int
	extra  int // 多给了多少窗口
	given  time.Time
	total  int  // 上行一共写了多少
	eof    bool // 对方发完了
	sent   bool // 我们发完了
	err    error
}

// meter 估计最近两秒左右传了多少。
type meter struct {
	mu   sync.Mutex
	v    float64
	last time.Time
}

func (m *meter) add(n int) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if gone := now.Sub(m.last).Seconds(); gone < 2 {
		m.v *= 1 - gone/2
	} else {
		m.v = 0
	}
	m.v += float64(n)
	m.last = now
	return m.v
}

var frameBufs = sync.Pool{New: func() any { b := make([]byte, 0, 16<<10); return &b }}

func newH2(c net.Conn) (*h2conn, error) {
	h := &h2conn{c: c, wide: widener{raw: rawConn(c)}, born: time.Now(), limit: 10 + rand.IntN(9), next: 1, streams: map[uint32]*h2stream{},
		sendWin: 65535, peerWin: 65535, maxFrame: 16 << 10, maxStreams: 100}
	h.fr = http2.NewFramer(&h.wbuf, bufio.NewReaderSize(c, 32<<10))
	h.fr.SetReuseFrames()
	h.fr.SetMaxReadFrameSize(16 << 10)
	h.fr.ReadMetaHeaders = hpack.NewDecoder(64<<10, nil)
	h.fr.MaxHeaderListSize = 256 << 10
	h.henc = hpack.NewEncoder(&h.hbuf)
	h.wbuf.WriteString(http2.ClientPreface)
	h.fr.WriteSettings(
		http2.Setting{ID: http2.SettingHeaderTableSize, Val: 64 << 10},
		http2.Setting{ID: http2.SettingEnablePush, Val: 0},
		http2.Setting{ID: http2.SettingInitialWindowSize, Val: streamWindow},
		http2.Setting{ID: http2.SettingMaxHeaderListSize, Val: 256 << 10})
	h.fr.WriteWindowUpdate(0, connWindow-65535)
	hello := bytes.Clone(h.wbuf.Bytes())
	h.wbuf.Reset()
	now := time.Now().UnixNano()
	h.lastRead.Store(now)
	h.lastWrite.Store(now)
	h.sh = newShaper(c, hello, func() { h.lastWrite.Store(time.Now().UnixNano()) }, func() { h.fail(errConnClosed) })
	go h.readLoop()
	go h.watch()
	return h, nil
}

// control 马上发一个控制帧。
func (h *h2conn) control(f func()) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	f()
	h.sh.control(h.wbuf.Bytes())
	h.wbuf.Reset()
}

// reset 取消一个流，排在它已有的数据后面。
func (h *h2conn) reset(id uint32, code http2.ErrCode) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	h.fr.WriteRSTStream(id, code)
	h.sh.frame(id, h.wbuf.Bytes())
	h.wbuf.Reset()
}

func (h *h2conn) fail(err error) {
	h.mu.Lock()
	if h.err == nil {
		h.err = err
	}
	for id, s := range h.streams {
		if s.err == nil && !(s.eof && s.sent) {
			s.err = err
		}
		delete(h.streams, id)
		s.cond.Broadcast()
	}
	h.mu.Unlock()
	h.sh.close()
	h.c.Close()
}

// watch 只在“发了东西没回音”时才发 ping，空闲时一声不响。
func (h *h2conn) watch() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var asked time.Time
	for now := range t.C {
		h.mu.Lock()
		dead, idle := h.err != nil, len(h.streams)+h.reserved == 0
		drained := idle && (h.draining || h.opened >= h.quota() && now.Sub(h.born) > minAge)
		h.mu.Unlock()
		if dead {
			return
		}
		if drained {
			h.fail(errConnClosed)
			return
		}
		r, w := time.Unix(0, h.lastRead.Load()), time.Unix(0, h.lastWrite.Load())
		switch {
		case !asked.IsZero() && r.After(asked):
			asked = time.Time{}
		case !asked.IsZero():
			if now.Sub(asked) > pingWait {
				h.fail(errConnClosed)
				return
			}
		case !idle && w.After(r) && now.Sub(w) > pingAfter:
			asked = time.Now()
			go h.control(func() { h.fr.WritePing(false, [8]byte{1}) })
		}
	}
}

func (h *h2conn) readLoop() {
	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			var se http2.StreamError
			if errors.As(err, &se) {
				h.end(se.StreamID, errReset)
				h.reset(se.StreamID, se.Code)
				continue
			}
			h.fail(errConnClosed)
			return
		}
		h.lastRead.Store(time.Now().UnixNano())
		switch f := f.(type) {
		case *http2.DataFrame:
			h.onData(f)
			h.sh.got()
		case *http2.UnknownFrame:
			h.sh.got()
		case *http2.MetaHeadersFrame:
			h.mu.Lock()
			if s := h.streams[f.StreamID]; s != nil {
				if s.status == 0 {
					for _, c := range f.PseudoValue("status") {
						s.status = s.status*10 + int(c-'0')
					}
					if s.status < 200 {
						s.status = 0
					}
				}
				s.eof = s.eof || f.StreamEnded()
				s.cond.Broadcast()
			}
			h.mu.Unlock()
		case *http2.RSTStreamFrame:
			h.end(f.StreamID, errReset)
		case *http2.SettingsFrame:
			if !f.IsAck() {
				h.onSettings(f)
			}
		case *http2.PingFrame:
			if !f.IsAck() {
				d := f.Data
				h.control(func() { h.fr.WritePing(true, d) })
			}
		case *http2.WindowUpdateFrame:
			h.mu.Lock()
			if f.StreamID == 0 {
				h.sendWin += int(f.Increment)
				for _, s := range h.streams {
					s.cond.Broadcast()
				}
			} else if s := h.streams[f.StreamID]; s != nil {
				s.win += int(f.Increment)
				s.cond.Broadcast()
			}
			h.mu.Unlock()
		case *http2.GoAwayFrame:
			h.mu.Lock()
			h.draining = true
			for id, s := range h.streams {
				if id > f.LastStreamID {
					s.err = errReset
					delete(h.streams, id)
					s.cond.Broadcast()
				}
			}
			h.mu.Unlock()
		}
	}
}

func (h *h2conn) onSettings(f *http2.SettingsFrame) {
	table := -1
	h.mu.Lock()
	f.ForeachSetting(func(s http2.Setting) error {
		switch s.ID {
		case http2.SettingInitialWindowSize:
			d := int(s.Val) - h.peerWin
			h.peerWin = int(s.Val)
			for _, st := range h.streams {
				st.win += d
				st.cond.Broadcast()
			}
		case http2.SettingMaxFrameSize:
			h.maxFrame = min(int(s.Val), 16<<10)
		case http2.SettingMaxConcurrentStreams:
			h.maxStreams = int(min(s.Val, 1<<20))
		case http2.SettingHeaderTableSize:
			table = int(min(s.Val, 64<<10))
		}
		return nil
	})
	h.mu.Unlock()
	h.control(func() {
		if table >= 0 {
			h.henc.SetMaxDynamicTableSizeLimit(uint32(table))
		}
		h.fr.WriteSettingsAck()
	})
}

func (h *h2conn) onData(f *http2.DataFrame) {
	n := int(f.Length)
	h.busy.add(n)
	h.wide.got(n)
	h.mu.Lock()
	// 整条连接的窗口收到就算用掉，免得几个不读数据的下载把别人也卡住；
	// 每个流自己的窗口等应用真读走了才补。
	h.unacked += n
	give := 0
	if h.unacked >= connStep {
		give, h.unacked = h.unacked, 0
	}
	if s := h.streams[f.StreamID]; s != nil {
		if d := f.Data(); len(d) > 0 {
			b := frameBufs.Get().(*[]byte)
			*b = append((*b)[:0], d...)
			s.bufs = append(s.bufs, b)
		}
		s.recvd += n - len(f.Data())
		s.eof = s.eof || f.StreamEnded()
		s.cond.Broadcast()
	}
	h.mu.Unlock()
	if give > 0 {
		h.control(func() { h.fr.WriteWindowUpdate(0, uint32(give)) })
	}
}

func (h *h2conn) end(id uint32, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s := h.streams[id]; s != nil {
		if s.err == nil && !(s.eof && s.sent) {
			s.err = err
		}
		delete(h.streams, id)
		s.cond.Broadcast()
	}
}

// reserve 占一个名额；连接不能再开新流时返回 false。
func (h *h2conn) reserve() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err != nil || h.draining || len(h.streams)+h.reserved >= h.maxStreams {
		return false
	}
	h.reserved++
	h.opened++
	return true
}

// open 发出请求头。要先 reserve 成功。
func (h *h2conn) open(fields []hpack.HeaderField) (*h2stream, error) {
	h.wmu.Lock()
	defer h.wmu.Unlock()
	h.mu.Lock()
	h.reserved--
	if h.err != nil {
		h.mu.Unlock()
		return nil, h.err
	}
	s := &h2stream{h: h, id: h.next, win: h.peerWin, given: time.Now()}
	s.cond = sync.NewCond(&h.mu)
	h.next += 2
	if h.next > 1<<30 {
		h.draining = true
	}
	h.streams[s.id] = s
	maxFrame := h.maxFrame
	h.mu.Unlock()

	h.hbuf.Reset()
	for _, f := range fields {
		h.henc.WriteField(f)
	}
	for b, first := h.hbuf.Bytes(), true; first || len(b) > 0; first = false {
		p := b[:min(len(b), maxFrame)]
		b = b[len(p):]
		if first {
			h.fr.WriteHeaders(http2.HeadersFrameParam{StreamID: s.id, BlockFragment: p, EndHeaders: len(b) == 0})
		} else {
			h.fr.WriteContinuation(s.id, len(b) == 0, p)
		}
	}
	h.sh.frame(0, h.wbuf.Bytes())
	h.wbuf.Reset()
	return s, nil
}

func (s *h2stream) Write(p []byte) (int, error) { return s.write(p, false) }

// WriteLast 发完 p 就结束上行。p 不能是空的。
func (s *h2stream) WriteLast(p []byte) error {
	_, err := s.write(p, true)
	return err
}

func (s *h2stream) write(p []byte, last bool) (int, error) {
	h, total := s.h, 0
	for len(p) > 0 {
		h.mu.Lock()
		for s.err == nil && (s.win <= 0 || h.sendWin <= 0) {
			s.cond.Wait()
		}
		if s.err != nil {
			h.mu.Unlock()
			return total, s.err
		}
		n := min(len(p), s.win, h.sendWin, h.maxFrame)
		s.win -= n
		h.sendWin -= n
		end := last && n == len(p)
		if end {
			s.sent = true
		}
		h.mu.Unlock()
		s.total += n
		if err := h.sh.data(s.id, p[:n], end, s.total > rushQueue); err != nil {
			return total, err
		}
		h.busy.add(n)
		total += n
		p = p[n:]
	}
	return total, nil
}

// waitStatus 等响应头。
func (s *h2stream) waitStatus() (int, error) {
	s.h.mu.Lock()
	defer s.h.mu.Unlock()
	for s.status == 0 && s.err == nil && !s.eof {
		s.cond.Wait()
	}
	if s.status == 0 {
		return 0, errReset
	}
	return s.status, nil
}

func (s *h2stream) Read(p []byte) (int, error) {
	h := s.h
	h.mu.Lock()
	for len(s.bufs) == 0 && s.err == nil && !s.eof {
		s.cond.Wait()
	}
	n := 0
	for n < len(p) && len(s.bufs) > 0 {
		b := s.bufs[0]
		m := copy(p[n:], (*b)[s.off:])
		n += m
		if s.off += m; s.off == len(*b) {
			s.off = 0
			s.bufs[0] = nil
			s.bufs = s.bufs[1:]
			frameBufs.Put(b)
		}
	}
	var err error
	if n == 0 && len(p) > 0 {
		if err = s.err; s.eof {
			err = io.EOF // 对方已经完整发完，之后再断开也不算错
		}
	}
	s.recvd += n
	give := 0
	if s.recvd >= streamStep && !s.eof && s.err == nil {
		give, s.recvd = s.recvd, 0
		now := time.Now()
		// 读得快、又没积压，才多给：应用要是停下不读，最多就堆这么多
		if now.Sub(s.given) < time.Second && len(s.bufs) < 64 && s.extra < streamExtra && h.extra < connExtra {
			give += streamMore
			s.extra += streamMore
			h.extra += streamMore
		}
		s.given = now
	}
	h.mu.Unlock()
	if give > 0 {
		h.control(func() { h.fr.WriteWindowUpdate(s.id, uint32(give)) })
	}
	return n, err
}

// Close 收掉这个流；没有正常结束的话告诉对方取消。
func (s *h2stream) Close() error {
	h := s.h
	h.mu.Lock()
	live := h.streams[s.id] == s
	cancel := live && !(s.eof && s.sent)
	delete(h.streams, s.id)
	h.extra -= s.extra
	s.extra = 0
	if s.err == nil {
		s.err = errConnClosed
	}
	for _, b := range s.bufs {
		frameBufs.Put(b)
	}
	s.bufs = nil
	s.cond.Broadcast()
	h.mu.Unlock()
	if cancel {
		h.reset(s.id, http2.ErrCodeCancel)
	}
	return nil
}

// pool 平时备着两条连接，靠前的忙不过来时用第二条。每条连接开过十几个流就不再接新的，
// 下一条提前在后台拨好。
type pool struct {
	dial    func(context.Context) (*h2conn, error)
	max     int
	mu      sync.Mutex
	conns   []*h2conn
	dialing chan struct{} // 正在拨号时不为空，拨完关闭
	lossy   time.Time     // 最近一次看到线路丢包
	err     error
	failed  time.Time // 最近一次没拨通
}

const (
	busyBytes   = 512 << 10
	pickBytes   = 100 << 10 // 第一条的积压超过这么多，才考虑换到更闲的一条
	secondAfter = 3         // 第一条开过这么多流，就备好第二条
	spareLimit  = 3         // 剩下的名额不多于这么多时，提前拨下一条
	minAge      = 2 * time.Second
	lossyFor    = time.Minute // 看到丢包之后，这么久都按丢包的线路对待
	lossyMore   = 5           // 线路丢包时，一条连接能多接这么多倍的流
	lossyConns  = 3           // 平时备两条
)

// look 查一下这条连接丢包多不多，并记下线路现在算不算丢包。
func (h *h2conn) look(bad bool) (int, bool) {
	now := lossyConn(h.c)
	h.sh.setLossy(bad || now)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.long = bad || now
	return len(h.streams) + h.reserved, now
}

// quota 一共能开多少流。线路丢包时，新连接要很久才能提起速度，所以多用一阵再换。要先锁 h.mu。
func (h *h2conn) quota() int {
	if h.long {
		return h.limit * lossyMore
	}
	return h.limit
}

func (h *h2conn) used() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.opened
}

func (h *h2conn) full() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.opened == h.quota()
}

// spare 还能接几个新流；换得太勤没有意义，所以刚建好的连接先不算满。
func (h *h2conn) spare() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err != nil || h.draining {
		return -1
	}
	n := h.quota() - h.opened
	if n <= 0 && time.Since(h.born) < minAge {
		n = 1
	}
	if n <= 0 {
		return 0
	}
	return min(n, h.maxStreams-len(h.streams)-h.reserved)
}

// most 平时备几条；线路丢包时多备几条，请求分开走。
func (p *pool) most(bad bool) int {
	if bad {
		return max(p.max, lossyConns)
	}
	return p.max
}

func (p *pool) get(ctx context.Context) (*h2conn, error) {
	for {
		p.mu.Lock()
		live := make([]*h2conn, 0, len(p.conns))
		var best *h2conn
		var load float64
		open, left, fewest := 0, 0, 0
		bad := time.Since(p.lossy) < lossyFor
		for _, h := range p.conns {
			active, now := h.look(bad)
			if now {
				p.lossy, bad = time.Now(), true
			}
			n := h.spare()
			if n < 0 {
				continue
			}
			live = append(live, h)
			if n == 0 {
				continue
			}
			open++
			left += n
			// 靠前的优先：后面的要明显更闲才选它
			l := h.busy.add(0) + float64(h.sh.backlog())*400
			switch {
			case best == nil || load > pickBytes && l < load/2 && !bad:
				best, load, fewest = h, l, active
			case bad && active < fewest: // 分开走，一条上的缺口不会挡住所有请求
				best, load, fewest = h, l, active
			}
		}
		p.conns = live
		wait := p.dialing
		if wait == nil && (open == 0 || open < p.most(bad) && (load > busyBytes || left <= spareLimit || best.used() >= secondAfter)) {
			wait = make(chan struct{})
			p.dialing = wait
			go p.connect(wait)
		}
		p.mu.Unlock()
		if best != nil && best.reserve() {
			if best.full() {
				time.AfterFunc(minAge-time.Since(best.born), p.refill)
			}
			return best, nil
		}
		if wait == nil {
			continue // 刚好被别人占满，重新挑
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		p.mu.Lock()
		err := p.err
		p.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// bad 表示线路在丢包，或者最近连不上。
func (p *pool) bad() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	bad := time.Since(p.lossy) < lossyFor
	for _, h := range p.conns {
		if _, now := h.look(bad); now {
			p.lossy, bad = time.Now(), true
		}
	}
	return bad || time.Since(p.failed) < lossyFor
}

// refill 在名额用完之后先备好下一条，免得下次要用时才拨号。
func (p *pool) refill() { p.warm() }

// warm 保证有连接可用，或者正在拨；返回的通道在可以用了（或者没拨通）的时候关闭。
func (p *pool) warm() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, h := range p.conns {
		if h.spare() > 0 {
			ready := make(chan struct{})
			close(ready)
			return ready
		}
	}
	if p.dialing == nil {
		p.dialing = make(chan struct{})
		go p.connect(p.dialing)
	}
	return p.dialing
}

func (p *pool) connect(done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	h, err := p.dial(ctx)
	p.mu.Lock()
	if p.err = err; err == nil {
		p.conns, p.failed = append(p.conns, h), time.Time{}
	} else {
		p.failed = time.Now()
	}
	p.dialing = nil
	p.mu.Unlock()
	close(done)
}

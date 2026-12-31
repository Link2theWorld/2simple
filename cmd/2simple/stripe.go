package main

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync"
	"time"

	"github.com/Link2theWorld/2simple/wire"
)

// 大流量又丢包时，一条隧道的数据拆成小块，由几条连接一起搬：TCP 和 UDP 都用上，哪条空出来哪条搬下一块，
// 所以快的自然多搬。某一条卡住了，它手上的块由别的连接再发一遍。平时不分路，什么都不多花。

const (
	room        = 16      // 替没到齐的数据最多留多少兆字节
	bulkAfter   = 1 << 20 // 传了这么多才考虑分路
	slowAfter   = 1500 * time.Millisecond
	slowAtLeast = 4 << 20 // 没丢包的慢多半是别的原因，数据真的很多才试
	tcpEnough   = 6e6     // 走 TCP 又丢包时，每秒有这么多字节就不分路
	slowRate    = 2.5e6   // 搬了好一会儿，每秒还不到这么多字节，也分路试试
	starvedFor  = 200 * time.Millisecond
	pausedFor   = 1500 * time.Millisecond
	ackEvery    = 64 << 10 // 一路上到了这么多就报告一次
	ackWait     = 40 * time.Millisecond
	staleLeast  = 250 * time.Millisecond
)

var (
	errNoPath = errors.New("几路连接都断了")
	errSplit  = errors.New("改成分路") // 只在内部用
)

type chunk struct {
	at    uint64
	data  []byte
	owner *path
	sent  time.Time
	again bool // 发过不止一遍
	there bool // 对方已经收到
}

// path 是其中一路，两头各有一个。每一路上对方都会报告这一路总共到了多少，
// 所以发的一方知道每一路快慢如何、哪些块已经到了，慢的路上只放很少的数据，不会让大家等它。
type path struct {
	// 发的一方用，由 sender.mu 保护
	told  bool
	sent  uint64
	seen  uint64 // 对方说到了这么多
	rate  float64
	lat   time.Duration // 最近一块从发出到得知收到，大约多久
	last  time.Time
	marks []mark

	// 收的一方用，由 receiver.mu 保护
	got, reported uint64
	since         time.Time // 从什么时候起有还没报告的
}

// mark 记着一块在这一路上发出时的情况。
type mark struct {
	c    *chunk
	end  uint64
	seen uint64
	at   time.Time
}

// health 是所在连接的情况。
type health struct {
	lossy  func() bool // 线路是不是在丢包，不知道就留空
	enough float64     // 丢包时每秒已经能搬这么多字节，就不用别的连接帮忙；0 是不管多快都要
	least  int         // 没看到丢包，只是慢的话，传了这么多才试着分路
}

// bulk 数着搬了多少，发现数据很多、又是被线路拖慢的，就让 Read 返回 errSplit。
type bulk struct {
	r io.Reader
	health
	total int
	n     int           // 从 start 起搬了多少
	start time.Time     // 从什么时候起一直有数据在搬
	idle  time.Duration // 这段时间里有多久在等数据来
	last  time.Time
}

func (b *bulk) Read(p []byte) (int, error) {
	now := time.Now()
	if b.last.IsZero() || now.Sub(b.last) > pausedFor && !b.bad() { // 对方停下不收，也重新算；线路丢包时多半是堵住了，不算
		b.start, b.n, b.idle = now, 0, 0
	}
	if b.due(now) {
		return 0, errSplit
	}
	n, err := b.r.Read(p)
	b.last = time.Now()
	b.idle += b.last.Sub(now)
	if b.last.Sub(now) > starvedFor {
		b.start, b.n, b.idle = b.last, 0, 0
	}
	b.total += n
	b.n += n
	return n, err
}

func (b *bulk) due(now time.Time) bool {
	d := now.Sub(b.start)
	if d < 200*time.Millisecond || b.idle*2 > d {
		return false
	}
	rate := float64(b.n) / d.Seconds()
	if b.bad() {
		if b.enough > 0 {
			return d > slowAfter && rate < b.enough
		}
		return b.total >= bulkAfter || d > slowAfter
	}
	return b.total >= max(bulkAfter, b.least) && d > slowAfter && rate < slowRate
}

func (b *bulk) bad() bool { return b.lossy != nil && b.lossy() }

// sender 是分路发送的一方。
type sender struct {
	src    io.Reader
	window uint64 // 对方最多能替没到齐的数据留多少

	mu      sync.Mutex
	cond    *sync.Cond
	reading bool
	next    uint64
	acked   uint64
	wait    []*chunk // 按位置排，最前面的一定还没到
	eof     bool
	err     error
	paths   map[*path]bool
	lost    int           // 有几块要换一路重发
	base    time.Duration // 最快的一块花了多久
	done    chan struct{}
	closed  bool
}

func newSender(src io.Reader, window uint64) *sender {
	s := &sender{src: src, window: window, paths: map[*path]bool{}, done: make(chan struct{})}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// finish 要先锁 s.mu。
func (s *sender) finish(err error) {
	if s.closed {
		return
	}
	s.closed, s.err = true, err
	close(s.done)
	s.cond.Broadcast()
}

func (s *sender) stop(err error) {
	s.mu.Lock()
	s.finish(err)
	s.mu.Unlock()
}

// ack 记下对方收齐到了 at，其中 p 这一路总共到了 got。
func (s *sender) ack(p *path, at, got uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at > s.next || got > p.sent {
		return errors.New("分路帧不对")
	}
	now, i := time.Now(), 0
	for ; i < len(p.marks) && p.marks[i].end <= got; i++ {
		m := &p.marks[i]
		if c := m.c; !c.there {
			c.there, c.data = true, nil
			if c.owner == nil {
				s.lost--
			}
		}
		d := max(now.Sub(m.at), time.Millisecond)
		p.lat = d
		if s.base == 0 || d < s.base {
			s.base = d
		}
		if i+1 == len(p.marks) || p.marks[i+1].end > got {
			// 速度取最近两秒左右里最好的
			old := p.rate * math.Exp2(-now.Sub(p.last).Seconds()/2)
			p.rate, p.last = max(old, float64(got-m.seen)/d.Seconds()), now
		}
	}
	p.marks = p.marks[i:]
	p.seen = max(p.seen, got)
	s.acked = max(s.acked, at)
	for len(s.wait) > 0 && (s.wait[0].there || s.wait[0].at < s.acked) {
		if c := s.wait[0]; !c.there && c.owner == nil {
			s.lost--
		}
		s.wait[0].there = true
		s.wait[0].data = nil
		s.wait = s.wait[1:]
	}
	if s.eof && s.acked == s.next {
		s.finish(nil)
	}
	s.cond.Broadcast()
	return nil
}

// limit 是 p 上最多能有多少还没到的数据。快的多放一些，补发丢掉的包也要时间；
// 已经在排队的只放来回两趟能搬走的量，免得大家等它。
func (s *sender) limit(p *path) uint64 {
	if len(s.paths) == 1 {
		return s.window
	}
	base := s.base
	if base == 0 {
		base = staleLeast
	}
	if p.rate == 0 {
		return 8 * wire.MaxChunk
	}
	trips := 2.0
	if p.lat <= 3*base {
		trips = 5
	}
	return uint64(trips*p.rate*base.Seconds()) + 2*wire.MaxChunk
}

// give 把 c 交给 p。要先锁 s.mu。
func (s *sender) give(p *path, c *chunk) *chunk {
	if c.owner == nil && c.again {
		s.lost--
	}
	c.owner, c.sent = p, time.Now()
	p.sent += uint64(len(c.data))
	p.marks = append(p.marks, mark{c, p.sent, p.seen, c.sent})
	return &chunk{at: c.at, data: c.data}
}

// take 给 p 找下一块要搬的：先搬断掉的那路留下的，再搬别人拖得太久的，然后是新的。
// 返回空的表示都搬完了或者出错了。
func (s *sender) take(p *path) *chunk {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.closed {
			return nil
		}
		if s.lost > 0 {
			for _, c := range s.wait {
				if c.owner == nil && !c.there {
					return s.give(p, c)
				}
			}
		}
		free := p.sent-p.seen < s.limit(p)
		full := s.next-s.acked >= s.window
		c, sleep := s.late(p, full || s.eof)
		if c != nil && free {
			c.again = true
			return s.give(p, c)
		}
		if free && !s.eof && !s.reading && !full {
			s.reading = true
			s.mu.Unlock()
			b := make([]byte, wire.MaxChunk)
			n, err := s.src.Read(b)
			s.mu.Lock()
			s.reading = false
			s.cond.Broadcast()
			c = nil
			if n > 0 {
				c = &chunk{at: s.next, data: b[:n:n], owner: p}
				s.next += uint64(n)
				s.wait = append(s.wait, c)
			}
			if err == io.EOF {
				s.eof = true
				if s.acked == s.next {
					s.finish(nil)
				}
			} else if err != nil {
				s.finish(err)
			}
			if c != nil && !s.closed {
				return s.give(p, c)
			}
			continue
		}
		if s.eof && !p.told { // 告诉对方一共多少，每一路都说一遍，免得刚好卡在某一路上
			p.told = true
			return &chunk{at: s.next}
		}
		if sleep <= 0 {
			s.cond.Wait()
			continue
		}
		t := time.AfterFunc(sleep, s.cond.Broadcast)
		s.cond.Wait()
		t.Stop()
	}
}

// late 找一块别人拖得太久、值得由 p 再发一遍的；暂时没有的话，返回过多久再来看。
// tight 表示已经没有新数据可发，都在等它。要先锁 s.mu。
func (s *sender) late(p *path, tight bool) (*chunk, time.Duration) {
	var fast time.Duration
	for q := range s.paths {
		if q.lat > 0 && (fast == 0 || q.lat < fast) {
			fast = q.lat
		}
	}
	stale := max(2*staleLeast, 3*fast)
	if tight {
		stale = max(staleLeast, 2*fast)
	}
	if fast > 0 && (p.lat == 0 || p.lat > 2*fast) { // 自己也慢，除非实在没人管，不去添乱
		stale *= 4
	}
	now, sleep := time.Now(), time.Duration(0)
	for _, c := range s.wait {
		if c.there || c.owner == p {
			continue
		}
		left := stale - now.Sub(c.sent)
		if left <= 0 {
			return c, 0
		}
		if sleep == 0 || left < sleep {
			sleep = left
		}
		if !c.again { // 后面的只会更晚
			break
		}
	}
	return nil, sleep
}

// run 用 w 这一路搬，直到全部搬完；这一路断了就把手上的块让出来。
func (s *sender) run(p *path, w *wire.Writer) error {
	s.mu.Lock()
	s.paths[p] = true
	s.mu.Unlock()
	for {
		c := s.take(p)
		if c == nil {
			return s.err
		}
		var err error
		if len(c.data) > 0 {
			err = w.Ext(wire.Chunk, c.at, c.data, false)
		} else {
			err = w.Ext(wire.End, c.at, nil, false)
		}
		if err != nil {
			s.mu.Lock()
			for _, c := range s.wait {
				if c.owner == p && !c.there {
					c.owner, c.again = nil, true
					s.lost++
				}
			}
			if delete(s.paths, p); len(s.paths) == 0 {
				s.finish(errNoPath)
			}
			s.cond.Broadcast()
			s.mu.Unlock()
			return err
		}
	}
}

// receiver 是分路接收的一方，把块按顺序写给 dst。
type receiver struct {
	mu     sync.Mutex
	cond   *sync.Cond
	next   uint64
	have   map[uint64][]byte
	total  uint64
	known  bool
	err    error
	done   chan struct{}
	closed bool
}

func newReceiver() *receiver {
	r := &receiver{have: map[uint64][]byte{}, done: make(chan struct{})}
	r.cond = sync.NewCond(&r.mu)
	return r
}

// finish 要先锁 r.mu。
func (r *receiver) finish(err error) {
	if r.closed {
		return
	}
	r.closed, r.err, r.have = true, err, nil
	close(r.done)
	r.cond.Broadcast()
}

func (r *receiver) stop(err error) {
	r.mu.Lock()
	r.finish(err)
	r.mu.Unlock()
}

func (r *receiver) add(p *path, at uint64, d []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.got == p.reported {
		p.since = time.Now()
		time.AfterFunc(ackWait, r.cond.Broadcast)
	}
	if p.got += uint64(len(d)); p.got-p.reported >= ackEvery {
		r.cond.Broadcast()
	}
	if r.closed || at < r.next || len(d) == 0 || r.have[at] != nil {
		return nil // 重复的
	}
	if at-r.next > room<<20+2*wire.MaxChunk {
		return errors.New("对方发得太多")
	}
	r.have[at] = d
	if at == r.next {
		r.cond.Broadcast()
	}
	return nil
}

func (r *receiver) end(total uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.total, r.known = total, true
	if r.next == total {
		r.finish(nil)
	}
}

func (r *receiver) write(dst io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for !r.closed {
		d := r.have[r.next]
		if d == nil {
			r.cond.Wait()
			continue
		}
		r.mu.Unlock()
		_, err := dst.Write(d)
		r.mu.Lock()
		if r.closed {
			return
		}
		delete(r.have, r.next)
		r.next += uint64(len(d))
		if err != nil {
			r.finish(err)
		} else if r.known && r.next == r.total {
			r.finish(nil)
		}
		r.cond.Broadcast()
	}
}

// acks 在 w 这一路上报告收齐到哪了、这一路到了多少，直到收完或者这一路断了。
func (r *receiver) acks(p *path, w *wire.Writer) {
	var told uint64
	for {
		r.mu.Lock()
		for !r.closed && r.next-told < 2*ackEvery && p.got-p.reported < ackEvery && (p.got == p.reported || time.Since(p.since) < ackWait) {
			r.cond.Wait()
		}
		at, closed, err := r.next, r.closed, r.err
		p.reported = p.got
		got := binary.BigEndian.AppendUint64(nil, p.got)
		r.mu.Unlock()
		if closed && err != nil || w.Ext(wire.Ack, at, got, false) != nil || closed {
			return
		}
		told = at
	}
}

// stripes 是一条隧道两个方向的分路情况。
type stripes struct {
	mu   sync.Mutex
	main path // 原来那一路
	out  *sender
	in   *receiver
	wg   sync.WaitGroup // 还在用原来那一路的协程
	rest chan struct{}  // 收的方向分过路的话，原来那一路读完时关闭
	room int            // 对方最多能替没到齐的数据留多少兆字节，0 是和自己一样
	dead bool           // 隧道已经结束，不要再分路
}

func (s *stripes) get() (*sender, *receiver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.out, s.in
}

// receiver 返回接收的一方。帮忙的连接可能比 Start 先到，所以谁先用谁建。
func (s *stripes) receiver() *receiver {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.in == nil {
		s.in = newReceiver()
	}
	return s.in
}

// stop 在隧道结束时叫停所有的路。
func (s *stripes) stop() {
	s.mu.Lock()
	s.dead = true
	out, in := s.out, s.in
	s.mu.Unlock()
	if out != nil {
		out.stop(io.ErrClosedPipe)
	}
	if in != nil {
		in.stop(io.ErrClosedPipe)
	}
}

// ext 处理 p 这一路上收到的分路帧。
func (s *stripes) ext(p *path, kind byte, at uint64, d []byte) error {
	out, in := s.get()
	switch {
	case kind == wire.Start:
		return errSplit
	case kind == wire.Ack && out != nil && len(d) == 8:
		return out.ack(p, at, binary.BigEndian.Uint64(d))
	case kind == wire.Ack && at == 0:
	case kind == wire.Chunk && in != nil:
		return in.add(p, at, d)
	case kind == wire.End && in != nil:
		in.end(at)
	default:
		return errors.New("分路帧不对")
	}
	return nil
}

// forward 把 src 的数据发到 w。数据很多、线路又不好的时候改成分路，并用 help 找别的连接来帮忙。
func (s *stripes) forward(w *wire.Writer, src io.Reader, on health, help func(*sender)) error {
	if _, err := pump(w, &bulk{r: src, health: on}, nil); err != errSplit {
		return err
	}
	n := room
	if s.room > 0 {
		n = s.room
	}
	out := newSender(src, uint64(n)<<20)
	s.mu.Lock()
	s.out = out
	dead := s.dead
	s.mu.Unlock()
	if dead {
		return io.ErrClosedPipe
	}
	if err := w.Ext(wire.Start, 0, nil, false); err != nil {
		return err
	}
	s.wg.Go(func() { out.run(&s.main, w) })
	if help != nil {
		go help(out)
	}
	<-out.done
	return out.err
}

// collect 把 r 收到的写给 dst，直到全部收完。对方中途改成分路时调用一次 split。
func (s *stripes) collect(r *wire.Reader, dst io.Writer, split func(*receiver)) error {
	r.OnExt = func(kind byte, at uint64, d []byte) error { return s.ext(&s.main, kind, at, d) }
	if _, err := pump(dst, r, nil); err != errSplit {
		return err
	}
	in, rest := s.receiver(), make(chan struct{})
	s.rest = rest
	go in.write(dst)
	go func() {
		defer close(rest)
		if _, err := pump(io.Discard, r, nil); err != nil {
			in.stop(err)
			return
		}
		in.stop(nil) // 对方确认全都收齐了才会正常结束
		r.Rest()
	}()
	split(in)
	<-in.done
	return in.err
}

// carry 用一条额外的连接帮忙搬，直到搬完或者这条连接断了。
func (s *stripes) carry(w *wire.Writer, r *wire.Reader, send bool) {
	p := new(path)
	r.OnExt = func(kind byte, at uint64, d []byte) error { return s.ext(p, kind, at, d) }
	got := make(chan struct{})
	go func() {
		defer close(got)
		pump(io.Discard, r, nil)
	}()
	if send {
		out, _ := s.get()
		out.run(p, w)
	} else {
		s.receiver().acks(p, w)
	}
	if w.CloseWrite() != nil {
		return
	}
	select { // 等对方也收尾，免得它收到一个重置
	case <-got:
	case <-time.After(5 * time.Second):
	}
}

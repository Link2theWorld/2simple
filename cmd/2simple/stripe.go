package main

import (
	"errors"
	"io"
	"sync"
	"time"

	"github.com/Link2theWorld/2simple/wire"
)

// 大流量又丢包时，一条隧道的数据拆成小块，由几条连接一起搬：TCP 和 UDP 都用上，哪条空出来哪条搬下一块，
// 所以快的自然多搬。某一条卡住了，它手上的块由别的连接再发一遍。平时不分路，什么都不多花。

const (
	room       = 16      // 替没到齐的数据最多留多少兆字节
	bulkAfter  = 1 << 20 // 传了这么多才考虑分路
	slowAfter  = 1500 * time.Millisecond
	slowRate   = 2.5e6 // 搬了好一会儿，每秒还不到这么多字节，也分路试试
	starvedFor = 200 * time.Millisecond
	pausedFor  = 1500 * time.Millisecond
	ackEvery   = 128 << 10
	staleLeast = 250 * time.Millisecond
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
	again bool // 发过不止一遍，不用来估算时间
}

// path 是其中一路。
type path struct{ w *wire.Writer }

// bulk 数着搬了多少，发现数据很多、又是被线路拖慢的，就让 Read 返回 errSplit。
type bulk struct {
	r     io.Reader
	lossy func() bool // 线路是不是在丢包，不知道就留空
	total int
	n     int           // 从 start 起搬了多少
	start time.Time     // 从什么时候起一直有数据在搬
	idle  time.Duration // 这段时间里有多久在等数据来
	last  time.Time
}

func (b *bulk) Read(p []byte) (int, error) {
	now := time.Now()
	if b.last.IsZero() || now.Sub(b.last) > pausedFor { // 对方停下不收，也重新算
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
	if b.total < bulkAfter && d < slowAfter || d < 200*time.Millisecond || b.idle*2 > d {
		return false
	}
	return b.lossy != nil && b.lossy() || d > slowAfter && float64(b.n) < slowRate*d.Seconds()
}

// sender 是分路发送的一方。
type sender struct {
	src    io.Reader
	window uint64 // 对方最多能替没到齐的数据留多少

	mu      sync.Mutex
	cond    *sync.Cond
	reading bool
	next    uint64
	acked   uint64
	wait    []*chunk // 发了还没确认的，按位置排
	eof     bool
	err     error
	paths   int
	lag     time.Duration // 一块从发出到确认大概多久
	quick   time.Duration // 最快的一块花了多久
	done    chan struct{}
	closed  bool
}

func newSender(src io.Reader, window uint64) *sender {
	s := &sender{src: src, window: window, lag: time.Second, done: make(chan struct{})}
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

// ack 记下对方收齐到哪了。
func (s *sender) ack(at uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at <= s.acked || at > s.next {
		return
	}
	s.acked = at
	i := 0
	for i < len(s.wait) && s.wait[i].at+uint64(len(s.wait[i].data)) <= at {
		if c := s.wait[i]; !c.again {
			d := time.Since(c.sent)
			s.lag = (7*s.lag + d) / 8
			if s.quick == 0 || d < s.quick {
				s.quick = d
			}
		}
		s.wait[i] = nil
		i++
	}
	s.wait = s.wait[i:]
	if s.eof && s.acked == s.next {
		s.finish(nil)
	}
	s.cond.Broadcast()
}

// take 给 p 找下一块要搬的：先搬断掉的那路留下的，再搬新的；都没有就帮忙重发拖得太久的。
// 返回空的表示都搬完了或者出错了。
func (s *sender) take(p *path) *chunk {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.closed {
			return nil
		}
		now := time.Now()
		for _, c := range s.wait {
			if c.owner == nil {
				c.owner, c.sent, c.again = p, now, true
				return c
			}
		}
		if !s.eof && !s.reading && s.next-s.acked < s.window {
			s.reading = true
			s.mu.Unlock()
			b := make([]byte, wire.MaxChunk)
			n, err := s.src.Read(b)
			s.mu.Lock()
			s.reading = false
			s.cond.Broadcast()
			var c *chunk
			if n > 0 {
				c = &chunk{at: s.next, data: b[:n:n], owner: p, sent: time.Now()}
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
				return c
			}
			if s.eof {
				return &chunk{at: s.next} // 告诉对方一共多少
			}
			continue
		}
		// 没有新的可搬了：看看有没有别人搬得太久的
		stale, sleep := 2*s.lag, time.Duration(-1)
		if s.next-s.acked >= s.window { // 都在等最老的那块，早点帮忙
			stale = min(s.lag, 2*s.quick)
		}
		stale = max(stale, staleLeast)
		for _, c := range s.wait {
			if c.owner == p {
				continue
			}
			if sleep = stale - now.Sub(c.sent); sleep > 0 {
				break
			}
			c.owner, c.sent, c.again = p, now, true
			return c
		}
		if sleep < 0 {
			s.cond.Wait()
			continue
		}
		t := time.AfterFunc(sleep, s.cond.Broadcast)
		s.cond.Wait()
		t.Stop()
	}
}

// run 用 w 这一路搬，直到全部搬完；这一路断了就把手上的块让出来。
func (s *sender) run(w *wire.Writer) error {
	p := &path{w}
	s.mu.Lock()
	s.paths++
	s.mu.Unlock()
	told := false
	for {
		c := s.take(p)
		if c == nil {
			return s.err
		}
		var err error
		if len(c.data) > 0 {
			err = w.Ext(wire.Chunk, c.at, c.data, false)
		}
		s.mu.Lock()
		eof, total := s.eof, s.next
		s.mu.Unlock()
		if err == nil && eof && !told { // 每一路都说一遍，免得刚好卡在某一路上
			told = true
			err = w.Ext(wire.End, total, nil, false)
		}
		if err != nil {
			s.mu.Lock()
			for _, c := range s.wait {
				if c.owner == p {
					c.owner = nil
				}
			}
			if s.paths--; s.paths == 0 {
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

func (r *receiver) add(at uint64, d []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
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

// acks 在 w 这一路上报告收齐到哪了，直到收完或者这一路断了。
func (r *receiver) acks(w *wire.Writer) {
	var told uint64
	for {
		r.mu.Lock()
		for !r.closed && r.next-told < ackEvery {
			r.cond.Wait()
		}
		at, closed, err := r.next, r.closed, r.err
		r.mu.Unlock()
		if closed && err != nil || w.Ext(wire.Ack, at, nil, false) != nil || closed {
			return
		}
		told = at
	}
}

// stripes 是一条隧道两个方向的分路情况。
type stripes struct {
	mu   sync.Mutex
	out  *sender
	in   *receiver
	wg   sync.WaitGroup // 还在用原来那一路的协程
	rest chan struct{}  // 收的方向分过路的话，原来那一路读完时关闭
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
	out, in := s.get()
	if out != nil {
		out.stop(io.ErrClosedPipe)
	}
	if in != nil {
		in.stop(io.ErrClosedPipe)
	}
}

func (s *stripes) ext(kind byte, at uint64, d []byte) error {
	out, in := s.get()
	switch {
	case kind == wire.Start:
		return errSplit
	case kind == wire.Ack && out != nil:
		out.ack(at)
	case kind == wire.Ack && at == 0:
	case kind == wire.Chunk && in != nil:
		return in.add(at, d)
	case kind == wire.End && in != nil:
		in.end(at)
	default:
		return errors.New("分路帧不对")
	}
	return nil
}

// forward 把 src 的数据发到 w。数据很多、线路又不好的时候改成分路，并用 help 找别的连接来帮忙。
func (s *stripes) forward(w *wire.Writer, src io.Reader, lossy func() bool, help func(*sender)) error {
	if _, err := pump(w, &bulk{r: src, lossy: lossy}, nil); err != errSplit {
		return err
	}
	out := newSender(src, room<<20)
	s.mu.Lock()
	s.out = out
	s.mu.Unlock()
	if err := w.Ext(wire.Start, 0, nil, false); err != nil {
		return err
	}
	s.wg.Go(func() { out.run(w) })
	if help != nil {
		go help(out)
	}
	<-out.done
	return out.err
}

// collect 把 r 收到的写给 dst，直到全部收完。对方中途改成分路时调用一次 split。
func (s *stripes) collect(r *wire.Reader, dst io.Writer, split func(*receiver)) error {
	r.OnExt = s.ext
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
	r.OnExt = s.ext
	got := make(chan struct{})
	go func() {
		defer close(got)
		pump(io.Discard, r, nil)
	}()
	if out, in := s.get(); send {
		out.run(w)
	} else {
		in.acks(w)
	}
	if w.CloseWrite() != nil {
		return
	}
	select { // 等对方也收尾，免得它收到一个重置
	case <-got:
	case <-time.After(5 * time.Second):
	}
}

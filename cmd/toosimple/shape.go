package main

import (
	"encoding/binary"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/Link2theWorld/too-simple/wire"
)

// 上行整形：小数据按节奏表一拍一拍地发，每个 TLS 记录都以完整的 HTTP/2 帧结尾。
// 大流量上传不走节奏表，直接发。
const (
	smallItem  = 400 // 小于这么多的数据排在前面
	rushQueue  = 24 << 10
	maxQueue   = 64 << 10
	beatGap    = 5 * time.Millisecond
	beatWait   = 50 * time.Millisecond // 没等到回应，最多隔这么久发下一拍
	beatLook   = 8                     // 排队多时往后找几拍，挑装得下的
	recordCost = 17                    // TLS 1.3 每个记录多出的字节
)

type item struct {
	id    uint32
	whole []byte // 完整的帧，不能拆
	data  []byte // 或者是某个流的正文
	end   bool
}

type shaper struct {
	c      net.Conn
	boost  *booster
	hello  []byte // 开场的设置，跟第一批数据一起发；备用的连接在用到之前不出声
	failed func()
	wrote  func()
	kick   chan struct{}

	mu     sync.Mutex
	room   *sync.Cond
	now    [][]byte // 控制帧，各自单独一个记录，马上发
	hi, lo []*item
	low    map[uint32]int // 每个流在 lo 里排着几个，保证同一个流不乱序
	queued int
	rush   bool
	lossy  bool // 线路丢包：回应来得晚，不等它就发下一拍
	closed bool

	rhythm     *wire.Rhythm
	id         byte
	next, n    int
	gate, last time.Time
	tail       []int
}

func newShaper(c net.Conn, hello []byte, wrote, failed func()) *shaper {
	id := rand.IntN(len(wire.Rhythms))
	s := &shaper{c: c, boost: newBooster(c), hello: hello, wrote: wrote, failed: failed, kick: make(chan struct{}, 1), low: map[uint32]int{},
		rhythm: &wire.Rhythms[id], id: byte(id)}
	s.room = sync.NewCond(&s.mu)
	go s.loop()
	return s
}

func (s *shaper) wake() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

func (s *shaper) close() {
	s.mu.Lock()
	s.closed = true
	s.room.Broadcast()
	s.mu.Unlock()
	s.wake()
}

// control 马上发一个控制帧。
func (s *shaper) control(frame []byte) {
	s.mu.Lock()
	s.now = append(s.now, append([]byte(nil), frame...))
	s.mu.Unlock()
	s.wake()
}

// frame 排队发完整的帧，彼此保持先后；id 不是 0 时排在这个流已有的数据之后。
func (s *shaper) frame(id uint32, frame []byte) {
	it := &item{id: id, whole: append([]byte(nil), frame...)}
	s.mu.Lock()
	s.push(it, s.low[id] > 0)
	s.mu.Unlock()
	s.wake()
}

func (s *shaper) push(it *item, low bool) {
	s.queued += len(it.whole) + len(it.data)
	if low {
		s.lo = append(s.lo, it)
		s.low[it.id]++
	} else {
		s.hi = append(s.hi, it)
	}
}

func (s *shaper) data(id uint32, p []byte, end, bulk bool) error {
	s.mu.Lock()
	defer s.wake()
	defer s.mu.Unlock()
	for s.queued > maxQueue && !s.closed {
		s.room.Wait()
	}
	if s.closed {
		return errConnClosed
	}
	s.push(&item{id: id, data: append([]byte(nil), p...), end: end}, len(p) >= smallItem || s.low[id] > 0)
	s.rush = s.rush || bulk || s.queued > rushQueue
	return nil
}

// got 收到下行数据：可以发下一拍了。
func (s *shaper) got() {
	s.mu.Lock()
	wake := len(s.tail) > 0 || len(s.hi)+len(s.lo) > 0 && !s.gate.IsZero()
	s.gate = time.Time{}
	for _, z := range s.tail {
		s.now = append(s.now, wire.AppendPad(nil, max(9, z-recordCost)))
	}
	s.tail = nil
	s.mu.Unlock()
	if wake {
		s.wake()
	}
}

func (s *shaper) setLossy(v bool) {
	s.mu.Lock()
	s.lossy = v
	s.mu.Unlock()
}

func (s *shaper) backlog() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queued
}

func (s *shaper) loop() {
	t := time.NewTimer(time.Hour)
	for {
		s.mu.Lock()
		recs, wait := s.take(time.Now())
		closed := s.closed
		s.room.Broadcast()
		s.mu.Unlock()
		if closed {
			return
		}
		if len(recs) > 0 {
			if s.hello != nil {
				recs = append([][]byte{s.hello}, recs...)
				s.hello = nil
			}
			for _, r := range recs {
				s.boost.note(len(r))
				if _, err := s.c.Write(r); err != nil {
					s.failed()
					return
				}
			}
			s.wrote()
			continue
		}
		t.Reset(wait)
		select {
		case <-s.kick:
		case <-t.C:
		}
	}
}

// take 取出现在该发的记录；没有的话返回要等多久。
func (s *shaper) take(now time.Time) ([][]byte, time.Duration) {
	if len(s.now) > 0 {
		r := s.now
		s.now = nil
		return r, 0
	}
	if len(s.hi)+len(s.lo) == 0 {
		s.rush = false
		return nil, time.Hour
	}
	if s.rush {
		var r [][]byte
		for size := 0; size < 128<<10 && len(s.hi)+len(s.lo) > 0; {
			b, _ := s.fill(nil, 16<<10)
			r = append(r, b)
			size += len(b)
		}
		return r, 0
	}
	if s.n > 0 {
		due := s.last.Add(beatGap)
		if s.gate.After(due) && !s.lossy {
			due = s.gate
		}
		if d := due.Sub(now); d > 0 {
			return nil, d
		}
	}
	return s.beat(now), 0
}

// pick 挑下一拍。第一拍固定用开头那拍；之后队里多就往后找装得多的。
// 一份用完了，或者排队很多而这一份每拍装得太少，就换一份接着走。
// 新的一份要和原来的同类：上行最大的记录差不多大。
func (s *shaper) pick() int {
	if s.n == 0 {
		return 0
	}
	best, score, room := s.look(s.rhythm, s.next)
	slow := s.queued > crowded && room < s.queued/4
	if room >= 0 && !slow {
		return best
	}
	for try := 0; try < 6 || room < 0; try++ {
		id := byte(rand.IntN(len(wire.Rhythms)))
		r := &wire.Rhythms[id]
		if r.Large != s.rhythm.Large && try < 50 {
			continue
		}
		if b, v, n := s.look(r, 1+rand.IntN(len(r.Beats)-1)); room < 0 || v > score {
			s.id, s.rhythm, best, score, room = id, r, b, v, n
		}
	}
	return best
}

const crowded = 3 << 10

// look 在一份节奏里从 from 起看几拍，返回最合适的一拍、得分和它能装多少；这一份用完了的话容量是负数。
func (s *shaper) look(r *wire.Rhythm, from int) (best int, score float64, room int) {
	room = -1
	for i := from; i < min(from+beatLook+1, len(r.Beats)); i++ {
		b, n := &r.Beats[i], 0
		for _, z := range b.Up {
			if z > 40 {
				n += z - recordCost - 9
			}
		}
		v := float64(min(n, s.queued)) - 0.15*float64(max(0, n-s.queued)) - 0.005*float64(b.Size)
		if room < 0 || v > score {
			best, score, room = i, v, n
		}
	}
	return
}

func (s *shaper) beat(now time.Time) [][]byte {
	i := s.pick()
	b := &s.rhythm.Beats[i]
	s.next, s.last, s.gate = i+1, now, now.Add(beatWait*4/5+rand.N(beatWait*2/5))
	s.n++
	var recs [][]byte
	asked := false
	for _, z := range b.Up {
		if z <= 40 {
			recs = append(recs, wire.AppendPad(nil, max(9, z-recordCost)))
			continue
		}
		size := max(12, z+rand.IntN(9)-4-recordCost)
		var r []byte
		if !asked && size >= 11 {
			r, asked = append(r, 0, 0, 2, wire.FrameAsk, 0, 0, 0, 0, 0, s.id, byte(i)), true
		}
		for {
			more := false
			if r, more = s.fill(r, size); !more {
				break
			}
		}
		if size-len(r) >= 9 {
			r = wire.AppendPad(r, size-len(r))
		}
		recs = append(recs, r)
		if len(s.hi)+len(s.lo) == 0 && rand.IntN(10) < 6 {
			break
		}
	}
	s.tail = nil
	for _, z := range b.Down {
		if z < 0 {
			s.tail = append(s.tail, -z)
		}
	}
	return recs
}

// fill 往记录 r 里再装一项，总长不超过 size；装不下了返回 false。
// 完整的帧太大时，允许它单独占一个超长的记录。
func (s *shaper) fill(r []byte, size int) ([]byte, bool) {
	q, low := &s.hi, false
	if len(s.hi) == 0 {
		q, low = &s.lo, true
	}
	if len(*q) == 0 {
		return r, false
	}
	it := (*q)[0]
	done := func() {
		(*q)[0] = nil
		*q = (*q)[1:]
		if low {
			if s.low[it.id]--; s.low[it.id] <= 0 {
				delete(s.low, it.id)
			}
		}
	}
	if it.whole != nil {
		if len(r)+len(it.whole) > size && len(r) > 11 {
			return r, false
		}
		s.queued -= len(it.whole)
		done()
		r = append(r, it.whole...)
		return r, len(r) < size
	}
	n := min(len(it.data), size-len(r)-9)
	if n < min(len(it.data), 8) || n < 0 {
		return r, false
	}
	end := it.end && n == len(it.data)
	r = append(r, byte(n>>16), byte(n>>8), byte(n), 0, 0)
	if end {
		r[len(r)-1] = 1
	}
	r = binary.BigEndian.AppendUint32(r, it.id)
	r = append(r, it.data[:n]...)
	it.data = it.data[n:]
	s.queued -= n
	if len(it.data) == 0 {
		done()
	}
	return r, len(r) < size
}

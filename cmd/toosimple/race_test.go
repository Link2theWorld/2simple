package main

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type closeCounter struct {
	net.Conn
	n *atomic.Int32
}

func (c closeCounter) Close() error { c.n.Add(1); return nil }

func TestRace(t *testing.T) {
	var dials, closed atomic.Int32
	// 第一条很慢，第二条马上通：用第二条，第一条连上后要关掉
	c, err := race(context.Background(), 20*time.Millisecond, func(context.Context) (net.Conn, error) {
		if dials.Add(1) == 1 {
			time.Sleep(200 * time.Millisecond)
			return closeCounter{n: &closed}, nil
		}
		return closeCounter{}, nil
	})
	if err != nil || c.(closeCounter).n != nil || dials.Load() != 2 {
		t.Fatal(c, err, dials.Load())
	}
	time.Sleep(300 * time.Millisecond)
	if closed.Load() != 1 {
		t.Fatal("多出来的那条没有关掉")
	}
	// 很快就通：只连一次
	dials.Store(0)
	if _, err := race(context.Background(), 50*time.Millisecond, func(context.Context) (net.Conn, error) { dials.Add(1); return closeCounter{}, nil }); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if dials.Load() != 1 {
		t.Fatal("不该再连", dials.Load())
	}
	// 马上失败：直接报错，不等
	bad := errors.New("拒绝")
	t0 := time.Now()
	if _, err := race(context.Background(), time.Second, func(context.Context) (net.Conn, error) { return nil, bad }); err != bad || time.Since(t0) > 500*time.Millisecond {
		t.Fatal(err)
	}
}

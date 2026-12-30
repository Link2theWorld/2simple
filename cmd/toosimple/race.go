package main

import (
	"context"
	"net"
	"time"
)

// race 先连一次；过了 after 还没有结果就再连一次，用先成功的，另一条关掉。
// 握手的第一个包要是丢了，系统要等一秒才重发，另开一条快得多。
func race(ctx context.Context, after time.Duration, dial func(context.Context) (net.Conn, error)) (net.Conn, error) {
	type result struct {
		c   net.Conn
		err error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan result, 2)
	try := func() {
		c, err := dial(ctx)
		ch <- result{c, err}
	}
	go try()
	t := time.NewTimer(after)
	defer t.Stop()
	for started, failed := 1, 0; ; {
		select {
		case <-t.C:
			started++
			go try()
		case r := <-ch:
			if r.err == nil {
				if started-failed > 1 {
					go func() {
						if o := <-ch; o.err == nil {
							o.c.Close()
						}
					}()
				}
				return r.c, nil
			}
			if failed++; failed == started {
				return nil, r.err
			}
		}
	}
}

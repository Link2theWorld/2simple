package main

import (
	"testing"
	"time"
)

// 每 100 毫秒喂一次状态，返回第几次时要求重新提速。
func judgeRun(j *judge, n int, f func(i int) link) (hits []int) {
	t := time.Unix(1000, 0)
	for i := range n {
		if j.look(t.Add(time.Duration(i)*100*time.Millisecond), f(i)) {
			hits = append(hits, i)
		}
	}
	return
}

func TestJudge(t *testing.T) {
	const mb = 1e6
	base := link{rate: 12 * mb, rtt: 150 * time.Millisecond, window: 2 * 12 * mb * .15, backlog: true}
	if h := judgeRun(&judge{}, 600, func(i int) link {
		l := base
		l.rate *= 1 + .04*float64(i%3) // 正常的小波动
		l.lost = i % 40
		return l
	}); len(h) != 0 {
		t.Errorf("稳定的时候不该动: %v", h)
	}
	climb := func(i int) link { l := base; l.rate = mb * (4 + float64(i)*.05); return l }
	if h := judgeRun(&judge{}, 40, climb); len(h) == 0 || h[0] > 15 {
		t.Errorf("一直在涨，应该很快重新提速: %v", h)
	}
	if h := judgeRun(&judge{}, 40, func(i int) link { l := base; l.lost = 3000; l.window = .1 * mb; l.backlog = false; return l }); len(h) == 0 || h[0] > 8 {
		t.Errorf("补发卡住，应该重新提速: %v", h)
	}
	if h := judgeRun(&judge{}, 100, func(i int) link { l := base; l.backlog = false; l.rate = mb * float64(1+i); return l }); len(h) != 0 {
		t.Errorf("没有积压时不该动: %v", h)
	}
	// 提速没有用时，间隔要越来越长
	h := judgeRun(&judge{}, 600, func(i int) link {
		l := base
		l.startup = i%10 == 0
		l.lost, l.window = 3000, .1*mb
		return l
	})
	if len(h) < 2 || len(h) > 8 {
		t.Errorf("没用时应该少试几次: %v", h)
	}
}

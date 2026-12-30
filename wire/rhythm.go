package wire

import (
	_ "embed"
	"encoding/binary"
)

// 节奏表：每份有若干拍，一拍是“上行发哪几段、下行随后回哪几段”，数字是 TLS 记录的长度。
// 两端用同一张表，所以线上只要传两个字节的编号。
//
//go:embed rhythm.bin
var rhythmData []byte

type Rhythm struct {
	Small bool // 下行用小记录
	Large bool // 上行有比较大的记录
	Beats []Beat
}

type Beat struct {
	Up   []int
	Down []int // 正数是下行的记录；负数是夹在中间的上行小记录
	Size int   // 下行合计
}

var Rhythms = parseRhythms(rhythmData)

func parseRhythms(b []byte) []Rhythm {
	u8 := func() int { v := b[0]; b = b[1:]; return int(v) }
	u16 := func() int { v := binary.LittleEndian.Uint16(b); b = b[2:]; return int(v) }
	list := make([]Rhythm, u8())
	for i := range list {
		list[i].Small = u8() == 1
		list[i].Beats = make([]Beat, u8())
		for j := range list[i].Beats {
			t := &list[i].Beats[j]
			t.Up = make([]int, u8())
			for k := range t.Up {
				t.Up[k] = u16()
				list[i].Large = list[i].Large || t.Up[k] > 700
			}
			for range u8() {
				z := int(int16(u16()))
				for range u8() {
					t.Down = append(t.Down, z)
					t.Size += max(z, 0)
				}
			}
		}
	}
	return list
}

// 两种自定义的 HTTP/2 帧，不认识的一方按规范会直接跳过。
const (
	FramePad = 0xfa // 填充，内容全是 0
	FrameAsk = 0xfb // 请对方按节奏表的某一拍回应：份(1) 拍(1)
)

// AppendPad 加一个总长 n 字节的填充帧，n 至少是 9。
func AppendPad(b []byte, n int) []byte {
	n -= 9
	b = append(b, byte(n>>16), byte(n>>8), byte(n), FramePad, 0, 0, 0, 0, 0)
	return append(b, make([]byte, n)...)
}

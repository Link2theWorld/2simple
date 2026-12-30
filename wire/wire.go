// Package wire 是 Too Simple 验证版的隧道数据格式。
//
// 一条隧道就是一个 HTTP/2 的 POST：请求正文是上行，响应正文是下行，两边都由帧组成。
//
//	帧：数据长度(2) 填充长度(2) 数据 填充
//	数据长度为 0 的帧表示这个方向正常结束；没见到它就断了，算意外中断。
//	上行第一帧的数据：地址长度(1) 主机:端口 最早的一段数据
//
// 每个方向的前 8 帧带随机长度的填充，之后填充长度都是 0。
package wire

import (
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
)

const (
	PaddedFrames = 8
	headerLen    = 4
	MaxData      = 16<<10 - headerLen // 一帧正好装进一个 HTTP/2 数据帧
	maxPad       = 1024
)

type Writer struct {
	w   io.Writer
	n   int
	buf []byte
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

func (w *Writer) frame(d []byte) error {
	pad := 0
	if w.n < PaddedFrames {
		w.n++
		if pad = rand.IntN(256); len(d) < 512 {
			pad = 128 + rand.IntN(maxPad-128)
		}
	}
	w.buf = binary.BigEndian.AppendUint16(w.buf[:0], uint16(len(d)))
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(pad))
	w.buf = append(w.buf, d...)
	w.buf = append(w.buf, make([]byte, pad)...)
	_, err := w.w.Write(w.buf)
	return err
}

func (w *Writer) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		d := p[:min(len(p), MaxData)]
		if err := w.frame(d); err != nil {
			return total, err
		}
		total += len(d)
		p = p[len(d):]
	}
	return total, nil
}

// CloseWrite 告诉对方这个方向正常结束。
func (w *Writer) CloseWrite() error { return w.frame(nil) }

type Reader struct {
	r    io.Reader
	data int
	pad  int
	end  bool
}

func NewReader(r io.Reader) *Reader { return &Reader{r: r} }

func (r *Reader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for r.data == 0 {
		if r.pad > 0 {
			n, err := io.CopyN(io.Discard, r.r, int64(r.pad))
			r.pad -= int(n)
			if err != nil {
				return 0, noEOF(err)
			}
		}
		if r.end {
			return 0, io.EOF
		}
		var h [headerLen]byte
		if _, err := io.ReadFull(r.r, h[:]); err != nil {
			return 0, noEOF(err)
		}
		r.data = int(binary.BigEndian.Uint16(h[0:]))
		r.pad = int(binary.BigEndian.Uint16(h[2:]))
		if r.data > MaxData || r.pad > maxPad {
			return 0, errors.New("帧格式不对")
		}
		r.end = r.data == 0
	}
	n, err := r.r.Read(p[:min(len(p), r.data)])
	r.data -= n
	if err == io.EOF && n > 0 {
		err = nil // 后面还该有结束帧，下次读再判断
	}
	return n, noEOF(err)
}

func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Hello 拼出上行第一帧的内容。
func Hello(target string, early []byte) ([]byte, error) {
	if len(target) == 0 || len(target) > 255 {
		return nil, errors.New("地址长度不对")
	}
	b := append([]byte{byte(len(target))}, target...)
	return append(b, early...), nil
}

// ReadTarget 读出目标地址；剩下的早到数据留在 r 里继续读。
func ReadTarget(r io.Reader) (string, error) {
	var l [1]byte
	if _, err := io.ReadFull(r, l[:]); err != nil {
		return "", err
	}
	b := make([]byte, l[0])
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return string(b), nil
}

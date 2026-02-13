package net

import (
	"bufio"
	"errors"
	"io"
	"net"

	"github.com/xunterr/aracno/internal/net/protocol"
)

type frame struct {
	typ  uint32
	body []byte
	tlvs []protocol.Tlv
}

// sends and receives frames from underlying transport
type framer interface {
	MaxSize() int

	ReadFrame() (frame, error)
	WriteFrame(frame) (int, error)
	Flush() error
	Close() error
}

var ErrTooLarge error = errors.New("framer: frame exceeds max size")

// framer for orchestrating multiple frame writes
type frameBuf struct {
	c       net.Conn
	rw      *bufio.ReadWriter
	maxSize int
}

func newFrameBuf(c net.Conn, maxSize int) *frameBuf {
	return &frameBuf{
		c: c,
		rw: bufio.NewReadWriter(
			bufio.NewReader(c),
			bufio.NewWriter(c),
		),
		maxSize: maxSize,
	}
}

func (b *frameBuf) MaxSize() int {
	return b.maxSize
}

func (b *frameBuf) WriteFrame(f frame) (n int, err error) {
	if len(f.body) > b.maxSize {
		return 0, ErrTooLarge
	}

	err = protocol.WriteHeader(b.rw, protocol.Header{
		Type:    f.typ,
		Version: 0,
		Length:  uint32(len(f.body)),
		Tlvs:    f.tlvs,
	})
	if err != nil {
		return 0, err
	}

	n, err = b.rw.Write(f.body)
	return
}

func (b *frameBuf) ReadFrame() (frame, error) {
	h, err := protocol.ReadHeader(b.rw)
	if err != nil {
		return frame{}, err
	}

	if h.Length > uint32(b.maxSize) {
		b.Close()
		return frame{}, ErrTooLarge
	}

	body := make([]byte, h.Length)
	_, err = io.ReadFull(b.rw, body)
	if err != nil {
		return frame{}, err
	}

	return frame{
		typ:  h.Type,
		body: body,
		tlvs: h.Tlvs,
	}, nil
}

func (b *frameBuf) Flush() error {
	return b.rw.Flush()
}

func (b *frameBuf) Close() error {
	b.Flush()
	return b.c.Close()
}

package net

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/xunterr/aracno/pkg/net/protocol"
	"github.com/xunterr/aracno/pkg/utils/encoding"
)

var (
	ErrUnexpectedFrame error = errors.New("stream: unexpected frame")
	ErrFrameTooLarge         = errors.New("stream: frame exceeds max size")
	ErrHeaderTooLarge        = errors.New("stream: header exceeds max size")
)

const (
	MaxHeaderSize int = 512
)

type Header = map[string][]byte

// Message represents one logical message transmitted over a Stream.
type Message struct {
	body io.Reader
}

func NewMessage(r io.Reader) Message {
	return Message{
		body: r,
	}
}

func MsgFromBytes(p []byte) Message {
	return Message{
		body: bytes.NewReader(p),
	}
}

func (msg *Message) Body() io.Reader {
	return msg.body
}

type frame struct {
	typ  uint32
	body []byte
	tlvs []protocol.Tlv
}

func WriteFrame(dst io.Writer, src frame) (n int, err error) {
	if len(src.body) > protocol.MaxFrameSize {
		return 0, ErrFrameTooLarge
	}

	err = protocol.WriteHeader(dst, protocol.Header{
		Type:    src.typ,
		Version: 0,
		Length:  uint32(len(src.body)),
		Tlvs:    src.tlvs,
	})
	if err != nil {
		return 0, err
	}

	n, err = dst.Write(src.body)
	return
}

func ReadFrame(src io.Reader, dst *frame) (n int, err error) {
	h, n, err := protocol.ReadHeader(src)
	if err != nil {
		return
	}

	if h.Length > uint32(protocol.MaxFrameSize) {
		err = ErrFrameTooLarge
		return
	}

	body := make([]byte, h.Length)
	_, err = io.ReadFull(src, body)
	if err != nil {
		return
	}

	dst.typ = h.Type
	dst.body = body
	dst.tlvs = h.Tlvs
	return
}

func OpenStream(c net.Conn, h Header) (*Stream, error) {
	s := newStream(c, protocol.MaxFrameSize)

	buf := bytes.NewBuffer([]byte{})
	_, err := encoding.MarshalMap(buf, h)
	if err != nil {
		return nil, err
	}

	if buf.Len() > MaxHeaderSize {
		return nil, ErrHeaderTooLarge
	}

	_, err = WriteFrame(s.buf, frame{
		typ:  protocol.FrameHeader,
		body: buf.Bytes(),
	})

	if err != nil {
		c.Close()
		return nil, err
	}

	return s, nil
}

func AcceptStream(c net.Conn) (*Stream, Header, error) {
	s := newStream(c, protocol.MaxFrameSize)
	frame := &frame{}

	_, err := ReadFrame(s.buf, frame)
	if err != nil {
		c.Close()
		return nil, nil, err
	}

	if frame.typ != protocol.FrameHeader {
		c.Close()
		return nil, nil, ErrUnexpectedFrame
	}

	buf := bytes.NewBuffer(frame.body)
	header, _, err := encoding.UnmarshalMap(buf)
	if err != nil {
		c.Close()
		return nil, nil, err
	}

	return s, header, nil
}

type Stream struct {
	mu         sync.Mutex
	prevReader io.Reader
	chunker    *chunker
	conn       net.Conn
	buf        *bufio.ReadWriter
}

func newStream(c net.Conn, chunkSize int) *Stream {
	bufrw := bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c))
	return &Stream{
		conn: c,
		buf:  bufrw,
		chunker: &chunker{
			chunkSize: chunkSize,
			emit:      WriteFrame,
		},
	}
}

// Read implements io.Reader.
//
// Read translates multiple logical Messages into one stream.
func (s *Stream) Read(b []byte) (n int, err error) {
	for {
		if s.prevReader == nil {
			_, err = s.Recv()
			if err != nil {
				return 0, err
			}
		}

		n, err = s.prevReader.Read(b)
		if err != io.EOF || n > 0 {
			return
		}
		_, err = s.Recv()
		if err != nil {
			return 0, err
		}
	}
}

// Write implements io.Writer.
//
// The message is split into protocol frames as necessary.
// This may be suited for potentially infinite writers.
// For finite writes, prefer Message API for performance reasons.
func (s *Stream) Write(b []byte) (n int, err error) {
	r := bytes.NewReader(b)
	msg := NewMessage(r)
	err = s.Send(msg)
	n = len(b) - r.Len()
	return
}

func (s *Stream) LocalAddr() net.Addr {
	return s.conn.LocalAddr()
}
func (s *Stream) RemoteAddr() net.Addr {
	return s.conn.RemoteAddr()
}
func (s *Stream) SetDeadline(t time.Time) error {
	return s.conn.SetDeadline(t)
}
func (s *Stream) SetReadDeadline(t time.Time) error {
	return s.conn.SetReadDeadline(t)
}
func (s *Stream) SetWriteDeadline(t time.Time) error {
	return s.conn.SetWriteDeadline(t)
}

// Close closes the underlying network connection.
//
// Any unread portion of the current message is discarded before the
// connection is closed.
func (s *Stream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drainPrev()
	return s.conn.Close()
}

func (s *Stream) drainPrev() {
	if s.prevReader != nil {
		io.Copy(io.Discard, s.prevReader)
	}
}

// Send sends Message as one logical message.
//
// Note: this guarantees full Message transmission *only* after EOF.
// It will block until Message is fully drained.
func (s *Stream) Send(msg Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.chunker.Chunkify(msg.Body(), s.buf); err != nil {
		return err
	}
	return s.buf.Flush()
}

func (s *Stream) Recv() (Message, error) {
	s.drainPrev()
	r := &dataReader{
		nextData: s.nextData,
		buf:      bytes.NewBuffer([]byte{}),
	}

	s.prevReader = r
	return Message{
		body: r,
	}, nil
}

func (s *Stream) nextData() (frame, error) {
	frame := &frame{}
	_, err := ReadFrame(s.buf, frame)
	return *frame, err
}

type dataReader struct {
	nextData func() (frame, error)
	buf      *bytes.Buffer
	err      error
}

func (dr *dataReader) Read(p []byte) (n int, err error) {
	if dr.buf.Len() > 0 {
		return dr.buf.Read(p)
	}

	if dr.err != nil {
		return 0, dr.err
	}

	f, err := dr.nextData()
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		dr.err = err
		return 0, err
	}

	if f.typ != protocol.FrameData {
		dr.err = ErrUnexpectedFrame
		return 0, dr.err
	}

	n = copy(p, f.body)
	dr.buf.Write(f.body[n:])
	if !isMore(f.tlvs) {
		dr.err = io.EOF
	}
	return n, nil
}

func isMore(tlvs []protocol.Tlv) bool {
	f := protocol.FilterTlvs(tlvs, protocol.TlvMore)
	return len(f) > 0
}

type chunker struct {
	chunkSize int
	emit      func(io.Writer, frame) (int, error)
}

func (c *chunker) Chunkify(src io.Reader, dst io.Writer) error {
	// hell
	// look ahead and mark prev with MORE
	buf := make([]byte, c.chunkSize)
	var prev *frame
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if prev != nil {
				prev.tlvs = []protocol.Tlv{
					{Type: protocol.TlvMore, Value: []byte{}},
				}
				_, err = c.emit(dst, *prev)
				if err != nil {
					return err
				}
			}

			prev = &frame{
				typ:  protocol.FrameData,
				body: append([]byte{}, buf[:n]...),
			}
		}
		if err == io.EOF {
			if prev != nil {
				if _, werr := c.emit(dst, *prev); werr != nil {
					return werr
				}
			}
			break
		}

		if err != nil {
			return err
		}
	}

	return nil
}

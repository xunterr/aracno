package net

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/xunterr/aracno/internal/net/protocol"
)

var ErrUnexpectedFrame error = errors.New("stream: unexpected frame")

type Header = map[string][]byte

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

func OpenStream(c net.Conn, h Header) (*Stream, error) {
	f := newFrameBuf(c, protocol.MaxFrameSize)

	buf := bytes.NewBuffer([]byte{})
	protocol.MarshalMap(buf, h)

	_, err := f.WriteFrame(frame{
		typ:  protocol.FrameHeader,
		body: buf.Bytes(),
	})
	if err != nil {
		f.Close()
		return nil, err
	}

	return &Stream{
		f:         f,
		chunkSize: protocol.MaxFrameSize,
	}, nil
}

func AcceptStream(c net.Conn) (*Stream, Header, error) {
	f := newFrameBuf(c, protocol.MaxFrameSize)
	hFrame, err := f.ReadFrame()
	if err != nil {
		f.Close()
		return nil, nil, err
	}

	if hFrame.typ != protocol.FrameHeader {
		f.Close()
		return nil, nil, ErrUnexpectedFrame
	}

	buf := bytes.NewBuffer(hFrame.body)
	header, err := protocol.UnmarshalMap(buf)
	if err != nil {
		f.Close()
		return nil, nil, err
	}

	return &Stream{
		f:         f,
		chunkSize: protocol.MaxFrameSize,
	}, header, nil
}

type Stream struct {
	mu         sync.Mutex
	prevReader io.Reader
	f          framer
	chunkSize  int
}

func (s *Stream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drainPrev()
	return s.f.Close()
}

func (s *Stream) drainPrev() {
	if s.prevReader != nil {
		io.Copy(io.Discard, s.prevReader)
	}
}

func (s *Stream) Send(msg Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// hell
	// look ahead and mark prev with MORE
	buf := make([]byte, s.chunkSize)
	var prev *frame
	for {
		n, err := msg.body.Read(buf)
		if n > 0 {
			if prev != nil {
				prev.tlvs = []protocol.Tlv{
					{Type: protocol.TlvMore, Value: []byte{}},
				}
				_, err = s.f.WriteFrame(*prev)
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
				if _, werr := s.f.WriteFrame(*prev); werr != nil {
					return werr
				}
			}
			break
		}

		if err != nil {
			return err
		}
	}

	return s.f.Flush()
}

func (s *Stream) Recv() (Message, error) {
	s.drainPrev()
	r := &dataReader{
		nextData: s.f.ReadFrame,
		buf:      bytes.NewBuffer([]byte{}),
	}

	s.prevReader = r
	return Message{
		body: r,
	}, nil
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

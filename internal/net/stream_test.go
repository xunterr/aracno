package net

import (
	"bytes"
	"io"
	"math"
	"testing"
	"testing/iotest"

	"github.com/xunterr/aracno/internal/net/protocol"
)

type fakeFramer struct {
	frames []frame
}

func (f *fakeFramer) WriteFrame(frame frame) (int, error) {
	f.frames = append(f.frames, frame)
	return len(frame.body), nil
}

func (f *fakeFramer) ReadFrame() (frame, error) {
	if len(f.frames) > 0 {
		frame := f.frames[0]
		f.frames = f.frames[1:]
		return frame, nil
	}
	return frame{}, io.EOF
}

func (f *fakeFramer) Close() error {
	return nil
}

func (f *fakeFramer) Flush() error {
	return nil
}

func (f *fakeFramer) MaxSize() int {
	return 0
}

func TestStreamSend(t *testing.T) {
	tests := []struct {
		name      string
		p         []byte
		chunkSize int
	}{
		{"empty", []byte{}, 5},
		{"one", []byte{1, 2, 3}, 5},
		{"exact", make([]byte, 5), 5},
		{"many", make([]byte, 10), 2},
		{"large", make([]byte, 1000), 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeFramer{
				frames: make([]frame, 0),
			}
			s := &Stream{
				f:         f,
				chunkSize: tt.chunkSize,
			}

			err := s.Send(MsgFromBytes(tt.p))
			if err != nil {
				t.Fatal(err.Error())
			}

			est := float64(len(tt.p)) / float64(s.chunkSize)
			want := int(math.Ceil(est))
			if len(f.frames) != want {
				t.Fatalf("wrong frame number: have: %d, want: %d", len(f.frames), want)
			}

			var prevHadMore bool
			for i, frame := range f.frames {
				if i > 0 && !prevHadMore {
					t.Fatalf("wrong MORE order, frames: %+v", f.frames)
				}
				prevHadMore = isMore(frame.tlvs)
			}
			if prevHadMore {
				t.Fatalf("last frame should not have MORE flag, frames: %+v", f.frames)
			}
		})
	}
}

func setupRecv() *Stream {
	f := &fakeFramer{
		frames: []frame{
			{typ: protocol.FrameData, body: []byte{1}, tlvs: []protocol.Tlv{{Type: protocol.TlvMore}}},
			{typ: protocol.FrameData, body: []byte{2}, tlvs: []protocol.Tlv{{Type: protocol.TlvMore}}},
			{typ: protocol.FrameData, body: []byte{3}},
			{typ: protocol.FrameData, body: []byte{4}, tlvs: []protocol.Tlv{{Type: protocol.TlvMore}}},
			{typ: protocol.FrameData, body: []byte{5}, tlvs: []protocol.Tlv{{Type: protocol.TlvMore}}},
			{typ: protocol.FrameData, body: []byte{6}},
			{typ: protocol.FrameData, body: []byte{7}},
		},
	}
	return &Stream{
		f:         f,
		chunkSize: 5,
	}
}

func recvFull(s *Stream) ([]byte, error) {
	msg, err := s.Recv()
	if err != nil {
		return nil, err
	}
	return io.ReadAll(msg.Body())
}

func TestStreamRecv(t *testing.T) {
	t.Run("io_compliance", func(t *testing.T) {
		s := setupRecv()
		msg, err := s.Recv()
		if err != nil {
			t.Fatal(err.Error())
		}

		err = iotest.TestReader(msg.Body(), []byte{1, 2, 3})
		if err != nil {
			t.Fatal(err.Error())
		}
	})

	t.Run("multiple", func(t *testing.T) {
		s := setupRecv()
		msgs := [][]byte{
			{1, 2, 3},
			{4, 5, 6},
			{7},
		}

		for _, m := range msgs {
			p, err := recvFull(s)
			if err != nil {
				t.Fatal(err.Error())
			}
			if !bytes.Equal(p, m) {
				t.Fatalf("wrong payload: have: %v, want: %v", p, m)
			}
		}
	})

	t.Run("drain", func(t *testing.T) {
		s := setupRecv()
		_, err := s.Recv()
		if err != nil {
			t.Fatal(err.Error())
		}

		p, err := recvFull(s)
		if err != nil {
			t.Fatal(err.Error())
		}

		want := []byte{4, 5, 6}
		if !bytes.Equal(p, want) {
			t.Fatalf("wrong payload: have: %v, want: %v", p, want)
		}
	})
}

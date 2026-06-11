package net

import (
	"bytes"
	"io"
	"math"
	"testing"
	"testing/iotest"

	"github.com/xunterr/aracno/internal/net/protocol"
)

func TestChunkify(t *testing.T) {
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
			frames := make([]frame, 0)
			chunker := chunker{
				chunkSize: tt.chunkSize,
				emit: func(_ io.Writer, f frame) (int, error) {
					frames = append(frames, f)
					return 0, nil
				},
			}

			err := chunker.Chunkify(bytes.NewReader(tt.p), nil)
			if err != nil {
				t.Fatal(err.Error())
			}

			est := float64(len(tt.p)) / float64(chunker.chunkSize)
			want := int(math.Ceil(est))
			if len(frames) != want {
				t.Fatalf("wrong frame number: have: %d, want: %d", len(frames), want)
			}

			var prevHadMore bool
			for i, frame := range frames {
				if i > 0 && !prevHadMore {
					t.Fatalf("wrong MORE order, frames: %+v", frames)
				}
				prevHadMore = isMore(frame.tlvs)
			}
			if prevHadMore {
				t.Fatalf("last frame should not have MORE flag, frames: %+v", frames)
			}
		})
	}
}

func setupReader() *dataReader {
	frames := []frame{
		{typ: protocol.FrameData, body: []byte{1}, tlvs: []protocol.Tlv{{Type: protocol.TlvMore}}},
		{typ: protocol.FrameData, body: []byte{2}, tlvs: []protocol.Tlv{{Type: protocol.TlvMore}}},
		{typ: protocol.FrameData, body: []byte{3}},
	}

	i := 0

	return &dataReader{
		nextData: func() (frame, error) {
			f := frames[i]
			i++
			return f, nil
		},
		buf: bytes.NewBuffer([]byte{}),
	}
}

func TestReader(t *testing.T) {
	t.Run("io_compliance", func(t *testing.T) {
		r := setupReader()
		err := iotest.TestReader(r, []byte{1, 2, 3})
		if err != nil {
			t.Fatal(err.Error())
		}
	})
}

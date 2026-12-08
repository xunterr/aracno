package encoding

import (
	"encoding/binary"
	"io"
	"math"
)

func ReadPrefixed(r io.Reader) ([]byte, int, error) {
	bytes := make([]byte, 4)
	n, err := io.ReadFull(r, bytes)
	if err != nil {
		return nil, n, err
	}

	length := binary.BigEndian.Uint32(bytes)
	bytes = make([]byte, length)
	n, err = io.ReadFull(r, bytes)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return bytes, n + 4, err
}

func WritePrefixed(w io.Writer, bytes []byte) (int, error) {
	buf := make([]byte, 4)
	bytes = bytes[:min(len(bytes), math.MaxUint32)]
	binary.BigEndian.PutUint32(buf, uint32(len(bytes)))

	n, err := w.Write(buf)
	if err != nil {
		return n, err
	}

	n2, err := w.Write(bytes)
	n += n2
	return n, err
}

func MarshalMap(w io.Writer, m map[string][]byte) (int, error) {
	return MarshalMapWithEncoder(w, m, WritePrefixed)
}

func MarshalMapWithEncoder[T any](w io.Writer, m map[string]T, enc func(io.Writer, T) (int, error)) (int, error) {
	keysLen := min(len(m), math.MaxUint32)
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, uint32(keysLen))
	n, err := w.Write(buf)
	if err != nil {
		return n, err
	}

	i := 0
	for k, v := range m {
		if i >= keysLen {
			break
		}
		n2, err := WritePrefixed(w, []byte(k))
		n += n2
		if err != nil {
			return n, err
		}
		n3, err := enc(w, v)
		n += n3
		if err != nil {
			return n, err
		}
		i++
	}
	return n, err
}

func UnmarshalMap(r io.Reader) (map[string][]byte, int, error) {
	return UnmarshalMapWithDecoder(r, ReadPrefixed)
}

func UnmarshalMapWithDecoder[T any](r io.Reader, dec func(io.Reader) (T, int, error)) (map[string]T, int, error) {
	buf := make([]byte, 4)
	n, err := io.ReadFull(r, buf)
	if err != nil {
		return nil, n, err
	}
	keyNum := binary.BigEndian.Uint32(buf)
	m := make(map[string]T, n)

	for range keyNum {
		k, n2, err := ReadPrefixed(r)
		n += n2
		if err != nil {
			return nil, n, err
		}
		v, n3, err := dec(r)
		n += n3
		m[string(k)] = v
	}
	return m, n, nil
}

// BitStream helps to write bits into a byte slice
type BitStream struct {
	buf []byte
	n   int
}

func NewBitStream(b []byte, length int) *BitStream {
	return &BitStream{
		buf: b,
		n:   length,
	}
}

// Write writes bit to the bit slice at specified position
func (bs *BitStream) WriteAt(b bool, pos int) {
	idx := pos / 8
	if idx > len(bs.buf)-1 {
		dif := idx - (len(bs.buf) - 1)
		bs.buf = append(bs.buf, make([]byte, dif)...)
	}
	m := byte(1 << (7 - pos%8))
	if b {
		bs.buf[idx] |= m
	} else {
		bs.buf[idx] &^= m
	}
	if idx >= bs.n {
		bs.n = idx + 1
	}
}

// Append appends bit to the bit slice
func (bs *BitStream) Append(b bool) {
	bs.WriteAt(b, bs.n)
	bs.n++
}

// ReadAt reads bit at specified position
func (bs *BitStream) ReadAt(pos int) bool {
	if pos/8 > len(bs.buf)-1 {
		return false
	}
	return bs.buf[pos/8]&(1<<(7-pos%8)) != 0
}

// ReadLast reads last bit
func (bs *BitStream) ReadLast() bool {
	return bs.ReadAt(bs.n - 1)
}

// Len returns number of bits
func (bs *BitStream) Len() int {
	return bs.n
}

// Bytes returns the underlying buffer
func (bs *BitStream) Bytes() []byte {
	return bs.buf
}

func (bs *BitStream) Copy() *BitStream {
	bufCopy := append([]byte(nil), bs.buf...)
	return &BitStream{
		buf: bufCopy,
		n:   bs.n,
	}
}

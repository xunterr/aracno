package types

import (
	"encoding/binary"
	"errors"
	"hash"
	"io"
)

const (
	TypeRegister uint16 = iota
	TypeBloom
)

var ErrTypeUnsupported error = errors.New("type: type unsupported")

type Value interface {
	io.WriterTo
	io.ReaderFrom

	// Called on conflict resolution.
	//
	// Note: must be associative and commutative
	Merge(m Value) bool
	Hash(h hash.Hash)
	Clone() Value
}

func Decode(r io.Reader) (Value, int, error) {
	typeBuf := make([]byte, 2)
	n, err := io.ReadFull(r, typeBuf)
	if err != nil {
		return nil, n, err
	}
	id := binary.BigEndian.Uint16(typeBuf)
	var val Value
	switch id {
	case TypeRegister:
		val = &Register{}
	case TypeBloom:
		val = &Bloom{}
	default:
		return nil, n, ErrTypeUnsupported
	}

	n2, err := val.ReadFrom(r)
	if err == io.EOF && n2 == 0 {
		err = io.ErrUnexpectedEOF
	}
	n += int(n2)
	return val, n, err
}

func Encode(w io.Writer, val Value) (int, error) {
	var n int
	idBytes := make([]byte, 2)

	var id uint16
	switch val.(type) {
	case *Register:
		id = TypeRegister
	case *Bloom:
		id = TypeBloom
	default:
		return n, ErrTypeUnsupported
	}

	binary.BigEndian.PutUint16(idBytes, id)
	wn, err := w.Write(idBytes)
	n += wn
	if err != nil {
		return n, err
	}

	vn, err := val.WriteTo(w)
	n += int(vn)
	return n, err
}

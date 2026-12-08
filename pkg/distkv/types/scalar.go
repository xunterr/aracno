package types

import (
	"bytes"
	"hash"
	"io"

	"github.com/spaolacci/murmur3"
	"github.com/xunterr/aracno/pkg/utils/encoding"
)

type Register struct {
	val []byte
}

func NewRegister(val []byte) *Register {
	return &Register{val}
}

func (reg *Register) Value() []byte {
	return reg.val
}

func (reg *Register) ReadFrom(r io.Reader) (int64, error) {
	val, n, err := encoding.ReadPrefixed(r)
	reg.val = val
	return int64(n), err
}

func (reg *Register) WriteTo(w io.Writer) (int64, error) {
	n, err := encoding.WritePrefixed(w, reg.val)
	return int64(n), err
}

func (r *Register) Merge(v Value) bool {
	r2, ok := v.(*Register)
	if !ok {
		return false
	}
	hasher := murmur3.New128()
	r.Hash(hasher)
	r1Hash := hasher.Sum(nil)
	hasher.Reset()
	r2.Hash(hasher)
	r2Hash := hasher.Sum(nil)
	hasher.Reset()

	if bytes.Compare(r1Hash, r2Hash) < 0 {
		r.val = r2.val
	}
	return true
}

func (r *Register) Clone() Value {
	return &Register{
		val: bytes.Clone(r.val),
	}
}

func (r *Register) Hash(h hash.Hash) {
	h.Write(r.val)
}

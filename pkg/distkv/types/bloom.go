package types

import (
	"hash"
	"io"

	boom "github.com/tylertreat/BoomFilters"
)

type Bloom struct {
	b *boom.ScalableBloomFilter
}

func (b *Bloom) Has(e []byte) bool {
	return b.b.Test(e)
}

func (b *Bloom) Add(e []byte) {
	b.b.Add(e)
}

func (b *Bloom) ReadFrom(r io.Reader) (int64, error) {
	b.b = &boom.ScalableBloomFilter{}
	return b.b.ReadFrom(r)
}

func (b *Bloom) WriteTo(w io.Writer) (int64, error) {
	return b.b.WriteTo(w)
}

func (b *Bloom) Merge(v Value) bool    { return true }
func (b *Bloom) Hash(hasher hash.Hash) {}
func (b *Bloom) Clone() Value          { return &Bloom{} }

func NewBloom() *Bloom {
	return &Bloom{b: boom.NewDefaultScalableBloomFilter(0.01)}
}

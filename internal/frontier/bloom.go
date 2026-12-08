package frontier

import (
	"sync"

	"github.com/xunterr/aracno/pkg/storage"
)

type Bloom interface {
	Add(e []byte)
	Has(e []byte) bool
}

type DefaultBloomStorage[B Bloom] struct {
	s        storage.Set[string, B]
	mu       sync.Mutex
	newBloom func() B
}

func NewDefaultBloomStorage[B Bloom](s storage.Set[string, B], newBloom func() B) *DefaultBloomStorage[B] {
	return &DefaultBloomStorage[B]{
		s:        s,
		newBloom: newBloom,
	}
}

func (b *DefaultBloomStorage[B]) Add(key string, entry []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	bloom, err := b.s.Get(key)
	if err != nil {
		if _, ok := err.(*storage.NoSuchKeyError); !ok {
			return err
		}
		bloom = b.newBloom()
	}
	bloom.Add(entry)
	return b.s.Set(key, bloom)
}

func (b *DefaultBloomStorage[B]) Has(key string, entry []byte) (bool, error) {
	b.mu.Lock()
	bloom, err := b.s.Get(key)
	b.mu.Unlock()
	if err != nil {
		if _, ok := err.(*storage.NoSuchKeyError); ok {
			return false, nil
		}
		return false, err
	}

	return bloom.Has(entry), nil
}

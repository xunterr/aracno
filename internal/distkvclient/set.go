package distkvclient

import (
	"github.com/xunterr/aracno/pkg/distkv"
	"github.com/xunterr/aracno/pkg/distkv/types"
	"github.com/xunterr/aracno/pkg/storage"
)

type Set[V types.Value] struct {
	table string
	proxy *distkv.Proxy
}

func NewSet[V types.Value](proxy *distkv.Proxy, table string) *Set[V] {
	return &Set[V]{
		table: table,
		proxy: proxy,
	}
}

func (s *Set[V]) Get(k string) (V, error) {
	res, err := s.proxy.Read(distkv.DefaultKey([]byte(k)), map[string]distkv.Selector{
		s.table: distkv.Keys([]byte(k)),
	})
	if err != nil {
		return *new(V), err
	}
	for _, rows := range res.Value.Tables() {
		for r := range rows {
			if val, ok := r.Record.Value.(V); ok {
				return val, nil
			}
		}
	}
	return *new(V), &storage.NoSuchKeyError{Key: string(k)}
}

func (s *Set[V]) Set(k string, v V) error {
	return s.write(distkv.Put([]byte(k), v), []byte(k))
}

func (s *Set[V]) Delete(k string) error {
	return s.write(distkv.Delete([]byte(k)), []byte(k))
}

func (s *Set[V]) write(op distkv.Op, k []byte) error {
	_, err := s.proxy.Write(distkv.DefaultKey(k), map[string][]distkv.Op{
		s.table: []distkv.Op{op},
	})
	return err
}

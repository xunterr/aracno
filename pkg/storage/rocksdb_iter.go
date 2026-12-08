package storage

import (
	"github.com/linxGnu/grocksdb"
)

var _ Iterator[[]byte, []byte] = &rocksIter{}

type rocksIter struct {
	*grocksdb.Iterator
}

func (it *rocksIter) Key() ([]byte, bool) {
	if !it.Valid() {
		return nil, false
	}
	return it.Iterator.Key().Data(), true
}

func (it *rocksIter) Value() ([]byte, bool) {
	if !it.Valid() {
		return nil, false
	}
	return it.Iterator.Value().Data(), true
}

func (it *rocksIter) First() {
	it.SeekToFirst()
}

func (it *rocksIter) Last() {
	it.SeekToLast()
}

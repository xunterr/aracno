package distkvclient

import (
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"sort"
	"time"

	"github.com/xunterr/aracno/pkg/distkv"
	"github.com/xunterr/aracno/pkg/distkv/types"
	"github.com/xunterr/aracno/pkg/storage"
)

var _ storage.Queue[types.Value] = &Queue[types.Value]{}

type bufEntry[T types.Value] struct {
	key []byte
	val T
}

type Queue[T types.Value] struct {
	proxy *distkv.Proxy
	table string
	name  string
	buf   *storage.InMemoryQueue[bufEntry[T]]
	last  []byte
}

func NewQueue[T types.Value](proxy *distkv.Proxy, table string, name string) *Queue[T] {
	return &Queue[T]{
		proxy: proxy,
		table: table,
		name:  name,
		buf:   storage.NewInmemQueue[bufEntry[T]](),
	}
}

func (dq *Queue[T]) Push(val T) error {
	t := time.Now().UnixNano()
	res, err := dq.proxy.Write(distkv.DefaultKey([]byte(dq.name)), map[string][]distkv.Op{
		dq.table: []distkv.Op{distkv.Put(timeToKey(t), val)},
	})
	if err != nil || len(res.Errs) > 0 {
		return errors.Join(err, res.Err())
	}
	return nil
}

func (dq *Queue[T]) Peek() (T, error) {
	if err := dq.loadIfEmpty(); err != nil {
		return *new(T), err
	}
	entry, err := dq.buf.Peek()
	if err != nil {
		return *new(T), err
	}
	return entry.val, nil
}

func (dq *Queue[T]) Pop() (T, error) {
	if err := dq.loadIfEmpty(); err != nil {
		return *new(T), err
	}
	entry, err := dq.buf.Pop()
	if err != nil {
		return *new(T), err
	}
	res, err := dq.proxy.Write(distkv.DefaultKey([]byte(dq.name)), map[string][]distkv.Op{
		dq.table: []distkv.Op{distkv.Delete(entry.key)},
	})
	if err != nil || len(res.Errs) > 0 {
		return *new(T), errors.Join(err, res.Err())
	}
	return entry.val, nil
}

func (dq *Queue[T]) Len() int {
	return dq.buf.Len() //todo
}

func (dq *Queue[T]) loadIfEmpty() error {
	if dq.buf.Len() != 0 {
		return nil
	}
	return dq.load()
}

func (dq *Queue[T]) load() error {
	var first []byte
	if dq.last != nil {
		first = append(append([]byte{}, dq.last...), 0x00)
	}
	res, err := dq.proxy.Read(distkv.DefaultKey([]byte(dq.name)), map[string]distkv.Selector{
		dq.table: distkv.RangeLim(first, nil, 5),
	})
	if err != nil || len(res.Errs) > 0 {
		return errors.Join(err, res.Err())
	}
	for _, rowsIt := range res.Value.Tables() {
		rows := slices.Collect(rowsIt)
		var err error
		sort.Slice(rows, func(i, j int) bool {
			var t1 int64
			var t2 int64
			t1, err = keyToTime(rows[i].Key)
			if err != nil {
				return false
			}
			t2, err = keyToTime(rows[j].Key)
			if err != nil {
				return false
			}
			return t1 < t2
		})
		if err != nil {
			return err
		}

		for _, r := range rows {
			if val, ok := r.Record.Value.(T); ok {
				if err := dq.buf.Push(bufEntry[T]{r.Key, val}); err != nil {
					return err
				}
			}
		}
		if len(rows) > 0 {
			dq.last = rows[len(rows)-1].Key
		}
	}
	return nil
}

func timeToKey(t int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(t)^(1<<63))
	return b
}

func keyToTime(k []byte) (int64, error) {
	if len(k) < 8 {
		return 0, io.ErrShortBuffer
	}
	return int64(binary.BigEndian.Uint64(k) ^ (1 << 63)), nil
}

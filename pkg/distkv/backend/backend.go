package backend

import (
	"bytes"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/storage"
	"github.com/xunterr/aracno/pkg/utils/encoding"
	"go.uber.org/zap"
)

type UpdateFunc func(old *Record) (Record, error)
type RangeFunc func(partKey, key []byte, rec Record) bool

type Backend interface {
	Select(partKey []byte, selectors map[string]Selector) (QueryResult, error)
	Apply(partKey []byte, mut map[string]Rows) error
}

type LocalBackend interface {
	Backend
	Update(partKey []byte, table string, key []byte, fn UpdateFunc) error
	ForPartRange(table string, start, end []byte, f RangeFunc) error
}

var _ LocalBackend = &backend{}

type backend struct {
	db     storage.DB
	logger *zap.Logger

	scheduler RecordScheduler

	quit chan struct{}
}

func NewBackend(logger *zap.Logger, db storage.DB, scheduler RecordScheduler) *backend {
	return &backend{
		logger:    logger,
		db:        db,
		scheduler: scheduler,
		quit:      make(chan struct{}),
	}
}

func (b *backend) runPrune() {
	for {
		select {
		case <-b.quit:
			return
		default:
		}
		r := b.scheduler.Next()
		if err := b.prune(r); err != nil {
			b.logger.Panic("failed to prune record", zap.Error(err))
		}
	}
}

func (b *backend) prune(r ScheduleRecord) error {
	key := composeKey(r.PartKey, r.Key)

	t, err := b.db.Table(r.Table)
	if err != nil {
		return err
	}

	return t.CAS(key, func(old []byte) ([]byte, error) {
		rec, err := UnmarshalRecord(old)
		if err != nil {
			return nil, err
		}

		if r.Version.Compare(rec.Version) == clock.Same {
			// delete
			return nil, nil
		}

		return old, nil
	})
}

func (b *backend) getRecord(t storage.Reader, fullKey []byte) (Record, error) {
	curr, err := t.Get(fullKey)
	if err != nil {
		return Record{}, err
	}
	return UnmarshalRecord(curr)
}

func (b *backend) Select(partKey []byte, selectors map[string]Selector) (QueryResult, error) {
	res := make(QueryResult)
	snap, err := b.db.Snapshot()
	if err != nil {
		return res, err
	}

	for tkey, sel := range selectors {
		table, err := snap.Table(tkey)
		if err != nil {
			if _, ok := err.(*storage.NoSuchTableError); ok {
				continue
			}
			return res, err
		}

		tvalues := make(Rows, 0)
		switch s := sel.(type) {
		case MultiKeySelector:
			tvalues, err = b.selectKeys(table, partKey, s)
		case RangeSelector:
			tvalues, err = b.selectRange(table, partKey, s)
		}
		if err != nil {
			return QueryResult{}, err
		}

		res[tkey] = tvalues

		for _, v := range tvalues {
			if v.Record.IsTombstone {
				b.scheduler.Discover(
					ScheduleRecord{
						Key:     []byte(v.Key),
						Version: v.Record.Version.Clone(),
						PartKey: partKey,
						Table:   tkey,
					},
				)
			}
		}
	}

	return res, nil
}

func (b *backend) selectRange(r storage.Reader, partKey []byte, s RangeSelector) (Rows, error) {
	entries := make(Rows, 0)
	it := r.Iter()
	defer it.Close()

	first := composeKey(partKey, s.Start)
	var end []byte
	if s.End == nil {
		if succ, ok := prefixSucc(partKey); ok {
			end = composeKey(succ, nil)
		}
	} else {
		end = composeKey(partKey, s.End)
	}
	var iterErr error
	err := boundIter(it, first, end, func(key, val []byte) bool {
		_, currKey, err := decomposeKey(key)
		if err != nil {
			iterErr = err
			return false
		}
		rec, err := UnmarshalRecord(val)
		if err != nil {
			iterErr = err
			return false
		}
		entries = append(entries, Row{currKey, rec})
		return int(s.Limit) == 0 || len(entries) < int(s.Limit)
	})
	if iterErr != nil {
		return nil, iterErr
	}
	return entries, err
}

func (b *backend) selectKeys(r storage.Reader, partKey []byte, s MultiKeySelector) (Rows, error) {
	entries := make(Rows, 0, len(s.Keys))
	for _, k := range s.Keys {
		key := composeKey(partKey, []byte(k))
		rec, err := b.getRecord(r, key)
		if err != nil {
			if _, ok := err.(*storage.NoSuchKeyError); ok {
				continue
			}
			return entries, err
		}
		entries = append(entries, Row{k, rec})
	}
	return entries, nil
}

func (b *backend) Apply(partKey []byte, mut map[string]Rows) error {
	batch, err := b.db.Batch()
	if err != nil {
		return err
	}

	for tkey, rows := range mut {
		table, err := batch.Table(tkey)
		if err != nil {
			return err
		}
		for _, v := range rows {
			key := composeKey(partKey, []byte(v.Key))
			buf := &bytes.Buffer{}
			_, err := v.Record.WriteTo(buf)
			if err != nil {
				return err
			}
			err = table.Merge(key, buf.Bytes())
			if err != nil {
				return err
			}
		}
	}
	err = batch.Apply()
	return err
}

func (b *backend) Update(
	partKey []byte,
	table string,
	key []byte,
	fn UpdateFunc,
) error {
	k := composeKey(partKey, key)
	t, err := b.db.Table(table)
	if err != nil {
		return err
	}
	return t.CAS(k, func(old []byte) ([]byte, error) {
		var oldRec *Record
		if old != nil {
			rec, err := UnmarshalRecord(old)
			if err != nil {
				return nil, err
			}
			oldRec = &rec
		}
		newRec, err := fn(oldRec)
		if err != nil {
			return nil, err
		}
		return MarshalRecord(newRec), nil
	})
}

// Itarates through records in given partition range.
// [start,end)
func (b *backend) ForPartRange(
	table string,
	start, end []byte,
	f RangeFunc,
) error {
	var iterErr error
	err := b.forPartRange(table, start, end, func(key, val []byte) bool {
		rec, err := UnmarshalRecord(val)
		if err != nil {
			iterErr = err
			return false
		}
		partKey, key, err := decomposeKey(key)
		if err != nil {
			iterErr = err
			return false
		}
		return f(partKey, key, rec)
	})
	if iterErr != nil {
		return err
	}
	return err
}

func (b *backend) forPartRange(table string, start, end []byte, f func(key, val []byte) bool) error {
	t, err := b.db.Table(table)
	if err != nil {
		return err
	}
	it := t.Iter()
	defer it.Close()
	var first, last []byte
	if start != nil {
		first = composeKey(start, nil)
	}
	if end != nil {
		last = composeKey(end, nil)
	}
	return boundIter(it, first, last, f)
}

// [start, end)
func boundIter(
	it storage.Iterator[[]byte, []byte],
	first, last []byte,
	f func(key, val []byte) bool,
) error {
	if len(first) == 0 {
		it.First()
	} else {
		it.Seek(first)
	}
	for ; it.Valid(); it.Next() {
		k, kOk := it.Key()
		val, vOk := it.Value()
		if !kOk || !vOk {
			break
		}
		if len(last) > 0 && bytes.Compare(k, last) >= 0 {
			break
		}
		next := f(k, val)
		if !next {
			break
		}
	}
	return it.Err()
}

func composeKey(partitionKey []byte, key []byte) []byte {
	buf := bytes.NewBuffer(make([]byte, 0, len(partitionKey)+len(key)))
	encoding.WritePrefixed(buf, partitionKey)
	if key != nil && len(key) > 0 {
		encoding.WritePrefixed(buf, key)
	}
	return buf.Bytes()
}

func decomposeKey(pkgKey []byte) ([]byte, []byte, error) {
	r := bytes.NewReader(pkgKey)
	partKey, n, err := encoding.ReadPrefixed(r)
	if err != nil {
		return nil, nil, err
	}
	var key []byte
	if len(pkgKey)-n > 0 {
		key, _, err = encoding.ReadPrefixed(r)
	}
	return partKey, key, err
}

func prefixSucc(prefix []byte) ([]byte, bool) {
	res := make([]byte, len(prefix))
	copy(res, prefix)
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] == 0xff {
			continue
		}
		res[i]++
		return res[:i+1], true
	}
	return nil, false
}

func ExportPartitions(start, end []byte, w storage.SSTableWriter) error {
	w.AddRange(composeKey(start, nil), composeKey(end, nil))
	return nil
}

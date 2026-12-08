package backend

import (
	"bytes"
	"hash"
	"io"
	"iter"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/distkv/types"
	"github.com/xunterr/aracno/pkg/utils/encoding"
)

type Rows []Row
type Row struct {
	Key    []byte
	Record Record
}

type QueryResult map[string]Rows

func (qr QueryResult) Merge(qr2 QueryResult) (QueryResult, bool) {
	if qr == nil {
		return qr2, true
	}
	for k, v := range qr2 {
		if v2, ok := qr[k]; ok {
			if v, ok = v.Merge(v2); !ok {
				return qr, false
			}
		}
		qr[k] = v
	}
	return qr, true
}

func (qr QueryResult) Tables() iter.Seq2[string, iter.Seq[Row]] {
	return func(yield func(string, iter.Seq[Row]) bool) {
		for k, v := range qr {
			if len(v) == 0 {
				continue
			}
			ok := yield(k, func(yield func(Row) bool) {
				for _, r := range v {
					if !r.Record.IsTombstone {
						if !yield(r) {
							return
						}
					}
				}
			})
			if !ok {
				return
			}
		}
	}
}

type Record struct {
	Version     clock.Vector
	Value       types.Value
	IsTombstone bool
}

func (rec *Record) makeFlags() (flags byte) {
	if rec.IsTombstone {
		flags |= 1
	}
	if rec.Value != nil {
		flags |= 2
	}
	return
}

func (rec *Record) Hash(hash hash.Hash) {
	if rec.Value != nil {
		rec.Value.Hash(hash)
	}
	vBytes, _ := rec.Version.MarshalBinary()
	hash.Write(vBytes)
	hash.Write([]byte{rec.makeFlags()})
}

func (rec *Record) WriteTo(w io.Writer) (int64, error) {
	var n int64
	flags := rec.makeFlags()
	wn, err := w.Write([]byte{flags})
	n += int64(wn)
	if err != nil {
		return n, err
	}

	p, err := rec.Version.MarshalBinary()
	if err != nil {
		return n, err
	}

	wn, err = encoding.WritePrefixed(w, p)
	n += int64(wn)
	if err != nil {
		return n, err
	}

	if rec.Value != nil {
		wn, err = types.Encode(w, rec.Value)
		n += int64(wn)
	}
	return n, err
}

func (rec *Record) ReadFrom(r io.Reader) (int64, error) {
	var n int64
	flags := make([]byte, 1)
	wn, err := io.ReadFull(r, flags)
	n += int64(wn)
	if err != nil {
		return n, err
	}
	rec.IsTombstone = flags[0]&1 != 0

	p, wn, err := encoding.ReadPrefixed(r)
	n += int64(wn)
	if err != nil {
		return n, err
	}

	ver := make(clock.Vector)
	err = ver.UnmarshalBinary(p)
	if err != nil {
		return n, err
	}
	rec.Version = ver

	if flags[0]&2 != 0 { //has value
		val, wn, err := types.Decode(r)
		n += int64(wn)
		if err != nil {
			return n, err
		}
		rec.Value = val
	}
	return n, nil
}

func MarshalRecord(rec Record) []byte {
	b := bytes.NewBuffer(nil)
	rec.WriteTo(b)
	return b.Bytes()
}

func UnmarshalRecord(p []byte) (Record, error) {
	rec := Record{}
	r := bytes.NewReader(p)
	_, err := rec.ReadFrom(r)
	return rec, err
}

// Merge folds other into rec. It takes ownership of other.
func (rec *Record) Merge(other Record) bool {
	if rec.IsTombstone || other.IsTombstone {
		rec.IsTombstone = true
		rec.Value = nil
		rec.Version.Merge(other.Version)
		return true
	}
	if other.Value == nil {
		return false
	}

	ok := rec.Value.Merge(other.Value)
	if !ok {
		return false
	}
	rec.Version.Merge(other.Version)
	return true
}

func (rec *Record) Resolve(rec2 Record) bool {
	cmp := rec.Version.Compare(rec2.Version)
	var ok bool
	switch cmp {
	case clock.Concurrent:
		ok = rec.Merge(rec2)
	case clock.HappensAfter:
		*rec = rec2
		ok = true
	default:
		ok = true
	}
	return ok
}

func (rec *Record) Clone() Record {
	newRec := Record{
		Version:     rec.Version.Clone(),
		IsTombstone: rec.IsTombstone,
	}
	if rec.Value != nil {
		newRec.Value = rec.Value.Clone()
	}
	return newRec
}

func (r Rows) Merge(r2 Rows) (Rows, bool) {
	m := make(map[string]Record, len(r)+len(r2))
	for _, v := range r {
		m[string(v.Key)] = v.Record
	}

	for _, v := range r2 {
		rec := v.Record
		if rec2, ok := m[string(v.Key)]; ok {
			ok = rec.Resolve(rec2)
			if !ok {
				return nil, false
			}
		}
		m[string(v.Key)] = rec
	}

	rows := make([]Row, 0, len(m))
	for k, v := range m {
		rows = append(rows, Row{[]byte(k), v})
	}
	return rows, true
}

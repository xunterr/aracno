package storage

import (
	"errors"
	"fmt"
	"io"
)

var ErrNoNextItem error = errors.New("storage: no next item")

type SortFunc func(a, b []byte) int
type MergeFunc func(key, existingValue []byte, operands [][]byte) ([]byte, bool)

type NoSuchTableError struct {
	Table string
}

func (e *NoSuchTableError) Error() string {
	return fmt.Sprintf("storage: no such table: %s", e.Table)
}

type NoSuchKeyError struct {
	Key string
}

func (e *NoSuchKeyError) Error() string {
	return fmt.Sprintf("storage: no such key: %s", e.Key)
}

type SSTableWriter interface {
	Format() string
	Add(key []byte)
	AddRange(start, end []byte)
	Commit(w io.Writer) (int64, error)
	Close()
}

type Reader interface {
	Get(key []byte) ([]byte, error)
	Iter() Iterator[[]byte, []byte]
}

type Writer interface {
	Put(key, val []byte) error
	Merge(key, op []byte) error
	Delete(key []byte) error
}

type ReadWriter interface {
	Reader
	Writer
	CAS(key []byte, fn func(old []byte) ([]byte, error)) error
}

type Snapshot interface {
	Table(table string) (Reader, error)
	Close()
}

type Batch interface {
	Table(table string) (Writer, error)
	Apply() error
	Close()
}

type DB interface {
	Table(table string) (ReadWriter, error)
	Snapshot() (Snapshot, error)
	Batch() (Batch, error)
	Ingest(table string, r io.Reader) error
}

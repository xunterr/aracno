package storage

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/linxGnu/grocksdb"
)

var timeformat string = "2006-01-02T15:04:05Z"

var bufPool = sync.Pool{New: func() any {
	b := make([]byte, 512<<10)
	return &b
}}

var _ SSTableWriter = &rdbSSTWriter{}

type RdbSSTWriterOpts struct {
	Overwrite bool
	TmpPath   string
	Table     string
}

type span struct {
	start, end []byte
}

type rdbSSTWriter struct {
	snap  Snapshot
	table Reader

	filepath string

	opts RdbSSTWriterOpts

	envOpts *grocksdb.EnvOptions
	rdbOpts *grocksdb.Options
	writer  *grocksdb.SSTFileWriter

	sort SortFunc

	keys    [][]byte
	ranges  []span
	written map[string]struct{}
}

func newRdbSSTWriter(snap Snapshot, rdbOpts *grocksdb.Options, opts RdbSSTWriterOpts) (*rdbSSTWriter, error) {
	envOpts := grocksdb.NewDefaultEnvOptions()
	w := grocksdb.NewSSTFileWriter(envOpts, rdbOpts)

	filename := fmt.Sprintf("%s.sst.tmp", time.Now().Format(timeformat))
	filepath := filepath.Join(opts.TmpPath, filename)
	if err := w.Open(filepath); err != nil {
		return nil, err
	}
	table, err := snap.Table(opts.Table)
	if err != nil {
		return nil, err
	}
	return &rdbSSTWriter{
		snap:     snap,
		table:    table,
		filepath: filepath,
		opts:     opts,
		envOpts:  envOpts,
		rdbOpts:  rdbOpts,
		writer:   w,
		written:  make(map[string]struct{}),
	}, nil
}

func (rsw *rdbSSTWriter) Format() string {
	return "rocksdb-sst"
}

func (rsw *rdbSSTWriter) Add(key []byte) {
	rsw.keys = append(rsw.keys, key)
}

func (rsw *rdbSSTWriter) AddRange(start, end []byte) {
	rsw.ranges = append(rsw.ranges, span{start, end})
}

func (rsw *rdbSSTWriter) Commit(w io.Writer) (int64, error) {
	defer rsw.Close()
	if err := rsw.commitKeys(); err != nil {
		return 0, err
	}
	if err := rsw.commitRanges(); err != nil {
		return 0, err
	}
	if err := rsw.writer.Finish(); err != nil {
		return 0, err
	}
	f, err := os.Open(rsw.filepath)
	defer f.Close()
	if err != nil {
		return 0, err
	}
	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	n, err := io.CopyBuffer(w, f, *buf)
	os.Remove(rsw.filepath)
	return n, err
}

func (rsw *rdbSSTWriter) commitKeys() error {
	slices.SortFunc(rsw.keys, rsw.sort)
	for _, k := range rsw.keys {
		if _, ok := rsw.written[string(k)]; ok {
			continue
		}
		v, err := rsw.table.Get(k)
		if err != nil {
			return err
		}
		err = rsw.append(k, v)
		if err != nil {
			return err
		}
		rsw.written[string(k)] = struct{}{}
	}
	return nil
}

func (rsw *rdbSSTWriter) commitRanges() error {
	slices.SortStableFunc(rsw.ranges, func(a, b span) int {
		return bytes.Compare(a.start, b.start)
	})

	it := rsw.table.Iter()
	defer it.Close()

	for i := 0; i < len(rsw.ranges); i++ {
		curr := rsw.ranges[i]
		if i+1 < len(rsw.ranges) &&
			bytes.Compare(rsw.ranges[i+1].start, curr.end) < 0 {
			rsw.ranges[i+1].start = curr.end
		}

		for it.Seek(curr.start); it.Valid(); it.Next() {
			k, ok := it.Key()
			if !ok {
				continue
			}

			if bytes.Compare(k, curr.end) > 0 {
				break
			}

			if _, ok := rsw.written[string(k)]; ok {
				continue
			}

			v, ok := it.Value()
			if !ok {
				continue
			}
			err := rsw.append(k, v)
			if err != nil {
				return err
			}
			rsw.written[string(k)] = struct{}{}
		}
	}
	return nil
}

func (rsw *rdbSSTWriter) append(k, v []byte) error {
	if rsw.opts.Overwrite {
		return rsw.writer.Add(k, v)
	}
	return rsw.writer.Merge(k, v)
}

func (rsw *rdbSSTWriter) Close() {
	rsw.writer.Finish()
	rsw.rdbOpts.Destroy()
	rsw.envOpts.Destroy()
	rsw.writer.Destroy()
	rsw.snap.Close()
	os.Remove(rsw.filepath)
}

func (db *RocksDB) Ingest(table string, r io.Reader) error {
	base := db.db.GetBaseDB()
	f, err := os.CreateTemp(base.Name(), "ext-*.sst")
	defer os.Remove(f.Name())
	if err != nil {
		return err
	}
	if _, err = io.Copy(f, r); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	cf, err := db.getHandle(table)
	if err != nil {
		return err
	}
	opts := grocksdb.NewDefaultIngestExternalFileOptions()
	opts.SetMoveFiles(true)
	defer opts.Destroy()
	return base.IngestExternalFileCF(cf, []string{f.Name()}, opts)
}

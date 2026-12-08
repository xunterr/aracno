package storage

import (
	"bytes"
	"sync"

	"github.com/linxGnu/grocksdb"
)

var _ DB = &RocksDB{}

var _ grocksdb.MergeOperator = MergeOp{}

type MergeOp struct {
	mf MergeFunc
}

func (m MergeOp) FullMerge(key, existingValue []byte, operands [][]byte) ([]byte, bool) {
	return m.mf(key, existingValue, operands)
}

func (m MergeOp) Name() string {
	return "v1"
}

func (m MergeOp) PartialMergeMulti(key []byte, operands [][]byte) ([]byte, bool) {
	if len(operands) == 0 {
		return nil, false
	}
	if len(operands) == 1 {
		return operands[0], true
	}
	return m.mf(key, operands[0], operands[1:])
}

func (m MergeOp) Destroy() {}

type table struct {
	*tableHandle
	wo *grocksdb.WriteOptions
	ro *grocksdb.ReadOptions
}

func newTable(
	db *grocksdb.TransactionDB,
	cf *grocksdb.ColumnFamilyHandle,
	ro *grocksdb.ReadOptions,
	wo *grocksdb.WriteOptions,
) *table {
	handle := &tableHandle{db, cf}
	return &table{
		tableHandle: handle,
		ro:          ro,
		wo:          wo,
	}
}

type tableHandle struct {
	db *grocksdb.TransactionDB
	cf *grocksdb.ColumnFamilyHandle
}

func (t *table) Get(k []byte) ([]byte, error) {
	value, err := t.db.GetCF(t.ro, t.cf, []byte(k))
	if err != nil {
		return *new([]byte), err
	}
	defer value.Free()

	if !value.Exists() {
		return *new([]byte), &NoSuchKeyError{string(k)}
	}

	return bytes.Clone(value.Data()), nil
}

func (t *table) Iter() Iterator[[]byte, []byte] {
	iter := t.db.NewIteratorCF(t.ro, t.cf)
	return &rocksIter{iter}
}

func (t *table) Put(k, v []byte) error {
	return t.db.PutCF(t.wo, t.cf, k, v)
}

func (t *table) Merge(k, op []byte) error {
	return t.db.MergeCF(t.wo, t.cf, k, op)
}

func (t *table) Delete(k []byte) error {
	return t.db.DeleteCF(t.wo, t.cf, k)
}

func (t *table) CAS(key []byte, fn func(old []byte) ([]byte, error)) error {
	opts := grocksdb.NewDefaultTransactionOptions()
	defer opts.Destroy()
	txn := t.db.TransactionBegin(t.wo, opts, nil)
	defer txn.Destroy()

	val, err := txn.GetForUpdateWithCF(t.ro, t.cf, key)
	if err != nil {
		txn.Rollback()
		return err
	}
	defer val.Free()

	var old []byte
	if val.Exists() {
		old = val.Data()
	}

	n, err := fn(old)
	if err != nil {
		txn.Rollback()
		return err
	}

	switch {
	case n == nil && !val.Exists():
		return nil
	case n == nil:
		err = txn.DeleteCF(t.cf, key)
	case val.Exists() && bytes.Equal(n, old):
		return nil
	default:
		err = txn.PutCF(t.cf, key, n)
	}
	if err != nil {
		txn.Rollback()
		return err
	}
	return txn.Commit()
}

type rocksBatchWriter struct {
	batch *grocksdb.WriteBatch
	cf    *grocksdb.ColumnFamilyHandle
}

func (w *rocksBatchWriter) Put(k, v []byte) error {
	w.batch.PutCF(w.cf, k, v)
	return nil
}

func (w *rocksBatchWriter) Merge(k, op []byte) error {
	w.batch.MergeCF(w.cf, k, op)
	return nil
}

func (w *rocksBatchWriter) Delete(k []byte) error {
	w.batch.DeleteCF(w.cf, k)
	return nil
}

type batch struct {
	parent *RocksDB
	wo     *grocksdb.WriteOptions
	batch  *grocksdb.WriteBatch
}

func newBatch(parent *RocksDB) *batch {
	b := grocksdb.NewWriteBatch()
	wo := grocksdb.NewDefaultWriteOptions()
	return &batch{parent, wo, b}
}

func (b *batch) Table(name string) (Writer, error) {
	cf, err := b.parent.getHandle(name)
	if err != nil {
		return nil, err
	}
	return &rocksBatchWriter{b.batch, cf}, nil
}

func (b *batch) Apply() error {
	return b.parent.db.Write(b.wo, b.batch)
}

func (b *batch) Close() {
	b.batch.Destroy()
	b.wo.Destroy()
}

type snapshot struct {
	parent   *RocksDB
	ro       *grocksdb.ReadOptions
	snapshot *grocksdb.Snapshot
}

func newSnapshot(parent *RocksDB) *snapshot {
	snap := parent.db.NewSnapshot()
	ro := grocksdb.NewDefaultReadOptions()
	ro.SetSnapshot(snap)
	return &snapshot{parent, ro, snap}
}

func (s *snapshot) Table(name string) (Reader, error) {
	cf, err := s.parent.getHandle(name)
	if err != nil {
		return nil, err
	}
	handle := &tableHandle{s.parent.db, cf}
	return &table{handle, nil, s.ro}, nil
}

func (s *snapshot) Close() {
	s.parent.db.ReleaseSnapshot(s.snapshot)
	s.snapshot.Destroy()
	s.ro.Destroy()
}

type RocksDB struct {
	db *grocksdb.TransactionDB

	opts   *rocksOpts
	tMu    sync.RWMutex
	tables map[string]*grocksdb.ColumnFamilyHandle
}

type rocksOpts struct {
	opts  *grocksdb.Options
	tOpts *grocksdb.TransactionDBOptions
	ro    *grocksdb.ReadOptions
	wo    *grocksdb.WriteOptions
	env   *grocksdb.Env
}

func (opts *rocksOpts) Destroy() {
	opts.opts.Destroy()
	opts.ro.Destroy()
	opts.wo.Destroy()
	opts.tOpts.Destroy()
	if opts.env != nil {
		opts.env.Destroy()
	}
}

type opt func(opts *rocksOpts)

func WithMergeFunc(mf MergeFunc) opt {
	return func(opts *rocksOpts) {
		opts.opts.SetMergeOperator(MergeOp{mf})
	}
}

func WithSortFunc(sort SortFunc) opt {
	return func(opts *rocksOpts) {
		opts.opts.SetComparator(grocksdb.NewComparator("v1", sort))
	}
}

func WithTemp() opt {
	return func(opts *rocksOpts) {
		opts.env = grocksdb.NewMemEnv()
		opts.opts.SetEnv(opts.env)
	}
}

func OpenRocks(path string, tables []string, opts ...opt) (*RocksDB, error) {
	rocksOpts := &rocksOpts{
		opts:  grocksdb.NewDefaultOptions(),
		tOpts: grocksdb.NewDefaultTransactionDBOptions(),
		ro:    grocksdb.NewDefaultReadOptions(),
		wo:    grocksdb.NewDefaultWriteOptions(),
	}
	rocksOpts.opts.SetCreateIfMissing(true)
	rocksOpts.opts.SetCreateIfMissingColumnFamilies(true)
	for _, o := range opts {
		o(rocksOpts)
	}

	cfOpts := make([]*grocksdb.Options, len(tables))
	for i := range cfOpts {
		cfOpts[i] = rocksOpts.opts
	}

	db, handles, err := grocksdb.OpenTransactionDbColumnFamilies(
		rocksOpts.opts,
		rocksOpts.tOpts,
		path,
		tables,
		cfOpts,
	)
	if err != nil {
		return nil, err
	}

	rdb := &RocksDB{
		db:     db,
		opts:   rocksOpts,
		tables: make(map[string]*grocksdb.ColumnFamilyHandle),
	}

	for _, h := range handles {
		rdb.tables[h.Name()] = h
	}

	return rdb, nil
}

func (db *RocksDB) getHandle(name string) (*grocksdb.ColumnFamilyHandle, error) {
	db.tMu.RLock()
	defer db.tMu.RUnlock()
	cf, ok := db.tables[name]
	if !ok {
		return nil, &NoSuchTableError{name}
	}
	return cf, nil
}

func (db *RocksDB) Tables() []string {
	tables := make([]string, len(db.tables))
	for k, _ := range db.tables {
		tables = append(tables, k)
	}
	return tables
}

func (db *RocksDB) Table(name string) (ReadWriter, error) {
	cf, err := db.getHandle(name)
	if err != nil {
		return nil, err
	}
	return newTable(db.db, cf, db.opts.ro, db.opts.wo), nil
}

func (db *RocksDB) Snapshot() (Snapshot, error) {
	return newSnapshot(db), nil
}

func (db *RocksDB) SSTWriter(opts RdbSSTWriterOpts) (SSTableWriter, error) {
	snap := newSnapshot(db)
	return newRdbSSTWriter(snap, db.opts.opts, opts)
}

func (db *RocksDB) Batch() (Batch, error) {
	return newBatch(db), nil
}

func (db *RocksDB) Close() {
	db.opts.Destroy()
	db.destroyCF()
	db.db.Close()
}

func (db *RocksDB) destroyCF() {
	for _, cf := range db.tables {
		cf.Destroy()
	}
}

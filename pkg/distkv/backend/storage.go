package backend

import (
	"bytes"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/storage"
)

var _ storage.MergeFunc = Merge
var _ storage.SortFunc = Sort

func Merge(key, existingValue []byte, operands [][]byte) ([]byte, bool) {
	val := Record{}
	var existingVer clock.Vector
	r := bytes.NewReader(existingValue)
	if existingValue != nil {
		_, err := val.ReadFrom(r)
		if err != nil {
			return nil, false
		}
		existingVer = val.Version.Clone()
	}
	for _, vBytes := range operands {
		r.Reset(vBytes)
		v := Record{}
		if _, err := v.ReadFrom(r); err != nil {
			return nil, false
		}
		var ok bool
		if ok = val.Resolve(v); !ok {
			return nil, false
		}
	}

	if existingVer != nil && existingVer.Compare(val.Version) == clock.Same {
		return existingValue, true
	}

	buf := &bytes.Buffer{}
	_, err := val.WriteTo(buf)
	return buf.Bytes(), err == nil
}

func Sort(a, b []byte) int {
	partA, keyA, errA := decomposeKey(a)
	partB, keyB, errB := decomposeKey(b)
	if errA != nil && errB != nil {
		return 0
	}
	if errA != nil {
		return -1
	}
	if errB != nil {
		return 1
	}
	partCmp := bytes.Compare(partA, partB)
	if partCmp != 0 {
		return partCmp
	}
	return bytes.Compare(keyA, keyB)
}

func OpenRocks(path string, tables []string) (*storage.RocksDB, error) {
	return storage.OpenRocks(path, tables, storage.WithMergeFunc(Merge), storage.WithSortFunc(Sort))
}

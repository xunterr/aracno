package backend

import (
	"reflect"
	"testing"
	"time"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/distkv/types"
	"github.com/xunterr/aracno/pkg/storage"
	"go.uber.org/zap"
)

var (
	tables = []string{"table1", "table2"}
)

func setupTestStore() (*storage.RocksDB, error) {
	return storage.OpenRocks(
		"testdb", tables,
		storage.WithMergeFunc(Merge),
		storage.WithSortFunc(Sort),
		storage.WithTemp(),
	)
}

func TestApply(t *testing.T) {
	db, err := setupTestStore()
	if err != nil {
		t.Fatal(err.Error())
	}
	defer db.Close()

	tests := []struct {
		Name    string
		PartKey string
		Rows    map[string]Rows
	}{
		{
			Name:    "basic",
			PartKey: "1",
			Rows: map[string]Rows{
				"1": []Row{
					{Key: []byte("1"), Record: Record{
						Version: clock.Vector{"1": 1},
						Value:   types.NewRegister([]byte("1")),
					}},
					{Key: []byte("2"), Record: Record{
						Version: clock.Vector{"2": 1},
						Value:   types.NewRegister([]byte("2")),
					}},
					{Key: []byte("3"), Record: Record{
						Version: clock.Vector{"3": 1},
						Value:   types.NewRegister([]byte("3")),
					}},
				},
			},
		},
	}

	backend := NewBackend(zap.NewNop(), db, NewTimedScheduler(30*time.Second))
	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			err := backend.Apply([]byte(test.PartKey), test.Rows)
			if err != nil {
				t.Fatal(err.Error())
			}
			for tKey, rows := range test.Rows {
				for _, row := range rows {
					key := composeKey([]byte(test.PartKey), []byte(row.Key))
					table, err := db.Table(tKey)
					if err != nil {
						t.Fatal(err.Error())
					}
					recBytes, err := table.Get(key)
					if err != nil {
						t.Fatal(err.Error())
					}
					rec, err := UnmarshalRecord(recBytes)
					if err != nil {
						t.Fatal(err.Error())
					}
					if !reflect.DeepEqual(rec, row.Record) {
						t.Logf("stored != expected.\nstored: %v\nexpected: %v", rec, row.Record)
						t.Fail()
					}
				}
			}
		})
	}
}

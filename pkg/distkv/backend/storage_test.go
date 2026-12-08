package backend

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/distkv/types"
)

const MergeKey = "123"

func TestMerge(t *testing.T) {
	tests := []struct {
		Name     string
		Existing Record
		Operands []Record
		Expected Record
	}{
		{
			Name: "fast forward",
			Existing: Record{
				Version:     clock.Vector{"1": 1},
				Value:       types.NewRegister([]byte{1}),
				IsTombstone: false,
			},
			Operands: []Record{
				{
					Version:     clock.Vector{"1": 2},
					Value:       types.NewRegister([]byte{2}),
					IsTombstone: false,
				},
				{
					Version:     clock.Vector{"1": 2, "2": 2},
					Value:       types.NewRegister([]byte{3}),
					IsTombstone: false,
				},
			},
			Expected: Record{
				Version:     clock.Vector{"1": 2, "2": 2},
				Value:       types.NewRegister([]byte{3}),
				IsTombstone: false,
			},
		},
		{
			Name: "simple merge",
			Existing: Record{
				Version:     clock.Vector{"1": 1},
				Value:       types.NewRegister([]byte{1}),
				IsTombstone: false,
			},
			Operands: []Record{
				{
					Version:     clock.Vector{"1": 1, "3": 3},
					Value:       types.NewRegister([]byte{2}),
					IsTombstone: false,
				},
				{
					Version:     clock.Vector{"1": 1, "2": 2},
					Value:       types.NewRegister([]byte{3}),
					IsTombstone: false,
				},
			},
			Expected: Record{
				Version: clock.Vector{"1": 1, "2": 2, "3": 3},
				Value: func() types.Value {
					reg := types.NewRegister([]byte{2})
					reg.Merge(types.NewRegister([]byte{3}))
					return reg
				}(),
				IsTombstone: false,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			buf := &bytes.Buffer{}
			existing, err := writeRec(buf, test.Existing)
			if err != nil {
				t.Fatal(err)
			}

			ops := make([][]byte, len(test.Operands))
			for i := 0; i < len(test.Operands); i++ {
				var err error
				ops[i], err = writeRec(buf, test.Operands[i])
				if err != nil {
					t.Fatal(err)
				}
			}
			resBytes, ok := Merge([]byte(MergeKey), existing, ops)
			if !ok {
				t.Fatalf("merge did not succeed")
			}

			resRec, err := UnmarshalRecord(resBytes)
			if err != nil {
				t.Fatal(err)
			}

			if !reflect.DeepEqual(test.Expected, resRec) {
				t.Log("merge returned unexpected result")
				t.Logf("have: %v", resRec)
				t.Logf("want: %v", test.Expected)
				t.FailNow()
			}
		})
	}
}

func writeRec(buf *bytes.Buffer, rec Record) ([]byte, error) {
	defer buf.Reset()
	_, err := rec.WriteTo(buf)
	return buf.Bytes(), err
}

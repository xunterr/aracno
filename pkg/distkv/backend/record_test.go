package backend

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/distkv/types"
)

func TestRecordMerge(t *testing.T) {
	tests := []struct {
		Name string
		A    Record
		B    Record
		Res  Record
	}{
		{
			Name: "tombstone",
			A: Record{
				IsTombstone: true,
				Version:     clock.Vector{},
			},
			B: Record{
				Version: clock.Vector{},
			},
			Res: Record{
				IsTombstone: true,
				Version:     clock.Vector{},
			},
		},
		{
			Name: "tombstone_both",
			A: Record{
				IsTombstone: true,
				Version:     clock.Vector{},
			},
			B: Record{
				IsTombstone: true,
				Version:     clock.Vector{},
			},
			Res: Record{
				IsTombstone: true,
				Version:     clock.Vector{},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			newA := test.A.Clone()
			ok := newA.Merge(test.B)
			if !ok {
				t.Fatalf("merge was not ok")
			}
			if !reflect.DeepEqual(newA, test.Res) {
				t.Fatalf("wrong merge value. have: %v, want: %v", test.A, test.Res)
			}

			newB := test.B.Clone()
			ok = newB.Merge(test.A)
			if !ok {
				t.Fatalf("merge was not ok")
			}
			if !reflect.DeepEqual(newA, newB) {
				t.Log("merge is not symmetric")
				t.Logf("A: %v; B: %v", test.A, test.B)
				t.Logf("A+B: %v, B+A: %v", newA, newB)
				t.FailNow()
			}
		})
	}
}

func TestEncodeDecode(t *testing.T) {
	oldRec := Record{
		IsTombstone: true,
		Version:     clock.Vector{},
		Value:       types.NewRegister([]byte{1, 2, 3}),
	}
	buf := &bytes.Buffer{}
	_, err := oldRec.WriteTo(buf)
	if err != nil {
		t.Fatalf("error while marshaling: %s", err.Error())
	}
	if buf.Len() == 0 {
		t.Fatalf("no output")
	}
	newRec := Record{}
	_, err = newRec.ReadFrom(buf)
	if err != nil {
		t.Fatalf("error while unmarshaling: %s", err.Error())
	}
	if !reflect.DeepEqual(oldRec, newRec) {
		t.Log("records are not equal")
		t.Logf("A: %v", oldRec)
		t.Logf("B: %v", newRec)
	}
}

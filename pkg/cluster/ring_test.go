package cluster

import (
	"math"
	"reflect"
	"testing"
)

func TestSplit(t *testing.T) {
	tests := []struct {
		Name     string
		Range    Range
		N        int
		Expected []Range
	}{
		{
			Name:  "simple",
			Range: Range{Start: 0, End: 100},
			N:     4,
			Expected: []Range{
				Range{Start: 0, End: 25},
				Range{Start: 25, End: 50},
				Range{Start: 50, End: 75},
				Range{Start: 75, End: 100},
			},
		},
		{
			Name:  "wrap",
			Range: Range{Start: math.MaxUint64 - 1, End: 2},
			N:     2,
			Expected: []Range{
				Range{Start: math.MaxUint64 - 1, End: 0},
				Range{Start: 0, End: 2},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			res := test.Range.Split(test.N)
			if !reflect.DeepEqual(res, test.Expected) {
				t.Fatalf("unexpected result. have: %v, want: %v", res, test.Expected)
			}
		})
	}
}

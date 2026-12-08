package clock

import "testing"

func TestVectorInc(t *testing.T) {
	vector := make(Vector)
	k := []byte("1")
	vector.Increment(k)
	vector.Increment(k)
	counter := vector[string(k)]
	if counter != 2 {
		t.Fatalf("wrong counter value. Have: %d, want: %d", counter, 1)
	}
}

func TestVectorCompare(t *testing.T) {
	tests := []struct {
		name     string
		vector1  Vector
		vector2  Vector
		expected int
	}{
		{
			"happens after",
			Vector{"1": 1},
			Vector{"1": 2},
			HappensAfter,
		},
		{
			"happens before",
			Vector{"1": 2},
			Vector{"1": 1},
			HappensBefore,
		},
		{
			"concurrent",
			Vector{"1": 2},
			Vector{"2": 1},
			Concurrent,
		},
		{
			"same",
			Vector{"1": 1},
			Vector{"1": 1},
			Same,
		},
		{
			"empty",
			Vector{"1": 1},
			Vector{},
			HappensBefore,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res := test.vector1.Compare(test.vector2)
			if res != test.expected {
				t.Fatalf("Wrong compare result. Have: %d, want: %d", res, test.expected)
			}
		})
	}
}

func TestVectorMerge(t *testing.T) {
	tests := []struct {
		name     string
		vector1  Vector
		vector2  Vector
		expected Vector
	}{
		{
			"one node",
			Vector{"1": 1},
			Vector{"1": 2},
			Vector{"1": 2},
		},
		{
			"two nodes",
			Vector{"1": 2},
			Vector{"2": 1},
			Vector{"1": 2, "2": 1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.vector1.Merge(test.vector2)
			if test.vector1.Compare(test.expected) != Same {
				t.Fatalf("Merged vector is incorrect. Have: %v, want: %v", test.vector1, test.expected)
			}
		})
	}
}

func TestVectorMarshalUnmarshal(t *testing.T) {
	v := Vector{"1": 1, "2": 2, "3": 3}
	bytes, err := v.MarshalBinary()
	if err != nil {
		t.Fatalf("Error marshaling a vector clock: %s", err.Error())
	}
	v2 := Vector{}
	err = v2.UnmarshalBinary(bytes)
	if err != nil {
		t.Fatalf("Error unmarshaling a vector clock: %s", err.Error())
	}
	if v.Compare(v2) != Same {
		t.Fatalf("Vector clocks are not the same. V1: %v; V2: %v", v, v2)
	}
}

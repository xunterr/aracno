package encoding

import (
	"bytes"
	"reflect"
	"testing"
)

func TestEncodeDecodeMap(t *testing.T) {
	m := map[string][]byte{
		"1": {1},
		"2": {2},
		"3": {3},
	}
	buf := &bytes.Buffer{}
	_, err := MarshalMap(buf, m)
	if err != nil {
		t.Fatalf("Error while marshaling map: %s", err.Error())
	}
	m2, _, err := UnmarshalMap(buf)
	if err != nil {
		t.Fatalf("Error while unmarshaling map: %s", err.Error())
	}

	if !reflect.DeepEqual(m, m2) {
		t.Fatalf("Unmarshaled map is invalid. Have: %v, want: %v", m, m2)
	}
}

package clock

import (
	"encoding/binary"
	"io"
	"maps"
	"math"
)

const (
	HappensBefore = iota
	HappensAfter
	Concurrent
	Same
)

// not thread-safe
type Vector map[string]uint32

func (v Vector) Set(nodeId []byte, counter uint32) {
	v[string(nodeId)] = counter
}

func (v Vector) Increment(nodeId []byte) {
	counter := v[string(nodeId)]
	v.Set(nodeId, counter+1)
}

// Compares two clocks
//
// if v2 > v => HappensAfter
//
// if v2 < v => HappensBefore
//
// if v2 || v => Concurrent
//
// if v2 == v => Same
func (v Vector) Compare(v2 Vector) int {
	var higher, lower bool
	seen := make(map[string]struct{})
	for k := range v {
		seen[k] = struct{}{}
	}
	for k := range v2 {
		seen[k] = struct{}{}
	}

	for k := range seen {
		a := v[k]
		b := v2[k]
		if a < b {
			higher = true
		}
		if a > b {
			lower = true
		}
	}

	switch {
	case higher && lower:
		return Concurrent
	case higher:
		return HappensAfter
	case lower:
		return HappensBefore
	default:
		return Same
	}
}

func (v Vector) Merge(v2 Vector) {
	for k, val := range v2 {
		if v[k] < val {
			v[k] = val
		}
	}
}

func (v Vector) Clone() Vector {
	return maps.Clone(v)
}

func (v Vector) IsEmpty() bool {
	return len(v) == 0
}

func (v *Vector) MarshalBinary() ([]byte, error) {
	size := 0
	i := 0
	for k := range *v {
		kLen := min(len(k), math.MaxUint16)
		size += 2 + kLen + 4
	}
	buf := make([]byte, size)
	for k, val := range *v {
		kLen := min(len(k), math.MaxUint16)
		binary.BigEndian.PutUint16(buf[i:], uint16(kLen))
		k = k[:kLen]
		i += 2
		copy(buf[i:], k)
		i += kLen
		binary.BigEndian.PutUint32(buf[i:], val)
		i += 4
	}
	return buf, nil
}

func (v *Vector) UnmarshalBinary(p []byte) error {
	*v = make(Vector)
	i := 0
	for i < len(p) {
		if i+2 > len(p) {
			return io.ErrUnexpectedEOF
		}
		kLen := binary.BigEndian.Uint16(p[i:])
		i += 2
		if i+int(kLen)+4 > len(p) {
			return io.ErrUnexpectedEOF
		}
		kBytes := p[i : i+int(kLen)]
		i += int(kLen)
		val := binary.BigEndian.Uint32(p[i:])
		(*v)[string(kBytes)] = val
		i += 4
	}
	return nil
}

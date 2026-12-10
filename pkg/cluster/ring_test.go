package cluster

import (
	"bytes"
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

type testNode struct {
	id byte
}

func (tn *testNode) ID() []byte {
	return []byte{tn.id}
}
func (tn *testNode) Addr() string {
	return ""
}
func (tn *testNode) Meta() []byte {
	return []byte{}
}

func (tn *testNode) Equal(n Node) bool {
	return bytes.Compare(n.ID(), tn.ID()) == 0
}

func TestPartitionedResolver_Resolve(t *testing.T) {
	tests := []struct {
		Name      string
		Positions []RingPos
		Token     Token
		N         int
		PartLen   uint64
		Nodes     []Node
	}{
		{
			Name: "basic",
			Positions: []RingPos{
				{pos: 15, node: &testNode{0}},
				{pos: 25, node: &testNode{1}},
				{pos: 35, node: &testNode{2}},
				{pos: 45, node: &testNode{1}},
			},
			Token:   30,
			PartLen: 10,
			N:       1,
			Nodes:   []Node{&testNode{2}},
		},
		{
			Name:      "empty",
			Positions: []RingPos{},
			Token:     30,
			PartLen:   10,
			N:         1,
			Nodes:     []Node{},
		},
		{
			Name: "single",
			Positions: []RingPos{
				{pos: 10, node: &testNode{0}},
			},
			Token:   12345,
			PartLen: 10,
			N:       1,
			Nodes:   []Node{&testNode{0}},
		},
		{
			Name: "empty is a successor",
			Positions: []RingPos{
				{pos: 10, node: &testNode{0}},
				{pos: 15, node: &testNode{1}},
			},
			Token:   12345,
			PartLen: 10,
			N:       2,
			Nodes:   []Node{&testNode{0}, &testNode{1}},
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			r := &Ring{records: test.Positions}
			resolver := &PartitionedRingResolver{
				ring:    r,
				partLen: test.PartLen,
			}
			res := resolver.Resolve(test.Token, test.N)
			if len(res) != len(test.Nodes) {
				t.Fatalf("wrong length")
			}
			for i, n := range res {
				testN := test.Nodes[i]
				if !n.Equal(testN) {
					t.Fatalf("wrong node. have: %v, want: %v", n, testN)
				}
			}
		})
	}
}

func TestPartitionedResolver_Ranges(t *testing.T) {
	tests := []struct {
		Name      string
		Positions []RingPos
		PartLen   uint64
		Node      Node
		Ranges    []Range
	}{
		{
			Name: "basic",
			Positions: []RingPos{
				{pos: 15, node: &testNode{0}},
				{pos: 25, node: &testNode{1}},
				{pos: 35, node: &testNode{2}},
				{pos: 45, node: &testNode{1}},
			},
			PartLen: 10,
			Node:    &testNode{1},
			Ranges: []Range{
				{Start: 11, End: 21},
				{Start: 31, End: 41},
			},
		},
		{
			Name: "wrap_full",
			Positions: []RingPos{
				{pos: 15, node: &testNode{0}},
				{pos: 18, node: &testNode{1}},
			},
			PartLen: 10,
			Node:    &testNode{0},
			Ranges: []Range{
				{Start: 11, End: 11},
			},
		},
		{
			Name: "wrap_empty",
			Positions: []RingPos{
				{pos: 15, node: &testNode{0}},
				{pos: 18, node: &testNode{1}},
			},
			PartLen: 10,
			Node:    &testNode{1},
			Ranges:  []Range{},
		},
		{
			Name: "wrap_multi",
			Positions: []RingPos{
				{pos: 15, node: &testNode{0}},
				{pos: 18, node: &testNode{0}},
			},
			PartLen: 10,
			Node:    &testNode{0},
			Ranges: []Range{
				{Start: 11, End: 11},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			r := &Ring{records: test.Positions}
			resolver := &PartitionedRingResolver{
				ring:    r,
				partLen: test.PartLen,
			}
			res := resolver.Ranges(test.Node)
			if len(res) != len(test.Ranges) {
				t.Fatalf("wrong length")
			}
			for i, ran := range res {
				testRan := test.Ranges[i]
				if !ran.Equal(testRan) {
					t.Fatalf("wrong range. have: %v, want: %v", ran, testRan)
				}
			}
		})
	}
}

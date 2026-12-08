package ae

import (
	"reflect"
	"testing"

	"github.com/xunterr/aracno/pkg/cluster"
)

func leaf(start, end cluster.Token, h byte) *localTree {
	return &localTree{
		span: cluster.Range{Start: start, End: end},
		hash: []byte{h, h, h, h},
	}
}

func TestBottomTopTree(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		if _, err := bottomTopTree(nil); err == nil {
			t.Fatal("expected err")
		}
	})

	t.Run("single leaf returns itself", func(t *testing.T) {
		l := leaf(0, 10, 1)
		if tree, _ := bottomTopTree([]*localTree{l}); tree != l {
			t.Fatal("expected same leaf")
		}
	})

	t.Run("non power of two returns nil", func(t *testing.T) {
		ls := []*localTree{leaf(0, 1, 1), leaf(1, 2, 2), leaf(2, 3, 3), leaf(3, 4, 4), leaf(4, 5, 5), leaf(5, 6, 6)}
		if _, err := bottomTopTree(ls); err != ErrInvalidLeaves {
			t.Fatal("expected ErrInvalidLeaves for 6 leaves")
		}
	})

	t.Run("hash is XOR of children and span covers all", func(t *testing.T) {
		root, err := bottomTopTree([]*localTree{leaf(0, 10, 0x01), leaf(10, 20, 0x02), leaf(20, 30, 0x04), leaf(30, 40, 0x08)})
		if err != nil {
			t.Fatal(err.Error())
		}
		if root.span.Start != 0 || root.span.End != 40 {
			t.Fatalf("bad span: %+v", root.span)
		}
		for _, b := range root.hash {
			if b != 0x0f {
				t.Fatalf("expected 0x0f, got %x", root.hash)
			}
		}
	})
}

func TestCompareTrees(t *testing.T) {
	build := func(a, b, c, d byte) *localTree {
		tree, err := bottomTopTree([]*localTree{leaf(0, 10, a), leaf(10, 20, b), leaf(20, 30, c), leaf(30, 40, d)})
		if err != nil {
			t.Fatalf(err.Error())
		}
		return tree
	}

	t.Run("nil inputs", func(t *testing.T) {
		tree := build(1, 2, 3, 4)
		if diff, _ := compareTrees(nil, tree); len(diff) == 0 || !diff[0].Equal(tree.Range()) {
			t.Fatal("expected diff")
		}
	})

	t.Run("identical trees", func(t *testing.T) {
		if got, _ := compareTrees(build(1, 2, 3, 4), build(1, 2, 3, 4)); len(got) != 0 {
			t.Fatalf("expected no diffs, got %v", got)
		}
	})

	t.Run("one differing leaf on the left", func(t *testing.T) {
		got, _ := compareTrees(build(1, 2, 3, 4), build(9, 2, 3, 4))
		want := []cluster.Range{{Start: 0, End: 10}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})

	t.Run("differing leaves on both sides", func(t *testing.T) {
		got, _ := compareTrees(build(1, 2, 3, 4), build(1, 9, 3, 9))
		want := []cluster.Range{{Start: 10, End: 20}, {Start: 30, End: 40}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})

	t.Run("different depth", func(t *testing.T) {
		small, _ := bottomTopTree([]*localTree{leaf(0, 10, 1), leaf(10, 20, 2)})
		if _, err := compareTrees(small, build(1, 2, 3, 4)); err != ErrDifferent {
			t.Fatal("expected ErrDifferent on depth mismatch")
		}
	})
}

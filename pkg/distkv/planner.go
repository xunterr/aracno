package distkv

import (
	"errors"

	"github.com/xunterr/aracno/pkg/cluster"
)

var ErrTooFewNodes = errors.New("plan: can not satisfy the quorum property - too few nodes")

type Plan struct {
	Coordinator cluster.Node
	Replicas    []cluster.Node
	Token       cluster.Token
	W, R        int
}

type key func() cluster.Token

func DefaultKey(k []byte) key {
	return func() cluster.Token {
		return cluster.MakeToken(k)
	}
}

func RawKey(k uint64) key {
	return func() cluster.Token {
		return cluster.Token(k)
	}
}

type Planner interface {
	PlanFor(partKey key) (Plan, error)
}

type planner struct {
	n, w, r int
	ring    *cluster.Ring
}

func NewPlanner(ring *cluster.Ring, n int, w int, r int) Planner {
	n = max(n, max(w, r))
	return planner{n, w, r, ring}
}

func (p planner) PlanFor(partKey key) (Plan, error) {
	token := partKey()
	nodes, err := p.ring.Resolve(token, p.n)
	if err != nil {
		return Plan{}, err
	}

	w := p.w
	r := p.r

	if len(nodes) < p.n {
		err = ErrTooFewNodes
		n := min(len(nodes), p.n)
		w = min(n, w)
		r = min(n, r)
	}
	return Plan{
		Coordinator: nodes[0],
		Replicas:    nodes[1:],
		Token:       token,
		W:           w,
		R:           r,
	}, err
}

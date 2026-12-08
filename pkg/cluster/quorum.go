package cluster

import (
	"sync"
)

type NodeErr struct {
	Node Node
	Err  error
}

type Quorum struct {
	need int
	errs []NodeErr
	acks int
}

func NewQuorum(need int) *Quorum {
	return &Quorum{
		need: need,
		errs: make([]NodeErr, 0, need),
	}
}

func (q *Quorum) Run(nodes []Node, exec func(n Node) error) {
	var errMu sync.Mutex
	n := min(q.Remaining(), len(nodes))
	ack, _ := runFor(len(nodes), n, func(i int) bool {
		node := nodes[i]
		err := exec(node)
		if err != nil {
			errMu.Lock()
			q.errs = append(q.errs, NodeErr{
				Node: node,
				Err:  err,
			})
			errMu.Unlock()
			return false
		}
		return true
	})
	q.acks += ack
}

func (q *Quorum) Ack(err *NodeErr) {
	if err != nil {
		q.errs = append(q.errs, *err)
	} else {
		q.acks++
	}
}

func (q *Quorum) Remaining() int {
	return max(q.need-q.acks, 0)
}

func (q *Quorum) Errs() []NodeErr {
	return q.errs
}

func (q *Quorum) Acked() int {
	return q.acks
}

// Executes the provided function in parallel until enough acks are achieved.
// If the specified ack number can't be achieved, function returns early (potentially discarding in-flight acks).
// It returns the number of acks, as well as the number of iterations.
func runFor(maxNum int, untilAck int, exec func(i int) bool) (ack int, i int) {
	sem := make(chan struct{}, untilAck)
	done := make(chan struct{}, untilAck)
	for ack < untilAck {
		select {
		case sem <- struct{}{}:
			if i >= maxNum || maxNum-i <= untilAck-len(sem) {
				return
			}
			go func(n int) {
				if !exec(n) {
					<-sem
				} else {
					done <- struct{}{}
				}
			}(i)
			i++
		case <-done:
			ack++
		}
	}
	return
}

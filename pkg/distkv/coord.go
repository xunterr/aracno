package distkv

import (
	"errors"
	"fmt"
	"sync"

	"github.com/xunterr/aracno/pkg/clock"
	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/backend"
	"github.com/xunterr/aracno/pkg/distkv/types"
	"go.uber.org/zap"
)

var ErrWrongCoord = errors.New("coord: wrong coordinator for the partition")

type QuorumError struct {
	Total, Need, Have int
}

func (qe *QuorumError) Error() string {
	return fmt.Sprintf("coord: quorum is not satisfied. got %d/%d, need %d", qe.Have, qe.Total, qe.Need)
}

type QueryResult = backend.QueryResult
type Selector = backend.Selector

func Range(start, end []byte) Selector { return backend.RangeSelector{Start: start, End: end} }
func RangeLim(start, end []byte, lim int) Selector {
	return backend.RangeSelector{Start: start, End: end, Limit: uint(lim)}
}
func Keys(k ...[]byte) Selector { return backend.MultiKeySelector{Keys: k} }

type OpType int

const (
	OpPut OpType = iota
	OpDelete
)

type Op struct {
	opType OpType
	key    []byte
	value  types.Value
}

func Put(key []byte, val types.Value) Op {
	return Op{opType: OpPut, key: key, value: val}
}

func Delete(key []byte) Op {
	return Op{opType: OpDelete, key: key}
}

type OpResult[T any] struct {
	Value T
	Errs  []cluster.NodeErr
}

func (or OpResult[T]) Err() error {
	if len(or.Errs) == 0 {
		return nil
	}
	errs := make([]error, len(or.Errs))
	for _, err := range or.Errs {
		errs = append(errs, errors.New(fmt.Sprintf("node %s: %s", err.Node.Addr(), err.Err)))
	}
	return errors.Join(errs...)
}

type Coordinator struct {
	local  backend.LocalBackend
	remote func(n cluster.Node) backend.Backend

	cluster cluster.Cluster

	logger *zap.Logger
}

func (c *Coordinator) Write(
	updates map[string][]Op,
	plan Plan,
) (OpResult[struct{}], error) {
	local := c.cluster.Local()
	if !local.Equals(plan.Coordinator) {
		return OpResult[struct{}]{}, ErrWrongCoord
	}

	partKey := plan.Token.Bytes()

	mut, err := c.resolve(partKey, updates)
	if err != nil {
		return OpResult[struct{}]{}, err
	}

	quorum := cluster.NewQuorum(plan.W)
	quorum.Ack(nil)
	quorum.Run(plan.Replicas, func(n cluster.Node) error {
		remote := c.remote(n)
		return remote.Apply(partKey, mut)
	})

	res := OpResult[struct{}]{Errs: quorum.Errs()}
	return res, quorumErr(quorum, plan)
}

func quorumErr(quorum *cluster.Quorum, plan Plan) error {
	if quorum.Remaining() != 0 {
		return &QuorumError{len(plan.Replicas) + 1, plan.W, quorum.Acked()}
	}
	return nil
}

func (c *Coordinator) resolve(token []byte, updates map[string][]Op) (map[string]backend.Rows, error) {
	mut := make(map[string]backend.Rows)
	for table, tUpdates := range updates {
		rows := make(backend.Rows, len(tUpdates))
		for i, update := range tUpdates {
			var rec backend.Record
			rec, err := c.update(token, table, update)
			if err != nil {
				return mut, err
			}
			rows[i] = backend.Row{Key: update.key, Record: rec}
		}
		mut[table] = rows
	}
	return mut, nil
}

func (c *Coordinator) update(token []byte, table string, op Op) (backend.Record, error) {
	var v backend.Record
	local := c.cluster.Local()
	err := c.local.Update(token, table, []byte(op.key), func(old *backend.Record) (backend.Record, error) {
		ver := make(clock.Vector)
		if old != nil {
			ver = old.Version
		}
		ver.Increment(local.ID())
		v.Version = ver

		switch op.opType {
		case OpPut:
			v.Value = op.value
		case OpDelete:
			v.IsTombstone = true
			v.Value = nil
		}
		return v, nil
	})
	return v, err
}

func (c *Coordinator) Read(query map[string]Selector, plan Plan) (OpResult[QueryResult], error) {
	var res OpResult[QueryResult]
	var rMu sync.Mutex

	quorum := cluster.NewQuorum(plan.R)
	quorum.Run(
		append(plan.Replicas, plan.Coordinator),
		func(n cluster.Node) error {
			qr, err := c.read(plan.Token.Bytes(), query, n)
			if err != nil {
				return err
			}
			rMu.Lock()
			defer rMu.Unlock()
			fmt.Printf("%s\t%v\n", n.Addr(), qr)
			res.Value, _ = res.Value.Merge(qr)
			return nil
		},
	)
	res.Errs = quorum.Errs()
	return res, quorumErr(quorum, plan)
}

func (c *Coordinator) ReadLocal(token []byte, q map[string]Selector) (QueryResult, error) {
	return c.local.Select(token, q)
}

func (c *Coordinator) read(token []byte, q map[string]backend.Selector, n cluster.Node) (backend.QueryResult, error) {
	if n.Equals(c.cluster.Local()) {
		return c.ReadLocal(token, q)
	}
	remote := c.remote(n)
	return remote.Select(token, q)
}

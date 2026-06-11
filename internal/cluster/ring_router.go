package cluster

import (
	"bytes"
	"sort"
	"sync"

	"github.com/spaolacci/murmur3"
)

// meta := n.Meta
// id := meta[:32]
// vnodeNum := meta[32]
//
//	e.ring.Add(&Node{
//		Addr:     n.Addr,
//		VnodeNum: vnodeNum,
//	})
type RingRecord struct {
	pos  uint64
	node Node
}

type RingRouter struct {
	records []RingRecord
	rMu     sync.Mutex
}

type PartitionStrategy interface {
	Partitions(Node) []RingRecord
}

type DefaultPartitionStrategy struct {
	vnodes byte
}

func UseDefaultPartitionStrategy(vnodes byte) *DefaultPartitionStrategy {
	return &DefaultPartitionStrategy{
		vnodes: vnodes,
	}
}

func (ps *DefaultPartitionStrategy) Partitions(n Node) []RingRecord {
	vnodes := make([]RingRecord, ps.vnodes)
	var i byte = 0
	for ; i < ps.vnodes; i++ {
		vnodes[i] = RingRecord{
			node: n,
			pos:  makeIdWithSalt(n.ID(), i),
		}
	}
	return vnodes
}

func makeId(key []byte) uint64 {
	return murmur3.Sum64(key)
}

func makeIdWithSalt(key []byte, salt byte) uint64 {
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	buf[len(key)] = salt
	return murmur3.Sum64(buf)
}

func NewRingRouter(cluster Cluster, strat PartitionStrategy) *RingRouter {
	router := &RingRouter{
		records: make([]RingRecord, 0),
	}
	router.Add(strat.Partitions(cluster.Local())...)
	println(cluster.Local())

	cluster.OnEvent(func(ce ClusterEvent) {
		switch ce.Type {
		case EventJoin:
			if !ce.Node.Equals(cluster.Local()) {
				router.Add(strat.Partitions(ce.Node)...)
			}
		case EventLeave:
			router.RemoveByNode(ce.Node)
		}
	})

	return router
}

func (r *RingRouter) Add(rec ...RingRecord) {
	r.rMu.Lock()
	defer r.rMu.Unlock()
	println(len(rec))

	r.records = append(r.records, rec...)
	sort.Slice(r.records, func(i, j int) bool {
		return r.records[i].pos < r.records[j].pos
	})
}

func (r *RingRouter) RemoveByNode(n Node) {
	r.Filter(func(el RingRecord) bool {
		return !bytes.Equal(el.node.ID(), n.ID())
	})
}

func (r *RingRouter) Remove(rec ...RingRecord) {
	m := make(map[uint64]struct{}, len(rec))
	for _, v := range rec {
		m[v.pos] = struct{}{}
	}

	r.Filter(func(el RingRecord) bool {
		_, ok := m[el.pos]
		return !ok
	})
}

func (r *RingRouter) Filter(f func(el RingRecord) bool) {
	r.rMu.Lock()
	defer r.rMu.Unlock()
	n := 0
	for _, rec := range r.records {
		if f(rec) {
			r.records[n] = rec
			n++
		}
	}
	r.records = r.records[:n]
}

func (r *RingRouter) Resolve(key []byte) (Node, error) {
	r.rMu.Lock()
	defer r.rMu.Unlock()
	if len(r.records) == 0 {
		return nil, nil
	}

	id := makeId(key)
	succIdx := sort.Search(len(r.records), func(i int) bool {
		return r.records[i].pos >= id
	}) % len(r.records)
	return r.records[succIdx].node, nil
}

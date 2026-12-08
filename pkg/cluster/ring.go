package cluster

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"sort"
	"sync"

	"github.com/spaolacci/murmur3"
)

type Token uint64

func TokenFromBytes(p []byte) (Token, error) {
	if len(p) < 8 {
		return Token(0), io.ErrShortBuffer
	}
	return Token(binary.BigEndian.Uint64(p)), nil
}

func (t Token) Bytes() []byte {
	bytes := make([]byte, 8)
	binary.BigEndian.PutUint64(bytes, uint64(t))
	return bytes
}

// Range represents [start, end) range of tokens
type Range struct {
	Start Token
	End   Token
}

func (r Range) Equal(r2 Range) bool {
	return r.Start == r2.Start && r.End == r2.End
}

func (r Range) Split(n int) []Range {
	if n <= 1 {
		return []Range{r}
	}
	ranges := make([]Range, 0, n)

	start := uint64(r.Start)
	end := uint64(r.End)
	delta := uint64(end - start)
	if delta == 0 {
		delta = math.MaxUint64
	}
	step := delta / uint64(n)

	curr := start
	for i := 0; i < n; i++ {
		next := curr + step
		if i == n-1 {
			next = end
		}
		ranges = append(ranges, Range{
			Start: Token(curr),
			End:   Token(next),
		})
		curr = next
	}
	return ranges
}

type RingRecord struct {
	pos  Token
	node Node
}

type Ring struct {
	records []RingRecord
	rMu     sync.RWMutex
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
			pos:  makeTokenWithSalt(n.ID(), i),
		}
	}
	return vnodes
}

func makeTokenWithSalt(key []byte, salt byte) Token {
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	buf[len(key)] = salt
	return Token(murmur3.Sum64(buf))
}

func NewRingRouter(cluster Cluster, strat PartitionStrategy) *Ring {
	router := &Ring{
		records: make([]RingRecord, 0),
	}
	router.add(strat.Partitions(cluster.Local())...)

	cluster.OnEvent(func(ce ClusterEvent) {
		switch ce.Type {
		case EventJoin:
			if !ce.Node.Equals(cluster.Local()) {
				router.add(strat.Partitions(ce.Node)...)
			}
		case EventLeave:
			router.RemoveByNode(ce.Node)
		}
	})

	return router
}

func (r *Ring) add(rec ...RingRecord) {
	r.rMu.Lock()
	defer r.rMu.Unlock()

	r.records = append(r.records, rec...)
	sort.Slice(r.records, func(i, j int) bool {
		return r.records[i].pos < r.records[j].pos
	})
}

func (r *Ring) RemoveByNode(n Node) {
	r.remove(func(el RingRecord) bool {
		return !bytes.Equal(el.node.ID(), n.ID())
	})
}

func (r *Ring) Remove(rec ...RingRecord) {
	m := make(map[Token]struct{}, len(rec))
	for _, v := range rec {
		m[v.pos] = struct{}{}
	}

	r.remove(func(el RingRecord) bool {
		_, ok := m[el.pos]
		return !ok
	})
}

func (r *Ring) remove(f func(el RingRecord) bool) {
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

// Resolves a token into at least N distinct nodes
func (r *Ring) Resolve(token Token, n int) ([]Node, error) {
	r.rMu.RLock()
	defer r.rMu.RUnlock()
	if len(r.records) == 0 {
		return nil, nil
	}

	succIdx := sort.Search(len(r.records), func(i int) bool {
		return r.records[i].pos >= token
	})

	succ := make([]Node, 0, n)
	seen := make(map[string]struct{})
	for i := 0; i < len(r.records) && len(succ) < n; i++ {
		idx := (succIdx + i) % len(r.records)
		node := r.records[idx].node
		if _, ok := seen[string(node.ID())]; ok {
			continue
		}
		succ = append(succ, node)
		seen[string(node.ID())] = struct{}{}
	}

	return succ, nil
}

// Returns token ranges owned by a node
func (r *Ring) Ranges(n Node) []Range {
	r.rMu.RLock()
	defer r.rMu.RUnlock()
	if len(r.records) == 0 {
		return nil
	}

	pred := r.records[len(r.records)-1].pos
	ranges := make([]Range, 0, len(r.records))
	for _, rec := range r.records {
		if rec.node.Equals(n) {
			ranges = append(ranges, Range{
				Start: pred + 1,
				End:   rec.pos + 1,
			})
		}
		pred = rec.pos
	}
	return ranges
}

func MakeToken(key []byte) Token {
	return Token(murmur3.Sum64(key))
}

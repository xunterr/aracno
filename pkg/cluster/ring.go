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

func MakeToken(key []byte) Token {
	return Token(murmur3.Sum64(key))
}

func makeTokenWithSalt(key []byte, salt byte) Token {
	buf := make([]byte, len(key)+1)
	copy(buf, key)
	buf[len(key)] = salt
	return Token(murmur3.Sum64(buf))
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

// Determines nodes positions on a ring
type Positioner interface {
	Positions(Node) []RingPos
}

type DefaultPositioner struct {
	vnodes byte
}

func UseDefaultPositioner(vnodes byte) *DefaultPositioner {
	return &DefaultPositioner{
		vnodes: vnodes,
	}
}

func (ps *DefaultPositioner) Positions(n Node) []RingPos {
	vnodes := make([]RingPos, ps.vnodes)
	var i byte = 0
	for ; i < ps.vnodes; i++ {
		vnodes[i] = RingPos{
			node: n,
			pos:  makeTokenWithSalt(n.ID(), i),
		}
	}
	return vnodes
}

type RingPos struct {
	pos  Token
	node Node
}

// Ring represents an in-memory view of cluster ring derived from the membership
type Ring struct {
	sync.RWMutex
	records []RingPos
}

func NewRing(cluster Cluster, positioner Positioner) *Ring {
	ring := &Ring{
		records: make([]RingPos, 0),
	}
	ring.add(positioner.Positions(cluster.Local())...)

	cluster.OnEvent(func(ce ClusterEvent) {
		switch ce.Type {
		case EventJoin:
			if !ce.Node.Equal(cluster.Local()) {
				ring.add(positioner.Positions(ce.Node)...)
			}
		case EventLeave:
			ring.remove(func(el RingPos) bool {
				return !bytes.Equal(el.node.ID(), ce.Node.ID())
			})
		}
	})

	return ring
}

func (r *Ring) add(rec ...RingPos) {
	r.Lock()
	defer r.Unlock()

	r.records = append(r.records, rec...)
	sort.Slice(r.records, func(i, j int) bool {
		return r.records[i].pos < r.records[j].pos
	})
}

func (r *Ring) remove(f func(el RingPos) bool) {
	r.Lock()
	defer r.Unlock()
	n := 0
	for _, rec := range r.records {
		if f(rec) {
			r.records[n] = rec
			n++
		}
	}
	r.records = r.records[:n]
}

func (r *Ring) read(f func(p []RingPos)) {
	r.RLock()
	defer r.RUnlock()
	f(r.records)
}

// Determines how Tokens are distributed among nodes
type RingResolver interface {
	// Resolves a token into at least N distinct nodes
	Resolve(token Token, n int) []Node
	// Returns token ranges owned by a node
	Ranges(n Node) []Range
}

type SimpleRingResolver struct {
	ring *Ring
}

func NewSimpleRingResolver(r *Ring) *SimpleRingResolver {
	return &SimpleRingResolver{r}
}

func (srr *SimpleRingResolver) Resolve(token Token, n int) []Node {
	succ := make([]Node, 0)
	srr.ring.read(func(p []RingPos) {
		succ = findN(p, token, n)
	})

	return succ
}

func (srr *SimpleRingResolver) Ranges(n Node) []Range {
	ranges := make([]Range, 0, len(srr.ring.records))
	srr.ring.read(func(p []RingPos) {
		if len(p) == 0 {
			return
		}

		pred := p[len(srr.ring.records)-1].pos
		for _, rec := range p {
			if rec.node.Equal(n) {
				ranges = append(ranges, Range{
					Start: pred + 1,
					End:   rec.pos + 1,
				})
			}
			pred = rec.pos
		}
	})
	return ranges
}

type PartitionedRingResolver struct {
	ring    *Ring
	partLen uint64
}

func NewPartitionedRingResolver(ring *Ring, partNum uint64) *PartitionedRingResolver {
	return &PartitionedRingResolver{
		ring:    ring,
		partLen: math.MaxUint64 / partNum,
	}
}

func (prr *PartitionedRingResolver) Resolve(token Token, n int) []Node {
	partIdx := (uint64(token) - 1) / prr.partLen
	bound := (partIdx + 1) * prr.partLen
	succ := make([]Node, 0)
	prr.ring.read(func(p []RingPos) {
		succ = findN(p, Token(bound), n)
	})
	return succ
}

func (prr *PartitionedRingResolver) Ranges(n Node) []Range {
	ranges := make([]Range, 0)
	prr.ring.read(func(p []RingPos) {
		if len(p) == 0 {
			return
		}
		prev := p[len(p)-1]
		for _, pos := range p {
			if !pos.node.Equal(n) {
				prev = pos
				continue
			}
			prevPart := uint64(prev.pos) / prr.partLen
			thisPart := uint64(pos.pos) / prr.partLen
			left := prevPart * prr.partLen
			right := thisPart * prr.partLen
			if left == right && prev.pos < pos.pos {
				prev = pos
				continue
			}
			ranges = append(ranges, Range{
				Start: Token(left + 1),
				End:   Token(right + 1),
			})
			prev = pos
		}
	})
	return ranges
}

// Finds N unique successor nodes after pos
func findN(p []RingPos, pos Token, n int) []Node {
	succ := make([]Node, 0, n)
	seen := make(map[string]struct{})
	succIdx := sort.Search(len(p), func(i int) bool {
		return p[i].pos >= pos
	})
	for i := 0; i < len(p) && len(succ) < n; i++ {
		idx := (succIdx + i) % len(p)
		node := p[idx].node
		if _, ok := seen[string(node.ID())]; ok {
			continue
		}
		succ = append(succ, node)
		seen[string(node.ID())] = struct{}{}
	}
	return succ
}

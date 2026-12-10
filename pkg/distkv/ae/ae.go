package ae

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"hash"
	"math"
	"sync"
	"time"

	"github.com/spaolacci/murmur3"
	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/backend"
	"github.com/xunterr/aracno/pkg/distkv/xfer"
	"go.uber.org/zap"
)

var (
	ErrDifferent     error = errors.New("ae: trees are configured differently")
	ErrNoLeaves            = errors.New("ae: no leaves")
	ErrInvalidLeaves       = errors.New("ae: leaf count must be a power of two")
)

type MerkleTree interface {
	Depth() int
	Hash() []byte
	Range() cluster.Range
	Left() MerkleTree
	Right() MerkleTree
	Err() error
	Close()
}

type localTree struct {
	depth int
	span  cluster.Range
	hash  []byte

	left  *localTree
	right *localTree
}

func (lt *localTree) Depth() int           { return lt.depth }
func (lt *localTree) Hash() []byte         { return lt.hash }
func (lt *localTree) Range() cluster.Range { return lt.span }
func (lt *localTree) Left() MerkleTree     { return lt.left }
func (lt *localTree) Right() MerkleTree    { return lt.right }
func (lt *localTree) Err() error           { return nil }
func (lt *localTree) Close()               {}

func CompareTrees(t1 MerkleTree, t2 MerkleTree) ([]cluster.Range, error) {
	ran, err := compareTrees(t1, t2)
	if err != nil {
		return nil, err
	}
	if err := t1.Err(); err != nil {
		return nil, err
	}
	if err := t2.Err(); err != nil {
		return nil, err
	}
	return ran, nil
}

func compareTrees(t1 MerkleTree, t2 MerkleTree) ([]cluster.Range, error) {
	switch {
	case t1 == nil && t2 == nil:
		return []cluster.Range{}, nil
	case t1 == nil:
		return []cluster.Range{t2.Range()}, nil
	case t2 == nil:
		return []cluster.Range{t1.Range()}, nil
	}

	if !t1.Range().Equal(t2.Range()) {
		return nil, ErrDifferent
	}
	if t1.Depth() != t2.Depth() {
		return nil, ErrDifferent
	}
	if !bytes.Equal(t1.Hash(), t2.Hash()) {
		if t1.Depth() == 0 {
			return []cluster.Range{t1.Range()}, nil
		}
		l, err := compareTrees(t1.Left(), t2.Left())
		if err != nil {
			return nil, err
		}
		r, err := compareTrees(t1.Right(), t2.Right())
		if err != nil {
			return nil, err
		}
		return append(
			l, r...,
		), nil
	}
	return []cluster.Range{}, nil
}

func bottomTopTree(leaves []*localTree) (*localTree, error) {
	if len(leaves) == 0 {
		return nil, ErrNoLeaves
	}
	if len(leaves) == 1 {
		return leaves[0], nil
	}
	if len(leaves)%2 != 0 {
		return nil, ErrInvalidLeaves
	}

	tree := make([]*localTree, 0, len(leaves)/2)
	for i := 0; i < len(leaves); i += 2 {
		left := leaves[i]
		right := leaves[i+1]
		hash := make([]byte, len(left.hash))
		subtle.XORBytes(hash, left.hash, right.hash)
		tree = append(tree, &localTree{
			depth: left.depth + 1,
			span: cluster.Range{
				Start: left.span.Start,
				End:   right.span.End,
			},
			hash:  hash,
			left:  left,
			right: right,
		})
	}
	return bottomTopTree(tree)
}

type TreeConf struct {
	Depth int
	Table string
	Range cluster.Range
}

type Schema struct {
	Tables []string
}

type AntiEntropyOpts struct {
	Logger *zap.Logger

	Cluster  cluster.Cluster
	Resolver cluster.RingResolver
	N        int

	Schema Schema

	Backend backend.LocalBackend

	ResolveTree func(node cluster.Node, tc TreeConf) (MerkleTree, error)
	ResolveXfer func(node cluster.Node) xfer.Client
}

func NewAntiEntropy(opts AntiEntropyOpts) *AntiEntropy {
	return &AntiEntropy{
		logger:      opts.Logger,
		cluster:     opts.Cluster,
		resolver:    opts.Resolver,
		n:           opts.N,
		schema:      opts.Schema,
		backend:     opts.Backend,
		resolveTree: opts.ResolveTree,
		resolveXfer: opts.ResolveXfer,
	}
}

type AntiEntropy struct {
	logger *zap.Logger

	cluster  cluster.Cluster
	resolver cluster.RingResolver
	n        int

	schema Schema

	backend backend.LocalBackend

	resolveTree func(node cluster.Node, tc TreeConf) (MerkleTree, error)
	resolveXfer func(node cluster.Node) xfer.Client
}

func (ae *AntiEntropy) Run(ctx context.Context, d time.Duration) {
	go func() {
		t := time.NewTicker(d)
		for {
			select {
			case <-t.C:
				ae.antiEntropy()
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (ae *AntiEntropy) antiEntropy() {
	ranges := ae.resolver.Ranges(ae.cluster.Local())
	for _, r := range ranges {
		if err := ae.repairRange(r); err != nil {
			ae.logger.Error(
				"failed to repair range",
				zap.Any("range", r),
				zap.Error(err),
			)
			continue
		}
	}
}

func (ae *AntiEntropy) repairRange(r cluster.Range) error {
	group := ae.resolver.Resolve(r.Start, ae.n)
	var errs []error
	for _, table := range ae.schema.Tables {
		if err := ae.repairTable(r, table, group); err != nil {
			errs = append(errs, err)
			continue
		}
	}

	return errors.Join(errs...)
}

func (ae *AntiEntropy) repairTable(r cluster.Range, table string, group []cluster.Node) error {
	treeConf := TreeConf{Depth: 3, Table: table, Range: r}
	tree, err := ae.BuildTree(treeConf)
	if err != nil {
		return err
	}
	var errs []error
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range group {
		if n.Equal(ae.cluster.Local()) {
			continue
		}
		wg.Add(1)
		go func(n cluster.Node) {
			defer wg.Done()
			err := ae.compareTreeRemote(n, treeConf, tree)
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(n)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (ae *AntiEntropy) compareTreeRemote(n cluster.Node, treeConf TreeConf, local MerkleTree) error {
	remote, err := ae.resolveTree(n, treeConf)
	if err != nil {
		return err
	}
	defer remote.Close()
	diffs, err := CompareTrees(local, remote)
	if err != nil {
		return err
	}
	var errs []error
	for _, diff := range diffs {
		err = ae.exchangeRange(n, treeConf.Table, diff)
		if err != nil {
			errs = append(errs, err)
			continue
		}
	}
	return errors.Join(errs...)
}

func (ae *AntiEntropy) exchangeRange(n cluster.Node, table string, ran cluster.Range) error {
	client := ae.resolveXfer(n)
	if err := client.Push(table, ran.Start.Bytes(), ran.End.Bytes()); err != nil {
		return err
	}
	if err := client.Pull(table, ran.Start.Bytes(), ran.End.Bytes()); err != nil {
		return err
	}
	return nil
}

func (ae *AntiEntropy) BuildTree(treeConf TreeConf) (MerkleTree, error) {
	leavesLen := int(math.Pow(2, float64(treeConf.Depth)))
	subranges := treeConf.Range.Split(leavesLen)
	leaves := make([]*localTree, 0, leavesLen)
	hasher := murmur3.New128()
	for _, sr := range subranges {
		hash, err := ae.hashRange(hasher, treeConf.Table, sr)
		if err != nil {
			return nil, err
		}
		leaves = append(leaves, &localTree{
			hash: hash,
			span: sr,
		})
	}
	return bottomTopTree(leaves)
}

func (ae *AntiEntropy) hashRange(hasher hash.Hash, table string, ran cluster.Range) ([]byte, error) {
	sum := make([]byte, hasher.Size())
	hash := make([]byte, hasher.Size())
	hashFunc := func(_, key []byte, rec backend.Record) bool {
		hasher.Write(key)
		rec.Hash(hasher)
		sum = hasher.Sum(sum[:0])
		subtle.XORBytes(hash, hash, sum)
		hasher.Reset()
		return true
	}

	ranges := [][2][]byte{{ran.Start.Bytes(), ran.End.Bytes()}}
	if ran.Start >= ran.End {
		bound := append(cluster.Token(math.MaxUint32).Bytes(), 0x00)
		ranges = [][2][]byte{
			{ran.Start.Bytes(), bound},
			{cluster.Token(0).Bytes(), ran.End.Bytes()}}
	}
	for _, r := range ranges {
		err := ae.backend.ForPartRange(
			table,
			r[0], r[1],
			hashFunc,
		)
		if err != nil {
			return nil, err
		}
	}
	return hash, nil
}

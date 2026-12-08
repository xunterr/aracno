package aerpc

import (
	"io"

	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/ae"
	p2p "github.com/xunterr/aracno/pkg/net"
	"github.com/xunterr/aracno/pkg/utils/encoding"
	distkvv1 "github.com/xunterr/aracno/proto/distkv/v1"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const (
	BuildTreeRoute = "dkv/v1/ae/buildTree"
)

type server struct {
	logger *zap.Logger
	local  *ae.AntiEntropy
}

func Handle(router p2p.Router, logger *zap.Logger, local *ae.AntiEntropy) {
	s := &server{logger, local}
	router.Handle(BuildTreeRoute, s.handleBuildTree)
}

func (s *server) handleBuildTree(ctx p2p.Context, stream *p2p.Stream) {
	defer stream.Close()
	treeConf, err := recvTreeConf(stream)
	tree, err := s.local.BuildTree(treeConf)
	if err != nil {
		return
	}
	if err = sendTree(stream, tree); err != nil {
		return
	}

	for err == nil {
		cursor, err := recvCursor(stream)
		if err != nil {
			break
		}
		treeNode := resolveCursor(cursor, tree)
		if err = sendTree(stream, treeNode); err != nil {
			break
		}
	}
	if err != io.EOF && err != io.ErrClosedPipe {
		s.logger.Error(
			"aerpc: failed to traverse a tree",
			zap.Error(err),
		)
		return
	}
}

func NewRemoteTree(rpc p2p.Dialer, n cluster.Node, tc ae.TreeConf) (*remoteTree, error) {
	// request a root node
	s, err := rpc.Dial(n.Addr(), BuildTreeRoute)
	if err != nil {
		return nil, err
	}
	if err = sendTreeConf(s, tc); err != nil {
		return nil, err
	}

	treePb, err := recvTreePb(s)
	if err != nil {
		return nil, err
	}

	return newRemoteTree(s, treePb, tc.Depth), nil
}

func resolveCursor(cursor *encoding.BitStream, tree ae.MerkleTree) ae.MerkleTree {
	resTree := tree
	for i := 0; i < cursor.Len() && resTree.Depth() != 0; i++ {
		if resTree == nil {
			return resTree
		}
		curr := cursor.ReadAt(i)
		var next ae.MerkleTree
		if curr {
			resTree = resTree.Left()
		} else {
			resTree = resTree.Right()
		}
		resTree = next
	}
	return resTree
}

var _ ae.MerkleTree = &remoteTree{}

type treeErr struct {
	err error
}

type remoteTree struct {
	s        *p2p.Stream
	err      *treeErr
	maxDepth int
	cursor   *encoding.BitStream
	tree     *distkvv1.TreeNode
}

func newRemoteTree(s *p2p.Stream, root *distkvv1.TreeNode, maxDepth int) *remoteTree {
	return &remoteTree{
		s:        s,
		cursor:   &encoding.BitStream{},
		maxDepth: maxDepth,
		tree:     root,
		err:      &treeErr{},
	}
}

func (rt *remoteTree) Close() {
	rt.s.Close()
}

func (rt *remoteTree) Depth() int {
	return rt.maxDepth - rt.cursor.Len()
}

func (rt *remoteTree) Hash() []byte {
	return rt.tree.GetHash()
}

func (rt *remoteTree) Range() cluster.Range {
	ran, err := pbToRange(rt.tree.GetRange())
	if err != nil {
		rt.fail(err)
	}
	return ran
}

func (rt *remoteTree) fetch(cursor *encoding.BitStream) (*distkvv1.TreeNode, error) {
	if err := sendCursor(rt.s, cursor); err != nil {
		return nil, err
	}
	return recvTreePb(rt.s)
}

func (rt *remoteTree) fail(err error) {
	if rt.err == nil {
		rt.err = &treeErr{}
	}
	if rt.err.err == nil {
		rt.err.err = err
	}
}

func (rt *remoteTree) child(cursor *encoding.BitStream, tree *distkvv1.TreeNode) *remoteTree {
	return &remoteTree{
		err:      rt.err,
		cursor:   cursor,
		tree:     tree,
		maxDepth: rt.maxDepth,
		s:        rt.s,
	}
}

func (rt *remoteTree) next(b byte) ae.MerkleTree {
	cursor := rt.cursor.Copy()
	cursor.Append(b == 0)
	tree, err := rt.fetch(cursor)
	if err != nil {
		rt.fail(err)
		return nil
	}
	return rt.child(cursor, tree)
}

func (rt *remoteTree) Left() ae.MerkleTree {
	return rt.next(0)
}

func (rt *remoteTree) Right() ae.MerkleTree {
	return rt.next(1)
}

func (rt *remoteTree) Err() error {
	return rt.err.err
}

func recv(s *p2p.Stream) ([]byte, error) {
	msg, err := s.Recv()
	if err != nil {
		return nil, err
	}
	p, err := io.ReadAll(msg.Body())
	if err != nil {
		return nil, err
	}
	return p, nil
}

func recvCursor(s *p2p.Stream) (*encoding.BitStream, error) {
	b, err := recv(s)
	if err != nil {
		return nil, err
	}
	cursor, err := bytesToCursor(b)
	if err != nil {
		return nil, err
	}
	return cursor, nil
}

func sendCursor(s *p2p.Stream, cursor *encoding.BitStream) error {
	buf := cursorToBytes(cursor)
	return s.Send(p2p.MsgFromBytes(buf))
}

func recvTreeConf(s *p2p.Stream) (ae.TreeConf, error) {
	b, err := recv(s)
	tcPb := &distkvv1.TreeConf{}
	if err = proto.Unmarshal(b, tcPb); err != nil {
		return ae.TreeConf{}, err
	}
	return pbToTreeConf(tcPb)
}

func sendTreeConf(s *p2p.Stream, tc ae.TreeConf) error {
	tcPb := treeConfToPb(tc)
	tcBytes, err := proto.Marshal(tcPb)
	if err != nil {
		return err
	}
	return s.Send(p2p.MsgFromBytes(tcBytes))
}

func recvTreePb(s *p2p.Stream) (*distkvv1.TreeNode, error) {
	res, err := recv(s)
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, nil
	}

	treeNode := &distkvv1.TreeNode{}
	err = proto.Unmarshal(res, treeNode)
	if err != nil {
		return nil, err
	}
	return treeNode, err
}

func sendTree(s *p2p.Stream, t ae.MerkleTree) error {
	var treeBytes []byte
	if t != nil {
		treePb := treeNodeToPb(t)
		var err error
		treeBytes, err = proto.Marshal(treePb)
		if err != nil {
			return err
		}
	}
	return s.Send(p2p.MsgFromBytes(treeBytes))
}

func rangeToPb(r cluster.Range) *distkvv1.Range {
	return &distkvv1.Range{
		Start: r.Start.Bytes(),
		End:   r.End.Bytes(),
	}
}

func pbToRange(r *distkvv1.Range) (cluster.Range, error) {
	start, err := cluster.TokenFromBytes(r.Start)
	if err != nil {
		return cluster.Range{}, err
	}
	end, err := cluster.TokenFromBytes(r.End)
	if err != nil {
		return cluster.Range{}, err
	}
	return cluster.Range{
		Start: start,
		End:   end,
	}, nil
}

func treeConfToPb(treeConf ae.TreeConf) *distkvv1.TreeConf {
	return &distkvv1.TreeConf{
		Depth: uint32(treeConf.Depth),
		Range: rangeToPb(treeConf.Range),
		Table: treeConf.Table,
	}
}

func pbToTreeConf(pb *distkvv1.TreeConf) (ae.TreeConf, error) {
	ran, err := pbToRange(pb.GetRange())
	if err != nil {
		return ae.TreeConf{}, nil
	}
	return ae.TreeConf{
		Range: ran,
		Depth: int(pb.GetDepth()),
		Table: pb.GetTable(),
	}, nil
}

func treeNodeToPb(t ae.MerkleTree) *distkvv1.TreeNode {
	return &distkvv1.TreeNode{
		Hash:  t.Hash(),
		Range: rangeToPb(t.Range()),
		Depth: uint32(t.Depth()),
	}
}

func cursorToBytes(cursor *encoding.BitStream) []byte {
	bitLen := cursor.Len()
	bitLen = min(bitLen, 255)
	bytes := cursor.Bytes()
	buf := make([]byte, 1+len(bytes))
	buf[0] = uint8(bitLen)
	copy(buf[1:], bytes)
	return buf
}

func bytesToCursor(p []byte) (*encoding.BitStream, error) {
	if len(p) < 1 {
		return nil, io.ErrShortBuffer
	}
	bitLen := p[0]
	bytes := p[1:]
	return encoding.NewBitStream(bytes, int(bitLen)), nil
}

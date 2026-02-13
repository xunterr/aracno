package dht

import (
	"bytes"
	"errors"
	"io"
	"net"

	p2p "github.com/xunterr/aracno/internal/net"
	pb "github.com/xunterr/aracno/proto"
	"google.golang.org/protobuf/proto"
)

const (
	DhtVnodeIdKey string = "dht.vnodeId"
)

func buildMetadata(node *Node) map[string][]byte {
	return map[string][]byte{
		DhtVnodeIdKey: node.Id,
	}
}

func (d *DHT) getVnodeFromMetadata(metadata map[string][]byte) (*vnode, bool) {
	nodeId, ok := metadata[DhtVnodeIdKey]
	if !ok {
		return nil, false
	}

	d.vnMu.Lock()
	node, ok := d.vnodes[string(nodeId)]
	d.vnMu.Unlock()
	return node, ok
}

func (dht *DHT) findSuccessorRPC(node *Node, key []byte) (*Node, error) {
	req := &pb.Key{
		Key: key,
	}

	res := &pb.Node{}

	s, err := dht.dialer.DialWithMetadata(
		node.Addr.String(),
		FIND_SUCCESSOR,
		buildMetadata(node),
	)
	if err != nil {
		return nil, err
	}

	err = p2p.NewRpc(s).RequestProto(req, res)
	if err != nil {
		return nil, err
	}

	s.Close()
	a, err := net.ResolveTCPAddr("tcp", res.Addr)
	return &Node{
		Id:   res.Id,
		Addr: a,
	}, err
}

func (dht *DHT) updatePredecessorRPC(node *Node, pred *Node) (*Node, error) {
	req := &pb.Node{
		Id:   pred.Id,
		Addr: pred.Addr.String(),
	}

	res := &pb.Node{}
	s, err := dht.dialer.DialWithMetadata(
		node.Addr.String(),
		UPDATE_PREDECESSOR,
		buildMetadata(node),
	)
	if err != nil {
		return nil, err
	}

	err = p2p.NewRpc(s).RequestProto(req, res)
	if err != nil {
		return nil, err
	}

	s.Close()
	return ToNodeWithID(res.Addr, res.Id)
}

func (dht *DHT) getSuccListRPC(n *Node) ([]*Node, error) {
	s, err := dht.dialer.DialWithMetadata(
		n.Addr.String(),
		GET_SUCC_LIST,
		buildMetadata(n),
	)
	if err != nil {
		return nil, err
	}

	res, err := p2p.NewRpc(s).Request(
		p2p.NewMessage(bytes.NewReader([]byte{})),
	)
	if err != nil {
		return nil, err
	}

	p, err := io.ReadAll(res.Body())
	if err != nil {
		return nil, err
	}

	if res.Status() != 0 {
		return nil, errors.New(string(p))
	}

	succList := &pb.SuccList{}
	err = proto.Unmarshal(p, succList)
	if err != nil {
		return nil, err
	}

	list := make([]*Node, len(succList.Node))
	for i, e := range succList.Node {
		list[i], err = ToNodeWithID(e.Addr, e.Id)
		if err != nil {
			return nil, err
		}
	}

	return list, err
}

func (dht *DHT) pingRPC(n *Node) error {
	s, err := dht.dialer.DialWithMetadata(
		n.Addr.String(),
		PING,
		buildMetadata(n),
	)
	if err != nil {
		return err
	}

	res, err := p2p.NewRpc(s).Request(
		p2p.NewMessage(bytes.NewReader([]byte{})),
	)
	if err != nil {
		return err
	}

	p, err := io.ReadAll(res.Body())
	if err != nil {
		return err
	}

	if res.Status() != 0 {
		return errors.New(string(p))
	}
	return nil
}

func (d *DHT) findSuccessorHandler(ctx p2p.Context, req p2p.Request) p2p.Response {
	vnode, ok := d.getVnodeFromMetadata(ctx.Metadata())
	if !ok {
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	body, err := io.ReadAll(req.Body())
	if err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	msg := &pb.Key{}
	if err := proto.Unmarshal(body, msg); err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	succ, err := vnode.FindSuccessor(msg.Key)
	if err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	res := &pb.Node{
		Id:   succ.Id,
		Addr: succ.Addr.String(),
	}

	resBytes, err := proto.Marshal(res)
	if err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	return p2p.Status(0, bytes.NewReader(resBytes))
}

func (d *DHT) updatePredecessorHandler(ctx p2p.Context, req p2p.Request) p2p.Response {
	vnode, ok := d.getVnodeFromMetadata(ctx.Metadata())
	if !ok {
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	body, err := io.ReadAll(req.Body())
	if err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	msg := &pb.Node{}
	if err := proto.Unmarshal(body, msg); err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	newPred, err := ToNodeWithID(msg.Addr, msg.Id)
	if err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	oldPred := vnode.pred
	vnode.updatePredecessor(newPred)

	res := &pb.Node{
		Id:   oldPred.Id,
		Addr: oldPred.Addr.String(),
	}

	resBytes, err := proto.Marshal(res)
	if err != nil {
		d.logger.Errorln(err.Error())
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	return p2p.Status(0, bytes.NewReader(resBytes))
}

func (d *DHT) getSuccListHandler(ctx p2p.Context, req p2p.Request) p2p.Response {
	vnode, ok := d.getVnodeFromMetadata(ctx.Metadata())
	if !ok {
		return p2p.Status(1, bytes.NewReader([]byte{}))
	}

	nodes := make([]*pb.Node, len(vnode.succList))
	for i, e := range vnode.succList {
		nodes[i] = &pb.Node{
			Id:   e.Id,
			Addr: e.Addr.String(),
		}
	}

	succList := &pb.SuccList{
		Node: nodes,
	}

	res, err := proto.Marshal(succList)
	if err != nil {
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	return p2p.Status(0, bytes.NewReader(res))
}

func (d *DHT) pingHandler(ctx p2p.Context, req p2p.Request) p2p.Response {
	return p2p.Status(0, bytes.NewReader([]byte("PONG")))
}

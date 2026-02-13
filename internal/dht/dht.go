package dht

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"net"
	"sync"

	p2p "github.com/xunterr/aracno/internal/net"
	"go.uber.org/zap"
)

type finger struct {
	id   []byte
	succ *Node
}

type fingerTable []*finger

type Node struct {
	Addr net.Addr
	Id   []byte
}

func ToNodeWithID(addr string, id []byte) (*Node, error) {
	a, err := net.ResolveTCPAddr("tcp", addr)
	return &Node{a, id}, err
}

var (
	FIND_SUCCESSOR     string = "dht.findSuccessor"
	UPDATE_PREDECESSOR string = "dht.updatePredecessor"
	UPDATE_FINGER      string = "dht.updateFinger"
	GET_SUCC_LIST      string = "dht.getSuccList"
	PING               string = "dht.ping"
)

type dhtOpts struct {
	succListLength     int
	stabilizeInterval  int
	fixFingersInterval int
	vnodeNum           int
}

type DhtOption func(*dhtOpts)

func defaultOpts() dhtOpts {
	return dhtOpts{
		succListLength:     2,
		stabilizeInterval:  10_000,
		fixFingersInterval: 15_000,
		vnodeNum:           16,
	}
}

func WithSuccListLength(length int) DhtOption {
	return func(do *dhtOpts) {
		do.succListLength = length
	}
}

func WithStabilizeInterval(interval int) DhtOption {
	return func(do *dhtOpts) {
		do.stabilizeInterval = interval
	}
}

func WithFixFingersIntervaal(interval int) DhtOption {
	return func(do *dhtOpts) {
		do.fixFingersInterval = interval
	}
}

func WithVnodeNum(num int) DhtOption {
	return func(do *dhtOpts) {
		do.vnodeNum = num
	}
}

type DHT struct {
	logger *zap.SugaredLogger

	dialer p2p.Dialer

	vnodes map[string]*vnode
	vnMu   sync.Mutex

	addr net.Addr
}

func NewDHT(logger *zap.Logger, addr net.Addr, peer *p2p.Peer, opts ...DhtOption) (*DHT, error) {
	do := defaultOpts()

	for _, fn := range opts {
		fn(&do)
	}

	d := &DHT{
		logger: logger.Sugar(),
		dialer: peer,
		vnodes: make(map[string]*vnode),
		addr:   addr,
	}

	d.registerHandlers(peer)
	d.initVnodes(do)

	return d, nil
}

func (d *DHT) registerHandlers(r p2p.Router) {
	r.Handle(FIND_SUCCESSOR, p2p.RpcHandle(d.findSuccessorHandler))
	r.Handle(UPDATE_PREDECESSOR, p2p.RpcHandle(d.updatePredecessorHandler))
	r.Handle(GET_SUCC_LIST, p2p.RpcHandle(d.getSuccListHandler))
	r.Handle(PING, p2p.RpcHandle(d.pingHandler))
}

func (d *DHT) initVnodes(opts dhtOpts) {
	var prevNode *Node
	for i := 0; i < opts.vnodeNum; i++ {
		addr := fmt.Sprintf("%s:%d", d.addr.String(), i)
		nodeId := d.MakeKey([]byte(addr))
		node := &Node{
			Id:   nodeId,
			Addr: d.addr,
		}

		vnodeConf := vnodeConf{
			SuccListLength:     opts.succListLength,
			StabilizeInterval:  opts.stabilizeInterval,
			FixFingersInterval: opts.fixFingersInterval,
		}

		vnode := newVnode(d.logger.Desugar(), node, d, &vnodeConf)

		d.vnMu.Lock()
		d.vnodes[string(nodeId)] = vnode
		d.vnMu.Unlock()

		if prevNode != nil {
			go vnode.join(prevNode)
		}

		prevNode = node
	}
}

func (d *DHT) Join(addr string) error {
	firstVnode := fmt.Sprintf("%s:1", addr)
	node, err := ToNodeWithID(addr, d.MakeKey([]byte(firstVnode)))
	if err != nil {
		return err
	}

	d.vnMu.Lock()
	defer d.vnMu.Unlock()
	for _, n := range d.vnodes {
		err := n.join(node)
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *DHT) FindSuccessor(key []byte) (*Node, error) {
	vnode := d.findClosestVnode(key)
	return vnode.FindSuccessor(key)
}

func (d *DHT) findClosestVnode(key []byte) *vnode {
	var prev *vnode

	d.vnMu.Lock()
	defer d.vnMu.Unlock()

	for _, v := range d.vnodes {
		if bytes.Compare(v.GetID(), key) == 0 {
			return v
		}

		if prev == nil ||
			Between(v.GetID(), prev.GetID(), key) {
			prev = v
		}
	}

	return prev
}

func (d *DHT) IsLocal(n *Node) bool {
	return n.Addr.String() == d.addr.String()
}

func (d *DHT) MakeKey(from []byte) []byte {
	id := sha1.New()
	id.Write(from)
	return id.Sum(nil)
}

package swim

import (
	"bytes"
	"net/netip"
	"sync"
	"time"

	"github.com/hashicorp/memberlist"
	"github.com/xunterr/aracno/internal/cluster"
)

type delegate struct {
	mu   sync.Mutex
	meta []byte
}

func (d *delegate) updateMeta(m []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.meta = make([]byte, len(m))
	copy(d.meta, m)
}

func (d *delegate) NodeMeta(limit int) []byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.meta) > limit {
		return nil
	}
	return d.meta
}

func (d *delegate) NotifyMsg([]byte)                           {}
func (d *delegate) GetBroadcasts(overhead, limit int) [][]byte { return nil }
func (d *delegate) LocalState(join bool) []byte                { return nil }
func (d *delegate) MergeRemoteState(buf []byte, join bool)     {}

type SwimNode struct {
	n *memberlist.Node
}

func (sn *SwimNode) ID() []byte {
	return []byte(sn.n.Name)
}
func (sn *SwimNode) Addr() string {
	return sn.n.Address()
}
func (sn *SwimNode) Meta() []byte { return sn.n.Meta }
func (sn *SwimNode) Equals(n cluster.Node) bool {
	return bytes.Equal(sn.ID(), n.ID())
}

type eventHandler struct {
	ch chan cluster.ClusterEvent
}

func (e *eventHandler) NotifyJoin(n *memberlist.Node) {
	e.ch <- cluster.ClusterEvent{
		Type: cluster.EventJoin,
		Node: toNode(n),
	}
}

func (e *eventHandler) NotifyLeave(n *memberlist.Node) {
	e.ch <- cluster.ClusterEvent{
		Type: cluster.EventLeave,
		Node: toNode(n),
	}
}

func (e *eventHandler) NotifyUpdate(n *memberlist.Node) {
	e.ch <- cluster.ClusterEvent{
		Type: cluster.EventUpdate,
		Node: toNode(n),
	}
}

func toNode(memNode *memberlist.Node) cluster.Node {
	return &SwimNode{n: memNode}
}

type SwimCluster struct {
	self     cluster.Node
	mem      *memberlist.Memberlist
	delegate *delegate
	mu       sync.Mutex
	handlers []cluster.ClusterEventHandler
}

type SelfInfo struct {
	Id   []byte
	Addr netip.AddrPort
	Meta []byte
}

type swimOptions struct {
	transport *Transport
}

type SwimOption func(*swimOptions)

func WithTransport(t *Transport) SwimOption {
	return func(so *swimOptions) {
		so.transport = t
	}
}

func NewSwimCluster(selfInfo SelfInfo, options ...SwimOption) (*SwimCluster, error) {
	so := &swimOptions{}
	for _, op := range options {
		op(so)
	}

	sc := &SwimCluster{
		handlers: make([]cluster.ClusterEventHandler, 0),
	}
	notifyCh := make(chan cluster.ClusterEvent)
	eventHandler := &eventHandler{ch: notifyCh}
	go sc.notifyLoop(notifyCh)

	delegate := &delegate{meta: selfInfo.Meta}

	conf := memberlist.DefaultLANConfig()
	conf.Name = string(selfInfo.Id)
	conf.AdvertiseAddr = selfInfo.Addr.Addr().String()
	conf.AdvertisePort = int(selfInfo.Addr.Port())

	conf.Delegate = delegate
	conf.Events = eventHandler
	conf.Transport = so.transport

	mem, err := memberlist.Create(conf)
	if err != nil {
		return nil, err
	}

	sc.mem = mem
	sc.delegate = delegate

	return sc, nil
}

func (sc *SwimCluster) Local() cluster.Node {
	return toNode(sc.mem.LocalNode())
}

func (sc *SwimCluster) SetMeta(meta []byte) {
	sc.delegate.updateMeta(meta)
}

func (sc *SwimCluster) Join(addr netip.AddrPort) error {
	_, err := sc.mem.Join([]string{addr.String()})
	return err
}

func (sc *SwimCluster) Leave() error {
	err := sc.mem.Leave(15 * time.Second) // todo: configurable
	if err != nil {
		return err
	}
	return sc.mem.Shutdown()
}

func (sc *SwimCluster) Members() []cluster.Node {
	members := sc.mem.Members()
	newMembers := make([]cluster.Node, 0, len(members))
	for _, m := range members {
		newMembers = append(newMembers, toNode(m))
	}
	return newMembers
}

func (sc *SwimCluster) OnEvent(e cluster.ClusterEventHandler) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.handlers = append(sc.handlers, e)
}

func (sc *SwimCluster) notifyLoop(notifyCh chan cluster.ClusterEvent) {
	for e := range notifyCh {
		sc.notify(e)
	}
}

func (sc *SwimCluster) notify(e cluster.ClusterEvent) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for _, h := range sc.handlers {
		h(e)
	}
}

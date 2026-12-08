package cluster

import (
	"net/netip"
)

type ClusterEventType int

const (
	EventJoin ClusterEventType = iota
	EventUpdate
	EventLeave
)

type ClusterEvent struct {
	Type ClusterEventType
	Node Node
}

type Node interface {
	ID() []byte
	Addr() string
	Meta() []byte
	Equals(Node) bool
}

type ClusterEventHandler func(ClusterEvent)
type Cluster interface {
	Local() Node
	Join(netip.AddrPort) error
	Leave() error
	OnEvent(ClusterEventHandler)
	Members() []Node
}

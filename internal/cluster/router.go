package cluster

type Router interface {
	Resolve(key []byte) (Node, error)
}

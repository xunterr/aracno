package cluster

import "io"

type Record[V comparable] struct {
	Key     []byte
	Version V
	Data    io.Reader
}

type NextRound func() []*Node

//type MergeStrategy func(old, curr Record) []*Node

type Replicator[V comparable] struct {
	nextRound NextRound
}

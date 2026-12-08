package main

import (
	"encoding/binary"
	"io"

	"github.com/xunterr/aracno/internal/distkvclient"
	"github.com/xunterr/aracno/internal/frontier"
	"github.com/xunterr/aracno/pkg/distkv"
	"github.com/xunterr/aracno/pkg/distkv/types"
	"github.com/xunterr/aracno/pkg/storage"
)

var _ storage.Queue[frontier.Url] = &distUrlQueue{}

type distUrlQueue struct {
	*distkvclient.Queue[*types.Register]
}

func (dq *distUrlQueue) Peek() (frontier.Url, error) {
	reg, err := dq.Queue.Peek()
	if err != nil {
		return frontier.Url{}, err
	}
	return dq.fromReg(reg)
}

func (dq *distUrlQueue) Pop() (frontier.Url, error) {
	reg, err := dq.Queue.Pop()
	if err != nil {
		return frontier.Url{}, err
	}
	return dq.fromReg(reg)
}

func (dq *distUrlQueue) Push(url frontier.Url) error {
	reg := dq.toReg(url)
	return dq.Queue.Push(reg)
}

func (dq *distUrlQueue) fromReg(reg *types.Register) (frontier.Url, error) {
	val := reg.Value()
	if len(val) < 5 {
		return frontier.Url{}, io.ErrShortBuffer
	}
	return frontier.Url{
		Weight: binary.BigEndian.Uint32(val),
		Url:    string(val[4:]),
	}, nil
}

func (dq *distUrlQueue) toReg(url frontier.Url) *types.Register {
	buf := make([]byte, len(url.Url)+4)
	binary.BigEndian.PutUint32(buf, url.Weight)
	copy(buf[4:], []byte(url.Url))
	return types.NewRegister(buf)
}

type distQp struct {
	proxy *distkv.Proxy
}

func newDistQp(proxy *distkv.Proxy) (*distQp, error) {
	return &distQp{
		proxy: proxy,
	}, nil
}

func (qp *distQp) Get(id string) (storage.Queue[frontier.Url], error) {
	queue := distkvclient.NewQueue[*types.Register](qp.proxy, "queues", id)
	return &distUrlQueue{queue}, nil
}

func (qp *distQp) GetAll() (map[string]storage.Queue[frontier.Url], error) {
	return make(map[string]storage.Queue[frontier.Url]), nil
}

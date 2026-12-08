package net

import (
	"errors"
	"net"
	"sync"
)

const (
	RouteKey string = "route"
)

var ErrUnknownRouteKey = errors.New("peer: uknown route key")

type HandleFunc func(ctx Context, s *Stream)
type Context struct {
	from     net.Addr
	metadata map[string][]byte
}

func (c Context) From() net.Addr {
	return c.from
}

func (c Context) Metadata() map[string][]byte {
	return c.metadata
}

type Dialer interface {
	Dial(addr string, key string) (*Stream, error)
	DialWithMetadata(addr string, key string, m map[string][]byte) (*Stream, error)
}

type Router interface {
	Handle(key string, h HandleFunc)
}

type Peer struct {
	t StreamTransport

	hMu sync.Mutex
	h   map[string]HandleFunc
}

func NewPeer(t StreamTransport) *Peer {
	return &Peer{
		t: t,
		h: make(map[string]HandleFunc),
	}
}

func (p *Peer) Dial(addr string, key string) (*Stream, error) {
	c, err := p.t.Dial(addr)
	if err != nil {
		return nil, err
	}

	m := map[string][]byte{
		RouteKey: []byte(key),
	}
	return OpenStream(c, m)
}

func (p *Peer) DialWithMetadata(addr string, key string, m map[string][]byte) (*Stream, error) {
	c, err := p.t.Dial(addr)
	if err != nil {
		return nil, err
	}
	m[RouteKey] = []byte(key)
	return OpenStream(c, m)
}

func (p *Peer) Handle(key string, handler HandleFunc) {
	p.hMu.Lock()
	p.h[key] = handler
	p.hMu.Unlock()
}

func (p *Peer) Run(addr string) error {
	l, err := p.t.Listen(addr)
	if err != nil {
		return err
	}

	for {
		c, err := l.Accept()
		if err != nil {
			continue
		}

		go func(c net.Conn) {
			if err := p.handleConn(c); err != nil {
				c.Close()
			}
		}(c)
	}
}

func (p *Peer) handleConn(c net.Conn) error {
	s, h, err := AcceptStream(c)
	if err != nil {
		return err
	}

	key := h[RouteKey]
	p.hMu.Lock()
	handler, ok := p.h[string(key)]
	p.hMu.Unlock()

	if !ok {
		return ErrUnknownRouteKey
	}

	ctx := Context{
		from:     c.RemoteAddr(),
		metadata: h,
	}

	go handler(ctx, s)
	return nil
}

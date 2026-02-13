package net

import (
	"net"

	"github.com/hashicorp/yamux"
	"github.com/xunterr/tinynet"
)

type Transport interface {
	Dial(addr string) (net.Conn, error)
	Listen(addr string) (Listener, error)
}

type Listener interface {
	Accept() (net.Conn, error)
}

type TcpConn struct {
	*tinynet.Stream
}

type TcpListener struct {
	c chan net.Conn
}

func (l *TcpListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.c:
		return conn, nil
	}
}

func (l *TcpListener) listen(c *tinynet.Conn) error {
	for {
		s, err := c.AcceptStream()
		if err != nil {
			return err
		}
		l.c <- &TcpConn{Stream: s}
	}
}

type TcpTransport struct {
	n *tinynet.Node
}

func NewTcpTransport() *TcpTransport {
	return &TcpTransport{
		n: tinynet.NewNode(tinynet.NewMux(
			func(c net.Conn) (tinynet.Mux, error) { return yamux.Client(c, nil) },
			func(c net.Conn) (tinynet.Mux, error) { return yamux.Server(c, nil) },
		), tinynet.WithMaxConns(2)),
	}
}

func (t *TcpTransport) dial(addr string) (*tinynet.Conn, error) {
	c, err := t.n.PickOrDial(addr)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (t *TcpTransport) Dial(addr string) (net.Conn, error) {
	conn, err := t.dial(addr)
	if err != nil {
		return nil, err
	}

	s, err := conn.OpenStream()
	if err != nil {
		return nil, err
	}

	return &TcpConn{Stream: s}, nil
}

func (t *TcpTransport) Listen(addr string) (Listener, error) {
	l := &TcpListener{
		c: make(chan net.Conn),
	}
	t.n.Listen(addr)
	go t.loop(l)
	return l, nil
}

func (t *TcpTransport) loop(l *TcpListener) {
	n := t.n.OnConn()
	go func() {
		for {
			_, err := t.n.Accept()
			if err != nil {
				continue
			}
		}
	}()
	for {
		select {
		case c := <-n:
			go func(c *tinynet.Conn) {
				l.listen(c)
			}(c)
		}
	}
}

package net

import (
	"net"

	"github.com/hashicorp/yamux"
	"github.com/xunterr/tinynet"
)

type StreamTransport interface {
	Dial(string) (net.Conn, error)
	Listen(string) (Listener, error)
}

type DatagramTransport interface {
	Send(string, []byte) (int, error)
	Recv([]byte) (int, net.Addr, error)
	Close() error
}

type Listener interface {
	Accept() (net.Conn, error)
}

type TcpConn struct {
	*tinynet.Stream
}

type TcpListener struct {
	connCh chan net.Conn
	errCh  chan error
}

func (l *TcpListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.connCh:
		return c, nil
	case err := <-l.errCh:
		return nil, err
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
		connCh: make(chan net.Conn),
		errCh:  make(chan error),
	}
	if err := t.n.Listen(addr); err != nil {
		return nil, err
	}

	go t.loop(l)
	return l, nil
}

func (t *TcpTransport) loop(l *TcpListener) {
	for {
		c, err := t.n.Accept()
		if err != nil {
			l.errCh <- err
			continue
		}
		go t.accept(c, l)
	}
}

func (t *TcpTransport) accept(c *tinynet.Conn, l *TcpListener) {
	for {
		s, err := c.AcceptStream()
		if err != nil {
			c.Close()
			l.errCh <- err
			continue
		}

		l.connCh <- &TcpConn{Stream: s}
	}
}

type UDPTransport struct {
	conn *net.UDPConn
}

func ListenUDP(addr *net.UDPAddr) (*UDPTransport, error) {
	c, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	return &UDPTransport{
		conn: c,
	}, nil
}

func (t *UDPTransport) Send(addr string, data []byte) (int, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return 0, err
	}
	return t.conn.WriteTo(data, udpAddr)
}

func (t *UDPTransport) Recv(b []byte) (int, net.Addr, error) {
	return t.conn.ReadFrom(b)
}

func (t *UDPTransport) Close() error {
	return t.conn.Close()
}

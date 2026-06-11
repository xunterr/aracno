package swim

import (
	"net"
	"time"

	"github.com/hashicorp/memberlist"
	p2p "github.com/xunterr/aracno/internal/net"
)

const PROTO = "memberlist"

// Transport implements memberlist.Transport
type Transport struct {
	peer        *p2p.Peer
	datagramT   p2p.DatagramTransport
	defaultPort int
	quit        chan struct{}
	accept      chan net.Conn
	local       net.Addr
	udpCh       chan *memberlist.Packet
}

func NewTransport(peer *p2p.Peer, datagramT p2p.DatagramTransport, defaultPort int) *Transport {
	t := &Transport{
		peer:        peer,
		datagramT:   datagramT,
		defaultPort: defaultPort, //todo
		quit:        make(chan struct{}),
		accept:      make(chan net.Conn),
		udpCh:       make(chan *memberlist.Packet),
	}
	peer.Handle(PROTO, func(ctx p2p.Context, s *p2p.Stream) {
		select {
		case <-t.quit:
			s.Close()
		default:
		}
		t.accept <- s
	})

	go t.udpListen()

	return t
}

func (t *Transport) FinalAdvertiseAddr(ip string, port int) (net.IP, int, error) {
	ipAddr := net.ParseIP(ip)
	if ipAddr == nil {
		return nil, 0, &net.AddrError{Err: "malformed ip address", Addr: ip}
	}
	if port == 0 {
		port = t.defaultPort
	}
	return ipAddr, port, nil
}

func (t *Transport) WriteTo(b []byte, addr string) (time.Time, error) {
	_, err := t.datagramT.Send(addr, b)
	return time.Now(), err
}

func (t *Transport) PacketCh() <-chan *memberlist.Packet {
	return t.udpCh
}

func (t *Transport) udpListen() {
	buf := make([]byte, 2048)
	for {
		n, addr, err := t.datagramT.Recv(buf)
		if err != nil {
			return
		}
		now := time.Now()
		newBuf := make([]byte, n)
		copy(newBuf, buf[:n])
		t.udpCh <- &memberlist.Packet{
			Buf:       newBuf,
			From:      addr,
			Timestamp: now,
		}
	}
}

func (t *Transport) DialTimeout(addr string, timeout time.Duration) (net.Conn, error) { // todo: actually use this timeout
	return t.peer.Dial(addr, PROTO)
}

func (t *Transport) StreamCh() <-chan net.Conn {
	return t.accept
}

func (t *Transport) Shutdown() error {
	close(t.quit)
	return t.datagramT.Close()
}

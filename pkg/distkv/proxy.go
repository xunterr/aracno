package distkv

import (
	"bytes"
	"io"

	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/types"
	p2p "github.com/xunterr/aracno/pkg/net"
	distkvv1 "github.com/xunterr/aracno/proto/distkv/v1"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const (
	RedirectRoute = "proxy/v1/redirect"
)

type ProxyTransport interface {
	Write(n cluster.Node, token cluster.Token, upd map[string][]Op) (OpResult[struct{}], error)
}

type proxyTransport struct {
	p   *Proxy
	rpc *p2p.Peer
}

func newProxyTransport(p *Proxy, rpc *p2p.Peer) *proxyTransport {
	t := &proxyTransport{p, rpc}
	rpc.Handle(RedirectRoute, p2p.RpcHandle(t.handleWrite))
	return t
}

func (pt *proxyTransport) Write(n cluster.Node, token cluster.Token, upd map[string][]Op) (OpResult[struct{}], error) {
	updPb, err := updToPb(upd)
	if err != nil {
		return OpResult[struct{}]{}, err
	}
	mpb := &distkvv1.WriteRequest{
		Token:  uint64(token),
		Tables: updPb,
	}
	s, err := pt.rpc.Dial(n.Addr(), RedirectRoute)
	if err != nil {
		return OpResult[struct{}]{}, err
	}

	res := &distkvv1.OpResult{}
	err = p2p.NewRpc(s).RequestProto(mpb, res)
	return OpResult[struct{}]{}, err
}

func (pt *proxyTransport) handleWrite(ctx p2p.Context, req p2p.Request) p2p.Response {
	p, err := io.ReadAll(req.Body())
	if err != nil {
		return p2p.RpcError(err)
	}
	wrpb := &distkvv1.WriteRequest{}
	if err := proto.Unmarshal(p, wrpb); err != nil {
		return p2p.RpcError(err)
	}
	upd, err := pbToUpd(wrpb.Tables)
	if err != nil {
		return p2p.RpcError(err)
	}

	_, err = pt.p.Write(RawKey(wrpb.Token), upd)
	if err != nil {
		return p2p.RpcError(err)
	}

	resPb := &distkvv1.OpResult{}
	resBytes, err := proto.Marshal(resPb)
	if err != nil {
		return p2p.RpcError(err)
	}
	return p2p.RpcOK(resBytes)
}

func updToPb(upd map[string][]Op) (map[string]*distkvv1.TableWrite, error) {
	updPb := make(map[string]*distkvv1.TableWrite, len(upd))
	for table, ops := range upd {
		writes := make([]*distkvv1.RowWrite, 0, len(ops))
		for _, op := range ops {
			write := &distkvv1.RowWrite{Key: op.key}
			switch op.opType {
			case OpPut:
				buf := &bytes.Buffer{}
				_, err := types.Encode(buf, op.value)
				if err != nil {
					return updPb, err
				}
				write.Op = &distkvv1.RowWrite_Put{Put: buf.Bytes()}
			case OpDelete:
				write.Op = &distkvv1.RowWrite_Delete{}
			}
			writes = append(writes, write)
		}
		updPb[table] = &distkvv1.TableWrite{Rows: writes}
	}
	return updPb, nil
}

func pbToUpd(updPb map[string]*distkvv1.TableWrite) (map[string][]Op, error) {
	upd := make(map[string][]Op, len(updPb))
	for k, tw := range updPb {
		ops := make([]Op, 0, len(tw.Rows))
		for _, opPb := range tw.Rows {
			switch op := opPb.Op.(type) {
			case *distkvv1.RowWrite_Put:
				r := bytes.NewReader(op.Put)
				v, _, err := types.Decode(r)
				if err != nil {
					return upd, err
				}
				ops = append(ops, Put(opPb.Key, v))
			case *distkvv1.RowWrite_Delete:
				ops = append(ops, Delete(opPb.Key))
			}
		}
		upd[k] = ops
	}
	return upd, nil
}

type Proxy struct {
	logger *zap.Logger

	coord   *Coordinator
	planner Planner

	cluster   cluster.Cluster
	transport ProxyTransport
}

func NewProxy(
	logger *zap.Logger,
	coord *Coordinator,
	planner Planner,
	cluster cluster.Cluster,
	rpc *p2p.Peer,
) *Proxy {
	p := &Proxy{
		logger:  logger,
		coord:   coord,
		planner: planner,
		cluster: cluster,
	}
	p.transport = newProxyTransport(p, rpc)
	return p
}

func (p *Proxy) Write(partKey key, upd map[string][]Op) (OpResult[struct{}], error) {
	plan, err := p.makePlan(partKey)
	if err != nil {
		return OpResult[struct{}]{}, err
	}

	if !plan.Coordinator.Equals(p.cluster.Local()) {
		p.logger.Debug(
			"proxy: forwarding to coordinator",
			zap.String("coordinator", plan.Coordinator.Addr()),
			zap.Uint64("token", uint64(plan.Token)),
		)
		return p.transport.Write(plan.Coordinator, plan.Token, upd)
	}

	return p.coord.Write(upd, plan)
}

func (p *Proxy) Read(partKey key, q map[string]Selector) (OpResult[QueryResult], error) {
	plan, err := p.makePlan(partKey)
	if err != nil {
		return OpResult[QueryResult]{}, err
	}
	return p.coord.Read(q, plan)
}

func (p *Proxy) makePlan(partKey key) (Plan, error) {
	plan, err := p.planner.PlanFor(partKey)
	if err != nil {
		if err != ErrTooFewNodes {
			return Plan{}, err
		}
		p.logger.Warn(err.Error())
	}
	return plan, nil
}

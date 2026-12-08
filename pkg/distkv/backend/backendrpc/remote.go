package backendrpc

import (
	"io"

	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/backend"
	p2p "github.com/xunterr/aracno/pkg/net"
	distkvv1 "github.com/xunterr/aracno/proto/distkv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	ApplyRoute  string = "dkv/v1/db/apply"
	SelectRoute        = "dkv/v1/db/select"
)

var _ backend.Backend = &remoteBackend{}

type remoteBackend struct {
	node cluster.Node
	rpc  p2p.Dialer
}

func NewRemote(node cluster.Node, rpc p2p.Dialer) backend.Backend {
	return &remoteBackend{node, rpc}
}

func (rb *remoteBackend) dial(route string) (*p2p.Stream, error) {
	return rb.rpc.Dial(rb.node.Addr(), route)
}

func (rb *remoteBackend) Apply(partKey []byte, upd map[string]backend.Rows) error {
	mpb := &distkvv1.Mutation{
		PartKey: partKey,
		Updates: rowsToPb(upd),
	}

	s, err := rb.dial(ApplyRoute)
	if err != nil {
		return err
	}

	res := &distkvv1.MutationResult{}
	err = p2p.NewRpc(s).RequestProto(mpb, res)
	return err
}

func (rb *remoteBackend) Select(partKey []byte, sel map[string]backend.Selector) (backend.QueryResult, error) {
	qpb := &distkvv1.Query{
		PartKey:   partKey,
		Selectors: selectorsToPb(sel),
	}

	s, err := rb.dial(SelectRoute)
	if err != nil {
		return backend.QueryResult{}, err
	}

	res := &distkvv1.QueryResult{}
	err = p2p.NewRpc(s).RequestProto(qpb, res)
	if err != nil {
		return backend.QueryResult{}, err
	}
	entries, err := pbToRows(res.GetEntries())
	return backend.QueryResult(entries), err
}

type server struct {
	local backend.Backend
}

func Handle(router p2p.Router, local backend.Backend) {
	s := &server{local}
	router.Handle(SelectRoute, p2p.RpcHandle(s.handleSelect))
	router.Handle(ApplyRoute, p2p.RpcHandle(s.handleApply))
}

func (s *server) handleSelect(ctx p2p.Context, req p2p.Request) p2p.Response {
	p, err := io.ReadAll(req.Body())
	if err != nil {
		return p2p.RpcError(err)
	}
	qpb := &distkvv1.Query{}
	if err := proto.Unmarshal(p, qpb); err != nil {
		return p2p.RpcError(err)
	}
	sel := pbToSelectors(qpb.GetSelectors())
	res, err := s.local.Select(qpb.GetPartKey(), sel)
	if err != nil {
		return p2p.RpcError(err)
	}
	resPb := &distkvv1.QueryResult{
		Entries: rowsToPb(res),
	}
	resBytes, err := proto.Marshal(resPb)
	if err != nil {
		return p2p.RpcError(err)
	}
	return p2p.RpcOK(resBytes)
}

func (s *server) handleApply(ctx p2p.Context, req p2p.Request) p2p.Response {
	p, err := io.ReadAll(req.Body())
	if err != nil {
		return p2p.RpcError(err)
	}
	mpb := &distkvv1.Mutation{}
	if err := proto.Unmarshal(p, mpb); err != nil {
		return p2p.RpcError(err)
	}
	rows, err := pbToRows(mpb.GetUpdates())
	if err != nil {
		return p2p.RpcError(err)
	}

	err = s.local.Apply(mpb.GetPartKey(), rows)
	if err != nil {
		return p2p.RpcError(err)
	}
	mutRes := &distkvv1.MutationResult{}
	resBytes, err := proto.Marshal(mutRes)
	if err != nil {
		return p2p.RpcError(err)
	}
	return p2p.RpcOK(resBytes)
}

func selectorsToPb(selectors map[string]backend.Selector) map[string]*distkvv1.Selector {
	selectorsPb := make(map[string]*distkvv1.Selector, len(selectors))
	for k, v := range selectors {
		selectorsPb[k] = selectorToPb(v)
	}
	return selectorsPb
}

func pbToSelectors(selectorsPb map[string]*distkvv1.Selector) map[string]backend.Selector {
	selectors := make(map[string]backend.Selector)
	for k, v := range selectorsPb {
		selectors[k] = pbToSelector(v)
	}
	return selectors
}

func selectorToPb(s backend.Selector) *distkvv1.Selector {
	switch s := s.(type) {
	case backend.MultiKeySelector:
		return &distkvv1.Selector{
			Selector: &distkvv1.Selector_MultiKeySelector{
				MultiKeySelector: &distkvv1.MultiKeySelector{Keys: s.Keys},
			},
		}
	case backend.RangeSelector:
		return &distkvv1.Selector{
			Selector: &distkvv1.Selector_RangeSelector{
				RangeSelector: &distkvv1.RangeSelector{
					Range: &distkvv1.Range{Start: s.Start, End: s.End},
					Limit: uint64(s.Limit),
				},
			},
		}
	default:
		return nil
	}
}

func pbToSelector(sPb *distkvv1.Selector) backend.Selector {
	switch sPb := sPb.Selector.(type) {
	case *distkvv1.Selector_MultiKeySelector:
		return backend.MultiKeySelector{Keys: sPb.MultiKeySelector.GetKeys()}
	case *distkvv1.Selector_RangeSelector:
		return backend.RangeSelector{
			Start: sPb.RangeSelector.Range.Start,
			End:   sPb.RangeSelector.Range.End,
			Limit: uint(sPb.RangeSelector.Limit),
		}
	default:
		return nil
	}
}

func rowsToPb(upd map[string]backend.Rows) map[string]*distkvv1.Rows {
	updates := make(map[string]*distkvv1.Rows, len(upd))
	for table, v := range upd {
		rows := make([]*distkvv1.Row, 0, len(v))
		for _, row := range v {
			rows = append(rows, &distkvv1.Row{
				Key: row.Key,
				Raw: backend.MarshalRecord(row.Record),
			})
		}
		updates[table] = &distkvv1.Rows{Rows: rows}
	}
	return updates
}

func pbToRows(pb map[string]*distkvv1.Rows) (map[string]backend.Rows, error) {
	updates := make(map[string]backend.Rows, len(pb))
	for table, v := range pb {
		rows := make(backend.Rows, 0, len(v.Rows))
		for _, row := range v.Rows {
			rec, err := backend.UnmarshalRecord(row.Raw)
			if err != nil {
				return nil, err
			}
			rows = append(rows, backend.Row{Key: row.Key, Record: rec})
		}
		updates[table] = rows
	}
	return updates, nil
}

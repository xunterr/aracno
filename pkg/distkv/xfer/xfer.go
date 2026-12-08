package xfer

import (
	"bufio"
	"io"

	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/backend"
	p2p "github.com/xunterr/aracno/pkg/net"
	"github.com/xunterr/aracno/pkg/storage"
	distkvv1 "github.com/xunterr/aracno/proto/distkv/v1"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const (
	RangePullRoute = "dkv/v1/xfer/pull"
	RangePushRoute = "dkv/v1/xfer/push"
)

type streamWriter struct {
	*bufio.Writer
	s *p2p.Stream
}

func (sw *streamWriter) Close() error {
	bufErr := sw.Flush()
	sErr := sw.s.Close()
	if bufErr != nil {
		return bufErr
	}
	return sErr
}

type Ingester interface {
	Ingest(table string, r io.Reader) error
}

type Client interface {
	Pull(table string, start, end []byte) error
	Push(table string, start, end []byte) error
}

var _ Client = &XferClient{}

type XferClient struct {
	parent *Xfer
	node   cluster.Node
}

func (x *XferClient) Pull(table string, start, end []byte) error {
	r, err := x.pull(table, start, end)
	if err != nil {
		return err
	}
	defer r.Close()
	return x.parent.ingester.Ingest(table, r)
}

func (x *XferClient) pull(table string, start, end []byte) (io.ReadCloser, error) {
	return x.init(table, start, end, RangePullRoute)
}

func (x *XferClient) Push(table string, start, end []byte) error {
	w, err := x.push(table, start, end)
	if err != nil {
		return err
	}
	defer w.Close()

	_, err = x.parent.writeSST(table, start, end, w)
	return err
}

func (x *XferClient) push(table string, start, end []byte) (io.WriteCloser, error) {
	s, err := x.init(table, start, end, RangePushRoute)
	if err != nil {
		return nil, err
	}

	return &streamWriter{bufio.NewWriter(s), s}, nil
}

func (x *XferClient) init(table string, start, end []byte, route string) (*p2p.Stream, error) {
	header := &distkvv1.TransferHeader{
		Table: table,
		Range: &distkvv1.Range{
			Start: start,
			End:   end,
		},
	}

	headerBytes, err := proto.Marshal(header)
	if err != nil {
		return nil, err
	}

	s, err := x.parent.peer.Dial(x.node.Addr(), route)
	if err != nil {
		return nil, err
	}
	err = s.Send(p2p.MsgFromBytes(headerBytes))
	if err != nil {
		return nil, err
	}
	return s, nil
}

type XferOpts struct {
	Logger    *zap.Logger
	Peer      *p2p.Peer
	Ingester  Ingester
	SSTWriter SSTWriterFunc
}

func NewXfer(opts XferOpts) *Xfer {
	return &Xfer{
		logger:    opts.Logger,
		peer:      opts.Peer,
		ingester:  opts.Ingester,
		sstWriter: opts.SSTWriter,
	}
}

type SSTWriterFunc func(t string) (storage.SSTableWriter, error)
type Xfer struct {
	logger *zap.Logger

	peer *p2p.Peer

	ingester  Ingester
	sstWriter SSTWriterFunc
}

func (x *Xfer) Client(node cluster.Node) *XferClient {
	return &XferClient{
		parent: x,
		node:   node,
	}
}

func (x *Xfer) Handle(router p2p.Router) {
	router.Handle(RangePullRoute, x.handlePull)
	router.Handle(RangePushRoute, x.handlePush)
}

func (x *Xfer) handlePush(ctx p2p.Context, stream *p2p.Stream) {
	defer stream.Close()
	header, err := recvHeader(stream)
	if err != nil {
		return
	}
	err = x.ingester.Ingest(header.GetTable(), stream)
	if err != nil {
		x.logger.Error(
			"xfer: failed to ingest SST on push handle",
			zap.Any("range", header.GetRange()),
			zap.Any("table", header.GetTable()),
			zap.Error(err),
		)
	}
}

func (x *Xfer) handlePull(ctx p2p.Context, stream *p2p.Stream) {
	defer stream.Close()
	header, err := recvHeader(stream)
	if err != nil {
		return
	}

	_, err = x.writeSST(
		header.Table,
		header.Range.Start,
		header.Range.End,
		stream,
	)

	if err != nil {
		x.logger.Error(
			"xfer: failed to write SST on pull handle",
			zap.Any("range", header.GetRange()),
			zap.Any("table", header.GetTable()),
			zap.Error(err),
		)
	}
}

func (x *Xfer) writeSST(table string, start, end []byte, w io.Writer) (int64, error) {
	sstWriter, err := x.sstWriter(table)
	if err != nil {
		return 0, err
	}
	defer sstWriter.Close()

	if err := backend.ExportPartitions(start, end, sstWriter); err != nil {
		return 0, err
	}

	return sstWriter.Commit(w)
}

func recvHeader(stream *p2p.Stream) (*distkvv1.TransferHeader, error) {
	headerMsg, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	headerBytes, err := io.ReadAll(headerMsg.Body())
	if err != nil {
		return nil, err
	}

	header := &distkvv1.TransferHeader{}
	if err := proto.Unmarshal(headerBytes, header); err != nil {
		return nil, err
	}
	return header, nil
}

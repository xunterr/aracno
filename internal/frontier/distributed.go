package frontier

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/url"
	"sync"
	"time"

	"github.com/xunterr/aracno/pkg/cluster"
	p2p "github.com/xunterr/aracno/pkg/net"
	pb "github.com/xunterr/aracno/proto/frontier/v1"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type UrlDiscoveredCallback func(url *url.URL)

const (
	URL_FOUND = "dispatcher.urlFound"
)

type distributedOptions struct {
	batchPeriodMs int
}

type DistributedOption func(*distributedOptions)

func WithBatchPeriod(ms int) DistributedOption {
	return func(do *distributedOptions) {
		do.batchPeriodMs = ms
	}
}

type DistributedFrontier struct {
	logger *zap.SugaredLogger

	peer    *p2p.Peer
	ring    *cluster.Ring
	cluster cluster.Cluster
	opts    distributedOptions

	frontier *BfFrontier

	batches map[string][]string
	batchMu sync.Mutex
}

type DistributedConfig struct {
	Peer    *p2p.Peer
	Ring    *cluster.Ring
	Cluster cluster.Cluster
}

func NewDistributed(logger *zap.Logger, peer *p2p.Peer,
	frontier *BfFrontier, cluster cluster.Cluster,
	ring *cluster.Ring, opts ...DistributedOption) (*DistributedFrontier, error) {

	defaultOpts := &distributedOptions{
		batchPeriodMs: 40_000,
	}

	for _, fn := range opts {
		fn(defaultOpts)
	}

	d := &DistributedFrontier{
		logger:   logger.Sugar(),
		peer:     peer,
		ring:     ring,
		cluster:  cluster,
		frontier: frontier,
		batches:  make(map[string][]string),

		opts: *defaultOpts,
	}

	peer.Handle(URL_FOUND, p2p.RpcHandle(d.urlFoundHandler))

	go d.dispatcherLoop(context.Background())
	return d, nil
}

func (d *DistributedFrontier) Get() (*url.URL, time.Time, error) {
	return d.frontier.Get()
}

func (d *DistributedFrontier) MarkSuccessful(u *url.URL, ttr time.Duration) error {
	return d.frontier.MarkSuccessful(u, ttr)
}

func (d *DistributedFrontier) MarkFailed(u *url.URL) error {
	return d.frontier.MarkFailed(u)
}

func (d *DistributedFrontier) MarkProcessed(u *url.URL) error {
	return d.frontier.MarkProcessed(u)
}

func (d *DistributedFrontier) Put(u *url.URL) error {
	succ, err := d.ring.Resolve(cluster.MakeToken([]byte(toId(u))), 1)
	if err != nil {
		return err
	}
	if len(succ) < 1 {
		return nil
	}

	if succ == nil || d.cluster.Local().Equals(succ[0]) {
		return d.frontier.Put(u)
	} else {
		d.batch(u)
		return nil
	}
}

func (d *DistributedFrontier) urlFoundHandler(ctx p2p.Context, req p2p.Request) p2p.Response {
	p, err := io.ReadAll(req.Body())
	if err != nil {
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}
	batch := &pb.UrlBatch{}
	if err := proto.Unmarshal(p, batch); err != nil {
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	for _, e := range batch.Url {
		url, err := url.Parse(e)
		if err != nil {
			continue
		}

		d.frontier.Put(url)
	}

	return p2p.Status(0, bytes.NewBuffer([]byte{}))
}

func (d *DistributedFrontier) batch(u *url.URL) {
	d.batchMu.Lock()
	defer d.batchMu.Unlock()

	id := toId(u)
	batch, ok := d.batches[id]

	if !ok {
		batch = make([]string, 0)
	}

	batch = append(batch, u.String())
	d.batches[id] = batch
}

func (d *DistributedFrontier) dispatcherLoop(ctx context.Context) {
	go func() {
		t := time.Tick(time.Duration(d.opts.batchPeriodMs) * time.Millisecond)
		for {
			select {
			case <-t:
				go d.sendBatches()
			case <-ctx.Done():
				break
			}
		}
	}()
}

func (d *DistributedFrontier) sendBatches() {
	d.logger.Infof("Sending batches (%d)", len(d.batches))
	d.batchMu.Lock()
	defer d.batchMu.Unlock()
	for k, v := range d.batches {
		succ, err := d.ring.Resolve(cluster.MakeToken([]byte(k)), 1)
		if err != nil {
			d.logger.Infow("Failed to write to node %s: %s", k, err.Error())
			continue
		}
		if len(succ) < 1 {
			continue
		}
		err = d.writeBatch(succ[0].Addr(), v)
		if err != nil {
			d.logger.Infow("Failed to write to node %s: %s", k, err.Error())
			continue
		}

		delete(d.batches, k)
	}
}

func (d *DistributedFrontier) writeBatch(node string, messages []string) error {
	batch := &pb.UrlBatch{
		Url: messages,
	}

	batchBytes, err := proto.Marshal(batch)
	if err != nil {
		return err
	}

	s, err := d.peer.Dial(node, URL_FOUND)
	if err != nil {
		return err
	}
	defer s.Close()

	req := p2p.MsgFromBytes(batchBytes)
	res, err := p2p.NewRpc(s).Request(req)
	if err != nil {
		return err
	}

	p, err := io.ReadAll(res.Body())
	if err != nil {
		return err
	}

	if res.Status() != 0 {
		return fmt.Errorf("Peer %s returned error on batch send: %s", node, string(p))
	}

	return nil
}

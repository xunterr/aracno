package frontier

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sync"
	"time"

	"github.com/xunterr/aracno/internal/dht"
	p2p "github.com/xunterr/aracno/internal/net"
	pb "github.com/xunterr/aracno/proto"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"
)

type UrlDiscoveredCallback func(url *url.URL)

const (
	URL_FOUND   = "dispatcher.urlFound"
	KEYS_LOCK   = "dispatcher.keysLock"
	LOCK_NOTIFY = "dispatcher.lockNotify"
)

type distributedOptions struct {
	batchPeriodMs     int
	checkKeysPeriodMs int
}

type DistributedOption func(*distributedOptions)

func WithBatchPeriod(ms int) DistributedOption {
	return func(do *distributedOptions) {
		do.batchPeriodMs = ms
	}
}

func WithCheckKeysPeriod(ms int) DistributedOption {
	return func(do *distributedOptions) {
		do.checkKeysPeriodMs = ms
	}
}

type DistributedFrontier struct {
	logger *zap.SugaredLogger

	peer *p2p.Peer
	dht  *dht.DHT
	opts distributedOptions

	frontier *BfFrontier

	batches map[string][]string
	batchMu sync.Mutex
}

func NewDistributed(logger *zap.Logger, peer *p2p.Peer, frontier *BfFrontier, dht *dht.DHT, opts ...DistributedOption) (*DistributedFrontier, error) {
	defaultOpts := &distributedOptions{
		batchPeriodMs:     40_000,
		checkKeysPeriodMs: 30_000,
	}

	for _, fn := range opts {
		fn(defaultOpts)
	}

	d := &DistributedFrontier{
		logger:   logger.Sugar(),
		peer:     peer,
		dht:      dht,
		frontier: frontier,
		batches:  make(map[string][]string),

		opts: *defaultOpts,
	}

	peer.Handle(URL_FOUND, p2p.RpcHandle(d.urlFoundHandler))
	peer.Handle(KEYS_LOCK, p2p.RpcHandle(d.keysLockHandler))
	peer.Handle(LOCK_NOTIFY, d.keyLockNotifyHandler)

	go d.dispatcherLoop(context.Background())
	return d, nil
}

func (d *DistributedFrontier) Bootstrap(addr string) error {
	return d.dht.Join(addr)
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
	succ, err := d.dht.FindSuccessor(d.dht.MakeKey([]byte(toId(u))))
	if err != nil {
		return err
	}

	if d.dht.IsLocal(succ) {
		return d.frontier.Put(u)
	} else {
		return d.createBatch(succ.Addr.String(), u)
	}
}

func (d *DistributedFrontier) checkKeys() {
	repartitioned := make(map[string][]string)
	d.frontier.qmMu.Lock()
	for k, q := range d.frontier.queueMap {
		succ, err := d.dht.FindSuccessor(d.dht.MakeKey([]byte(k)))
		if err != nil {
			continue
		}

		if !d.dht.IsLocal(succ) && !q.IsEmpty() {
			if keys, ok := repartitioned[succ.Addr.String()]; ok {
				keys = append(keys, k)
				repartitioned[succ.Addr.String()] = keys
			} else {
				repartitioned[succ.Addr.String()] = []string{k}
			}
		}
	}
	d.frontier.qmMu.Unlock()

	d.logger.Infof("Found %d conflicting keys", len(repartitioned))

	for k, v := range repartitioned {
		go d.sendKeysLock(k, v)

		go func(v []string) {
			s, err := d.peer.Dial(k, LOCK_NOTIFY)
			if err != nil {
				d.logger.Errorf("Error opening stream: %s", err.Error())
				return
			}

			for _, e := range v {
				<-d.frontier.NotifyOnEnd(e)
				err = d.sendKeyNotify(s, e)
				if err != nil {
					return
				}
			}
			s.Close()
		}(v)
	}
}

func (d *DistributedFrontier) sendKeyNotify(s *p2p.Stream, key string) error {
	bloom, err := d.frontier.bloom.getBloom(key)
	if err != nil {
		return err
	}

	notification := &pb.KeyLockNotification{
		Key:   key,
		Bloom: bloom,
	}

	d.logger.Logw(zapcore.InfoLevel,
		"Finished processing key, notifying node.",
		"key", key,
	)

	data, err := proto.Marshal(notification)
	if err != nil {
		return err
	}

	err = s.Send(p2p.MsgFromBytes(data))
	if err != nil {
		d.logger.Errorw("Error writing to stream",
			"error", err.Error())
		return err
	}

	return nil
}

func (d *DistributedFrontier) keyLockNotifyHandler(ctx p2p.Context, s *p2p.Stream) {
	for {
		msg, err := s.Recv()
		if err != nil {
			return
		}

		req, err := io.ReadAll(msg.Body())
		if err != nil {
			return
		}
		d.logger.Info("Received unlock")
		notif := &pb.KeyLockNotification{}
		if err := proto.Unmarshal(req, notif); err != nil {
			return
		}

		d.logger.Infof("Unlocking key: %s", notif.Key)
		d.frontier.setQueueLock(notif.Key, false)
		d.frontier.bloom.setBloom(notif.Key, notif.Bloom)
	}
}

func (d *DistributedFrontier) sendKeysLock(node string, keys []string) error {
	req := &pb.UrlBatch{
		Url: keys,
	}

	data, err := proto.Marshal(req)
	if err != nil {
		return err
	}

	request := p2p.MsgFromBytes(data)

	s, err := d.peer.Dial(node, KEYS_LOCK)
	if err != nil {
		return err
	}
	defer s.Close()

	res, err := p2p.NewRpc(s).Request(request)
	if err != nil {
		return err
	}

	p, err := io.ReadAll(res.Body())
	if err != nil {
		return err
	}

	if res.Status() != 0 {
		return errors.New(fmt.Sprintf("Remote node error: %s", string(p)))
	}

	return nil
}

func (d *DistributedFrontier) keysLockHandler(ctx p2p.Context, req p2p.Request) p2p.Response {
	p, err := io.ReadAll(req.Body())
	if err != nil {
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}
	keys := &pb.UrlBatch{}
	if err := proto.Unmarshal(p, keys); err != nil {
		return p2p.Status(1, bytes.NewReader([]byte(err.Error())))
	}

	for _, e := range keys.Url {
		d.logger.Infof("Locking key: %s", e)
		d.frontier.setQueueLock(e, true)
	}
	return p2p.Status(0, bytes.NewBuffer([]byte{}))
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

func (d *DistributedFrontier) createBatch(node string, u *url.URL) error {
	d.batchMu.Lock()
	defer d.batchMu.Unlock()

	batch, ok := d.batches[node]

	if !ok {
		batch = make([]string, 0)
	}

	batch = append(batch, u.String())
	d.batches[node] = batch
	return nil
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

	go func() {
		t := time.Tick(time.Duration(d.opts.checkKeysPeriodMs) * time.Millisecond)
		for {
			select {
			case <-t:
				d.checkKeys()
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
		d.logger.Infof("Sending batch to node %s", k)

		err := d.writeBatch(k, v)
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

	fmt.Printf("\nLENGTH OF BATCH: %d\n", len(batchBytes))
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

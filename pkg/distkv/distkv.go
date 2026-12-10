package distkv

import (
	"context"
	"time"

	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/distkv/ae"
	"github.com/xunterr/aracno/pkg/distkv/ae/aerpc"
	"github.com/xunterr/aracno/pkg/distkv/backend"
	"github.com/xunterr/aracno/pkg/distkv/backend/backendrpc"
	"github.com/xunterr/aracno/pkg/distkv/xfer"
	p2p "github.com/xunterr/aracno/pkg/net"
	"github.com/xunterr/aracno/pkg/storage"
	"go.uber.org/zap"
)

type DistKVOpts struct {
	Logger *zap.Logger
	Rpc    *p2p.Peer

	Cluster  cluster.Cluster
	Resolver cluster.RingResolver

	// optional; default: timed scheduler (15min)
	Scheduler backend.RecordScheduler
	// optional: if not set, db will be created in DbPath
	Db     storage.DB
	DbPath string
	// optional; default: RocksDb only
	SSTWriter xfer.SSTWriterFunc

	// optional: set to enable anti-entropy
	AntiEntropyConfig *AntiEntropyConfig

	Tables []string
}

type AntiEntropyConfig struct {
	// The number of nodes to run anti-entropy on
	Range int
	// Time between anti-entropy jobs
	Period time.Duration
}

func Bootstrap(opts DistKVOpts) (*Coordinator, error) {
	if opts.Scheduler == nil {
		opts.Scheduler = backend.NewTimedScheduler(15 * time.Minute)
	}
	if opts.Db == nil {
		db, err := backend.OpenRocks(opts.DbPath, opts.Tables)
		if err != nil {
			return nil, err
		}
		opts.Db = db
		opts.SSTWriter = func(t string) (storage.SSTableWriter, error) {
			return db.SSTWriter(storage.RdbSSTWriterOpts{
				Overwrite: true,
				Table:     t,
				TmpPath:   "/tmp",
			})
		}
	}

	localBackend := backend.NewBackend(opts.Logger, opts.Db, opts.Scheduler)
	backendrpc.Handle(opts.Rpc, localBackend)

	remoteBackend := func(node cluster.Node) backend.Backend {
		return backendrpc.NewRemote(node, opts.Rpc)
	}

	if opts.AntiEntropyConfig != nil {
		err := bootstrapAE(localBackend, opts)
		if err != nil {
			return nil, err
		}
	}

	return &Coordinator{
		local:   localBackend,
		remote:  remoteBackend,
		cluster: opts.Cluster,
		logger:  opts.Logger,
	}, nil
}

func bootstrapAE(backend backend.LocalBackend, opts DistKVOpts) error {
	x := xfer.NewXfer(xfer.XferOpts{
		Logger:    opts.Logger,
		Peer:      opts.Rpc,
		Ingester:  opts.Db,
		SSTWriter: opts.SSTWriter,
	})
	x.Handle(opts.Rpc)

	ae := ae.NewAntiEntropy(ae.AntiEntropyOpts{
		Logger:   opts.Logger,
		Cluster:  opts.Cluster,
		Resolver: opts.Resolver,
		N:        opts.AntiEntropyConfig.Range,
		Schema:   ae.Schema{Tables: opts.Tables},
		Backend:  backend,
		ResolveTree: func(node cluster.Node, tc ae.TreeConf) (ae.MerkleTree, error) {
			return aerpc.NewRemoteTree(opts.Rpc, node, tc)
		},
		ResolveXfer: func(node cluster.Node) xfer.Client {
			return x.Client(node)
		},
	})
	aerpc.Handle(opts.Rpc, opts.Logger, ae)
	ae.Run(context.Background(), opts.AntiEntropyConfig.Period)
	return nil
}

package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof"
	"net/netip"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/linxGnu/grocksdb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/xunterr/aracno/internal/distkvclient"
	"github.com/xunterr/aracno/internal/fetcher"
	"github.com/xunterr/aracno/internal/filter"
	"github.com/xunterr/aracno/internal/frontier"
	"github.com/xunterr/aracno/internal/warc"
	"github.com/xunterr/aracno/pkg/cluster"
	"github.com/xunterr/aracno/pkg/cluster/swim"
	"github.com/xunterr/aracno/pkg/distkv"
	"github.com/xunterr/aracno/pkg/distkv/backend"
	"github.com/xunterr/aracno/pkg/distkv/types"
	p2p "github.com/xunterr/aracno/pkg/net"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	total = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_processed_total",
		Help: "The total number of processed pages.",
	})

	totalGood = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crawler_processed_total_good",
		Help: "The total number of 200 OK processed pages.",
	})

	defaultLogger = initLogger(zapcore.DebugLevel)
)

func initLogger(level zapcore.Level) *zap.Logger {
	conf := zap.NewProductionEncoderConfig()
	conf.EncodeTime = zapcore.ISO8601TimeEncoder
	encoder := zapcore.NewConsoleEncoder(conf)
	base := zapcore.NewCore(encoder, zapcore.AddSync(os.Stdout), level)
	core := zapcore.NewSamplerWithOptions(
		base,
		time.Second*15,
		1,
		0,
	)
	l := zap.New(core)
	return l
}

func dumpDb() {
	rdb, err := backend.OpenRocks("data", []string{"default", "queues", "blooms"})
	defer rdb.Close()
	if err != nil {
		panic(err)
	}
	t, err := rdb.Table("queues")
	if err != nil {
		panic(err)
	}
	it := t.Iter()
	for it.First(); it.Valid(); it.Next() {
		key, kok := it.Key()
		val, vok := it.Value()
		if !kok || !vok || len(key) < 17 {
			continue
		}
		fmt.Printf("%v\n", val)
	}
}

func readSeed(path string) ([]*url.URL, error) {
	dat, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	scanner := bufio.NewScanner(dat)
	urls := []*url.URL{}

	for scanner.Scan() {
		url, err := url.Parse(scanner.Text())
		if err != nil {
			return urls, err
		}

		urls = append(urls, url)
	}
	return urls, nil
}

func runMetrics() {
	log := defaultLogger.Sugar()
	http.Handle("/metrics", promhttp.Handler())
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatal(err)
	}

	port := ln.Addr().(*net.TCPAddr).Port
	log.Infof("=== Metrics endpoint: http://localhost:%d/metrics ===", port)

	log.Fatalln(http.Serve(ln, nil))
}

func quicktest(p *distkv.Proxy, port int) {
	var own byte
	if port == 6767 {
		own = 1
	}
	go quicktest_write(p, []byte{own})
	quicktest_read(p, []byte{0}, []byte{1})
}

func quicktest_write(p *distkv.Proxy, k []byte) {
	var i byte
	for {
		time.Sleep(5 * time.Second)
		res, err := p.Write(distkv.DefaultKey([]byte("123")), map[string][]distkv.Op{
			"default": []distkv.Op{distkv.Put(k, types.NewRegister([]byte{i}))},
		})
		if err != nil || len(res.Errs) != 0 {
			println(errors.Join(err, res.Err()).Error())
			continue
		}
		i++
	}
}

func quicktest_read(p *distkv.Proxy, k ...[]byte) {
	for {
		time.Sleep(5 * time.Second)
		res, err := p.Read(
			distkv.DefaultKey([]byte("123")),
			map[string]distkv.Selector{
				"default": distkv.Keys(k...),
			},
		)
		if err != nil || len(res.Errs) != 0 {
			println(errors.Join(err, res.Err()).Error())
			continue
		}
		fmt.Printf("READ: %v\n", res)
	}
}

func main() {
	var wg sync.WaitGroup
	wg.Add(1)

	defer defaultLogger.Sync()
	logger := defaultLogger.Sugar()

	conf, err := ReadConf()
	if err != nil {
		logger.Fatalln(err)
	}

	go runMetrics()

	t := p2p.NewTcpTransport()
	peer := p2p.NewPeer(t)

	go func() {
		logger.Fatal(peer.Run(conf.Distributed.Addr))
	}()

	addr, err := netip.ParseAddrPort(conf.Distributed.Addr)
	if err != nil {
		logger.Fatalln(err.Error())
	}

	uuid := uuid.New()
	id, _ := uuid.MarshalBinary()

	udp, err := p2p.ListenUDP(net.UDPAddrFromAddrPort(addr))
	if err != nil {
		logger.Fatalln(err.Error())
	}

	clust, err := swim.NewSwimCluster(swim.SelfInfo{
		Id:   id,
		Addr: addr,
	}, swim.WithTransport(swim.NewTransport(peer, udp, int(addr.Port()))))
	if err != nil {
		logger.Fatalf("Failed to init cluster: %s", err.Error())
	}

	portBytes := binary.BigEndian.AppendUint16(make([]byte, 0, 4), addr.Port())
	clust.SetMeta(portBytes)
	if conf.Distributed.Bootstrap != "" {
		bootstrapAddr, err := netip.ParseAddrPort(conf.Distributed.Bootstrap)
		if err != nil {
			logger.Fatalln(err.Error())
		}
		err = clust.Join(bootstrapAddr)
		if err != nil {
			logger.Fatalf("Failed to join a cluster: %s", err.Error())
		}
	}

	ring := cluster.NewRing(clust, cluster.UseDefaultPositioner(byte(conf.Distributed.VnodeNum)))
	resolver := cluster.NewPartitionedRingResolver(ring, 128)
	coord, err := distkv.Bootstrap(distkv.DistKVOpts{
		Logger: defaultLogger,
		Rpc:    peer,

		Cluster:  clust,
		Resolver: resolver,

		DbPath: "data",
		Tables: []string{"default", "blooms", "queues"},
	})
	if err != nil {
		logger.Fatalf("Failed to bootstrap a distributed kv: %s", err.Error())
	}

	planner := distkv.NewPlanner(resolver, 3, 2, 2)

	proxy := distkv.NewProxy(defaultLogger, coord, planner, clust, peer)
	quicktest(proxy, int(addr.Port()))
	return
	frontier := makeFrontier(defaultLogger, conf, proxy, clust, resolver, peer)

	urls, err := readSeed(conf.Seed)
	if err != nil {
		logger.Errorf("Can't parse URL seed list: %s", err.Error())
	}

	for _, u := range urls {
		err = frontier.Put(u)
		if err != nil {
			logger.Errorln(err)
		}
	}

	fetcher := fetcher.NewDefaultFetcher(time.Duration(conf.Politeness.TimeoutMs) * time.Millisecond)
	fc := filter.NewFilterChain()
	fc.Append(filter.NewRobotsFilter(fetcher, 64), filter.NewRegexFilter(conf.CrawlScope))

	processed := make(chan result, 32)
	toProcess := make(chan resource, 32)

	warcWriter := warc.NewWarcWriter("data/warc/")

	worker := &Worker{
		fetcher:     fetcher,
		in:          toProcess,
		out:         processed,
		warcWriter:  warcWriter,
		maxPageSize: 100 * 1024 * 1024,
		filterChain: fc,
	}
	worker.runN(context.Background(), &wg, 512)
	loop(logger, processed, toProcess, frontier)

	wg.Wait()
}

func makeFrontier(
	logger *zap.Logger,
	conf *Config,
	proxy *distkv.Proxy,
	clust cluster.Cluster,
	resolver cluster.RingResolver,
	peer *p2p.Peer,
) frontier.Frontier {
	l := logger.Sugar()
	qp, err := newDistQp(proxy)
	if err != nil {
		panic(err.Error())
	}

	opts := []frontier.BfFrontierOption{}
	if conf.Politeness.DefaultSessionBudget > 0 {
		opts = append(opts, frontier.WithSessionBudget(conf.Politeness.DefaultSessionBudget))
	}
	if conf.Politeness.Multiplier > 0 {
		opts = append(opts, frontier.WithPolitenessMultiplier(conf.Politeness.Multiplier))
	}
	if conf.Politeness.MaxActiveQueues > 0 {
		opts = append(opts, frontier.WithMaxActiveQueues(conf.Politeness.MaxActiveQueues))
	}

	s := distkvclient.NewSet[*types.Bloom](proxy, "blooms")
	bloomStorage := frontier.NewDefaultBloomStorage(s, types.NewBloom)
	base := frontier.NewBfFrontier(qp, bloomStorage, opts...)

	var distOpts []frontier.DistributedOption
	if conf.Distributed.BatchPeriodMs > 0 {
		distOpts = append(distOpts, frontier.WithBatchPeriod(conf.Distributed.BatchPeriodMs))
	}

	frontier, err := frontier.NewDistributed(logger, peer,
		base, clust, resolver, distOpts...)

	if err != nil {
		l.Fatalf("Failed to init frontier: %s", err.Error())
		return nil
	}

	return frontier
}

func getDbOpts() *grocksdb.Options {
	bbto := grocksdb.NewDefaultBlockBasedTableOptions()
	bbto.SetBlockCache(grocksdb.NewLRUCache(5 << 30))
	opts := grocksdb.NewDefaultOptions()
	opts.SetBlockBasedTableFactory(bbto)
	opts.SetCreateIfMissing(true)
	opts.SetCreateIfMissingColumnFamilies(true)
	return opts
}

func loop(logger *zap.SugaredLogger, processed chan result, urls chan resource, frontier frontier.Frontier) {
	go func() {
		for r := range processed {
			total.Inc()
			if r.err != nil {
				if r.err != ErrCrawlForbidden {
					logger.Errorf("Error processing url: %s - %s", r.url, r.err)
				}

				if _, isReqErr := r.err.(*RequestError); isReqErr {
					frontier.MarkFailed(r.url)
				} else {
					frontier.MarkProcessed(r.url)
				}
				continue
			}

			totalGood.Inc()
			for _, u := range r.links {
				err := frontier.Put(u)
				if err != nil {
					logger.Errorln(err.Error())
				}
			}
			frontier.MarkSuccessful(r.url, r.ttr)
		}
	}()

	for {
		url, accessAt, err := frontier.Get()
		if err != nil {
			logger.Errorf(err.Error())
			continue
		}

		urls <- resource{
			u:  url,
			at: accessAt,
		}
	}
}

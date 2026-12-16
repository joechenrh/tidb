// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package driver

import (
	"context"
	"crypto/tls"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metaservice"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/util/diagclient"
	"github.com/pingcap/tidb/pkg/util/logutil"
	tikvcfg "github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/oracle/oracles"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
)

const (
	keyspaceIDMetadataKey      = "tikv-keyspace-id"
	sharedOracleUpdateInterval = 2 * time.Second
)

// ClusterTransport shares physical caches and connections across the pod's keyspaces.
type ClusterTransport struct {
	tlsConfig    *tls.Config
	pdCli        pd.Client
	pdHTTPCli    pdhttp.Client
	clusterID    uint64
	rpcClient    tikv.Client
	regionCache  *tikv.RegionCache
	oracle       oracle.Oracle
	safeTS       *tikv.SharedSafeTSCache
	metaInfoByKS map[string]*metaservice.Info // protected by mc
	opening      map[string]chan struct{}     // protected by mc
	closed       atomic.Bool
}

// NewClusterTransport connects to one PD cluster.
func NewClusterTransport(pdAddrs []string, sec tikvcfg.Security, pdOpts ...opt.ClientOption) (*ClusterTransport, error) {
	tlsConfig, err := sec.ToTLSConfig()
	if err != nil {
		return nil, errors.Trace(err)
	}

	var d TiKVDriver
	d.setDefaultAndOptions()
	opts := append(d.pdClientOptions(), pdOpts...)
	if diagnosticmode.Enabled() {
		opts = append(opts, diagclient.PDClientOption())
	}
	// A shared PD client uses API V1 context at the transport layer; per-keyspace
	// CodecPDClient wrappers handle API V2 keyspace metadata and key prefixing.
	rawPDCli, err := pd.NewClientWithAPIContext(
		context.Background(),
		pd.NewAPIContextV1(),
		"tidb-shared-transport",
		pdAddrs,
		pd.SecurityOption{
			CAPath:   sec.ClusterSSLCA,
			CertPath: sec.ClusterSSLCert,
			KeyPath:  sec.ClusterSSLKey,
		},
		opts...,
	)
	if err != nil {
		return nil, errors.Trace(err)
	}
	pdCli := util.InterceptedPDClient{Client: rawPDCli}
	clusterID := pdCli.GetClusterID(context.Background())

	pdHTTPCli := pdhttp.NewClientWithServiceDiscovery(
		"tidb-shared-transport",
		pdCli.GetServiceDiscovery(),
		pdhttp.WithTLSConfig(tlsConfig),
		pdhttp.WithMetrics(metrics.PDAPIRequestCounter, metrics.PDAPIExecutionHistogram),
	)

	// Create a codec-free RPCClient so keyspaceCodecClient wrappers can encode
	// requests per keyspace while sharing the single underlying TiKV gRPC pool.
	rpcClient := diagclient.WrapKV(tikv.NewRPCClient(
		tikv.WithSecurity(sec),
	))

	regionCache := tikv.NewSharedRegionCache(pdCli, rpcClient)
	sharedOracle, err := oracles.NewPdOracle(pdCli, &oracles.PDOracleOptions{
		UpdateInterval: sharedOracleUpdateInterval,
	})
	if err != nil {
		regionCache.Close()
		pdHTTPCli.Close()
		_ = rpcClient.Close()
		pdCli.Close()
		return nil, errors.Trace(err)
	}
	safeTS := tikv.NewSharedSafeTSCache(pdCli, pdHTTPCli, rpcClient, regionCache)

	tr := &ClusterTransport{
		tlsConfig:    tlsConfig,
		pdCli:        pdCli,
		pdHTTPCli:    pdHTTPCli,
		clusterID:    clusterID,
		rpcClient:    rpcClient,
		regionCache:  regionCache,
		oracle:       sharedOracle,
		safeTS:       safeTS,
		metaInfoByKS: make(map[string]*metaservice.Info),
		opening:      make(map[string]chan struct{}),
	}
	logutil.BgLogger().Info("created shared TiKV/PD cluster transport and region cache", zap.Uint64("clusterID", clusterID))
	return tr, nil
}

func (tr *ClusterTransport) getMetaServiceInfo(codec tikv.Codec) (*metaservice.Info, error) {
	ks := string(codec.GetKeyspace())
	mc.Lock()
	cached, ok := tr.metaInfoByKS[ks]
	mc.Unlock()
	if ok {
		return cached, nil
	}

	info, err := metaservice.FetchInfo(
		context.Background(), tr.pdCli, codec.GetKeyspaceMeta(),
	)
	if err != nil {
		return nil, errors.Trace(err)
	}
	mc.Lock()
	tr.metaInfoByKS[ks] = info
	mc.Unlock()
	return info, nil
}

func newKeyspaceRPCClient(shared tikv.Client, codec tikv.Codec) *keyspaceCodecClient {
	return &keyspaceCodecClient{
		shared:        shared,
		codec:         codec,
		keyspaceIDStr: strconv.FormatUint(uint64(codec.GetKeyspaceID()), 10),
	}
}

// Close releases the transport after its keyspace stores have closed.
func (tr *ClusterTransport) Close() {
	if !tr.closed.CompareAndSwap(false, true) {
		return
	}
	tr.safeTS.Close()
	tr.oracle.Close()
	tr.regionCache.Close()
	tr.pdHTTPCli.Close()
	if err := tr.rpcClient.Close(); err != nil {
		logutil.BgLogger().Warn("failed to close shared TiKV RPC client", zap.Error(err))
	}
	tr.pdCli.Close()
}

// nonClosingPDClient prevents closing a shared pd.Client when an individual
// keyspace KVStore is evicted or closed.
type nonClosingPDClient struct {
	pd.Client
}

func (nonClosingPDClient) Close() {}

func (c nonClosingPDClient) WithCallerComponent(comp caller.Component) pd.Client {
	return nonClosingPDClient{Client: c.Client.WithCallerComponent(comp)}
}

// keyspaceCodecClient wraps a shared codec-free tikv.Client with per-keyspace
// API v2 request/response encoding and tikv-keyspace-id gRPC metadata.
// Closing a keyspaceCodecClient is a no-op on the shared underlying gRPC pool.
type keyspaceCodecClient struct {
	shared        tikv.Client
	codec         tikv.Codec
	keyspaceIDStr string
}

func (c *keyspaceCodecClient) attachMetadata(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, keyspaceIDMetadataKey, c.keyspaceIDStr)
}

func (c *keyspaceCodecClient) SendRequest(
	ctx context.Context,
	addr string,
	req *tikvrpc.Request,
	timeout time.Duration,
) (*tikvrpc.Response, error) {
	ctx = c.attachMetadata(ctx)
	encodedReq, err := c.codec.EncodeRequest(req)
	if err != nil {
		return nil, err
	}
	resp, err := c.shared.SendRequest(ctx, addr, encodedReq, timeout)
	if err != nil {
		return nil, err
	}
	return c.codec.DecodeResponse(encodedReq, resp)
}

func (c *keyspaceCodecClient) SendRequestAsync(
	ctx context.Context,
	addr string,
	req *tikvrpc.Request,
	cb async.Callback[*tikvrpc.Response],
) {
	ctx = c.attachMetadata(ctx)
	encodedReq, err := c.codec.EncodeRequest(req)
	if err != nil {
		cb.Invoke(nil, err)
		return
	}
	wrappedCB := async.NewCallback(cb.Executor(), func(resp *tikvrpc.Response, err error) {
		if err != nil {
			cb.Invoke(nil, err)
			return
		}
		decodedResp, decErr := c.codec.DecodeResponse(encodedReq, resp)
		cb.Invoke(decodedResp, decErr)
	})
	c.shared.SendRequestAsync(ctx, addr, encodedReq, wrappedCB)
}

func (*keyspaceCodecClient) Close() error {
	return nil
}

func (c *keyspaceCodecClient) CloseAddr(addr string) error {
	return c.shared.CloseAddr(addr)
}

func (*keyspaceCodecClient) SetEventListener(tikv.ClientEventListener) {
	// Health feedback events are delivered directly from the shared RPCClient
	// to the single cluster-wide shared RegionCache.
}

// OpenKeyspaceStore opens a tenant store with GC delegated to external workers.
func (tr *ClusterTransport) OpenKeyspaceStore(keyspaceName string, opts ...Option) (kv.Storage, error) {
	if keyspaceName == "" {
		return nil, errors.New("keyspace name must not be empty")
	}
	var d TiKVDriver
	d.setDefaultAndOptions(opts...)
	uuid := "tikv-" + strconv.FormatUint(tr.clusterID, 10) + "/" + keyspaceName
	key := storeKey{uuid: uuid, transport: tr}
	for {
		mc.Lock()
		if store := mc.cache[key]; store != nil {
			mc.Unlock()
			return store, nil
		}
		if done := tr.opening[keyspaceName]; done != nil {
			mc.Unlock()
			<-done
			continue
		}
		done := make(chan struct{})
		tr.opening[keyspaceName] = done
		mc.Unlock()

		store, err := tr.openKeyspaceStore(key, keyspaceName, &d)
		mc.Lock()
		if err == nil {
			mc.cache[key] = store
		}
		delete(tr.opening, keyspaceName)
		close(done)
		mc.Unlock()
		if err != nil {
			return nil, err
		}
		return store, nil
	}
}

func (tr *ClusterTransport) openKeyspaceStore(key storeKey, keyspaceName string, d *TiKVDriver) (*tikvStore, error) {
	pdClient, err := tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, nonClosingPDClient{Client: tr.pdCli}, keyspaceName)
	if err != nil {
		return nil, errors.Trace(err)
	}
	codec := pdClient.GetCodec()
	metaServiceInfo, err := tr.getMetaServiceInfo(codec)
	if err != nil {
		return nil, errors.Trace(err)
	}

	// PD serves transaction safe points without a per-keyspace etcd connection.
	spkv := tikv.NewMockSafePointKV()
	ksRPCClient := newKeyspaceRPCClient(tr.rpcClient, codec)
	kvOpts := []tikv.Option{
		tikv.WithSharedRegionCache(tr.regionCache),
		tikv.WithSharedOracle(tr.oracle),
		tikv.WithSharedSafeTS(tr.safeTS),
		tikv.WithSharedPDHTTPClient(tr.pdHTTPCli),
		tikv.WithLazyTxnSafePoint(),
	}
	s, err := tikv.NewKVStore(
		key.uuid,
		pdClient,
		spkv,
		&injectTraceClient{Client: ksRPCClient},
		kvOpts...,
	)
	if err != nil {
		_ = spkv.Close()
		return nil, errors.Trace(err)
	}

	if d.txnLocalLatches.Enabled {
		s.EnableTxnLocalLatches(d.txnLocalLatches.Capacity)
	}
	return buildTiKVStore(s, tr.tlsConfig, true, codec, tr.clusterID, keyspaceName, metaServiceInfo, key)
}

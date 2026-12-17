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
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metaservice"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/util/diagclient"
	"github.com/pingcap/tidb/pkg/util/logutil"
	tikvcfg "github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
)

const (
	defaultSharedMaxCachedRegions = 100_000
	keyspaceIDMetadataKey         = "tikv-keyspace-id"
	sharedOracleUpdateInterval    = 2 * time.Second
)

// ClusterTransport shares physical caches and connections across the pod's keyspaces.
type ClusterTransport struct {
	tlsConfig *tls.Config
	cluster   *tikv.SharedCluster
	clusterID uint64

	mu      sync.Mutex
	stores  map[string]*tikvStore
	opening map[string]chan struct{} // nil after Close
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

	cluster, err := tikv.NewSharedCluster(pdCli, pdHTTPCli, rpcClient, sharedOracleUpdateInterval,
		tikv.WithMaxCachedRegions(defaultSharedMaxCachedRegions))
	if err != nil {
		return nil, errors.Trace(err)
	}
	tr := &ClusterTransport{
		tlsConfig: tlsConfig,
		cluster:   cluster,
		clusterID: clusterID,
		stores:    make(map[string]*tikvStore),
		opening:   make(map[string]chan struct{}),
	}
	logutil.BgLogger().Info("created shared TiKV/PD cluster transport and region cache", zap.Uint64("clusterID", clusterID))
	return tr, nil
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
	tr.mu.Lock()
	tr.opening = nil
	tr.stores = nil
	tr.mu.Unlock()
	if err := tr.cluster.Close(); err != nil {
		logutil.BgLogger().Warn("failed to close shared TiKV cluster", zap.Error(err))
	}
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
	for {
		tr.mu.Lock()
		if tr.opening == nil {
			tr.mu.Unlock()
			return nil, errors.New("cluster transport is closed")
		}
		if store := tr.stores[keyspaceName]; store != nil {
			tr.mu.Unlock()
			return store, nil
		}
		if done := tr.opening[keyspaceName]; done != nil {
			tr.mu.Unlock()
			<-done
			continue
		}
		done := make(chan struct{})
		tr.opening[keyspaceName] = done
		tr.mu.Unlock()

		store, err := tr.openKeyspaceStore(keyspaceName, &d)
		tr.mu.Lock()
		closed := tr.opening == nil
		if err == nil && !closed {
			tr.stores[keyspaceName] = store
		}
		delete(tr.opening, keyspaceName)
		close(done)
		tr.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if closed {
			_ = store.Close()
			return nil, errors.New("cluster transport is closed")
		}
		return store, nil
	}
}

func (tr *ClusterTransport) removeStore(name string, store *tikvStore) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.stores[name] == store {
		delete(tr.stores, name)
	}
}

func (tr *ClusterTransport) openKeyspaceStore(keyspaceName string, d *TiKVDriver) (*tikvStore, error) {
	pdClient, err := tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, tr.cluster.PDClient(), keyspaceName)
	if err != nil {
		return nil, errors.Trace(err)
	}
	codec := pdClient.GetCodec()
	metaServiceInfo, err := metaservice.FetchInfo(context.Background(), tr.cluster.PDClient(), codec.GetKeyspaceMeta())
	if err != nil {
		return nil, errors.Trace(err)
	}

	ksRPCClient := newKeyspaceRPCClient(tr.cluster.RPCClient(), codec)
	uuid := "tikv-" + strconv.FormatUint(tr.clusterID, 10) + "/" + keyspaceName
	s, err := tr.cluster.OpenKeyspaceStore(uuid, pdClient, &injectTraceClient{Client: ksRPCClient})
	if err != nil {
		return nil, errors.Trace(err)
	}

	if d.txnLocalLatches.Enabled {
		s.EnableTxnLocalLatches(d.txnLocalLatches.Capacity)
	}
	store, err := buildTiKVStore(s, tr.tlsConfig, true, codec, tr.clusterID, keyspaceName, metaServiceInfo)
	if err != nil {
		return nil, err
	}
	store.onClose = func() { tr.removeStore(keyspaceName, store) }
	return store, nil
}

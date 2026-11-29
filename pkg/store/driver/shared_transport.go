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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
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
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
)

const keyspaceIDMetadataKey = "tikv-keyspace-id"

// sharedClusterTransport pools a single PD client and a single codec-free TiKV
// RPCClient across all keyspaces targeting the same PD cluster. Each keyspace
// creates only a thin keyspaceCodecClient and CodecPDClient wrapper, avoiding
// O(N_keyspaces) gRPC connection pools and PD watcher goroutines.
type sharedClusterTransport struct {
	key          string
	pdAddrs      []string
	pdCli        pd.Client
	clusterID    uint64
	rpcClient    tikv.Client
	eventFanout  *fanoutClientEventListener
	metaMu       sync.RWMutex
	metaInfoByKS map[string]*metaservice.Info
	nextViewID   atomic.Uint64
	closed       atomic.Bool
}

var sharedTransports struct {
	sync.Mutex
	byKey map[string]*sharedClusterTransport
}

func init() {
	sharedTransports.byKey = make(map[string]*sharedClusterTransport)
}

func sharedTransportKey(pdAddrs []string, sec tikvcfg.Security) string {
	sorted := slices.Clone(pdAddrs)
	slices.Sort(sorted)
	return strings.Join(sorted, ",") + "|" + sec.ClusterSSLCA + "|" + sec.ClusterSSLCert + "|" + sec.ClusterSSLKey
}

func getOrCreateSharedTransport(
	pdAddrs []string,
	sec tikvcfg.Security,
	pdOpts []opt.ClientOption,
) (*sharedClusterTransport, error) {
	key := sharedTransportKey(pdAddrs, sec)

	sharedTransports.Lock()
	defer sharedTransports.Unlock()

	if tr, ok := sharedTransports.byKey[key]; ok && !tr.closed.Load() {
		return tr, nil
	}

	opts := slices.Clone(pdOpts)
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

	// Create a codec-free RPCClient so keyspaceCodecClient wrappers can encode
	// requests per keyspace while sharing the single underlying TiKV gRPC pool.
	rpcClient := diagclient.WrapKV(tikv.NewRPCClient(
		tikv.WithSecurity(sec),
	))
	fanout := newFanoutClientEventListener()
	rpcClient.SetEventListener(fanout)

	tr := &sharedClusterTransport{
		key:          key,
		pdAddrs:      slices.Clone(pdAddrs),
		pdCli:        pdCli,
		clusterID:    clusterID,
		rpcClient:    rpcClient,
		eventFanout:  fanout,
		metaInfoByKS: make(map[string]*metaservice.Info),
	}
	sharedTransports.byKey[key] = tr
	logutil.BgLogger().Info("created shared TiKV/PD cluster transport",
		zap.Uint64("clusterID", clusterID),
		zap.Strings("pdAddrs", pdAddrs))
	return tr, nil
}

func (tr *sharedClusterTransport) getMetaServiceInfo(codec tikv.Codec) (*metaservice.Info, []string, error) {
	ks := string(codec.GetKeyspace())
	tr.metaMu.RLock()
	cached, ok := tr.metaInfoByKS[ks]
	tr.metaMu.RUnlock()
	if ok {
		return cached, cached.GroupAddrs(), nil
	}

	info, groupAddrs, err := metaservice.GetInfoAndGroupAddrs(
		context.Background(), tr.pdCli, codec.GetKeyspaceMeta(),
	)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	tr.metaMu.Lock()
	tr.metaInfoByKS[ks] = info
	tr.metaMu.Unlock()
	return info, groupAddrs, nil
}

func (tr *sharedClusterTransport) newKeyspaceRPCClient(codec tikv.Codec) *keyspaceCodecClient {
	viewID := tr.nextViewID.Add(1)
	var ksIDStr string
	if codec != nil && codec.GetAPIVersion() == kvrpcpb.APIVersion_V2 {
		ksIDStr = strconv.FormatUint(uint64(codec.GetKeyspaceID()), 10)
	}
	return &keyspaceCodecClient{
		viewID:        viewID,
		shared:        tr.rpcClient,
		fanout:        tr.eventFanout,
		codec:         codec,
		keyspaceIDStr: ksIDStr,
	}
}

func (tr *sharedClusterTransport) close() {
	if !tr.closed.CompareAndSwap(false, true) {
		return
	}
	if tr.rpcClient != nil {
		if err := tr.rpcClient.Close(); err != nil {
			logutil.BgLogger().Warn("failed to close shared TiKV RPC client", zap.Error(err))
		}
	}
	if tr.pdCli != nil {
		tr.pdCli.Close()
	}
}

// CloseSharedTransports closes all pooled shared PD/TiKV transports. It should
// be called only during server shutdown after all keyspace stores have closed.
func CloseSharedTransports() {
	sharedTransports.Lock()
	transports := make([]*sharedClusterTransport, 0, len(sharedTransports.byKey))
	for k, tr := range sharedTransports.byKey {
		transports = append(transports, tr)
		delete(sharedTransports.byKey, k)
	}
	sharedTransports.Unlock()

	for _, tr := range transports {
		tr.close()
	}
}

// SharedTransportCount returns the number of active shared cluster transports.
func SharedTransportCount() int {
	sharedTransports.Lock()
	defer sharedTransports.Unlock()
	return len(sharedTransports.byKey)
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

// fanoutClientEventListener fans out TiKV health feedback events from a single
// shared RPCClient to all currently active keyspace RegionCaches.
type fanoutClientEventListener struct {
	mu        sync.RWMutex
	listeners map[uint64]tikv.ClientEventListener
}

func newFanoutClientEventListener() *fanoutClientEventListener {
	return &fanoutClientEventListener{
		listeners: make(map[uint64]tikv.ClientEventListener),
	}
}

func (f *fanoutClientEventListener) set(id uint64, l tikv.ClientEventListener) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if l == nil {
		delete(f.listeners, id)
		return
	}
	f.listeners[id] = l
}

func (f *fanoutClientEventListener) remove(id uint64) {
	f.mu.Lock()
	delete(f.listeners, id)
	f.mu.Unlock()
}

func (f *fanoutClientEventListener) OnHealthFeedback(feedback *kvrpcpb.HealthFeedback) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for _, l := range f.listeners {
		l.OnHealthFeedback(feedback)
	}
}

// keyspaceCodecClient wraps a shared codec-free tikv.Client with per-keyspace
// API v2 request/response encoding and tikv-keyspace-id gRPC metadata.
// Closing a keyspaceCodecClient detaches its event listener without closing
// the shared underlying gRPC connections.
type keyspaceCodecClient struct {
	viewID        uint64
	shared        tikv.Client
	fanout        *fanoutClientEventListener
	codec         tikv.Codec
	keyspaceIDStr string
}

func (c *keyspaceCodecClient) attachMetadata(ctx context.Context) context.Context {
	if c.keyspaceIDStr == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, keyspaceIDMetadataKey, c.keyspaceIDStr)
}

func (c *keyspaceCodecClient) SendRequest(
	ctx context.Context,
	addr string,
	req *tikvrpc.Request,
	timeout time.Duration,
) (*tikvrpc.Response, error) {
	ctx = c.attachMetadata(ctx)
	if c.codec == nil {
		return c.shared.SendRequest(ctx, addr, req, timeout)
	}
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
	if c.codec == nil {
		c.shared.SendRequestAsync(ctx, addr, req, cb)
		return
	}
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

func (c *keyspaceCodecClient) Close() error {
	if c.fanout != nil {
		c.fanout.remove(c.viewID)
	}
	return nil
}

func (c *keyspaceCodecClient) CloseAddr(addr string) error {
	return c.shared.CloseAddr(addr)
}

func (c *keyspaceCodecClient) SetEventListener(listener tikv.ClientEventListener) {
	if c.fanout != nil {
		c.fanout.set(c.viewID, listener)
	}
}

// openWithSharedTransport opens a keyspace store backed by a pooled
// sharedClusterTransport so multiple keyspaces share one PD client and one
// TiKV gRPC connection pool.
func (d *TiKVDriver) openWithSharedTransport(
	pdAddrsInConfigPath []string,
	disableGC bool,
	keyspaceName string,
) (resStore kv.Storage, err error) {
	tr, err := getOrCreateSharedTransport(pdAddrsInConfigPath, d.security, d.pdClientOptions())
	if err != nil {
		return nil, errors.Trace(err)
	}

	uuid := "tikv-" + strconv.FormatUint(tr.clusterID, 10) + "/" + keyspaceName
	if store, ok := mc.cache[uuid]; ok {
		return store, nil
	}

	tlsConfig, err := d.security.ToTLSConfig()
	if err != nil {
		return nil, errors.Trace(err)
	}

	sharedPD := nonClosingPDClient{Client: tr.pdCli}
	var pdClient *tikv.CodecPDClient
	if keyspaceName == "" {
		pdClient = tikv.NewCodecPDClient(tikv.ModeTxn, sharedPD)
	} else {
		pdClient, err = tikv.NewCodecPDClientWithKeyspace(tikv.ModeTxn, sharedPD, keyspaceName)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	codec := pdClient.GetCodec()
	metaServiceInfo, groupAddrs, err := tr.getMetaServiceInfo(codec)
	if err != nil {
		return nil, errors.Trace(err)
	}

	var spkv tikv.SafePointKV
	if disableGC {
		// In multi-keyspace frontend pool mode, GC is handled externally and PD 9.0+
		// serves txn safe points via gcStatesClient over the shared PD client.
		// Using MockSafePointKV avoids opening an extra etcd connection per keyspace.
		spkv = tikv.NewMockSafePointKV()
	} else {
		spkv, err = tikv.NewEtcdSafePointKV(groupAddrs, tlsConfig)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	ksRPCClient := tr.newKeyspaceRPCClient(codec)
	s, err := tikv.NewKVStore(
		uuid,
		pdClient,
		spkv,
		&injectTraceClient{Client: ksRPCClient},
		tikv.WithPDHTTPClient(
			"tikv-driver",
			metaServiceInfo.PDAddrs,
			pdhttp.WithTLSConfig(tlsConfig),
			pdhttp.WithMetrics(metrics.PDAPIRequestCounter, metrics.PDAPIExecutionHistogram),
		),
	)
	if err != nil {
		_ = ksRPCClient.Close()
		_ = spkv.Close()
		return nil, errors.Trace(err)
	}

	if d.txnLocalLatches.Enabled {
		s.EnableTxnLocalLatches(d.txnLocalLatches.Capacity)
	}
	return buildTiKVStore(s, tlsConfig, disableGC, codec, tr.clusterID, keyspaceName, metaServiceInfo, uuid)
}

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

package multiks

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	tikvkv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

var _ rmclient.ResourceGroupKVInterceptor = (*MultiKeyspaceRUDispatcher)(nil)

// MultiKeyspaceRUDispatcher binds KV accounting to storage keyspace IDs.
type MultiKeyspaceRUDispatcher struct {
	mu   sync.RWMutex
	byID map[uint32]*ruClient
	// Only unscoped interceptors use the process-wide group hook.
	byGroup   map[string]rmclient.ResourceGroupKVInterceptor
	ruVersion atomic.Int32
}

// NewMultiKeyspaceRUDispatcher starts with PD's default accounting version.
func NewMultiKeyspaceRUDispatcher() *MultiKeyspaceRUDispatcher {
	d := &MultiKeyspaceRUDispatcher{byID: make(map[uint32]*ruClient), byGroup: make(map[string]rmclient.ResourceGroupKVInterceptor)}
	d.ruVersion.Store(int32(rmclient.DefaultRUVersion))
	return d
}

// Register replaces the controller for a group.
func (d *MultiKeyspaceRUDispatcher) Register(group string, interceptor rmclient.ResourceGroupKVInterceptor) {
	d.register("", group, interceptor)
}

// Move a changed placement under one lock so lookups never see a gap.
func (d *MultiKeyspaceRUDispatcher) register(previous, group string, interceptor rmclient.ResourceGroupKVInterceptor) {
	if group == "" || interceptor == nil {
		return
	}
	v := interceptor.GetRUVersion()
	d.mu.Lock()
	defer d.mu.Unlock()
	if previous != "" && d.byGroup[previous] == interceptor {
		delete(d.byGroup, previous)
	}
	d.byGroup[group] = interceptor
	if v != 0 {
		d.ruVersion.Store(int32(v))
	}
}

// Unregister leaves a replacement runtime's registration intact.
func (d *MultiKeyspaceRUDispatcher) Unregister(group string, interceptor rmclient.ResourceGroupKVInterceptor) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.byGroup[group] == interceptor {
		delete(d.byGroup, group)
	}
}

// Release the lock before any tenant can block on tokens.
func (d *MultiKeyspaceRUDispatcher) lookup(group string) rmclient.ResourceGroupKVInterceptor {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.byGroup[group]
}

// OnRequestWait accounts for a request before dispatch.
func (d *MultiKeyspaceRUDispatcher) OnRequestWait(ctx context.Context, group string, info rmclient.RequestInfo) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	if c := d.lookup(group); c != nil {
		return c.OnRequestWait(ctx, group, info)
	}
	return nil, nil, 0, 0, nil
}

// OnResponse accounts for a response without waiting for tokens.
func (d *MultiKeyspaceRUDispatcher) OnResponse(group string, req rmclient.RequestInfo, resp rmclient.ResponseInfo) (*rmpb.Consumption, error) {
	if c := d.lookup(group); c != nil {
		return c.OnResponse(group, req, resp)
	}
	return nil, nil
}

// OnResponseWait allows the tenant to wait for response tokens.
func (d *MultiKeyspaceRUDispatcher) OnResponseWait(ctx context.Context, group string, req rmclient.RequestInfo, resp rmclient.ResponseInfo) (*rmpb.Consumption, time.Duration, error) {
	if c := d.lookup(group); c != nil {
		return c.OnResponseWait(ctx, group, req, resp)
	}
	return nil, 0, nil
}

// IsBackgroundRequest reports whether TiKV should account for the request.
func (d *MultiKeyspaceRUDispatcher) IsBackgroundRequest(ctx context.Context, group, source string) bool {
	if c := d.lookup(group); c != nil {
		return c.IsBackgroundRequest(ctx, group, source)
	}
	return false
}

// GetRUVersion returns the last nonzero version registered on this pod.
func (d *MultiKeyspaceRUDispatcher) GetRUVersion() rmclient.RUVersion {
	return rmclient.RUVersion(d.ruVersion.Load())
}

// Bind once per store, above both shared and dedicated transports. The global
// client-go hook skips empty groups and internal requests and has no codec ID.
type ruStore interface {
	GetTiKVClient() tikv.Client
	SetTiKVClient(tikv.Client)
}

type ruClient struct {
	tikv.Client
	route atomic.Pointer[ruRoute]
}

type ruRoute struct {
	group      string
	controller rmclient.ResourceGroupKVInterceptor
	total      *util.RUDetails
}

func (d *MultiKeyspaceRUDispatcher) bind(store ruStore, id uint32, route ruRoute) (*ruClient, error) {
	client := &ruClient{Client: store.GetTiKVClient()}
	client.route.Store(&route)
	// API v1 mock stores all report zero. Their independent clients still own distinct counters.
	if id != 0 {
		d.mu.Lock()
		if _, ok := d.byID[id]; ok {
			d.mu.Unlock()
			return nil, fmt.Errorf("RU controller already registered for keyspace ID %d", id)
		}
		d.byID[id] = client
		d.mu.Unlock()
	}
	if route.controller != nil {
		if v := route.controller.GetRUVersion(); v != 0 {
			d.ruVersion.Store(int32(v))
		}
	}
	store.SetTiKVClient(client)
	return client, nil
}

func (c *ruClient) updateGroup(group string) {
	route := *c.route.Load()
	if route.group != group {
		route.group = group
		c.route.Store(&route)
	}
}

func (d *MultiKeyspaceRUDispatcher) unbind(id uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.byID, id)
}

var kvCalculator = rmclient.KVCalculator{RUConfig: rmclient.DefaultRUConfig()}

// Keep the same placement for both halves of an RPC even if Reserve runs mid-flight.
type ruCall struct {
	ruRoute
	info    ruRequest
	details *util.RUDetails
}

func (c *ruClient) begin(ctx context.Context, req *tikvrpc.Request) (ruCall, error) {
	route := c.route.Load()
	details, _ := ctx.Value(util.RUDetailsCtxKey).(*util.RUDetails)
	call := ruCall{*route, ruRequest{req}, details}
	if route.controller == nil {
		var usage rmpb.Consumption
		kvCalculator.BeforeKVRequest(&usage, call.info)
		call.record(&usage, 0)
	} else {
		usage, penalty, wait, priority, err := route.controller.OnRequestWait(ctx, route.group, call.info)
		if err != nil {
			return call, err
		}
		call.record(usage, wait)
		if rc := req.GetResourceControlContext(); rc != nil {
			rc.Penalty = penalty
			if rc.OverridePriority == 0 {
				rc.OverridePriority = uint64(priority)
			}
		}
	}
	return call, nil
}

func (call ruCall) record(usage *rmpb.Consumption, wait time.Duration) {
	call.total.Update(usage, wait)
	call.details.Update(usage, wait)
}

func (call ruCall) finish(ctx context.Context, resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
	if resp == nil {
		return nil, err
	}
	info := ruResponse{resp}
	if call.controller == nil {
		var usage rmpb.Consumption
		kvCalculator.AfterKVRequest(&usage, call.info, info)
		call.record(&usage, 0)
	} else {
		usage, wait, waitErr := call.controller.OnResponseWait(ctx, call.group, call.info, info)
		if waitErr != nil {
			return nil, waitErr
		}
		call.record(usage, wait)
	}
	return resp, err
}

func (c *ruClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	call, err := c.begin(ctx, req)
	if err != nil {
		return nil, err
	}
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	return call.finish(ctx, resp, err)
}

func (c *ruClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	call, err := c.begin(ctx, req)
	if err != nil {
		cb.Invoke(nil, err)
		return
	}
	cb.Inject(func(resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) { return call.finish(ctx, resp, err) })
	c.Client.SendRequestAsync(ctx, addr, req, cb)
}

// client-go's request and response adapters are internal to its module.
type ruRequest struct{ r *tikvrpc.Request }

func (i ruRequest) IsWrite() bool        { return i.r.IsTxnWriteRequest() || i.r.IsRawWriteRequest() }
func (i ruRequest) StoreID() uint64      { return i.r.GetPeer().GetStoreId() }
func (i ruRequest) ReplicaNumber() int64 { return i.r.ReplicaNumber }
func (i ruRequest) RequestSize() uint64  { return uint64(i.r.GetSize()) }
func (i ruRequest) AccessLocationType() rmclient.AccessLocationType {
	switch i.r.AccessLocation {
	case tikvkv.AccessLocalZone:
		return rmclient.AccessLocalZone
	case tikvkv.AccessCrossZone:
		return rmclient.AccessCrossZone
	default:
		return rmclient.AccessUnknown
	}
}
func (i ruRequest) IsCop() bool {
	return i.r.Type == tikvrpc.CmdCop || i.r.Type == tikvrpc.CmdCopStream
}
func (i ruRequest) PredictedReadBytes() uint64 { return i.r.PredictedReadBytes }
func (i ruRequest) WriteBytes() uint64 {
	var size int
	switch i.r.Type {
	case tikvrpc.CmdPrewrite:
		p := i.r.Prewrite()
		size = len(p.PrimaryLock)
		for _, m := range p.Mutations {
			size += len(m.Key) + len(m.Value)
		}
		for _, key := range p.Secondaries {
			size += len(key)
		}
	case tikvrpc.CmdCommit:
		for _, key := range i.r.Commit().Keys {
			size += len(key)
		}
	}
	return uint64(size)
}

type ruResponse struct{ r *tikvrpc.Response }

func (i ruResponse) ReadBytes() uint64 {
	if scan := i.r.GetExecDetailsV2().GetScanDetailV2(); scan != nil {
		return max(scan.GetProcessedVersionsSize(), scan.GetTotalVersionsSize())
	}
	switch resp := i.r.Resp.(type) {
	case *coprocessor.Response:
		return uint64(resp.Data.Size())
	case *tikvrpc.CopStreamResponse:
		if resp.Response != nil {
			return uint64(resp.Data.Size())
		}
	case *kvrpcpb.GetResponse:
		return uint64(len(resp.Value))
	case *kvrpcpb.BatchGetResponse, *kvrpcpb.ScanResponse:
		return i.ResponseSize()
	}
	return 0
}
func (i ruResponse) KVCPU() time.Duration {
	details := i.r.GetExecDetailsV2()
	if td := details.GetTimeDetailV2(); td != nil {
		return time.Duration(td.GetProcessWallTimeNs())
	}
	return time.Duration(details.GetTimeDetail().GetProcessWallTimeMs()) * time.Millisecond
}
func (i ruResponse) Succeed() bool        { return i.r.Resp != nil }
func (i ruResponse) ResponseSize() uint64 { return uint64(i.r.GetSize()) }

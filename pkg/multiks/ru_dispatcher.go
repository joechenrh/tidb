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

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

type ruDispatcher struct {
	mu   sync.Mutex
	byID map[uint32]*ruClient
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

func (d *ruDispatcher) bind(store ruStore, id uint32, route ruRoute) (*ruClient, error) {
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

func (d *ruDispatcher) unbind(id uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.byID, id)
}

var kvCalculator = rmclient.KVCalculator{RUConfig: rmclient.DefaultRUConfig()}

// Keep the same placement for both halves of an RPC even if Reserve runs mid-flight.
type ruCall struct {
	ruRoute
	info    rmclient.RequestInfo
	details *util.RUDetails
}

func (c *ruClient) begin(ctx context.Context, req *tikvrpc.Request) (ruCall, error) {
	route := c.route.Load()
	details, _ := ctx.Value(util.RUDetailsCtxKey).(*util.RUDetails)
	call := ruCall{*route, tikv.NewResourceControlRequestInfo(req), details}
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
	info := tikv.NewResourceControlResponseInfo(resp)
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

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
	"sync"
	"sync/atomic"
	"time"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

var _ rmclient.ResourceGroupKVInterceptor = (*MultiKeyspaceRUDispatcher)(nil)

// MultiKeyspaceRUDispatcher routes process-wide KV accounting by effective resource group.
type MultiKeyspaceRUDispatcher struct {
	mu        sync.RWMutex
	byGroup   map[string]rmclient.ResourceGroupKVInterceptor
	ruVersion atomic.Int32
}

// NewMultiKeyspaceRUDispatcher starts with PD's default accounting version.
func NewMultiKeyspaceRUDispatcher() *MultiKeyspaceRUDispatcher {
	d := &MultiKeyspaceRUDispatcher{byGroup: make(map[string]rmclient.ResourceGroupKVInterceptor)}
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

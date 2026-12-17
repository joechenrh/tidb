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
	"testing"
	"testing/synctest"
	"time"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

type ruRecorder struct {
	group      string
	requests   atomic.Int32
	responses  atomic.Int32
	waits      atomic.Int32
	background atomic.Int32
	cleaned    atomic.Int32
	wrong      atomic.Bool
}

func (r *ruRecorder) record(group string, count *atomic.Int32) {
	if group != r.group {
		r.wrong.Store(true)
	}
	count.Add(1)
}

func (r *ruRecorder) OnRequestWait(_ context.Context, group string, _ rmclient.RequestInfo) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	r.record(group, &r.requests)
	return nil, nil, 0, 0, nil
}

func (r *ruRecorder) OnResponse(group string, _ rmclient.RequestInfo, _ rmclient.ResponseInfo) (*rmpb.Consumption, error) {
	r.record(group, &r.responses)
	return &rmpb.Consumption{RRU: 1}, nil
}

func (r *ruRecorder) OnResponseWait(_ context.Context, group string, _ rmclient.RequestInfo, _ rmclient.ResponseInfo) (*rmpb.Consumption, time.Duration, error) {
	r.record(group, &r.waits)
	return nil, 0, nil
}

func (r *ruRecorder) IsBackgroundRequest(_ context.Context, group, _ string) bool {
	r.record(group, &r.background)
	return false
}

func (*ruRecorder) GetRUVersion() rmclient.RUVersion { return rmclient.RUVersionV2 }

func (r *ruRecorder) check(t *testing.T, n int32) {
	t.Helper()
	require.False(t, r.wrong.Load())
	require.Equal(t, n, r.requests.Load())
	require.Equal(t, n, r.responses.Load())
	require.Equal(t, n, r.waits.Load())
	require.Equal(t, n, r.background.Load())
}

func TestRUDispatcherIsolation(t *testing.T) {
	ctx := t.Context()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	tikv.EnableResourceControl()
	if !vardef.EnableResourceControl.Load() {
		defer tikv.DisableResourceControl()
	}
	a, b := &ruRecorder{group: "exp-a"}, &ruRecorder{group: "42"}
	var duringClose func()
	recorders := map[string]*ruRecorder{"a": a, "b": b}
	pod := NewPodRuntime(Config{}, WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) { return nil, nil, nil }),
		WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
			if duringClose != nil {
				duringClose()
			}
		}),
		WithRUInterceptorFactory(func(_ context.Context, _ kv.Storage, _ *domain.Domain, tenant CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error) {
			r := recorders[tenant.KeyspaceName]
			return r, func() { r.cleaned.Add(1) }, nil
		}))
	defer pod.Close()
	m, d := pod.Manager(), pod.RUDispatcher()
	require.Equal(t, rmclient.DefaultRUVersion, d.GetRUVersion())
	tenant := CloudTenantContext{KeyspaceName: "a", ExportID: "exp-a", ResourceGroup: "rg-a"}
	require.NoError(t, m.Reserve(ctx, tenant, false, true))
	require.NoError(t, m.Reserve(ctx, CloudTenantContext{KeyspaceName: "b", KeyspaceID: 42}, false, true))

	// Snapshot reads exercise client-go's private global interceptor. Synchronous
	// reads use OnResponseWait, so exercise OnResponse separately.
	read := func(group string) {
		snap := store.GetSnapshot(kv.MaxVersion)
		snap.SetOption(kv.ResourceGroupName, group)
		if _, err := snap.Get(ctx, kv.Key("missing")); !kv.IsErrNotFound(err) {
			t.Errorf("unexpected read error %v", err)
		}
	}
	run := func(group string) {
		read(group)
		if ru, err := d.OnResponse(group, nil, nil); err != nil || ru.GetRRU() != 1 {
			t.Errorf("missing response accounting for %s", group)
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() { run("exp-a") })
	wg.Go(func() { run("42") })
	wg.Wait()
	a.check(t, 1)
	b.check(t, 1)
	require.Equal(t, rmclient.RUVersionV2, d.GetRUVersion())
	duringClose = func() {
		require.Same(t, a, d.lookup("exp-a"))
		require.Zero(t, a.cleaned.Load())
		run("42")
	}
	require.True(t, m.EvictKeyspace("a"))
	duringClose = nil
	require.EqualValues(t, 1, a.cleaned.Load())
	require.Nil(t, d.lookup("exp-a"))
	run("42")
	b.check(t, 3)
	require.Zero(t, b.cleaned.Load())

	next := &ruRecorder{group: "exp-a"}
	recorders["a"] = next
	require.NoError(t, m.Reserve(ctx, tenant, false, true))
	wg.Go(func() { d.Unregister("exp-a", a) })
	run("exp-a")
	wg.Wait()
	next.check(t, 1)
	require.Same(t, next, d.lookup("exp-a"))
	tenant.ExportID = ""
	require.NoError(t, m.Reserve(ctx, tenant, false, false))
	require.Nil(t, d.lookup("exp-a"))
	require.Same(t, next, d.lookup("rg-a"))
	pod.Close()
	require.EqualValues(t, 1, next.cleaned.Load())
	require.EqualValues(t, 1, b.cleaned.Load())
	require.Nil(t, d.lookup("rg-a"))
	require.Nil(t, d.lookup("42"))
	d.Register("42", b)
	read("42")
	b.check(t, 3)
}

func TestRUDispatcherUnknown(t *testing.T) {
	d := NewMultiKeyspaceRUDispatcher()
	d.Register("", &ruRecorder{})
	d.Register("missing", nil)
	require.Empty(t, d.byGroup)
	ctx := t.Context()
	ru, penalty, wait, priority, err := d.OnRequestWait(ctx, "missing", nil)
	require.NoError(t, err)
	require.Nil(t, ru)
	require.Nil(t, penalty)
	require.Zero(t, wait)
	require.Zero(t, priority)
	ru, err = d.OnResponse("missing", nil, nil)
	require.NoError(t, err)
	require.Nil(t, ru)
	ru, wait, err = d.OnResponseWait(ctx, "missing", nil, nil)
	require.NoError(t, err)
	require.Nil(t, ru)
	require.Zero(t, wait)
	require.False(t, d.IsBackgroundRequest(ctx, "missing", ""))
}

func TestRUDispatcherRevokeDuringHydration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resume := make(chan struct{})
		var closed, cleaned bool
		pod := NewPodRuntime(Config{}, WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) { return nil, nil, nil }),
			WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) { closed = true }),
			WithRUInterceptorFactory(func(context.Context, kv.Storage, *domain.Domain, CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error) {
				<-resume
				return &ruRecorder{}, func() { cleaned = closed }, nil
			}))
		defer pod.Close()
		m := pod.Manager()
		result := make(chan error, 1)
		go func() { result <- m.Reserve(t.Context(), CloudTenantContext{KeyspaceName: "a"}, false, true) }()
		synctest.Wait()
		require.NoError(t, m.Revoke("a", 1))
		close(resume)
		require.ErrorIs(t, <-result, ErrKeyspaceRevoked)
		require.True(t, cleaned)
		require.Empty(t, pod.RUDispatcher().byGroup)
	})
}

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

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

type ruRecorder struct {
	rmclient.ResourceGroupKVInterceptor
	group    string
	requests atomic.Int32
	waits    atomic.Int32
	cleaned  atomic.Int32
	wrong    atomic.Bool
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

func (r *ruRecorder) OnResponseWait(_ context.Context, group string, _ rmclient.RequestInfo, _ rmclient.ResponseInfo) (*rmpb.Consumption, time.Duration, error) {
	r.record(group, &r.waits)
	return nil, 0, nil
}

func (r *ruRecorder) check(t *testing.T, n int32) {
	t.Helper()
	require.False(t, r.wrong.Load())
	require.Equal(t, n, r.requests.Load())
	require.Equal(t, n, r.waits.Load())
}

func TestRUDispatcherIsolation(t *testing.T) {
	ctx := t.Context()
	a, b := &ruRecorder{group: "shared"}, &ruRecorder{group: "shared"}
	recorders := map[string]*ruRecorder{"a": a, "b": b}
	pod, podErr := NewPodRuntime(Config{}, WithHydrateFunc(openRUStore),
		WithRUInterceptorFactory(func(_ context.Context, _ kv.Storage, _ *domain.Domain, tenant CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error) {
			r := recorders[tenant.KeyspaceName]
			return r, func() { r.cleaned.Add(1) }, nil
		}))
	require.NoError(t, podErr)
	defer pod.Close()
	m := pod.Manager()
	read := func(ks string) {
		t.Helper()
		_, err := m.Reserve(ctx, CloudTenantContext{KeyspaceName: ks, ResourceGroup: "shared"}, false, false)
		require.NoError(t, err)
		h, err := m.Acquire(ctx, ks)
		require.NoError(t, err)
		defer h.Release()
		_, err = h.Store().GetSnapshot(kv.MaxVersion).Get(ctx, kv.Key("missing"))
		require.True(t, kv.IsErrNotFound(err))
	}
	read("a")
	read("b")
	a.check(t, 1)
	b.check(t, 1)
	require.True(t, m.EvictKeyspace("a"))
	require.EqualValues(t, 1, a.cleaned.Load())
	read("b")
	b.check(t, 2)
	next := &ruRecorder{group: "shared"}
	recorders["a"] = next
	read("a")
	next.check(t, 1)
	a.check(t, 1)
	pod.Close()
	require.EqualValues(t, 1, next.cleaned.Load())
	require.EqualValues(t, 1, b.cleaned.Load())
	require.Empty(t, m.ruDispatcher.byID)
}

func TestRUDispatcherRevokeDuringHydration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resume := make(chan struct{})
		var closed, cleaned bool
		pod, podErr := NewPodRuntime(Config{}, WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) { return nil, nil, nil }),
			WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) { closed = true }),
			WithRUInterceptorFactory(func(context.Context, kv.Storage, *domain.Domain, CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error) {
				<-resume
				return &ruRecorder{}, func() { cleaned = closed }, nil
			}))
		require.NoError(t, podErr)
		defer pod.Close()
		m := pod.Manager()
		result := make(chan error, 1)
		go func() {
			_, err := m.Reserve(t.Context(), CloudTenantContext{KeyspaceName: "a"}, false, true)
			result <- err
		}()
		synctest.Wait()
		_, err := m.Revoke("a", 1)
		require.NoError(t, err)
		close(resume)
		require.ErrorIs(t, <-result, ErrKeyspaceRevoked)
		require.True(t, cleaned)
		require.Empty(t, m.ruDispatcher.byID)
	})
}

func openRUStore(_ context.Context, ks string) (kv.Storage, *domain.Domain, error) {
	id := uint32(41)
	if ks == "b" {
		id = 42
	}
	st, err := mockstore.NewMockStore(mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}, Name: ks, State: keyspacepb.KeyspaceState_ENABLED}))
	return st, nil, err
}

func TestPodRUStoreRouting(t *testing.T) {
	ctx := t.Context()
	a, b := &ruRecorder{group: "old"}, &ruRecorder{group: "other"}
	pod, podErr := NewPodRuntime(Config{}, WithHydrateFunc(openRUStore), WithRUInterceptorFactory(func(_ context.Context, _ kv.Storage, _ *domain.Domain, tenant CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error) {
		if tenant.KeyspaceID == 41 {
			return a, nil, nil
		}
		return b, nil, nil
	}))
	require.NoError(t, podErr)
	defer pod.Close()
	m := pod.Manager()
	tenant := CloudTenantContext{KeyspaceName: "a", KeyspaceID: 42, ExportID: "old"}
	_, err := m.Reserve(ctx, tenant, false, true)
	require.NoError(t, err)
	_, err = m.Reserve(ctx, CloudTenantContext{KeyspaceName: "b", ExportID: "other"}, false, true)
	require.NoError(t, err)
	h, err := m.Acquire(ctx, "a")
	require.NoError(t, err)
	defer h.Release()
	read := func(group string) {
		snap := h.Store().GetSnapshot(kv.MaxVersion)
		snap.SetOption(kv.ResourceGroupName, group)
		_, err := snap.Get(ctx, kv.Key("missing"))
		require.True(t, kv.IsErrNotFound(err))
	}
	read("other")
	read("")
	require.EqualValues(t, 2, a.requests.Load())
	require.Zero(t, b.requests.Load())
	tenant.ExportID = ""
	tenant.ResourceGroup = "new"
	a.group = "new"
	_, err = m.Reserve(ctx, tenant, false, false)
	require.NoError(t, err)
	read("old")
	require.EqualValues(t, 3, a.requests.Load())
	require.EqualValues(t, 3, a.waits.Load())
	require.False(t, a.wrong.Load())
}

var registerRUStore = sync.OnceValue(func() error {
	return store.Register(config.StoreTypeMockTiKV, mockstore.MockTiKVDriver{})
})

func TestPodRUDefault(t *testing.T) {
	require.NoError(t, registerRUStore())
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.MultiKeyspace.Enabled = true
		cfg.Store = config.StoreTypeMockTiKV
		cfg.Path = ""
	})
	pod, podErr := NewPodRuntime(ConfigFromGlobal())
	require.NoError(t, podErr)
	defer pod.Close()
	m := pod.Manager()
	ctx := t.Context()
	h, err := m.Acquire(ctx, "a")
	require.NoError(t, err)
	defer h.Release()
	before := m.SnapshotStatus().Runtimes[0]
	snap := h.Store().GetSnapshot(kv.MaxVersion)
	snap.SetOption(kv.ResourceGroupName, "other")
	_, err = snap.Get(ctx, kv.Key("missing"))
	require.True(t, kv.IsErrNotFound(err))
	txn, err := h.Store().Begin()
	require.NoError(t, err)
	require.NoError(t, txn.Set(kv.Key("x"), []byte("value")))
	require.NoError(t, txn.Commit(ctx))
	after := m.SnapshotStatus().Runtimes[0]
	require.Greater(t, after.ReadRU, before.ReadRU)
	require.Greater(t, after.WriteRU, before.WriteRU)
}

type delayedCopClient struct {
	tikv.Client
	callback async.Callback[*tikvrpc.Response]
}

func (c *delayedCopClient) SendRequestAsync(_ context.Context, _ string, _ *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	c.callback = cb
}

func TestPodRUAsyncReserve(t *testing.T) {
	ctx := t.Context()
	rec := &ruRecorder{group: "old"}
	transport := &delayedCopClient{}
	pod, podErr := NewPodRuntime(Config{}, WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
		st, dom, err := openRUStore(ctx, ks)
		if err == nil {
			store := st.(ruStore)
			transport.Client = store.GetTiKVClient()
			store.SetTiKVClient(transport)
		}
		return st, dom, err
	}), WithRUInterceptorFactory(func(context.Context, kv.Storage, *domain.Domain, CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error) {
		return rec, nil, nil
	}))
	require.NoError(t, podErr)
	defer pod.Close()
	m := pod.Manager()
	tenant := CloudTenantContext{KeyspaceName: "a", ExportID: "old"}
	_, err := m.Reserve(ctx, tenant, false, true)
	require.NoError(t, err)
	h, err := m.Acquire(ctx, "a")
	require.NoError(t, err)
	defer h.Release()
	req := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{})
	client := h.Store().(ruStore).GetTiKVClient()
	client.SendRequestAsync(ctx, "", req, async.NewCallback(nil, func(_ *tikvrpc.Response, err error) { require.NoError(t, err) }))
	tenant.ExportID = "new"
	_, err = m.Reserve(ctx, tenant, false, false)
	require.NoError(t, err)
	transport.callback.Invoke(&tikvrpc.Response{Resp: &coprocessor.Response{}}, nil)
	require.False(t, rec.wrong.Load())
	require.EqualValues(t, 1, rec.waits.Load())
}

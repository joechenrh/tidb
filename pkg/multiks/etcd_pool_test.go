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
	"crypto/tls"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metaservice"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

type mockEtcdBackend struct {
	kv.Storage
	kv.EtcdBackend
	pdAddrs   []string
	metaAddrs []string
	codec     tikv.Codec
}

func (mebd *mockEtcdBackend) EtcdAddrs() ([]string, error) {
	return mebd.metaAddrs, nil
}

func (mebd *mockEtcdBackend) GetPDAddrs() ([]string, error) {
	return mebd.pdAddrs, nil
}

func (*mockEtcdBackend) TLSConfig() *tls.Config { return nil }

func (*mockEtcdBackend) StartGCWorker() error { return nil }

func (mebd *mockEtcdBackend) GetCodec() tikv.Codec { return mebd.codec }

func TestPodServerID(t *testing.T) {
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1, UseTCP: true})
	defer cluster.Terminate(t)
	cli := cluster.Client(0)
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) {
		c.Store = config.StoreTypeTiKV
		c.Path = strings.TrimPrefix(cli.Endpoints()[0], "http://")
		c.EnableGlobalKill = true
	})
	start := func(shared bool) (*PodRuntime, uint64) {
		t.Helper()
		pod, err := NewPodRuntime(Config{SharedTransport: shared})
		require.NoError(t, err)
		m := pod.Manager()
		id := m.NextConnID()
		defer m.ReleaseConnID(id)
		gcid, truncated, err := globalconn.ParseConnID(id)
		require.NoError(t, err)
		require.False(t, truncated)
		require.NotZero(t, m.ServerID())
		require.Equal(t, m.ServerID(), gcid.ServerID)
		return pod, id
	}
	first, a := start(true)
	defer first.Close()
	second, b := start(false)
	defer second.Close()
	require.NotEqual(t, first.Manager().ServerID(), second.Manager().ServerID())
	require.NotEqual(t, a, b)
	key := fmt.Sprintf("/tidb/server_id/%d", first.Manager().ServerID())
	resp, err := cli.Get(t.Context(), key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.NotZero(t, resp.Kvs[0].Lease)
	first.Close()
	resp, err = cli.Get(t.Context(), key)
	require.NoError(t, err)
	require.Empty(t, resp.Kvs)
}

func TestEtcdPoolUsesMetaServiceGroupAndNamespace(t *testing.T) {
	integration.BeforeTestExternal(t)
	// The store path already selects meta service group addrs; this regression
	// test locks that behavior in and also checks keyspace namespacing.
	metaCluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer metaCluster.Terminate(t)

	keyspaceMeta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
		Name:     "ks1",
		Config: map[string]string{
			"gc_management_type":      "keyspace_level",
			metaservice.GroupIDKey:    "group1",
			metaservice.GroupAddrsKey: strings.Join(metaCluster.Client(0).Endpoints(), ","),
		},
	}
	codec, err := tikv.NewCodecV2(tikv.ModeTxn, keyspaceMeta)
	require.NoError(t, err)

	backend := &mockEtcdBackend{
		pdAddrs:   []string{"localhost:2379"},
		metaAddrs: metaCluster.Client(0).Endpoints(),
		codec:     codec,
	}
	ctx := context.Background()
	namespacePrefix := keyspace.MakeKeyspaceEtcdNamespace(codec)
	pool := newEtcdPool()
	defer pool.Close()
	namespaced, raw, err := pool.acquire(backend)
	require.NoError(t, err)
	defer raw.Close()
	_, err = namespaced.Put(ctx, "pooled", "value")
	require.NoError(t, err)
	_ = namespaced.Close()
	resp, err := raw.Get(ctx, namespacePrefix+"pooled")
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, "value", string(resp.Kvs[0].Value))
}

func TestEtcdPoolReclaimsIdleGroup(t *testing.T) {
	pool := newEtcdPool()
	defer pool.Close()
	const addr = "localhost:2379"
	backend := &mockEtcdBackend{metaAddrs: []string{addr}}
	acquire := func(id uint32) (*clientv3.Client, *clientv3.Client) {
		t.Helper()
		codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}})
		require.NoError(t, err)
		backend.codec = codec
		ns, raw, err := pool.acquire(backend)
		require.NoError(t, err)
		return ns, raw
	}
	a, rawA := acquire(1)
	b, rawB := acquire(2)
	require.Len(t, pool.byKey, 1)
	entry := pool.byKey[addr]
	require.NotNil(t, entry)
	require.Equal(t, 4, entry.refs)
	_ = a.Close()
	_ = rawA.Close()
	require.Eventually(t, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return entry.refs == 2 && pool.byKey[addr] == entry
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, entry.cli.Ctx().Err())
	require.NoError(t, b.Ctx().Err())
	_ = b.Close()
	_ = rawB.Close()
	require.Eventually(t, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return entry.refs == 0 && len(pool.byKey) == 0 && entry.cli.Ctx().Err() != nil && entry.demux.ctx.Err() != nil
	}, 5*time.Second, 10*time.Millisecond)
	pool.Close()
	_, _, err := pool.acquire(backend)
	require.Error(t, err)
}

type spyEtcdWatcher struct {
	clientv3.Watcher
	closed     int
	watchCalls atomic.Int32
	lastCtx    context.Context
	feedCh     chan clientv3.WatchResponse
}

func (s *spyEtcdWatcher) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	s.watchCalls.Add(1)
	s.lastCtx = ctx
	ch := make(chan clientv3.WatchResponse, 8)
	go func() {
		defer close(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case resp, ok := <-s.feedCh:
				if !ok {
					return
				}
				select {
				case ch <- resp:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return ch
}

func (s *spyEtcdWatcher) Close() error {
	s.closed++
	return nil
}

type spyEtcdLease struct {
	clientv3.Lease
	closed int
}

func (s *spyEtcdLease) Close() error {
	s.closed++
	return nil
}

func TestBorrowedEtcdViewDoesNotCloseBase(t *testing.T) {
	w := &spyEtcdWatcher{feedCh: make(chan clientv3.WatchResponse, 8)}
	l := &spyEtcdLease{}
	base := clientv3.NewCtxClient(context.Background())
	base.Watcher = w
	base.Lease = l

	entry := newSharedEtcdPoolEntry(base)
	view1 := entry.borrow("/keyspaces/tidb/1")
	view2 := entry.borrow("")

	// A Watch started with context.Background() on view1 must be canceled when view1 closes.
	_ = view1.Watch(context.Background(), "/tidb/ddl/sysvar", clientv3.WithPrefix())
	require.NotNil(t, w.lastCtx)
	require.NoError(t, w.lastCtx.Err())

	// NewCtxClient.Close cancels its child context and returns c.ctx.Err() when conn == nil.
	require.ErrorIs(t, view1.Close(), context.Canceled)
	require.ErrorIs(t, view1.Ctx().Err(), context.Canceled)
	<-w.lastCtx.Done()
	require.ErrorIs(t, w.lastCtx.Err(), context.Canceled)
	// Base client and sibling view remain open and underlying watcher/lease are not closed.
	require.NoError(t, base.Ctx().Err())
	require.NoError(t, view2.Ctx().Err())
	require.Equal(t, 0, w.closed)
	require.Equal(t, 0, l.closed)

	require.ErrorIs(t, view2.Close(), context.Canceled)
	require.Equal(t, 0, w.closed)
	require.Equal(t, 0, l.closed)
	entry.close()
}

func TestSharedEtcdWatchDemuxMultiplexesAndIsolates(t *testing.T) {
	w := &spyEtcdWatcher{feedCh: make(chan clientv3.WatchResponse, 16)}
	base := clientv3.NewCtxClient(context.Background())
	base.Watcher = w
	base.Lease = &spyEtcdLease{}
	entry := newSharedEtcdPoolEntry(base)
	defer entry.close()
	view1 := entry.borrow("/keyspaces/tidb/1")
	view2 := entry.borrow("/keyspaces/tidb/2")

	ch1Priv := view1.Watch(context.Background(), "/tidb/privilege")
	ch1Sys := view1.Watch(context.Background(), "/tidb/ddl/sysvar")
	ch2Priv := view2.Watch(context.Background(), "/tidb/privilege")

	// All 3 keyspace watches share a single underlying etcd Watch call.
	require.Eventually(t, func() bool {
		return w.watchCalls.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	// Send an event for keyspace 1 /tidb/privilege; only ch1Priv should receive it, with prefix stripped.
	w.feedCh <- clientv3.WatchResponse{
		Events: []*clientv3.Event{
			{
				Type: clientv3.EventTypePut,
				Kv: &mvccpb.KeyValue{
					Key:   []byte("/keyspaces/tidb/1/tidb/privilege"),
					Value: []byte("ks1-priv"),
				},
			},
		},
	}

	select {
	case resp := <-ch1Priv:
		require.Len(t, resp.Events, 1)
		require.Equal(t, "/tidb/privilege", string(resp.Events[0].Kv.Key))
		require.Equal(t, "ks1-priv", string(resp.Events[0].Kv.Value))
	case <-time.After(2 * time.Second):
		t.Fatal("expected event on ch1Priv")
	}

	select {
	case resp := <-ch2Priv:
		t.Fatalf("unexpected cross-keyspace event on ch2Priv: %+v", resp)
	case resp := <-ch1Sys:
		t.Fatalf("unexpected cross-key event on ch1Sys: %+v", resp)
	case <-time.After(30 * time.Millisecond):
	}

	// Closing view1 unsubscribes and closes view1's watch channels while view2 stays alive.
	_ = view1.Close()
	select {
	case _, ok := <-ch1Priv:
		require.False(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("expected ch1Priv to close when view1 closed")
	}
	select {
	case _, ok := <-ch1Sys:
		require.False(t, ok)
	case <-time.After(2 * time.Second):
		t.Fatal("expected ch1Sys to close when view1 closed")
	}

	// Keyspace 2 still receives events through the single shared watch stream.
	w.feedCh <- clientv3.WatchResponse{
		Events: []*clientv3.Event{
			{
				Type: clientv3.EventTypePut,
				Kv: &mvccpb.KeyValue{
					Key:   []byte("/keyspaces/tidb/2/tidb/privilege"),
					Value: []byte("ks2-priv"),
				},
			},
		},
	}
	select {
	case resp := <-ch2Priv:
		require.Len(t, resp.Events, 1)
		require.Equal(t, "/tidb/privilege", string(resp.Events[0].Kv.Key))
		require.Equal(t, "ks2-priv", string(resp.Events[0].Kv.Value))
	case <-time.After(2 * time.Second):
		t.Fatal("expected event on ch2Priv")
	}
	require.Equal(t, int32(1), w.watchCalls.Load())
	_ = view2.Close()
}

type reconnectWatcher struct {
	clientv3.Watcher
	starts  chan int64
	streams chan clientv3.WatchChan
}

func (w *reconnectWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	select {
	case w.starts <- clientv3.OpGet(key, opts...).Rev():
	case <-ctx.Done():
		return nil
	}
	select {
	case ch := <-w.streams:
		return ch
	case <-ctx.Done():
		return nil
	}
}

func TestSharedEtcdWatchReconnect(t *testing.T) {
	w := &reconnectWatcher{starts: make(chan int64), streams: make(chan clientv3.WatchChan)}
	d := newSharedEtcdWatchDemux(t.Context(), w)
	defer d.close()
	sub := d.subscribe(t.Context(), keyspaceEtcdWatchPrefix, "k")
	start := func(rev int64) chan clientv3.WatchResponse {
		t.Helper()
		select {
		case got := <-w.starts:
			require.Equal(t, rev, got)
		case <-time.After(5 * time.Second):
			t.Fatal("missing watch")
		}
		ch := make(chan clientv3.WatchResponse, 2)
		w.streams <- ch
		return ch
	}
	event := func(rev int64) clientv3.WatchResponse {
		r := clientv3.WatchResponse{Events: []*clientv3.Event{{Kv: &mvccpb.KeyValue{Key: []byte(keyspaceEtcdWatchPrefix + "k"), ModRevision: rev}}}}
		r.Header.Revision = rev
		return r
	}
	first := start(0)
	first <- event(10)
	close(first)
	require.EqualValues(t, 10, (<-sub).Header.Revision)
	replay := start(11)
	replay <- event(11)
	require.EqualValues(t, 11, (<-sub).Header.Revision)
	replay <- clientv3.WatchResponse{Canceled: true, CompactRevision: 15}
	start(0)
	_, ok := <-sub
	require.False(t, ok)
}

func (*mockEtcdBackend) GetKeyspace() string { return "pool_eviction" }
func (*mockEtcdBackend) Close() error        { return nil }

func TestEtcdPoolRuntimeClose(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) { c.Store = config.StoreTypeTiKV })
	pool := newEtcdPool()
	defer pool.Close()
	m := &Manager{ctx: t.Context(), cfg: Config{RunDDL: true}, etcdPool: pool}
	codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}})
	require.NoError(t, err)
	backend := &mockEtcdBackend{metaAddrs: []string{"localhost:2379"}, codec: codec}
	require.NoError(t, m.startOwnerManager(backend))
	cli, raw, err := pool.acquire(backend)
	require.NoError(t, err)
	dom := domain.NewMultiKSDomain(backend, cli, raw, 42, time.Second, nil, nil, nil)
	entry := &runtimeEntry{store: backend, dom: dom}
	entry.close(m.defaultCloseRuntime)
	require.Eventually(t, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return len(pool.byKey) == 0
	}, 5*time.Second, 10*time.Millisecond)
}

type mockSharedLease struct {
	spyEtcdLease
	grants, keepAlives atomic.Int32
	streams            map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse
	revoked            []clientv3.LeaseID
}

func (l *mockSharedLease) Grant(_ context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	return &clientv3.LeaseGrantResponse{ID: clientv3.LeaseID(l.grants.Add(1)), TTL: ttl}, nil
}

func (l *mockSharedLease) KeepAlive(_ context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	l.keepAlives.Add(1)
	return l.streams[id], nil
}

func (l *mockSharedLease) Revoke(_ context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	l.revoked = append(l.revoked, id)
	return &clientv3.LeaseRevokeResponse{}, nil
}

func TestSharedEtcdLease(t *testing.T) {
	ctx := context.Background()
	lease := &mockSharedLease{streams: map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse{
		99: make(chan *clientv3.LeaseKeepAliveResponse),
		1:  make(chan *clientv3.LeaseKeepAliveResponse, 1),
		2:  make(chan *clientv3.LeaseKeepAliveResponse, 1),
		3:  make(chan *clientv3.LeaseKeepAliveResponse, 1),
	}}
	base := clientv3.NewCtxClient(ctx)
	base.Lease = lease
	pool := newEtcdPool()
	defer pool.Close()
	entry := newSharedEtcdPoolEntry(base)
	pool.byKey["test"] = entry
	a, b := entry.borrow("/keyspaces/tidb/1"), entry.borrow("/keyspaces/tidb/2")
	defer a.Close()
	defer b.Close()
	var wg sync.WaitGroup
	for _, view := range []*clientv3.Client{a, b} {
		wg.Go(func() {
			grant, err := view.Grant(ctx, 60)
			if err != nil || grant.ID != 1 {
				t.Errorf("unexpected grant %v, error %v", grant, err)
			}
		})
	}
	wg.Wait()
	subscribe := func(ctx context.Context, view *clientv3.Client, id clientv3.LeaseID) <-chan *clientv3.LeaseKeepAliveResponse {
		t.Helper()
		ch, err := view.KeepAlive(ctx, id)
		require.NoError(t, err)
		return ch
	}
	receive := func(ch <-chan *clientv3.LeaseKeepAliveResponse, want *clientv3.LeaseKeepAliveResponse) {
		t.Helper()
		select {
		case got, ok := <-ch:
			require.Equal(t, want != nil, ok)
			require.Equal(t, want, got)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for lease update")
		}
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	first, second := subscribe(child, a, 1), subscribe(ctx, b, 1)
	require.EqualValues(t, 1, lease.grants.Load())
	require.EqualValues(t, 1, lease.keepAlives.Load())
	resp := &clientv3.LeaseKeepAliveResponse{ID: 1, TTL: 60}
	lease.streams[1] <- resp
	receive(first, resp)
	receive(second, resp)
	cancel()
	receive(first, nil)
	_, err := a.Revoke(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, lease.revoked)
	lease.streams[1] <- resp
	receive(second, resp)

	third := subscribe(ctx, a, 1)
	close(lease.streams[1])
	receive(second, nil)
	receive(third, nil)
	receive(subscribe(ctx, a, 1), nil)
	_, err = b.Revoke(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, lease.revoked)

	fresh, err := b.Grant(ctx, 60)
	require.NoError(t, err)
	require.EqualValues(t, 2, fresh.ID)
	other, err := a.Grant(ctx, 30)
	require.NoError(t, err)
	require.EqualValues(t, 3, other.ID)
	active := subscribe(ctx, b, fresh.ID)
	require.EqualValues(t, 3, lease.keepAlives.Load())
	require.Equal(t, (<-chan *clientv3.LeaseKeepAliveResponse)(lease.streams[99]), subscribe(ctx, a, 99))
	_, err = a.Revoke(ctx, 99)
	require.NoError(t, err)
	require.Equal(t, []clientv3.LeaseID{99}, lease.revoked)
	pool.Close()
	receive(active, nil)
	require.ElementsMatch(t, []clientv3.LeaseID{99, 2, 3}, lease.revoked)
}

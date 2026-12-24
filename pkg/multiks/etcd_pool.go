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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/util/logutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/namespace"
	"go.uber.org/zap"
)

const keyspaceEtcdWatchPrefix = "/keyspaces/tidb/"

type demuxWatchSub struct {
	id       uint64
	nsPrefix string
	ch       chan clientv3.WatchResponse
	closed   bool
}

// sharedEtcdWatchDemux multiplexes exact-key current-revision watches across
// co-hosted keyspaces onto a single etcd prefix Watch stream on
// "/keyspaces/tidb/", reducing O(N_ks * N_watches) etcd gRPC watch substreams
// and forwarding goroutines to O(1) per endpoint group.
type sharedEtcdWatchDemux struct {
	baseWatcher clientv3.Watcher
	ctx         context.Context
	cancel      context.CancelFunc

	mu      sync.Mutex
	started bool
	closed  bool
	nextID  uint64
	subs    map[string]map[uint64]*demuxWatchSub
	doneCh  chan struct{}
}

func newSharedEtcdWatchDemux(parentCtx context.Context, watcher clientv3.Watcher) *sharedEtcdWatchDemux {
	ctx, cancel := context.WithCancel(parentCtx)
	return &sharedEtcdWatchDemux{
		baseWatcher: watcher,
		ctx:         ctx,
		cancel:      cancel,
		subs:        make(map[string]map[uint64]*demuxWatchSub),
	}
}

func (d *sharedEtcdWatchDemux) subscribe(ctx context.Context, nsPrefix, relKey string) clientv3.WatchChan {
	fullKey := nsPrefix + relKey
	ch := make(chan clientv3.WatchResponse, 16)

	d.mu.Lock()
	if d.closed || ctx.Err() != nil {
		d.mu.Unlock()
		close(ch)
		return ch
	}
	d.nextID++
	sub := &demuxWatchSub{
		id:       d.nextID,
		nsPrefix: nsPrefix,
		ch:       ch,
	}
	keySubs := d.subs[fullKey]
	if keySubs == nil {
		keySubs = make(map[uint64]*demuxWatchSub)
		d.subs[fullKey] = keySubs
	}
	keySubs[sub.id] = sub
	if !d.started {
		d.started = true
		d.doneCh = make(chan struct{})
		go d.run()
	}
	d.mu.Unlock()

	context.AfterFunc(ctx, func() {
		d.unsubscribe(fullKey, sub.id)
	})
	return ch
}

func (d *sharedEtcdWatchDemux) unsubscribe(fullKey string, id uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	keySubs := d.subs[fullKey]
	if keySubs == nil {
		return
	}
	sub, ok := keySubs[id]
	if !ok {
		return
	}
	delete(keySubs, id)
	if len(keySubs) == 0 {
		delete(d.subs, fullKey)
	}
	if !sub.closed {
		sub.closed = true
		close(sub.ch)
	}
}

func (d *sharedEtcdWatchDemux) closeAllSubsLocked() {
	for fullKey, keySubs := range d.subs {
		for _, sub := range keySubs {
			if !sub.closed {
				sub.closed = true
				close(sub.ch)
			}
		}
		delete(d.subs, fullKey)
	}
}

func stripEventPrefix(ev *clientv3.Event, nsPrefix string) *clientv3.Event {
	cloned := &clientv3.Event{Type: ev.Type}
	if ev.Kv != nil {
		kvCopy := *ev.Kv
		kvCopy.Key = []byte(strings.TrimPrefix(string(ev.Kv.Key), nsPrefix))
		cloned.Kv = &kvCopy
	}
	if ev.PrevKv != nil {
		prevCopy := *ev.PrevKv
		prevCopy.Key = []byte(strings.TrimPrefix(string(ev.PrevKv.Key), nsPrefix))
		cloned.PrevKv = &prevCopy
	}
	return cloned
}

func (d *sharedEtcdWatchDemux) dispatch(resp clientv3.WatchResponse) {
	if len(resp.Events) == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || len(d.subs) == 0 {
		return
	}

	// Group matching events per (fullKey) so each subscriber gets a single WatchResponse.
	var byKey map[string][]*clientv3.Event
	for _, ev := range resp.Events {
		if ev == nil || ev.Kv == nil {
			continue
		}
		k := string(ev.Kv.Key)
		if _, ok := d.subs[k]; !ok {
			continue
		}
		if byKey == nil {
			byKey = make(map[string][]*clientv3.Event)
		}
		byKey[k] = append(byKey[k], ev)
	}
	for fullKey, evs := range byKey {
		keySubs := d.subs[fullKey]
		for id, sub := range keySubs {
			if sub.closed {
				continue
			}
			stripped := make([]*clientv3.Event, len(evs))
			for i, ev := range evs {
				stripped[i] = stripEventPrefix(ev, sub.nsPrefix)
			}
			out := clientv3.WatchResponse{
				Header: resp.Header,
				Events: stripped,
			}
			select {
			case sub.ch <- out:
			default:
				// Slow consumer: close its channel so the watcher loop re-syncs cleanly.
				sub.closed = true
				close(sub.ch)
				delete(keySubs, id)
			}
		}
		if len(keySubs) == 0 {
			delete(d.subs, fullKey)
		}
	}
}

func (d *sharedEtcdWatchDemux) run() {
	defer close(d.doneCh)
	defer func() {
		d.mu.Lock()
		d.closeAllSubsLocked()
		d.mu.Unlock()
	}()
	var lastRev int64
	var resync bool
	for d.ctx.Err() == nil {
		opts := []clientv3.OpOption{clientv3.WithPrefix()}
		if lastRev > 0 {
			opts = append(opts, clientv3.WithRev(lastRev+1))
		}
		wch := d.baseWatcher.Watch(d.ctx, keyspaceEtcdWatchPrefix, opts...)
		// Install the replacement watch before subscribers reload their caches.
		if resync {
			d.mu.Lock()
			d.closeAllSubsLocked()
			d.mu.Unlock()
			resync = false
		}
		for {
			select {
			case <-d.ctx.Done():
				return
			case resp, ok := <-wch:
				if !ok || resp.Canceled || resp.CompactRevision > 0 {
					// Without a replay point every subscriber must reload its cache.
					if resp.CompactRevision > 0 || lastRev == 0 {
						lastRev = 0
						resync = true
					}
					goto reconnect
				}
				d.dispatch(resp)
				lastRev = max(lastRev, resp.Header.Revision)
			}
		}
	reconnect:
		select {
		case <-d.ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (d *sharedEtcdWatchDemux) close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	doneCh := d.doneCh
	d.closeAllSubsLocked()
	d.mu.Unlock()

	d.cancel()
	if doneCh != nil {
		<-doneCh
	}
}

type nonClosingEtcdWatcher struct {
	clientv3.Watcher
	viewCtx  context.Context
	nsPrefix string
	demux    *sharedEtcdWatchDemux
}

// Watch binds the watch stream lifetime to both the caller's ctx and the
// borrowed view's ctx so that closing the borrowed view on keyspace eviction
// cancels any watch started with context.Background() without closing the
// shared underlying etcd connection. Plain exact-key watches under a keyspace
// namespace are served via the pool's sharedEtcdWatchDemux.
func (w nonClosingEtcdWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	if w.viewCtx != nil {
		watchCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(w.viewCtx, cancel)
		// Clean up the AfterFunc hook once the caller's context ends.
		context.AfterFunc(watchCtx, func() {
			stop()
		})
		ctx = watchCtx
	}
	if len(opts) == 0 && w.demux != nil && strings.HasPrefix(w.nsPrefix, keyspaceEtcdWatchPrefix) {
		return w.demux.subscribe(ctx, w.nsPrefix, key)
	}
	return w.Watcher.Watch(ctx, key, opts...)
}

func (nonClosingEtcdWatcher) Close() error { return nil }

type sharedEtcdLeaseClient struct {
	clientv3.Lease
}

func (sharedEtcdLeaseClient) Close() error { return nil }

type sharedLeaseBucket struct {
	grant clientv3.LeaseGrantResponse
	subs  map[chan *clientv3.LeaseKeepAliveResponse]func() bool
}

type sharedEtcdLeaseManager struct {
	clientv3.Lease
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	grantMu sync.Mutex // Serialize cold grants without blocking subscriber cancellation.
	mu      sync.Mutex
	leases  map[int64]*sharedLeaseBucket
	byID    map[clientv3.LeaseID]*sharedLeaseBucket // nil marks an expired shared ID.
}

func newSharedEtcdLeaseManager(base *clientv3.Client) *sharedEtcdLeaseManager {
	ctx, cancel := context.WithCancel(base.Ctx())
	return &sharedEtcdLeaseManager{
		Lease: base.Lease, ctx: ctx, cancel: cancel,
		leases: make(map[int64]*sharedLeaseBucket),
		byID:   make(map[clientv3.LeaseID]*sharedLeaseBucket),
	}
}

func (m *sharedEtcdLeaseManager) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	m.grantMu.Lock()
	defer m.grantMu.Unlock()
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	b := m.leases[ttl]
	m.mu.Unlock()
	if b != nil {
		grant := b.grant
		return &grant, nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(m.ctx, cancel)
	defer stop()
	grant, err := m.Lease.Grant(ctx, ttl)
	if err != nil {
		return nil, err
	}
	stream, err := m.Lease.KeepAlive(m.ctx, grant.ID)
	if err != nil {
		m.revoke(grant.ID)
		return nil, err
	}
	b = &sharedLeaseBucket{grant: *grant, subs: make(map[chan *clientv3.LeaseKeepAliveResponse]func() bool)}
	m.mu.Lock()
	m.leases[ttl] = b
	m.byID[grant.ID] = b
	m.mu.Unlock()
	m.wg.Add(1)
	go m.run(ttl, b, stream)
	return grant, nil
}

func (m *sharedEtcdLeaseManager) run(ttl int64, b *sharedLeaseBucket, stream <-chan *clientv3.LeaseKeepAliveResponse) {
	defer m.wg.Done()
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.ctx.Err() == nil {
			delete(m.leases, ttl)
		}
		m.byID[b.grant.ID] = nil
		for ch, stop := range b.subs {
			stop()
			delete(b.subs, ch)
			close(ch)
		}
	}()
	for {
		select {
		case <-m.ctx.Done():
			return
		case resp, ok := <-stream:
			if !ok {
				return
			}
			m.mu.Lock()
			for ch := range b.subs {
				select {
				case ch <- resp:
				default:
				}
			}
			m.mu.Unlock()
		}
	}
}

func (m *sharedEtcdLeaseManager) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	m.mu.Lock()
	b, managed := m.byID[id]
	if !managed {
		m.mu.Unlock()
		return m.Lease.KeepAlive(ctx, id)
	}
	defer m.mu.Unlock()
	ch := make(chan *clientv3.LeaseKeepAliveResponse, 1)
	if b == nil || ctx.Err() != nil || m.ctx.Err() != nil {
		close(ch)
		return ch, nil
	}
	b.subs[ch] = context.AfterFunc(ctx, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if _, ok := b.subs[ch]; ok {
			delete(b.subs, ch)
			close(ch)
		}
	})
	return ch, nil
}

func (m *sharedEtcdLeaseManager) Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	m.mu.Lock()
	_, managed := m.byID[id]
	m.mu.Unlock()
	if managed {
		return &clientv3.LeaseRevokeResponse{}, nil
	}
	return m.Lease.Revoke(ctx, id)
}

func (m *sharedEtcdLeaseManager) revoke(id clientv3.LeaseID) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := m.Lease.Revoke(ctx, id); err != nil {
		logutil.BgLogger().Warn("failed to revoke shared etcd lease", zap.Error(err))
	}
}

func (m *sharedEtcdLeaseManager) Close() error {
	m.cancel()
	m.grantMu.Lock()
	defer m.grantMu.Unlock()
	m.wg.Wait()
	for ttl, b := range m.leases {
		m.revoke(b.grant.ID)
		delete(m.leases, ttl)
	}
	return nil
}

type sharedEtcdPoolEntry struct {
	refs   int // borrowed views, protected by etcdPool.mu
	cli    *clientv3.Client
	demux  *sharedEtcdWatchDemux
	leases *sharedEtcdLeaseManager
}

func newSharedEtcdPoolEntry(base *clientv3.Client) *sharedEtcdPoolEntry {
	return &sharedEtcdPoolEntry{
		cli:    base,
		leases: newSharedEtcdLeaseManager(base),
		demux:  newSharedEtcdWatchDemux(base.Ctx(), base.Watcher),
	}
}

func (e *sharedEtcdPoolEntry) close() {
	e.demux.close()
	_ = e.leases.Close()
	_ = e.cli.Close()
}

// etcdPool owns the underlying clients for a pod's keyspace views.
type etcdPool struct {
	mu     sync.Mutex
	closed bool
	byKey  map[string]*sharedEtcdPoolEntry
}

// newEtcdPool creates an empty pool.
func newEtcdPool() *etcdPool {
	return &etcdPool{byKey: make(map[string]*sharedEtcdPoolEntry)}
}

func (e *sharedEtcdPoolEntry) borrow(nsPrefix string) *clientv3.Client {
	base := e.cli
	view := clientv3.NewCtxClient(base.Ctx(), clientv3.WithZapLogger(base.GetLogger()))
	view.Cluster = base.Cluster
	view.Auth = base.Auth
	view.Maintenance = base.Maintenance
	kvCli := base.KV
	watcherCli := base.Watcher
	var leaseCli clientv3.Lease = e.leases
	if nsPrefix != "" {
		kvCli = namespace.NewKV(kvCli, nsPrefix)
		watcherCli = namespace.NewWatcher(watcherCli, nsPrefix)
		leaseCli = namespace.NewLease(leaseCli, nsPrefix)
	}
	view.KV = kvCli
	view.Watcher = nonClosingEtcdWatcher{
		Watcher:  watcherCli,
		viewCtx:  view.Ctx(),
		nsPrefix: nsPrefix,
		demux:    e.demux,
	}
	view.Lease = sharedEtcdLeaseClient{Lease: leaseCli}
	return view
}

// acquire returns independently closable namespaced and unprefixed views.
func (p *etcdPool) acquire(store kv.Storage) (namespacedCli *clientv3.Client, unprefixedCli *clientv3.Client, err error) {
	etcdStore, addrs, err := kvstore.GetEtcdAddrs(store)
	if err != nil {
		return nil, nil, err
	}
	if len(addrs) == 0 {
		return nil, nil, nil
	}
	entry, key, err := p.acquireEntry(addrs, etcdStore.TLSConfig(), 2)
	if err != nil {
		return nil, nil, err
	}
	var nsPrefix string
	if len(store.GetCodec().GetKeyspace()) > 0 {
		nsPrefix = keyspace.MakeKeyspaceEtcdNamespace(store.GetCodec())
	}
	namespacedCli = entry.borrow(nsPrefix)
	unprefixedCli = entry.borrow("")
	release := func() { p.releaseEntry(key, entry) }
	context.AfterFunc(namespacedCli.Ctx(), release)
	context.AfterFunc(unprefixedCli.Ctx(), release)
	return namespacedCli, unprefixedCli, nil
}

// The pod pins its endpoint group until pool shutdown. Tenant views release
// their references independently when each view closes.
func (p *etcdPool) acquireEntry(addrs []string, tlsConfig *tls.Config, refs int) (*sharedEtcdPoolEntry, string, error) {
	sorted := slices.Clone(addrs)
	slices.Sort(sorted)
	key := strings.Join(sorted, ",")

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, "", errors.New("etcd pool is closed")
	}

	entry, ok := p.byKey[key]
	if !ok {
		base, err2 := kvstore.NewEtcdCliWithTLS(addrs, tlsConfig)
		if err2 != nil {
			return nil, "", err2
		}
		entry = newSharedEtcdPoolEntry(base)
		p.byKey[key] = entry
	}
	entry.refs += refs

	return entry, key, nil
}

func (p *etcdPool) releaseEntry(key string, entry *sharedEtcdPoolEntry) {
	p.mu.Lock()
	entry.refs--
	if entry.refs != 0 || p.byKey[key] != entry {
		p.mu.Unlock()
		return
	}
	delete(p.byKey, key)
	p.mu.Unlock()
	entry.close()
}

// Close rejects new acquisitions and closes remaining endpoint groups.
func (p *etcdPool) Close() {
	p.mu.Lock()
	p.closed = true
	entries := p.byKey
	p.byKey = nil
	p.mu.Unlock()
	for _, entry := range entries {
		entry.close()
	}
}

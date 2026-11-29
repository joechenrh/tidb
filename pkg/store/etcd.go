// Copyright 2024 PingCAP, Inc.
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

package store

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/namespace"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/keepalive"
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
// and forwarding goroutines to O(1) process-wide.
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
	for {
		if d.ctx.Err() != nil {
			d.mu.Lock()
			d.closeAllSubsLocked()
			d.mu.Unlock()
			return
		}
		wch := d.baseWatcher.Watch(d.ctx, keyspaceEtcdWatchPrefix, clientv3.WithPrefix())
		for {
			select {
			case <-d.ctx.Done():
				d.mu.Lock()
				d.closeAllSubsLocked()
				d.mu.Unlock()
				return
			case resp, ok := <-wch:
				if !ok {
					// Underlying stream closed; notify all subscribers so they can re-sync.
					d.mu.Lock()
					d.closeAllSubsLocked()
					d.mu.Unlock()
					goto reconnect
				}
				if resp.Canceled {
					d.mu.Lock()
					d.closeAllSubsLocked()
					d.mu.Unlock()
					goto reconnect
				}
				d.dispatch(resp)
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
// namespace are served via the process-wide sharedEtcdWatchDemux.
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

type nonClosingEtcdLease struct {
	clientv3.Lease
}

func (nonClosingEtcdLease) Close() error { return nil }

type sharedEtcdPoolEntry struct {
	cli   *clientv3.Client
	demux *sharedEtcdWatchDemux
}

var sharedEtcdClients struct {
	sync.Mutex
	byKey map[string]*sharedEtcdPoolEntry
}

func init() {
	sharedEtcdClients.byKey = make(map[string]*sharedEtcdPoolEntry)
}

func newBorrowedEtcdView(base *clientv3.Client, demux *sharedEtcdWatchDemux, nsPrefix string) *clientv3.Client {
	view := clientv3.NewCtxClient(base.Ctx(), clientv3.WithZapLogger(base.GetLogger()))
	view.Cluster = base.Cluster
	view.Auth = base.Auth
	view.Maintenance = base.Maintenance
	kvCli := base.KV
	watcherCli := base.Watcher
	leaseCli := base.Lease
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
		demux:    demux,
	}
	view.Lease = nonClosingEtcdLease{Lease: leaseCli}
	return view
}

// AcquireSharedEtcdCli returns a namespaced view and an unprefixed view backed
// by a process-wide pooled etcd client for the given store endpoints.
// Closing the returned views cancels their view context without closing the
// shared underlying gRPC connection. Call CloseSharedEtcdClients() on shutdown.
func AcquireSharedEtcdCli(store kv.Storage) (namespacedCli *clientv3.Client, unprefixedCli *clientv3.Client, err error) {
	etcdStore, addrs, err := GetEtcdAddrs(store)
	if err != nil || len(addrs) == 0 {
		return nil, nil, err
	}
	sorted := slices.Clone(addrs)
	slices.Sort(sorted)
	key := strings.Join(sorted, ",")

	sharedEtcdClients.Lock()
	entry, ok := sharedEtcdClients.byKey[key]
	if !ok {
		base, err2 := NewEtcdCliWithAddrs(addrs, etcdStore)
		if err2 != nil {
			sharedEtcdClients.Unlock()
			return nil, nil, err2
		}
		entry = &sharedEtcdPoolEntry{
			cli:   base,
			demux: newSharedEtcdWatchDemux(base.Ctx(), base.Watcher),
		}
		sharedEtcdClients.byKey[key] = entry
	}
	sharedEtcdClients.Unlock()

	var nsPrefix string
	if len(store.GetCodec().GetKeyspace()) > 0 {
		nsPrefix = keyspace.MakeKeyspaceEtcdNamespace(store.GetCodec())
	}
	return newBorrowedEtcdView(entry.cli, entry.demux, nsPrefix), newBorrowedEtcdView(entry.cli, entry.demux, ""), nil
}

// AcquireSharedEtcdCliWithAddrs returns a borrowed view of the process-wide
// pooled etcd client for the specified endpoints and optional namespace prefix.
func AcquireSharedEtcdCliWithAddrs(addrs []string, ebd kv.EtcdBackend, nsPrefix string) (*clientv3.Client, error) {
	if len(addrs) == 0 {
		return nil, nil
	}
	sorted := slices.Clone(addrs)
	slices.Sort(sorted)
	key := strings.Join(sorted, ",")

	sharedEtcdClients.Lock()
	entry, ok := sharedEtcdClients.byKey[key]
	if !ok {
		base, err := NewEtcdCliWithAddrs(addrs, ebd)
		if err != nil {
			sharedEtcdClients.Unlock()
			return nil, err
		}
		entry = &sharedEtcdPoolEntry{
			cli:   base,
			demux: newSharedEtcdWatchDemux(base.Ctx(), base.Watcher),
		}
		sharedEtcdClients.byKey[key] = entry
	}
	sharedEtcdClients.Unlock()

	return newBorrowedEtcdView(entry.cli, entry.demux, nsPrefix), nil
}

// CloseSharedEtcdClients closes all pooled shared etcd clients on shutdown.
func CloseSharedEtcdClients() {
	sharedEtcdClients.Lock()
	entries := make([]*sharedEtcdPoolEntry, 0, len(sharedEtcdClients.byKey))
	for k, e := range sharedEtcdClients.byKey {
		entries = append(entries, e)
		delete(sharedEtcdClients.byKey, k)
	}
	sharedEtcdClients.Unlock()

	for _, e := range entries {
		if e.demux != nil {
			e.demux.close()
		}
		_ = e.cli.Close()
	}
}

// NewEtcdCli creates a new clientv3.Client from store if the store support it.
// the returned client will have the same keyspace the store, and it might be nil.
// TODO currently uni-store/mock-tikv/tikv all implements EtcdBackend while they don't support actually.
// refactor this part.
func NewEtcdCli(store kv.Storage) (*clientv3.Client, error) {
	etcdStore, addrs, err := GetEtcdAddrs(store)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, nil
	}
	cli, err := NewEtcdCliWithAddrs(addrs, etcdStore)
	if err != nil {
		return nil, err
	}
	if len(store.GetCodec().GetKeyspace()) > 0 {
		etcd.SetEtcdCliByNamespace(cli, keyspace.MakeKeyspaceEtcdNamespace(store.GetCodec()))
	}
	return cli, nil
}

// GetEtcdAddrs gets the etcd addrs from store if the store support it.
func GetEtcdAddrs(store kv.Storage) (kv.EtcdBackend, []string, error) {
	etcdStore, ok := store.(kv.EtcdBackend)
	if !ok {
		return nil, nil, nil
	}
	addrs, err := etcdStore.EtcdAddrs()
	if err != nil {
		return nil, nil, err
	}
	return etcdStore, addrs, nil
}

// NewEtcdCliWithAddrs creates a new clientv3.Client with specified addrs and etcd backend.
func NewEtcdCliWithAddrs(addrs []string, ebd kv.EtcdBackend) (*clientv3.Client, error) {
	cfg := config.GetGlobalConfig()
	etcdLogCfg := zap.NewProductionConfig()
	etcdLogCfg.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)
	backoffCfg := backoff.DefaultConfig
	backoffCfg.MaxDelay = 3 * time.Second
	cli, err := clientv3.New(clientv3.Config{
		LogConfig:        &etcdLogCfg,
		Endpoints:        addrs,
		AutoSyncInterval: 30 * time.Second,
		DialTimeout:      5 * time.Second,
		DialOptions: []grpc.DialOption{
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff: backoffCfg,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:    time.Duration(cfg.TiKVClient.GrpcKeepAliveTime) * time.Second,
				Timeout: time.Duration(cfg.TiKVClient.GrpcKeepAliveTimeout) * time.Second,
			}),
		},
		TLS: ebd.TLSConfig(),
	})
	return cli, err
}

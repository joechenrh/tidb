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

type nonClosingEtcdWatcher struct {
	clientv3.Watcher
	viewCtx context.Context
}

// Watch binds the watch stream lifetime to both the caller's ctx and the
// borrowed view's ctx so that closing the borrowed view on keyspace eviction
// cancels any watch started with context.Background() without closing the
// shared underlying etcd connection.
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
	return w.Watcher.Watch(ctx, key, opts...)
}

func (nonClosingEtcdWatcher) Close() error { return nil }

type nonClosingEtcdLease struct {
	clientv3.Lease
}

func (nonClosingEtcdLease) Close() error { return nil }

var sharedEtcdClients struct {
	sync.Mutex
	byKey map[string]*clientv3.Client
}

func init() {
	sharedEtcdClients.byKey = make(map[string]*clientv3.Client)
}

func newBorrowedEtcdView(base *clientv3.Client, nsPrefix string) *clientv3.Client {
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
	view.Watcher = nonClosingEtcdWatcher{Watcher: watcherCli, viewCtx: view.Ctx()}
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
	base, ok := sharedEtcdClients.byKey[key]
	if !ok {
		base, err = NewEtcdCliWithAddrs(addrs, etcdStore)
		if err != nil {
			sharedEtcdClients.Unlock()
			return nil, nil, err
		}
		sharedEtcdClients.byKey[key] = base
	}
	sharedEtcdClients.Unlock()

	var nsPrefix string
	if len(store.GetCodec().GetKeyspace()) > 0 {
		nsPrefix = keyspace.MakeKeyspaceEtcdNamespace(store.GetCodec())
	}
	return newBorrowedEtcdView(base, nsPrefix), newBorrowedEtcdView(base, ""), nil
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
	base, ok := sharedEtcdClients.byKey[key]
	if !ok {
		var err error
		base, err = NewEtcdCliWithAddrs(addrs, ebd)
		if err != nil {
			sharedEtcdClients.Unlock()
			return nil, err
		}
		sharedEtcdClients.byKey[key] = base
	}
	sharedEtcdClients.Unlock()

	return newBorrowedEtcdView(base, nsPrefix), nil
}

// CloseSharedEtcdClients closes all pooled shared etcd clients on shutdown.
func CloseSharedEtcdClients() {
	sharedEtcdClients.Lock()
	clients := make([]*clientv3.Client, 0, len(sharedEtcdClients.byKey))
	for k, cli := range sharedEtcdClients.byKey {
		clients = append(clients, cli)
		delete(sharedEtcdClients.byKey, k)
	}
	sharedEtcdClients.Unlock()

	for _, cli := range clients {
		_ = cli.Close()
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

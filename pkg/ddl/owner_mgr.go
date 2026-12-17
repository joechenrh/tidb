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

package ddl

import (
	"context"
	"sync"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/owner"
	storepkg "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/util/logutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// keyspace name -> *ownerManager
// we make it a map, as in real TiKV test and multi-keyspace pool mode, we might
// need to start multiple domains and DDL owner managers concurrently.
// for classic kernel, the keyspace name is empty, we always init it, as some
// test depends on it.
var (
	globalOwnerManagersMu sync.Mutex
	globalOwnerManagers   = map[string]*ownerManager{
		"": {},
	}
)

// StartOwnerManager starts a global DDL owner manager.
func StartOwnerManager(ctx context.Context, store kv.Storage) error {
	return StartOwnerManagerWithEtcdPool(ctx, store, nil)
}

// StartOwnerManagerWithEtcdPool borrows an owner client when a pool is supplied.
func StartOwnerManagerWithEtcdPool(ctx context.Context, store kv.Storage, etcdPool *storepkg.EtcdPool) error {
	keyspace := store.GetKeyspace()
	for {
		globalOwnerManagersMu.Lock()
		mgr := globalOwnerManagers[keyspace]
		if mgr == nil {
			mgr = &ownerManager{}
			globalOwnerManagers[keyspace] = mgr
		}
		globalOwnerManagersMu.Unlock()

		mgr.mu.Lock()
		// A previous start may have failed while we waited for this keyspace.
		if getOwnerManager(store) != mgr {
			mgr.mu.Unlock()
			continue
		}
		err := mgr.startLocked(ctx, store, etcdPool)
		if err != nil {
			globalOwnerManagersMu.Lock()
			if keyspace != "" && globalOwnerManagers[keyspace] == mgr {
				delete(globalOwnerManagers, keyspace)
			}
			globalOwnerManagersMu.Unlock()
			mgr.closeLocked()
		}
		mgr.mu.Unlock()
		return err
	}
}

// CloseOwnerManager closes the global DDL owner manager.
func CloseOwnerManager(store kv.Storage) {
	keyspace := store.GetKeyspace()
	globalOwnerManagersMu.Lock()
	mgr, ok := globalOwnerManagers[keyspace]
	if ok && keyspace != "" {
		delete(globalOwnerManagers, keyspace)
	}
	globalOwnerManagersMu.Unlock()
	if ok {
		mgr.Close()
	}
}

func getOwnerManager(store kv.Storage) *ownerManager {
	globalOwnerManagersMu.Lock()
	defer globalOwnerManagersMu.Unlock()
	return globalOwnerManagers[store.GetKeyspace()]
}

// ownerManager is used to manage lifecycle of a global DDL owner manager which
// we only want it to init session once, to avoid DDL owner change after upgrade.
type ownerManager struct {
	mu       sync.Mutex
	etcdCli  *clientv3.Client
	id       string
	ownerMgr owner.Manager
	started  bool
}

func (om *ownerManager) startLocked(ctx context.Context, store kv.Storage, etcdPool *storepkg.EtcdPool) error {
	// BR might start domain multiple times, we need to avoid it. when BR have refactored
	// this part, we can remove this.
	if om.started {
		return nil
	}
	cfg := config.GetGlobalConfig()
	if cfg.Store != config.StoreTypeTiKV {
		return nil
	}
	var (
		cli *clientv3.Client
		err error
	)
	if etcdPool != nil {
		var raw *clientv3.Client
		cli, raw, err = etcdPool.Acquire(store)
		if raw != nil {
			_ = raw.Close()
		}
	} else {
		cli, err = storepkg.NewEtcdCli(store)
	}
	if err != nil {
		return errors.Trace(err)
	}
	if cli == nil {
		return errors.New("etcd client is nil, maybe the server is not started with PD")
	}
	om.id = uuid.New().String()
	om.etcdCli = cli
	om.ownerMgr = owner.NewOwnerManager(ctx, om.etcdCli, Prompt, om.id, util.DDLOwnerKey)
	om.started = true
	return nil
}

// Close closes the TiDBInstance.
func (om *ownerManager) Close() {
	om.mu.Lock()
	defer om.mu.Unlock()
	om.closeLocked()
}

func (om *ownerManager) closeLocked() {
	if om.ownerMgr != nil {
		om.ownerMgr.Close()
		om.ownerMgr = nil
	}
	if om.etcdCli != nil {
		if err := om.etcdCli.Close(); err != nil && !errors.ErrorEqual(err, context.Canceled) {
			logutil.BgLogger().Error("close etcd client failed", zap.Error(err))
		}
		om.etcdCli = nil
	}
	om.started = false
}

func (om *ownerManager) ID() string {
	return om.id
}

func (om *ownerManager) OwnerManager() owner.Manager {
	return om.ownerMgr
}

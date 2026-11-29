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

package domain

import (
	"context"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics/handle"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/logutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	// ngaut/pools.NewResourcePool creates sessions lazily on demand; capacity only
	// sizes the channel buffer (a few KB). Keep capacity large enough for DDL's
	// workerPool + delRange + jobScheduler + nested SubmitBatch sessions, and use a
	// shorter idle timeout so burst DDL sessions are quickly recycled.
	thinDDLSessionPoolCap     = 64
	thinDDLSessionIdleTimeout = 30 * time.Second

	// Fallback refresh interval for thin privilege and sysvar caches when etcd
	// watch demultiplexing delivers live updates.
	thinCacheFallbackInterval = 10 * time.Minute
)

// StartThin starts only the minimal services needed to serve full client SQL
// (and optional lightweight DDL) for a co-hosted keyspace inside a
// multi-keyspace TiDB pool. Heavy background loops (DXF, Runaway sync, TopN
// slow query, topology sync, log backup, replica check, RU writer, serverID
// keeper) are intentionally omitted.
//
// When runDDL and lazyDDL are both true, DDL workers, DDL owner election,
// MDLCheckLoop, and ServerInfoSyncLoop are deferred until EnsureThinDDLStarted
// is triggered by the keyspace's first DDL statement.
func (do *Domain) StartThin(runDDL, lazyDDL bool) error {
	do.thinDDLRunEnabled = runDDL
	if !runDDL {
		do.thinDDLStarted.Store(true)
	} else if !lazyDDL {
		if err := do.EnsureThinDDLStarted(); err != nil {
			return err
		}
	}

	do.wg.Run(func() {
		do.isSyncer.SyncLoop(do.ctx)
	}, "loadSchemaInLoop")

	return nil
}

// EnsureThinDDLStarted lazily activates DDL workers, DDL owner campaign,
// MDLCheckLoop, and ServerInfoSyncLoop for a thin multi-keyspace Domain on its
// first DDL statement. On non-thin domains or once started, it is a lock-free
// no-op.
func (do *Domain) EnsureThinDDLStarted() error {
	if !do.thinMode || !do.thinDDLRunEnabled || do.thinDDLStarted.Load() {
		return nil
	}

	do.thinDDLMu.Lock()
	defer do.thinDDLMu.Unlock()
	if do.thinDDLStarted.Load() {
		return nil
	}
	if err := do.ctx.Err(); err != nil {
		return err
	}

	sysFac := func() (pools.Resource, error) {
		return do.sysExecutorFactory(do)
	}
	sysCtxPool := pools.NewResourcePool(sysFac, thinDDLSessionPoolCap, thinDDLSessionPoolCap, thinDDLSessionIdleTimeout)
	if err := do.ddl.Start(ddl.Normal, sysCtxPool); err != nil {
		sysCtxPool.Close()
		return err
	}
	do.minJobIDRefresher = do.ddl.GetMinJobIDRefresher()
	do.isSyncer.SetMinJobIDRefresher(do.minJobIDRefresher)

	do.wg.Run(func() {
		do.isSyncer.MDLCheckLoop(do.ctx)
	}, "mdlCheckLoop")
	do.wg.Run(func() {
		do.info.ServerInfoSyncer().ServerInfoSyncLoop(do.store, do.exit)
	}, "infoSyncerKeeper")

	do.thinDDLStarted.Store(true)
	logutil.BgLogger().Info("lazily activated thin keyspace DDL runtime",
		zap.String("keyspace", do.store.GetKeyspace()))
	return nil
}

// ThinDDLStarted reports whether DDL workers have been started on this thin
// Domain.
func (do *Domain) ThinDDLStarted() bool {
	return do.thinDDLStarted.Load()
}

// InitInstancePlanCacheThin initializes a zero-capacity, zero-goroutine
// InstancePlanCache so callers inspecting INFORMATION_SCHEMA.TIDB_INSTANCE_PLAN_CACHE
// never observe a nil pointer while avoiding per-keyspace eviction and metrics
// background goroutines.
func (do *Domain) InitInstancePlanCacheThin() {
	if NewInstancePlanCache != nil {
		do.instancePlanCache = NewInstancePlanCache(0, 0)
	}
}

// LoadPrivilegeThin initializes privilege handling for a thin keyspace Domain
// without holding a permanently pinned internal session. Privilege table reads
// borrow transient sessions from SysSessionPool, and invalidations arrive over
// the shared etcd watch demultiplexer.
func (do *Domain) LoadPrivilegeThin() error {
	do.privHandle = privileges.NewHandle(do.SysSessionPool(), &thinGlobalVarAccessor{do: do})

	var watchCh clientv3.WatchChan
	duration := 5 * time.Minute
	if do.etcdClient != nil {
		watchCh = do.etcdClient.Watch(do.ctx, privilegeKey)
		duration = thinCacheFallbackInterval
	}

	do.wg.Run(func() {
		defer func() {
			logutil.BgLogger().Info("loadPrivilegeThin exited.")
		}()
		defer util.Recover(metrics.LabelDomain, "loadPrivilegeThin", nil, false)

		var count int
		for {
			var event PrivilegeEvent
			select {
			case <-do.exit:
				return
			case resp, ok := <-watchCh:
				if ok {
					count = 0
					event = do.decodePrivilegeEvent(resp)
					event = do.batchReadMoreData(watchCh, event)
				} else {
					if do.ctx.Err() != nil {
						return
					}
					logutil.BgLogger().Warn("load privilege thin watch channel closed")
					watchCh = do.etcdClient.Watch(do.ctx, privilegeKey)
					count++
					if count > 10 {
						time.Sleep(time.Duration(count) * time.Second)
					}
					continue
				}
			case <-time.After(duration):
				event.All = true
				event = do.batchReadMoreData(watchCh, event)
			}

			if !event.All && len(event.UserList) == 0 {
				continue
			}

			err := privReloadEvent(do.privHandle, &event)
			metrics.LoadPrivilegeCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
			if err != nil {
				logutil.BgLogger().Error("load privilege failed", zap.Error(err))
			}
		}
	}, "loadPrivilegeThin")
	return nil
}

// LoadSysVarCacheThin populates the sysvar cache using a transient session from
// SysSessionPool and watches SysVarCacheKey using do.ctx (canceling cleanly on
// keyspace eviction) with a 10-minute fallback refresh instead of 30s polling.
func (do *Domain) LoadSysVarCacheThin() error {
	if err := do.rebuildSysVarCache(nil); err != nil {
		return err
	}

	var watchCh clientv3.WatchChan
	duration := 30 * time.Second
	if do.etcdClient != nil {
		watchCh = do.etcdClient.Watch(do.ctx, ddlutil.SysVarCacheKey)
		duration = thinCacheFallbackInterval
	}

	do.wg.Run(func() {
		defer func() {
			logutil.BgLogger().Info("LoadSysVarCacheThin exited.")
		}()
		defer util.Recover(metrics.LabelDomain, "LoadSysVarCacheThin", nil, false)

		var count int
		for {
			ok := true
			select {
			case <-do.exit:
				return
			case _, ok = <-watchCh:
			case <-time.After(duration):
			}

			if !ok {
				if do.ctx.Err() != nil {
					return
				}
				logutil.BgLogger().Warn("LoadSysVarCacheThin watch channel closed")
				watchCh = do.etcdClient.Watch(do.ctx, ddlutil.SysVarCacheKey)
				count++
				if count > 10 {
					time.Sleep(time.Duration(count) * time.Second)
				}
				continue
			}
			count = 0
			logutil.BgLogger().Debug("Rebuilding thin sysvar cache from etcd watch event.")
			err := do.rebuildSysVarCache(nil)
			metrics.LoadSysVarCacheCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
			if err != nil {
				logutil.BgLogger().Warn("LoadSysVarCacheThin failed", zap.Error(err))
			}
		}
	}, "LoadSysVarCacheThin")
	return nil
}

// LoadStatsThin initializes a minimal StatsHandle with zero background workers
// (no auto-analyze, no stats owner campaign, no delta dumpers, no sub-loaders).
func (do *Domain) LoadStatsThin(ctx context.Context) error {
	statsHandle, err := handle.NewHandle(
		ctx,
		0,
		do.advancedSysSessionPool,
		&do.sysProcesses,
		nil,
		do.NextConnID,
		do.ReleaseConnID,
	)
	if err != nil {
		return err
	}
	close(statsHandle.InitStatsDone)
	do.statsHandle.Store(statsHandle)
	if do.ddl != nil {
		do.ddl.RegisterStatsHandle(statsHandle)
	}
	return nil
}

// thinGlobalVarAccessor serves read-only global sysvar lookups for
// privileges.Handle directly from Domain's sysvar cache without pinning a
// long-lived internal session.
type thinGlobalVarAccessor struct {
	do *Domain
}

var _ variable.GlobalVarAccessor = (*thinGlobalVarAccessor)(nil)

func (a *thinGlobalVarAccessor) GetGlobalSysVar(name string) (string, error) {
	return a.do.GetGlobalVar(name)
}

func (*thinGlobalVarAccessor) SetGlobalSysVar(context.Context, string, string) error {
	return errors.New("SetGlobalSysVar is not supported on thinGlobalVarAccessor")
}

func (*thinGlobalVarAccessor) SetInstanceSysVar(context.Context, string, string) error {
	return errors.New("SetInstanceSysVar is not supported on thinGlobalVarAccessor")
}

func (*thinGlobalVarAccessor) SetGlobalSysVarOnly(context.Context, string, string, bool) error {
	return errors.New("SetGlobalSysVarOnly is not supported on thinGlobalVarAccessor")
}

func (*thinGlobalVarAccessor) GetTiDBTableValue(string) (string, error) {
	return "", errors.New("GetTiDBTableValue is not supported on thinGlobalVarAccessor")
}

func (*thinGlobalVarAccessor) SetTiDBTableValue(string, string, string) error {
	return errors.New("SetTiDBTableValue is not supported on thinGlobalVarAccessor")
}

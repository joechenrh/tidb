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
	"strconv"
	"sync"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics/handle"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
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

	// Negative-cache TTL for on-demand table/column stats lookups so un-analyzed
	// tables are not repeatedly queried against TiKV during CBO compilation.
	thinStatsRetryInterval = 5 * time.Minute
)

// StartThin starts only the minimal services needed to serve full client SQL
// (and optional lightweight DDL) for a co-hosted keyspace inside a
// multi-keyspace TiDB pool. Heavy background loops (DXF, Runaway sync, TopN
// slow query, topology sync, log backup, replica check, RU writer, serverID
// keeper) are intentionally omitted.
//
// When runDDL and lazyDDL are both true, DDL workers, DDL owner election,
// MDLCheckLoop, and ServerInfoSyncLoop are deferred until EnsureThinDDLStarted
// or AcquireThinDDL is triggered by the keyspace's first DDL statement.
func (do *Domain) StartThin(runDDL, lazyDDL bool) error {
	do.initThinGuardrails()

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

func (do *Domain) initThinGuardrails() {
	mk := config.GetGlobalConfig().MultiKeyspace
	if mk.PerKeyspaceMemQuotaMB > 0 {
		quotaBytes := mk.PerKeyspaceMemQuotaMB << 20
		tracker := memory.NewTracker(memory.LabelForSession, quotaBytes)
		tracker.SetActionOnExceed(&keyspaceMemExceedAction{keyspace: do.store.GetKeyspace()})
		do.ksMemTracker = tracker
	}
	if mk.PerKeyspaceMaxConcurrency > 0 {
		// Reserve dedicated fast-query headroom above the heavy-query cap so
		// analytical JOINs/aggregations within a tenant cannot starve that same
		// tenant's fast primary-key point lookups or SHOW statements.
		fastReserve := max(2, mk.PerKeyspaceMaxConcurrency)
		do.ksHeavyQuerySem = make(chan struct{}, mk.PerKeyspaceMaxConcurrency)
		do.ksQuerySem = make(chan struct{}, mk.PerKeyspaceMaxConcurrency+fastReserve)
	}
}

// IsThinMode reports whether this Domain is running as a lightweight co-hosted
// keyspace runtime inside a multi-keyspace TiDB pool.
func (do *Domain) IsThinMode() bool {
	return do != nil && do.thinMode
}

// KeyspaceVars returns the tenant-scoped KeyspaceVars owned by this Domain, or
// vardef.DefaultKeyspaceVars() when unset.
func (do *Domain) KeyspaceVars() *vardef.KeyspaceVars {
	if do != nil && do.ksVars != nil {
		return do.ksVars
	}
	return vardef.DefaultKeyspaceVars()
}

// KeyspaceMemTracker returns the aggregate per-keyspace root memory tracker in
// thin multi-keyspace mode, or nil when per-keyspace memory limiting is disabled.
func (do *Domain) KeyspaceMemTracker() *memory.Tracker {
	if do == nil || !do.thinMode {
		return nil
	}
	return do.ksMemTracker
}

// AcquireThinQuerySlot acquires a concurrency admission slot for a user SQL
// statement on this keyspace (defaulting to heavy class for backward
// compatibility). Returns (nil, nil) when concurrency limiting is disabled.
func (do *Domain) AcquireThinQuerySlot(ctx context.Context) (func(), error) {
	return do.AcquireThinQuerySlotForClass(ctx, true)
}

// AcquireThinQuerySlotForClass acquires a per-keyspace concurrency slot with
// intra-tenant fast/heavy separation: heavy analytical queries (joins, group-by,
// aggregations, scans) are capped at PerKeyspaceMaxConcurrency, while fast OLTP
// queries (single-table point lookups, SHOW, simple DML) use reserved fast
// slots so heavy queries cannot starve the same tenant's online point queries.
func (do *Domain) AcquireThinQuerySlotForClass(ctx context.Context, heavy bool) (func(), error) {
	if do == nil || !do.thinMode || do.ksQuerySem == nil {
		return nil, nil
	}
	if heavy && do.ksHeavyQuerySem != nil {
		select {
		case do.ksHeavyQuerySem <- struct{}{}:
		case <-ctx.Done():
			do.ksRejectedQueries.Add(1)
			return nil, ctx.Err()
		}
	}
	select {
	case do.ksQuerySem <- struct{}{}:
		do.ksActiveQueries.Add(1)
		var once sync.Once
		return func() {
			once.Do(func() {
				do.ksActiveQueries.Add(-1)
				<-do.ksQuerySem
				if heavy && do.ksHeavyQuerySem != nil {
					<-do.ksHeavyQuerySem
				}
			})
		}, nil
	case <-ctx.Done():
		if heavy && do.ksHeavyQuerySem != nil {
			<-do.ksHeavyQuerySem
		}
		do.ksRejectedQueries.Add(1)
		return nil, ctx.Err()
	}
}

// ThinMetrics returns lightweight per-keyspace observability counters for
// /multi-keyspace/status.
func (do *Domain) ThinMetrics() (activeQueries, rejectedQueries, memConsumed int64) {
	if do == nil {
		return 0, 0, 0
	}
	activeQueries = do.ksActiveQueries.Load()
	rejectedQueries = do.ksRejectedQueries.Load()
	if do.ksMemTracker != nil {
		memConsumed = do.ksMemTracker.BytesConsumed()
	}
	return activeQueries, rejectedQueries, memConsumed
}

// AcquireThinDDL lazily activates (or wakes from idle sleep) the keyspace's DDL
// runtime and pins an in-flight DDL reference so SleepThinDDLIfIdle will not
// retire the DDL owner while a DDL statement is executing.
func (do *Domain) AcquireThinDDL() (func(), error) {
	if do == nil || !do.thinMode || !do.thinDDLRunEnabled {
		return nil, nil
	}

	do.thinDDLMu.Lock()
	if do.thinDDLClosing.Load() {
		do.thinDDLMu.Unlock()
		return nil, context.Canceled
	}
	if err := do.ctx.Err(); err != nil {
		do.thinDDLMu.Unlock()
		return nil, err
	}
	if !do.thinDDLStarted.Load() {
		if err := do.startThinDDLLocked(); err != nil {
			do.thinDDLMu.Unlock()
			return nil, err
		}
	} else if do.thinDDLSleeping.Load() {
		if om := do.ddl.OwnerManager(); om != nil {
			if err := om.CampaignOwner(); err != nil {
				do.thinDDLMu.Unlock()
				return nil, err
			}
		}
		do.thinDDLSleeping.Store(false)
		logutil.BgLogger().Info("woke sleeping thin keyspace DDL runtime",
			zap.String("keyspace", do.store.GetKeyspace()))
	}
	do.thinDDLActiveOps.Add(1)
	do.thinDDLLastUsed.Store(time.Now().UnixNano())
	do.thinDDLMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			do.thinDDLLastUsed.Store(time.Now().UnixNano())
			do.thinDDLActiveOps.Add(-1)
		})
	}, nil
}

func (do *Domain) startThinDDLLocked() error {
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
	do.thinDDLSleeping.Store(false)
	do.thinDDLLastUsed.Store(time.Now().UnixNano())
	logutil.BgLogger().Info("lazily activated thin keyspace DDL runtime",
		zap.String("keyspace", do.store.GetKeyspace()))
	return nil
}

// EnsureThinDDLStarted lazily activates DDL workers, DDL owner campaign,
// MDLCheckLoop, and ServerInfoSyncLoop for a thin multi-keyspace Domain on its
// first DDL statement (or wakes it if sleeping).
func (do *Domain) EnsureThinDDLStarted() error {
	release, err := do.AcquireThinDDL()
	if err != nil {
		return err
	}
	if release != nil {
		release()
	}
	return nil
}

// SleepThinDDLIfIdle retires the DDL owner and shuts down the heavy DDL worker
// pool (~60+ goroutines and etcd owner lease) when a keyspace has executed no
// DDL for at least idleTimeout. Subsequent DDL statements seamlessly re-campaign
// and restart the worker pool via AcquireThinDDL.
func (do *Domain) SleepThinDDLIfIdle(idleTimeout time.Duration) bool {
	if do == nil || !do.thinMode || !do.thinDDLRunEnabled || idleTimeout <= 0 {
		return false
	}
	if !do.thinDDLStarted.Load() || do.thinDDLSleeping.Load() || do.thinDDLActiveOps.Load() > 0 {
		return false
	}
	lastUsed := do.thinDDLLastUsed.Load()
	if lastUsed == 0 || time.Since(time.Unix(0, lastUsed)) < idleTimeout {
		return false
	}

	do.thinDDLMu.Lock()
	defer do.thinDDLMu.Unlock()
	if do.thinDDLClosing.Load() || do.ctx.Err() != nil || !do.thinDDLStarted.Load() || do.thinDDLSleeping.Load() || do.thinDDLActiveOps.Load() > 0 {
		return false
	}
	if lastUsed = do.thinDDLLastUsed.Load(); lastUsed == 0 || time.Since(time.Unix(0, lastUsed)) < idleTimeout {
		return false
	}
	if om := do.ddl.OwnerManager(); om != nil {
		om.CampaignCancel()
	}
	do.thinDDLSleeping.Store(true)
	logutil.BgLogger().Info("put idle thin keyspace DDL runtime to sleep",
		zap.String("keyspace", do.store.GetKeyspace()),
		zap.Duration("idleTimeout", idleTimeout))
	return true
}

// ThinDDLStarted reports whether DDL workers have been started on this thin
// Domain.
func (do *Domain) ThinDDLStarted() bool {
	return do.thinDDLStarted.Load()
}

// ThinDDLState returns a human-readable lifecycle state for this keyspace's DDL
// runtime: "disabled", "dormant", "sleeping", or "active".
func (do *Domain) ThinDDLState() string {
	if do == nil || !do.thinDDLRunEnabled {
		return "disabled"
	}
	if !do.thinDDLStarted.Load() {
		return "dormant"
	}
	if do.thinDDLSleeping.Load() {
		return "sleeping"
	}
	return "active"
}

// ThinPlanCachePrefix returns a unique cache key prefix binding store UUID,
// physical KeyspaceID, and Keyspace name so deleted-and-recreated keyspaces
// never collide in the shared multi-keyspace plan cache.
func (do *Domain) ThinPlanCachePrefix() string {
	var ksID uint32
	if codec := do.store.GetCodec(); codec != nil {
		ksID = uint32(codec.GetKeyspaceID())
	}
	return do.store.UUID() + "\x00" + strconv.FormatUint(uint64(ksID), 10) + "\x00" + do.store.GetKeyspace() + "\x00"
}

// SetInstancePlanCacheThin attaches an explicitly constructed keyspace-scoped
// InstancePlanCache (and optional eviction cleanup hook) to a thin Domain.
func (do *Domain) SetInstancePlanCacheThin(cache sessionctx.InstancePlanCache, cleanup func()) {
	do.instancePlanCache = cache
	do.thinPlanCacheCleanup = cleanup
}

// EnsureThinTableStatsLoaded performs singleflight on-demand loading of a
// single table's statistics from mysql.stats_* into the thin keyspace's
// mapcache when CBO compiles a non-PointGet query against an uncached table.
// Un-analyzed tables are negatively cached for thinStatsRetryInterval so
// subsequent queries incur zero TiKV round-trips.
func (do *Domain) EnsureThinTableStatsLoaded(ctx context.Context, physicalID int64) {
	if do == nil || !do.thinMode || physicalID <= 0 || !config.GetGlobalConfig().MultiKeyspace.LazyStats {
		return
	}
	sh := do.StatsHandle()
	if sh == nil {
		return
	}
	if tbl, ok := sh.Get(physicalID); ok && tbl != nil && !tbl.Pseudo && tbl.IsInitialized() {
		return
	}

	now := time.Now()
	do.thinStatsMu.Lock()
	if do.thinStatsAttempted == nil {
		do.thinStatsAttempted = make(map[int64]time.Time)
		do.thinStatsLoading = make(map[int64]chan struct{})
	}
	if ts, ok := do.thinStatsAttempted[physicalID]; ok && now.Sub(ts) < thinStatsRetryInterval {
		do.thinStatsMu.Unlock()
		return
	}
	if waitCh, inFlight := do.thinStatsLoading[physicalID]; inFlight {
		do.thinStatsMu.Unlock()
		select {
		case <-waitCh:
		case <-ctx.Done():
		}
		return
	}
	doneCh := make(chan struct{})
	do.thinStatsLoading[physicalID] = doneCh
	do.thinStatsMu.Unlock()

	defer func() {
		do.thinStatsMu.Lock()
		do.thinStatsAttempted[physicalID] = time.Now()
		delete(do.thinStatsLoading, physicalID)
		do.thinStatsMu.Unlock()
		close(doneCh)
	}()

	if tbl, ok := sh.Get(physicalID); ok && tbl != nil && !tbl.Pseudo && tbl.IsInitialized() {
		return
	}

	parentCtx := do.ctx
	if parentCtx == nil {
		parentCtx = ctx
	}
	loadCtx, cancel := context.WithTimeout(parentCtx, 5*time.Second)
	defer cancel()
	if err := sh.InitStats(loadCtx, do.InfoSchema(), physicalID); err != nil {
		logutil.BgLogger().Warn("lazy thin stats load failed",
			zap.String("keyspace", do.store.GetKeyspace()),
			zap.Int64("tableID", physicalID),
			zap.Error(err))
	}
}

// EnsureThinStatsItemsLoaded synchronously loads missing non-indexed column (or
// index) histograms on demand without running background SubLoadWorker
// goroutines. Failed or un-analyzed items are negatively cached for
// thinStatsRetryInterval so repeated queries incur zero extra TiKV round-trips.
func (do *Domain) EnsureThinStatsItemsLoaded(ctx context.Context, items []model.StatsLoadItem) {
	if do == nil || !do.thinMode || len(items) == 0 || !config.GetGlobalConfig().MultiKeyspace.LazyStats {
		return
	}
	if ctx.Err() != nil {
		return
	}
	sh := do.StatsHandle()
	if sh == nil || sh.StatsSyncLoad == nil {
		return
	}

	// CollectPredicateColumnsPoint runs before DataSource.initStats, so ensure
	// each target table's base stats metadata is loaded before checking item
	// load status or reading column/index histograms inline.
	seenTables := make(map[int64]struct{}, len(items))
	for _, item := range items {
		if item.TableID <= 0 {
			continue
		}
		if _, ok := seenTables[item.TableID]; !ok {
			seenTables[item.TableID] = struct{}{}
			do.EnsureThinTableStatsLoaded(ctx, item.TableID)
		}
	}

	now := time.Now()
	var toLoad []model.StatsLoadItem
	var negCacheItems []model.StatsLoadItem
	for _, item := range items {
		tbl, ok := sh.Get(item.TableID)
		if ok && tbl != nil && !tbl.Pseudo {
			if item.IsIndex {
				_, loadNeeded := tbl.IndexIsLoadNeeded(item.ID)
				if !loadNeeded {
					continue
				}
				if tbl.ColAndIdxExistenceMap != nil && tbl.ColAndIdxExistenceMap.HasAnalyzed(item.ID, true) {
					toLoad = append(toLoad, item)
					continue
				}
			} else {
				_, loadNeeded, analyzed := tbl.ColumnIsLoadNeeded(item.ID, item.FullLoad)
				if !loadNeeded {
					continue
				}
				if analyzed {
					toLoad = append(toLoad, item)
					continue
				}
			}
		}
		negCacheItems = append(negCacheItems, item)
	}

	if len(negCacheItems) > 0 {
		do.thinStatsMu.Lock()
		if do.thinStatsItemAttempt == nil {
			do.thinStatsItemAttempt = make(map[string]time.Time)
		}
		for _, item := range negCacheItems {
			k := item.Key()
			if ts, attempted := do.thinStatsItemAttempt[k]; attempted && now.Sub(ts) < thinStatsRetryInterval {
				continue
			}
			toLoad = append(toLoad, item)
		}
		do.thinStatsMu.Unlock()
	}

	if len(toLoad) == 0 {
		return
	}
	if err := sh.LoadItemsInline(toLoad); err != nil {
		logutil.BgLogger().Warn("lazy thin column stats load failed",
			zap.String("keyspace", do.store.GetKeyspace()),
			zap.Int("itemCount", len(toLoad)),
			zap.Error(err))
	}
	if len(negCacheItems) > 0 {
		doneAt := time.Now()
		do.thinStatsMu.Lock()
		for _, item := range negCacheItems {
			do.thinStatsItemAttempt[item.Key()] = doneAt
		}
		do.thinStatsMu.Unlock()
	}
}

// LoadPrivilegeAndSysVarThin initializes privilege handling (when loadPriv is
// true) and populates the sysvar cache using transient sessions, then runs a
// single combined watch/fallback loop goroutine instead of two separate loops.
func (do *Domain) LoadPrivilegeAndSysVarThin(loadPriv bool) error {
	if loadPriv {
		do.privHandle = privileges.NewHandle(do.SysSessionPool(), &thinGlobalVarAccessor{do: do})
	}
	if err := do.rebuildSysVarCache(nil); err != nil {
		return err
	}

	var (
		privWatchCh   clientv3.WatchChan
		sysVarWatchCh clientv3.WatchChan
		duration      = 30 * time.Second
	)
	if do.etcdClient != nil {
		if loadPriv {
			privWatchCh = do.etcdClient.Watch(do.ctx, privilegeKey)
		}
		sysVarWatchCh = do.etcdClient.Watch(do.ctx, ddlutil.SysVarCacheKey)
		duration = thinCacheFallbackInterval
	}

	do.wg.Run(func() {
		defer func() {
			logutil.BgLogger().Info("thinCacheWatchLoop exited.")
		}()
		defer util.Recover(metrics.LabelDomain, "thinCacheWatchLoop", nil, false)

		ticker := time.NewTicker(duration)
		defer ticker.Stop()
		var privErrCnt, sysVarErrCnt int

		for {
			select {
			case <-do.exit:
				return
			case resp, ok := <-privWatchCh:
				if !ok {
					if do.ctx.Err() != nil {
						return
					}
					logutil.BgLogger().Warn("thin privilege watch channel closed")
					privWatchCh = do.etcdClient.Watch(do.ctx, privilegeKey)
					privErrCnt++
					if privErrCnt > 10 {
						time.Sleep(time.Duration(privErrCnt) * time.Second)
					}
					continue
				}
				privErrCnt = 0
				event := do.decodePrivilegeEvent(resp)
				event = do.batchReadMoreData(privWatchCh, event)
				if !event.All && len(event.UserList) == 0 {
					continue
				}
				err := privReloadEvent(do.privHandle, &event, do.KeyspaceVars())
				metrics.LoadPrivilegeCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
				if err != nil {
					logutil.BgLogger().Error("load privilege failed", zap.Error(err))
				}
			case _, ok := <-sysVarWatchCh:
				if !ok {
					if do.ctx.Err() != nil {
						return
					}
					logutil.BgLogger().Warn("thin sysvar watch channel closed")
					sysVarWatchCh = do.etcdClient.Watch(do.ctx, ddlutil.SysVarCacheKey)
					sysVarErrCnt++
					if sysVarErrCnt > 10 {
						time.Sleep(time.Duration(sysVarErrCnt) * time.Second)
					}
					continue
				}
				sysVarErrCnt = 0
				err := do.rebuildSysVarCache(nil)
				metrics.LoadSysVarCacheCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
				if err != nil {
					logutil.BgLogger().Warn("thin sysvar cache rebuild failed", zap.Error(err))
				}
			case <-ticker.C:
				if loadPriv && do.privHandle != nil {
					event := PrivilegeEvent{All: true}
					if privWatchCh != nil {
						event = do.batchReadMoreData(privWatchCh, event)
					}
					err := privReloadEvent(do.privHandle, &event, do.KeyspaceVars())
					metrics.LoadPrivilegeCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
					if err != nil {
						logutil.BgLogger().Error("load privilege failed", zap.Error(err))
					}
				}
				err := do.rebuildSysVarCache(nil)
				metrics.LoadSysVarCacheCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
				if err != nil {
					logutil.BgLogger().Warn("thin sysvar cache rebuild failed", zap.Error(err))
				}
			}
		}
	}, "thinCacheWatchLoop")
	return nil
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

			err := privReloadEvent(do.privHandle, &event, do.KeyspaceVars())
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

// keyspaceMemExceedAction cancels only the allocating query goroutine when a
// tenant's aggregate memory across concurrent queries exceeds
// multi-keyspace.per-keyspace-mem-quota-mb.
type keyspaceMemExceedAction struct {
	memory.BaseOOMAction
	keyspace string
}

func (a *keyspaceMemExceedAction) Action(t *memory.Tracker) {
	logutil.BgLogger().Warn("keyspace aggregate memory quota exceeded",
		zap.String("keyspace", a.keyspace),
		zap.Int64("consumed", t.BytesConsumed()),
		zap.Int64("limit", t.GetBytesLimit()))
	panic(exeerrors.ErrMemoryExceedForInstance.GenWithStackByArgs(t.SessionID.Load()))
}

func (*keyspaceMemExceedAction) GetPriority() int64 {
	return memory.DefPanicPriority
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

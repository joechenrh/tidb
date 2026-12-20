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
	"sync/atomic"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics/handle"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/deadlockhistory"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/stmtsummary"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	thinDDLDormant int32 = iota
	thinDDLActive
	thinDDLSleeping
	thinDDLClosed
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

type thinRuntime struct {
	etcdPool *kvstore.EtcdPool

	ddlRunEnabled   bool
	ddlMu           sync.Mutex
	ddlState        atomic.Int32
	ddlStateAtClose string // Published by thinDDLClosed to preserve the last reported state.
	ddlActiveOps    atomic.Int64
	ddlLastUsed     atomic.Int64

	ksMemTracker        *memory.Tracker
	ksQuerySem          chan struct{}
	ksHeavyQuerySem     chan struct{}
	globalHeavyQuerySem chan struct{}
	ksTotalQueries      atomic.Int64
	ksHeavyQueries      atomic.Int64
	ksActiveQueries     atomic.Int64
	ksRejectedQueries   atomic.Int64

	statsMu          sync.Mutex
	statsAttempted   map[int64]time.Time
	statsLoading     map[int64]chan struct{}
	statsItemAttempt map[string]time.Time

	stmtSummary        *stmtsummary.StmtSummaryMap
	deadlockHistory    *deadlockhistory.DeadlockHistory
	trxHistoryRecorder *txninfo.TrxHistoryRecorder
}

func (do *Domain) initThinDiagnostics() {
	cfg := config.GetGlobalConfig()
	limit := uint64(256)
	if n := cfg.Instance.StmtSummaryMaxStmtCount; n > 0 {
		limit = min(n, limit)
	}
	do.thin.stmtSummary = stmtsummary.NewStmtSummaryMap()
	terror.Log(do.thin.stmtSummary.SetMaxStmtCount(uint(limit)))
	do.thin.deadlockHistory = deadlockhistory.NewDeadlockHistory(cfg.PessimisticTxn.DeadlockHistoryCapacity)
	do.thin.trxHistoryRecorder = txninfo.NewTrxHistoryRecorder(cfg.TrxSummary.TransactionSummaryCapacity,
		time.Duration(cfg.TrxSummary.TransactionIDDigestMinDuration)*time.Millisecond)
}

// StmtSummary returns the tenant's in-memory summary, or nil for a regular domain.
func (do *Domain) StmtSummary() *stmtsummary.StmtSummaryMap {
	if !do.IsThinMode() {
		return nil
	}
	return do.thin.stmtSummary
}

// DeadlockHistory returns the tenant's deadlocks, or nil for a regular domain.
func (do *Domain) DeadlockHistory() *deadlockhistory.DeadlockHistory {
	if !do.IsThinMode() {
		return nil
	}
	return do.thin.deadlockHistory
}

// TrxHistoryRecorder returns the tenant's transaction recorder, or nil for a regular domain.
func (do *Domain) TrxHistoryRecorder() *txninfo.TrxHistoryRecorder {
	if !do.IsThinMode() {
		return nil
	}
	return do.thin.trxHistoryRecorder
}

// StartThin starts only the minimal services needed to serve full client SQL
// (and optional lightweight DDL) for a co-hosted keyspace inside a
// multi-keyspace TiDB pool. Heavy background loops (DXF, Runaway sync, TopN
// slow query, topology sync, log backup, replica check, RU writer, serverID
// keeper) are intentionally omitted.
//
// Every pod serving the keyspace must acknowledge schema changes and maintain
// its server registration. Lazy DDL defers only workers and owner election
// until the first AcquireThinDDL.
func (do *Domain) StartThin(runDDL, lazyDDL bool, globalHeavyQuerySem chan struct{}) error {
	do.thin.globalHeavyQuerySem = globalHeavyQuerySem
	do.initThinGuardrails()

	do.thin.ddlRunEnabled = runDDL
	if runDDL && !lazyDDL {
		release, err := do.AcquireThinDDL()
		if err != nil {
			return err
		}
		if release != nil {
			release()
		}
	}

	do.wg.Run(func() {
		do.isSyncer.SyncLoop(do.ctx)
	}, "loadSchemaInLoop")
	do.wg.Run(func() {
		do.isSyncer.MDLCheckLoop(do.ctx)
	}, "mdlCheckLoop")
	do.wg.Run(func() {
		do.info.ServerInfoSyncer().ServerInfoSyncLoop(do.store, do.exit)
	}, "infoSyncerKeeper")

	return nil
}

func (do *Domain) initThinGuardrails() {
	mk := config.GetGlobalConfig().MultiKeyspace
	if mk.PerKeyspaceMemQuotaMB > 0 {
		quotaBytes := mk.PerKeyspaceMemQuotaMB << 20
		tracker := memory.NewTracker(memory.LabelForSession, quotaBytes)
		tracker.SetActionOnExceed(&keyspaceMemExceedAction{keyspace: do.store.GetKeyspace()})
		do.thin.ksMemTracker = tracker
	}
	if mk.PerKeyspaceMaxConcurrency > 0 {
		// Reserve dedicated fast-query headroom above the heavy-query cap so
		// analytical JOINs/aggregations within a tenant cannot starve that same
		// tenant's fast primary-key point lookups or SHOW statements.
		fastReserve := max(2, mk.PerKeyspaceMaxConcurrency)
		do.thin.ksHeavyQuerySem = make(chan struct{}, mk.PerKeyspaceMaxConcurrency)
		do.thin.ksQuerySem = make(chan struct{}, mk.PerKeyspaceMaxConcurrency+fastReserve)
	}
}

// IsThinMode reports whether this Domain is running as a lightweight co-hosted
// keyspace runtime inside a multi-keyspace TiDB pool.
func (do *Domain) IsThinMode() bool {
	return do != nil && do.thin != nil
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
	if !do.IsThinMode() {
		return nil
	}
	return do.thin.ksMemTracker
}

// AcquireThinQuerySlot limits heavy queries per keyspace and across the pool.
// Fast queries only compete for the keyspace's total query slots.
func (do *Domain) AcquireThinQuerySlot(ctx context.Context, heavy bool) (func(), error) {
	if !do.IsThinMode() {
		return nil, nil
	}
	do.thin.ksTotalQueries.Add(1)
	if heavy {
		do.thin.ksHeavyQueries.Add(1)
	}
	if do.thin.ksQuerySem == nil && (!heavy || do.thin.globalHeavyQuerySem == nil) {
		return nil, nil
	}

	// Wait for heavy capacity before consuming any fast-query headroom.
	sems := [3]chan struct{}{do.thin.ksQuerySem}
	if heavy {
		sems = [3]chan struct{}{do.thin.ksHeavyQuerySem, do.thin.globalHeavyQuerySem, do.thin.ksQuerySem}
	}
	release := func(n int) {
		for i := n - 1; i >= 0; i-- {
			if sems[i] != nil {
				<-sems[i]
			}
		}
	}
	for i, sem := range sems {
		if sem == nil {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			release(i)
			do.thin.ksRejectedQueries.Add(1)
			return nil, ctx.Err()
		}
	}
	do.thin.ksActiveQueries.Add(1)
	return sync.OnceFunc(func() {
		do.thin.ksActiveQueries.Add(-1)
		release(len(sems))
	}), nil
}

// ThinQueryTotals counts query attempts, including rejected queries.
func (do *Domain) ThinQueryTotals() (totalQueries, heavyQueries int64) {
	if !do.IsThinMode() {
		return 0, 0
	}
	return do.thin.ksTotalQueries.Load(), do.thin.ksHeavyQueries.Load()
}

// ThinISV2Stats reports ISv2 cache usage and indexed table versions.
func (do *Domain) ThinISV2Stats() (bytes uint64, cachedTables, totalTables int) {
	if do == nil || do.infoCache == nil || do.infoCache.Data == nil {
		return 0, 0, 0
	}
	return do.infoCache.Data.CacheStats()
}

// ThinMetrics returns lightweight per-keyspace observability counters for
// /multi-keyspace/status.
func (do *Domain) ThinMetrics() (activeQueries, rejectedQueries, memConsumed int64) {
	if !do.IsThinMode() {
		return 0, 0, 0
	}
	activeQueries = do.thin.ksActiveQueries.Load()
	rejectedQueries = do.thin.ksRejectedQueries.Load()
	if do.thin.ksMemTracker != nil {
		memConsumed = do.thin.ksMemTracker.BytesConsumed()
	}
	return activeQueries, rejectedQueries, memConsumed
}

// AcquireThinDDL lazily activates (or wakes from idle sleep) the keyspace's DDL
// runtime and pins an in-flight DDL reference so SleepThinDDLIfIdle will not
// retire the DDL owner while a DDL statement is executing.
func (do *Domain) AcquireThinDDL() (func(), error) {
	if !do.IsThinMode() || !do.thin.ddlRunEnabled {
		return nil, nil
	}

	do.thin.ddlMu.Lock()
	state := do.thin.ddlState.Load()
	if state == thinDDLClosed {
		do.thin.ddlMu.Unlock()
		return nil, context.Canceled
	}
	if err := do.ctx.Err(); err != nil {
		do.thin.ddlMu.Unlock()
		return nil, err
	}
	switch state {
	case thinDDLDormant:
		if err := do.startThinDDLLocked(); err != nil {
			do.thin.ddlMu.Unlock()
			return nil, err
		}
	case thinDDLSleeping:
		if om := do.ddl.OwnerManager(); om != nil {
			if err := om.CampaignOwner(); err != nil {
				do.thin.ddlMu.Unlock()
				return nil, err
			}
		}
		do.thin.ddlState.Store(thinDDLActive)
		logutil.BgLogger().Info("woke sleeping thin keyspace DDL runtime",
			zap.String("keyspace", do.store.GetKeyspace()))
	}
	do.thin.ddlActiveOps.Add(1)
	do.thin.ddlLastUsed.Store(time.Now().UnixNano())
	do.thin.ddlMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			do.thin.ddlLastUsed.Store(time.Now().UnixNano())
			do.thin.ddlActiveOps.Add(-1)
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

	do.thin.ddlState.Store(thinDDLActive)
	do.thin.ddlLastUsed.Store(time.Now().UnixNano())
	logutil.BgLogger().Info("lazily activated thin keyspace DDL runtime",
		zap.String("keyspace", do.store.GetKeyspace()))
	return nil
}

// SleepThinDDLIfIdle cancels the idle owner's campaign but leaves DDL workers
// running. AcquireThinDDL resumes campaigning on the next DDL statement.
func (do *Domain) SleepThinDDLIfIdle(idleTimeout time.Duration) bool {
	if !do.IsThinMode() || !do.thin.ddlRunEnabled || idleTimeout <= 0 {
		return false
	}
	if do.thin.ddlState.Load() != thinDDLActive || do.thin.ddlActiveOps.Load() > 0 {
		return false
	}
	lastUsed := do.thin.ddlLastUsed.Load()
	if lastUsed == 0 || time.Since(time.Unix(0, lastUsed)) < idleTimeout {
		return false
	}

	do.thin.ddlMu.Lock()
	defer do.thin.ddlMu.Unlock()
	if do.ctx.Err() != nil || do.thin.ddlState.Load() != thinDDLActive || do.thin.ddlActiveOps.Load() > 0 {
		return false
	}
	if lastUsed = do.thin.ddlLastUsed.Load(); lastUsed == 0 || time.Since(time.Unix(0, lastUsed)) < idleTimeout {
		return false
	}
	// Submitted jobs can outlive the client holding the DDL reference.
	pending, err := do.hasPendingDDLJobs()
	if err != nil || pending {
		do.thin.ddlLastUsed.Store(time.Now().UnixNano())
		if err != nil {
			logutil.BgLogger().Warn("cannot check pending jobs before thin DDL sleep", zap.Error(err))
		}
		return false
	}
	if om := do.ddl.OwnerManager(); om != nil {
		om.CampaignCancel()
	}
	do.thin.ddlState.Store(thinDDLSleeping)
	logutil.BgLogger().Info("put idle thin keyspace DDL runtime to sleep",
		zap.String("keyspace", do.store.GetKeyspace()),
		zap.Duration("idleTimeout", idleTimeout))
	return true
}

func (do *Domain) hasPendingDDLJobs() (bool, error) {
	res, err := do.sysSessionPool.Get()
	if err != nil {
		return false, err
	}
	defer do.sysSessionPool.Put(res)
	ctx := kv.WithInternalSourceType(do.ctx, kv.InternalTxnDDL)
	rows, _, err := res.(sessionctx.Context).GetRestrictedSQLExecutor().ExecRestrictedSQL(ctx, nil, "SELECT 1 FROM mysql.tidb_ddl_job LIMIT 1")
	return len(rows) != 0, err
}

// ThinDDLState returns a human-readable lifecycle state for this keyspace's DDL
// runtime: "disabled", "dormant", "sleeping", or "active".
func (do *Domain) ThinDDLState() string {
	if !do.IsThinMode() || !do.thin.ddlRunEnabled {
		return "disabled"
	}
	switch do.thin.ddlState.Load() {
	case thinDDLDormant:
		return "dormant"
	case thinDDLSleeping:
		return "sleeping"
	case thinDDLClosed:
		return do.thin.ddlStateAtClose
	default:
		return "active"
	}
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
	if cleanup != nil {
		do.addCloseHook(cleanup)
	}
}

// EnsureThinTableStatsLoaded performs singleflight on-demand loading of a
// single table's statistics from mysql.stats_* into the thin keyspace's
// mapcache when CBO compiles a non-PointGet query against an uncached table.
// Un-analyzed tables are negatively cached for thinStatsRetryInterval so
// subsequent queries incur zero TiKV round-trips.
func (do *Domain) EnsureThinTableStatsLoaded(ctx context.Context, physicalID int64) {
	if !do.IsThinMode() || physicalID <= 0 || !config.GetGlobalConfig().MultiKeyspace.LazyStats {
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
	do.thin.statsMu.Lock()
	if do.thin.statsAttempted == nil {
		do.thin.statsAttempted = make(map[int64]time.Time)
		do.thin.statsLoading = make(map[int64]chan struct{})
	}
	if ts, ok := do.thin.statsAttempted[physicalID]; ok && now.Sub(ts) < thinStatsRetryInterval {
		do.thin.statsMu.Unlock()
		return
	}
	if waitCh, inFlight := do.thin.statsLoading[physicalID]; inFlight {
		do.thin.statsMu.Unlock()
		select {
		case <-waitCh:
		case <-ctx.Done():
		}
		return
	}
	doneCh := make(chan struct{})
	do.thin.statsLoading[physicalID] = doneCh
	do.thin.statsMu.Unlock()

	defer func() {
		do.thin.statsMu.Lock()
		do.thin.statsAttempted[physicalID] = time.Now()
		delete(do.thin.statsLoading, physicalID)
		do.thin.statsMu.Unlock()
		close(doneCh)
	}()

	if tbl, ok := sh.Get(physicalID); ok && tbl != nil && !tbl.Pseudo && tbl.IsInitialized() {
		return
	}

	loadCtx, cancel := context.WithTimeout(do.ctx, 5*time.Second)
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
	if !do.IsThinMode() || len(items) == 0 || !config.GetGlobalConfig().MultiKeyspace.LazyStats {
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
		do.thin.statsMu.Lock()
		if do.thin.statsItemAttempt == nil {
			do.thin.statsItemAttempt = make(map[string]time.Time)
		}
		for _, item := range negCacheItems {
			k := item.Key()
			if ts, attempted := do.thin.statsItemAttempt[k]; attempted && now.Sub(ts) < thinStatsRetryInterval {
				continue
			}
			toLoad = append(toLoad, item)
		}
		do.thin.statsMu.Unlock()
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
		do.thin.statsMu.Lock()
		for _, item := range negCacheItems {
			do.thin.statsItemAttempt[item.Key()] = doneAt
		}
		do.thin.statsMu.Unlock()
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
				var event PrivilegeEvent
				if !ok {
					if do.ctx.Err() != nil {
						return
					}
					logutil.BgLogger().Warn("thin privilege watch channel closed")
					privWatchCh = do.etcdClient.Watch(do.ctx, privilegeKey)
					privErrCnt++
					event.All = true
				} else {
					privErrCnt = 0
					event = do.batchReadMoreData(privWatchCh, do.decodePrivilegeEvent(resp))
					if !event.All && len(event.UserList) == 0 {
						continue
					}
				}
				err := privReloadEvent(do.privHandle, &event, do.KeyspaceVars())
				metrics.LoadPrivilegeCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
				if err != nil {
					logutil.BgLogger().Error("load privilege failed", zap.Error(err))
				}
				if privErrCnt > 10 {
					select {
					case <-time.After(time.Duration(privErrCnt) * time.Second):
					case <-do.exit:
						return
					}
				}
			case _, ok := <-sysVarWatchCh:
				if !ok {
					if do.ctx.Err() != nil {
						return
					}
					logutil.BgLogger().Warn("thin sysvar watch channel closed")
					sysVarWatchCh = do.etcdClient.Watch(do.ctx, ddlutil.SysVarCacheKey)
					sysVarErrCnt++
				} else {
					sysVarErrCnt = 0
				}
				err := do.rebuildSysVarCache(nil)
				metrics.LoadSysVarCacheCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
				if err != nil {
					logutil.BgLogger().Warn("thin sysvar cache rebuild failed", zap.Error(err))
				}
				if sysVarErrCnt > 10 {
					select {
					case <-time.After(time.Duration(sysVarErrCnt) * time.Second):
					case <-do.exit:
						return
					}
				}
			case <-ticker.C:
				if loadPriv {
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

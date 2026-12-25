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
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics/handle"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/deadlockhistory"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/stmtsummary"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	multiKSDDLDormant int32 = iota
	multiKSDDLActive
	multiKSDDLSleeping
	multiKSDDLClosed
)

const (
	// ngaut/pools.NewResourcePool creates sessions lazily on demand; capacity only
	// sizes the channel buffer (a few KB). Keep capacity large enough for DDL's
	// workerPool + delRange + jobScheduler + nested SubmitBatch sessions, and use a
	// shorter idle timeout so burst DDL sessions are quickly recycled.
	multiKSDDLSessionPoolCap     = 64
	multiKSDDLSessionIdleTimeout = 30 * time.Second

	// Fallback refresh interval for MultiKS privilege and sysvar caches when etcd
	// watch demultiplexing delivers live updates.
	multiKSCacheFallbackInterval = 10 * time.Minute

	// Negative-cache TTL for on-demand table/column stats lookups so un-analyzed
	// tables are not repeatedly queried against TiKV during CBO compilation.
	multiKSStatsRetryInterval = 5 * time.Minute
)

type multiKSDomainState struct {
	freezeMu         sync.Mutex
	freezing         atomic.Bool
	frozen           atomic.Bool
	frozenMeta       []byte
	frozenSchemaVer  int64
	frozenTableCount int
	thawCount        atomic.Int64
	lastThawNs       atomic.Int64

	ddlRunEnabled   bool
	ddlMu           sync.Mutex
	ddlState        atomic.Int32
	ddlStateAtClose string // Published by multiKSDDLClosed to preserve the last reported state.
	ddlActiveOps    atomic.Int64
	ddlLastUsed     atomic.Int64

	queryGuard QueryGuard

	statsMu          sync.Mutex
	statsAttempted   map[int64]time.Time
	statsLoading     map[int64]chan struct{}
	statsItemAttempt map[string]time.Time

	stmtSummary        *stmtsummary.StmtSummaryMap
	deadlockHistory    *deadlockhistory.DeadlockHistory
	trxHistoryRecorder *txninfo.TrxHistoryRecorder
}

func (do *Domain) initMultiKSDiagnostics() {
	cfg := config.GetGlobalConfig()
	limit := uint64(256)
	if n := cfg.Instance.StmtSummaryMaxStmtCount; n > 0 {
		limit = min(n, limit)
	}
	do.multiKS.stmtSummary = stmtsummary.NewStmtSummaryMap()
	terror.Log(do.multiKS.stmtSummary.SetMaxStmtCount(uint(limit)))
	do.multiKS.deadlockHistory = deadlockhistory.NewDeadlockHistory(cfg.PessimisticTxn.DeadlockHistoryCapacity)
	do.multiKS.trxHistoryRecorder = txninfo.NewTrxHistoryRecorder(cfg.TrxSummary.TransactionSummaryCapacity,
		time.Duration(cfg.TrxSummary.TransactionIDDigestMinDuration)*time.Millisecond)
}

// StmtSummary returns the tenant's in-memory summary, or the process global for a regular domain.
func (do *Domain) StmtSummary() *stmtsummary.StmtSummaryMap {
	if !do.IsMultiKSMode() {
		return stmtsummary.StmtSummaryByDigestMap
	}
	return do.multiKS.stmtSummary
}

// DeadlockHistory returns the tenant's deadlocks, or the process global for a regular domain.
func (do *Domain) DeadlockHistory() *deadlockhistory.DeadlockHistory {
	if !do.IsMultiKSMode() {
		return deadlockhistory.GlobalDeadlockHistory
	}
	return do.multiKS.deadlockHistory
}

// TrxHistoryRecorder returns the tenant's transaction recorder, or the process global for a regular domain.
func (do *Domain) TrxHistoryRecorder() *txninfo.TrxHistoryRecorder {
	if !do.IsMultiKSMode() {
		return &txninfo.Recorder
	}
	return do.multiKS.trxHistoryRecorder
}

// StartMultiKS starts only the minimal services needed to serve full client SQL
// (and optional lightweight DDL) for a co-hosted keyspace inside a
// multi-keyspace TiDB pool. Heavy background loops (DXF, Runaway sync, TopN
// slow query, topology sync, log backup, replica check, RU writer, serverID
// keeper) are intentionally omitted.
//
// Every pod serving the keyspace must acknowledge schema changes and maintain
// its server registration. Lazy DDL defers only workers and owner election
// until the first AcquireMultiKSDDL.
func (do *Domain) StartMultiKS(runDDL, lazyDDL bool, guard QueryGuard) error {
	do.multiKS.queryGuard = guard
	do.multiKS.ddlRunEnabled = runDDL
	if runDDL && !lazyDDL {
		release, err := do.AcquireMultiKSDDL()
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

// IsMultiKSMode reports whether this Domain is running as a lightweight co-hosted
// keyspace runtime inside a multi-keyspace TiDB pool.
func (do *Domain) IsMultiKSMode() bool {
	return do != nil && do.multiKS != nil
}

// KeyspaceVars returns the tenant-scoped KeyspaceVars owned by this Domain, or
// vardef.DefaultKeyspaceVars() when unset.
func (do *Domain) KeyspaceVars() *vardef.KeyspaceVars {
	if do != nil && do.ksVars != nil {
		return do.ksVars
	}
	return vardef.DefaultKeyspaceVars()
}

// QueryGuard provides optional tenant memory tracking and query admission.
type QueryGuard interface {
	MemTracker() *memory.Tracker
	Admit(context.Context, ast.StmtNode, *variable.SessionVars) (QuerySlot, error)
}

// QuerySlot holds admission until release. Release must be idempotent.
// Detached cursors acquire capacity separately for each fetch.
type QuerySlot interface {
	Release()
	WrapDetached(sqlexec.RecordSet) sqlexec.RecordSet
	WrapPointGet(PointGetResult) PointGetResult
}

// PointGetResult preserves the executor hooks used on the point-get fast path.
type PointGetResult interface {
	sqlexec.DetachableRecordSet
	Finish() error
	OnFetchReturned()
	GetExecutor4Test() any
}

// QueryGuard returns nil when the domain has no tenant admission policy.
func (do *Domain) QueryGuard() QueryGuard {
	if !do.IsMultiKSMode() {
		return nil
	}
	return do.multiKS.queryGuard
}

type frozenTable struct {
	DBID int64
	Info *model.TableInfo
}

// IsMultiKSMetadataFrozen reports whether the domain has dropped its table cache.
func (do *Domain) IsMultiKSMetadataFrozen() bool {
	return do.IsMultiKSMode() && do.multiKS.frozen.Load()
}

// FreezeMultiKSMetadata replaces idle table objects with one pointer-free JSON buffer.
// Callers must not hold the manager lock, which isStillIdle acquires.
func (do *Domain) FreezeMultiKSMetadata(isStillIdle func() bool) bool {
	if !do.IsMultiKSMode() || do.infoCache == nil || do.infoCache.Data == nil {
		return false
	}
	s := do.multiKS
	s.freezeMu.Lock()
	defer s.freezeMu.Unlock()
	if s.frozen.Load() {
		return false
	}
	is := do.InfoSchema()
	if is == nil {
		return false
	}
	ver := is.SchemaMetaVersion()
	infos := do.infoCache.Data.SnapshotCachedTables(ver)
	var payload []byte
	if len(infos) > 0 {
		snaps := make([]frozenTable, len(infos))
		for i, info := range infos {
			// DBID is excluded from TableInfo's JSON representation.
			snaps[i] = frozenTable{DBID: info.DBID, Info: info}
		}
		var err error
		payload, err = json.Marshal(snaps)
		if err != nil {
			logutil.BgLogger().Warn("cannot freeze table metadata", zap.Error(err))
			return false
		}
	}
	// An acquire between the final idle check and publication must wait for us.
	s.freezing.Store(true)
	defer s.freezing.Store(false)
	if isStillIdle != nil && !isStillIdle() {
		return false
	}
	do.infoCache.Data.ClearTableCache()
	s.frozenMeta = payload
	s.frozenSchemaVer = ver
	s.frozenTableCount = len(infos)
	s.frozen.Store(true)
	return true
}

// ThawMultiKSMetadata restores cached tables before any acquiring caller proceeds.
func (do *Domain) ThawMultiKSMetadata() {
	if !do.IsMultiKSMode() {
		return
	}
	s := do.multiKS
	if !s.freezing.Load() && !s.frozen.Load() {
		return
	}
	s.freezeMu.Lock()
	defer s.freezeMu.Unlock()
	if !s.frozen.Load() {
		return
	}
	start := time.Now()
	// Keep frozen set until restoration completes so concurrent callers also wait.
	defer func() {
		s.frozenMeta = nil
		s.frozenSchemaVer = 0
		s.frozenTableCount = 0
		s.thawCount.Add(1)
		s.lastThawNs.Store(time.Since(start).Nanoseconds())
		s.frozen.Store(false)
	}()
	is := do.InfoSchema()
	if len(s.frozenMeta) == 0 || is == nil || is.SchemaMetaVersion() != s.frozenSchemaVer {
		return
	}
	var snaps []frozenTable
	if err := json.Unmarshal(s.frozenMeta, &snaps); err != nil {
		logutil.BgLogger().Warn("cannot decode frozen table metadata", zap.Error(err))
		return
	}
	tbls := make([]table.Table, 0, len(snaps))
	for _, snap := range snaps {
		snap.Info.DBID = snap.DBID
		tbl, err := infoschema.RebuildCachedTable(is, snap.Info)
		if err != nil {
			logutil.BgLogger().Warn("cannot restore frozen table", zap.Int64("tableID", snap.Info.ID), zap.Error(err))
			continue
		}
		tbls = append(tbls, tbl)
	}
	do.infoCache.Data.RestoreTableCache(s.frozenSchemaVer, tbls)
}

// MultiKSFreezeStats returns the current snapshot size and cumulative thaw statistics.
func (do *Domain) MultiKSFreezeStats() (frozen bool, frozenBytes uint64, frozenTables int, thawCount int64, lastThawMs float64) {
	if !do.IsMultiKSMode() {
		return
	}
	s := do.multiKS
	s.freezeMu.Lock()
	defer s.freezeMu.Unlock()
	return s.frozen.Load(), uint64(len(s.frozenMeta)), s.frozenTableCount, s.thawCount.Load(), float64(s.lastThawNs.Load()) / float64(time.Millisecond)
}

// MultiKSISV2Stats reports ISv2 cache usage, indexed table versions, and live user tables.
func (do *Domain) MultiKSISV2Stats() (bytes uint64, cachedTables, totalTables, userTables int) {
	if do == nil || do.infoCache == nil || do.infoCache.Data == nil {
		return 0, 0, 0, 0
	}
	bytes, cachedTables, totalTables = do.infoCache.Data.CacheStats()
	is := do.InfoSchema()
	for _, db := range is.AllSchemaNames() {
		if metadef.IsMemOrSysDB(db.L) {
			continue
		}
		tables, err := is.SchemaSimpleTableInfos(context.Background(), db)
		if err == nil {
			userTables += len(tables)
		}
	}
	return bytes, cachedTables, totalTables, userTables
}

// AcquireMultiKSDDL lazily activates (or wakes from idle sleep) the keyspace's DDL
// runtime and pins an in-flight DDL reference so SleepMultiKSDDLIfIdle will not
// retire the DDL owner while a submitted job is in flight.
func (do *Domain) AcquireMultiKSDDL() (func(), error) {
	if !do.IsMultiKSMode() || !do.multiKS.ddlRunEnabled {
		return nil, nil
	}

	do.multiKS.ddlMu.Lock()
	state := do.multiKS.ddlState.Load()
	if state == multiKSDDLClosed {
		do.multiKS.ddlMu.Unlock()
		return nil, context.Canceled
	}
	if err := do.ctx.Err(); err != nil {
		do.multiKS.ddlMu.Unlock()
		return nil, err
	}
	switch state {
	case multiKSDDLDormant:
		if err := do.startMultiKSDDLLocked(); err != nil {
			do.multiKS.ddlMu.Unlock()
			return nil, err
		}
	case multiKSDDLSleeping:
		if om := do.ddl.OwnerManager(); om != nil {
			if err := om.CampaignOwner(); err != nil {
				do.multiKS.ddlMu.Unlock()
				return nil, err
			}
		}
		do.multiKS.ddlState.Store(multiKSDDLActive)
		logutil.BgLogger().Info("woke sleeping MultiKS keyspace DDL runtime",
			zap.String("keyspace", do.store.GetKeyspace()))
	}
	do.multiKS.ddlActiveOps.Add(1)
	do.multiKS.ddlLastUsed.Store(time.Now().UnixNano())
	do.multiKS.ddlMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			do.multiKS.ddlLastUsed.Store(time.Now().UnixNano())
			do.multiKS.ddlActiveOps.Add(-1)
		})
	}, nil
}

func (do *Domain) newMultiKSDDLSessionPool() *pools.ResourcePool {
	sysFac := func() (pools.Resource, error) {
		return do.sysExecutorFactory(do)
	}
	return pools.NewResourcePool(sysFac, multiKSDDLSessionPoolCap, multiKSDDLSessionPoolCap, multiKSDDLSessionIdleTimeout)
}

func (do *Domain) startMultiKSDDLLocked() error {
	if err := do.ddl.Start(ddl.Normal, nil); err != nil {
		return err
	}
	do.minJobIDRefresher = do.ddl.GetMinJobIDRefresher()
	do.isSyncer.SetMinJobIDRefresher(do.minJobIDRefresher)

	do.multiKS.ddlState.Store(multiKSDDLActive)
	do.multiKS.ddlLastUsed.Store(time.Now().UnixNano())
	logutil.BgLogger().Info("lazily activated MultiKS keyspace DDL runtime",
		zap.String("keyspace", do.store.GetKeyspace()))
	return nil
}

// SleepMultiKSDDLIfIdle cancels the idle owner's campaign but leaves DDL workers
// running. AcquireMultiKSDDL resumes campaigning on the next job submission.
func (do *Domain) SleepMultiKSDDLIfIdle(idleTimeout time.Duration) bool {
	if !do.IsMultiKSMode() || !do.multiKS.ddlRunEnabled || idleTimeout <= 0 {
		return false
	}
	if do.multiKS.ddlState.Load() != multiKSDDLActive || do.multiKS.ddlActiveOps.Load() > 0 {
		return false
	}
	lastUsed := do.multiKS.ddlLastUsed.Load()
	if lastUsed == 0 || time.Since(time.Unix(0, lastUsed)) < idleTimeout {
		return false
	}

	do.multiKS.ddlMu.Lock()
	defer do.multiKS.ddlMu.Unlock()
	if do.ctx.Err() != nil || do.multiKS.ddlState.Load() != multiKSDDLActive || do.multiKS.ddlActiveOps.Load() > 0 {
		return false
	}
	if lastUsed = do.multiKS.ddlLastUsed.Load(); lastUsed == 0 || time.Since(time.Unix(0, lastUsed)) < idleTimeout {
		return false
	}
	// Submitted jobs can outlive the client holding the DDL reference.
	pending, err := do.hasPendingDDLJobs()
	if err != nil || pending {
		do.multiKS.ddlLastUsed.Store(time.Now().UnixNano())
		if err != nil {
			logutil.BgLogger().Warn("cannot check pending jobs before MultiKS DDL sleep", zap.Error(err))
		}
		return false
	}
	if om := do.ddl.OwnerManager(); om != nil {
		if om.IsOwner() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := om.ResignOwner(ctx)
			cancel()
			if err != nil {
				logutil.BgLogger().Warn("failed to resign idle MultiKS DDL owner", zap.Error(err))
			}
		}
		om.CampaignCancel()
		do.deleteMultiKSDDLOwnerKey(om)
	}
	do.multiKS.ddlState.Store(multiKSDDLSleeping)
	logutil.BgLogger().Info("put idle MultiKS keyspace DDL runtime to sleep",
		zap.String("keyspace", do.store.GetKeyspace()),
		zap.Duration("idleTimeout", idleTimeout))
	return true
}

// A shared lease outlives the campaign, including any standby election key.
func (do *Domain) deleteMultiKSDDLOwnerKey(om owner.Manager) {
	if do.etcdClient == nil || om == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	owner.DeleteOwnerKeyByID(ctx, do.etcdClient, ddlutil.DDLOwnerKey, om.ID())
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

// MultiKSDDLState returns a human-readable lifecycle state for this keyspace's DDL
// runtime: "disabled", "dormant", "sleeping", or "active".
func (do *Domain) MultiKSDDLState() string {
	if !do.IsMultiKSMode() || !do.multiKS.ddlRunEnabled {
		return "disabled"
	}
	switch do.multiKS.ddlState.Load() {
	case multiKSDDLDormant:
		return "dormant"
	case multiKSDDLSleeping:
		return "sleeping"
	case multiKSDDLClosed:
		return do.multiKS.ddlStateAtClose
	default:
		return "active"
	}
}

// SetInstancePlanCacheMultiKS attaches an explicitly constructed keyspace-scoped
// InstancePlanCache (and optional eviction cleanup hook) to a MultiKS Domain.
func (do *Domain) SetInstancePlanCacheMultiKS(cache sessionctx.InstancePlanCache, cleanup func()) {
	do.instancePlanCache = cache
	if cleanup != nil {
		do.addCloseHook(cleanup)
	}
}

// HasOnDemandStatsLoader reports whether planning can trigger table stats loads.
func (do *Domain) HasOnDemandStatsLoader() bool {
	return do.IsMultiKSMode() && config.GetGlobalConfig().MultiKeyspace.LazyStats
}

// EnsureTableStatsLoaded reports whether the caller ran or waited for a load
// and should re-read the table stats.
func (do *Domain) EnsureTableStatsLoaded(ctx context.Context, physicalID int64) bool {
	if physicalID <= 0 || !do.HasOnDemandStatsLoader() {
		return false
	}
	sh := do.StatsHandle()
	if sh == nil {
		return false
	}
	if tbl, ok := sh.Get(physicalID); ok && tbl != nil && !tbl.Pseudo && tbl.IsInitialized() {
		return false
	}

	now := time.Now()
	do.multiKS.statsMu.Lock()
	if do.multiKS.statsAttempted == nil {
		do.multiKS.statsAttempted = make(map[int64]time.Time)
		do.multiKS.statsLoading = make(map[int64]chan struct{})
	}
	if ts, ok := do.multiKS.statsAttempted[physicalID]; ok && now.Sub(ts) < multiKSStatsRetryInterval {
		do.multiKS.statsMu.Unlock()
		return false
	}
	if waitCh, inFlight := do.multiKS.statsLoading[physicalID]; inFlight {
		do.multiKS.statsMu.Unlock()
		select {
		case <-waitCh:
		case <-ctx.Done():
		}
		return true
	}
	doneCh := make(chan struct{})
	do.multiKS.statsLoading[physicalID] = doneCh
	do.multiKS.statsMu.Unlock()

	defer func() {
		do.multiKS.statsMu.Lock()
		do.multiKS.statsAttempted[physicalID] = time.Now()
		delete(do.multiKS.statsLoading, physicalID)
		do.multiKS.statsMu.Unlock()
		close(doneCh)
	}()

	if tbl, ok := sh.Get(physicalID); ok && tbl != nil && !tbl.Pseudo && tbl.IsInitialized() {
		return false
	}

	loadCtx, cancel := context.WithTimeout(do.ctx, 5*time.Second)
	defer cancel()
	if err := sh.InitStats(loadCtx, do.InfoSchema(), physicalID); err != nil {
		logutil.BgLogger().Warn("lazy MultiKS stats load failed",
			zap.String("keyspace", do.store.GetKeyspace()),
			zap.Int64("tableID", physicalID),
			zap.Error(err))
	}
	return true
}

// LoadStatsNeededItems reports whether the planner should skip its usual stats
// queues. MultiKS domains have no background workers, even when inline loading is disabled.
func (do *Domain) LoadStatsNeededItems(ctx context.Context, inRestrictedSQL bool, items []model.StatsLoadItem) bool {
	if !do.IsMultiKSMode() {
		return false
	}
	if inRestrictedSQL || len(items) == 0 || !config.GetGlobalConfig().MultiKeyspace.LazyStats {
		return true
	}
	if ctx.Err() != nil {
		return true
	}
	sh := do.StatsHandle()
	if sh == nil || sh.StatsSyncLoad == nil {
		return true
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
			do.EnsureTableStatsLoaded(ctx, item.TableID)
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
		do.multiKS.statsMu.Lock()
		if do.multiKS.statsItemAttempt == nil {
			do.multiKS.statsItemAttempt = make(map[string]time.Time)
		}
		for _, item := range negCacheItems {
			k := item.Key()
			if ts, attempted := do.multiKS.statsItemAttempt[k]; attempted && now.Sub(ts) < multiKSStatsRetryInterval {
				continue
			}
			toLoad = append(toLoad, item)
		}
		do.multiKS.statsMu.Unlock()
	}

	if len(toLoad) == 0 {
		return true
	}
	if err := sh.LoadItemsInline(toLoad); err != nil {
		logutil.BgLogger().Warn("lazy MultiKS column stats load failed",
			zap.String("keyspace", do.store.GetKeyspace()),
			zap.Int("itemCount", len(toLoad)),
			zap.Error(err))
	}
	if len(negCacheItems) > 0 {
		doneAt := time.Now()
		do.multiKS.statsMu.Lock()
		for _, item := range negCacheItems {
			do.multiKS.statsItemAttempt[item.Key()] = doneAt
		}
		do.multiKS.statsMu.Unlock()
	}
	return true
}

// LoadPrivilegeAndSysVarMultiKS initializes privilege handling (when loadPriv is
// true) and populates the sysvar cache using transient sessions, then runs a
// single combined watch/fallback loop goroutine instead of two separate loops.
func (do *Domain) LoadPrivilegeAndSysVarMultiKS(loadPriv bool) error {
	if loadPriv {
		do.privHandle = privileges.NewHandle(do.SysSessionPool(), &multiKSGlobalVarAccessor{do: do})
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
		duration = multiKSCacheFallbackInterval
	}

	do.wg.Run(func() {
		defer func() {
			logutil.BgLogger().Info("multiKSCacheWatchLoop exited.")
		}()
		defer util.Recover(metrics.LabelDomain, "multiKSCacheWatchLoop", nil, false)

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
					logutil.BgLogger().Warn("MultiKS privilege watch channel closed")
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
					logutil.BgLogger().Warn("MultiKS sysvar watch channel closed")
					sysVarWatchCh = do.etcdClient.Watch(do.ctx, ddlutil.SysVarCacheKey)
					sysVarErrCnt++
				} else {
					sysVarErrCnt = 0
				}
				err := do.rebuildSysVarCache(nil)
				metrics.LoadSysVarCacheCounter.WithLabelValues(metrics.RetLabel(err)).Inc()
				if err != nil {
					logutil.BgLogger().Warn("MultiKS sysvar cache rebuild failed", zap.Error(err))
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
					logutil.BgLogger().Warn("MultiKS sysvar cache rebuild failed", zap.Error(err))
				}
			}
		}
	}, "multiKSCacheWatchLoop")
	return nil
}

// LoadStatsMultiKS initializes a minimal StatsHandle with zero background workers
// (no auto-analyze, no stats owner campaign, no delta dumpers, no sub-loaders).
func (do *Domain) LoadStatsMultiKS(ctx context.Context) error {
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

// multiKSGlobalVarAccessor serves read-only global sysvar lookups for
// privileges.Handle directly from Domain's sysvar cache without pinning a
// long-lived internal session.
type multiKSGlobalVarAccessor struct {
	do *Domain
}

var _ variable.GlobalVarAccessor = (*multiKSGlobalVarAccessor)(nil)

func (a *multiKSGlobalVarAccessor) GetGlobalSysVar(name string) (string, error) {
	return a.do.GetGlobalVar(name)
}

func (*multiKSGlobalVarAccessor) SetGlobalSysVar(context.Context, string, string) error {
	return errors.New("SetGlobalSysVar is not supported on multiKSGlobalVarAccessor")
}

func (*multiKSGlobalVarAccessor) SetInstanceSysVar(context.Context, string, string) error {
	return errors.New("SetInstanceSysVar is not supported on multiKSGlobalVarAccessor")
}

func (*multiKSGlobalVarAccessor) SetGlobalSysVarOnly(context.Context, string, string, bool) error {
	return errors.New("SetGlobalSysVarOnly is not supported on multiKSGlobalVarAccessor")
}

func (*multiKSGlobalVarAccessor) GetTiDBTableValue(string) (string, error) {
	return "", errors.New("GetTiDBTableValue is not supported on multiKSGlobalVarAccessor")
}

func (*multiKSGlobalVarAccessor) SetTiDBTableValue(string, string, string) error {
	return errors.New("SetTiDBTableValue is not supported on multiKSGlobalVarAccessor")
}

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

package session

import (
	"context"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extworkload"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
)

var (
	thinProcessInitMu   sync.Mutex
	thinProcessInitDone bool
)

// ResetThinPodBaselineForTest resets the one-time system timezone initialization
// flag for unit tests exercising multiple independent Pod baselines.
func ResetThinPodBaselineForTest() {
	thinProcessInitMu.Lock()
	thinProcessInitDone = false
	thinProcessInitMu.Unlock()
}

// BootstrapThinKeyspaceSession hydrates a lightweight Domain for a single
// keyspace inside a multi-keyspace TiDB pool using the global LazyDDL setting.
func BootstrapThinKeyspaceSession(ctx context.Context, store kv.Storage, runDDL bool) (*domain.Domain, error) {
	return BootstrapThinKeyspaceSessionWithLazyDDL(ctx, store, runDDL, config.GetGlobalConfig().MultiKeyspace.LazyDDL)
}

// BootstrapThinKeyspaceSessionWithLazyDDL hydrates a lightweight Domain for a
// single keyspace inside a multi-keyspace TiDB pool. If the keyspace has never
// been bootstrapped, it performs initial schema bootstrap once; otherwise it
// takes the fast hydration path with zero pinned internal sessions and zero
// heavy background loops (no DXF, no stats auto-analyze/owner, no bindinfo
// owner/GC loop, no instance plan cache background loops, no TTL, no MV
// service, no GC worker, no runaway sync loop, no plan replayer workers, no
// telemetry). When lazyDDL is true, DDL workers and owner election stay dormant
// until the keyspace's first DDL statement.
func BootstrapThinKeyspaceSessionWithLazyDDL(ctx context.Context, store kv.Storage, runDDL, lazyDDL bool) (_ *domain.Domain, err error) {
	if err = initLegacyECDSASessionToken(store, false); err != nil {
		return nil, err
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnBootstrap)
	ver, err := getStoreBootstrapVersionWithCacheErr(store)
	if err != nil {
		return nil, err
	}
	if kerneltype.IsNextGen() {
		if err = bootstrapSchemas(store); err != nil {
			return nil, err
		}
	}
	if err = InitDDLTables(store); err != nil {
		return nil, err
	}
	if err = InitTiDBSchemaCacheSize(store); err != nil {
		return nil, err
	}
	extMgr := extworkload.GetManagerFromStore(store)
	domOpts := domainCreateOptions{
		thinMode:       true,
		extWorkloadMgr: extMgr,
	}
	if ver < currentBootstrapVersion {
		logutil.BgLogger().Info("bootstrapping new keyspace in thin multi-keyspace mode",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Int64("currVer", ver),
			zap.Int64("targetVer", currentBootstrapVersion))
		if err = runInBootstrapSession(store, ver, domOpts); err != nil {
			return nil, err
		}
		if err = initLegacyECDSASessionToken(store, false); err != nil {
			return nil, err
		}
	}

	if err = checkAndInitThinMDL(store); err != nil {
		return nil, err
	}

	dom, err := domap.getWithEtcdClient(store, nil, nil, domOpts)
	if err != nil {
		return nil, err
	}
	dom.SetOnClose(func() {
		domap.Delete(store)
	})
	defer func() {
		if err != nil {
			dom.Close()
		}
	}()

	if err = validateAndInitThinSystemDBBaseline(ctx, store, dom); err != nil {
		return nil, err
	}

	if err = dom.StartThin(runDDL, lazyDDL); err != nil {
		return nil, err
	}

	cfg := config.GetGlobalConfig()
	if err = dom.LoadPrivilegeAndSysVarThin(!cfg.Security.SkipGrantTable); err != nil {
		return nil, err
	}
	if err = dom.LoadBindingHandle(); err != nil {
		return nil, err
	}
	if err = dom.LoadStatsThin(ctx); err != nil {
		return nil, err
	}
	if cfg.MultiKeyspace.SharedPlanCacheMB > 0 {
		hardLimit := cfg.MultiKeyspace.SharedPlanCacheMB << 20
		softLimit := int64(float64(hardLimit) * 0.8)
		cache, cleanup := plannercore.NewScopedInstancePlanCache(dom.ThinPlanCachePrefix(), softLimit, hardLimit)
		dom.SetInstancePlanCacheThin(cache, cleanup)
	} else {
		dom.SetInstancePlanCacheThin(plannercore.NewInstancePlanCache(0, 0), nil)
	}
	initThinExternalWorkloadGCV2(ctx, store, dom, extMgr)
	return dom, nil
}

func initThinExternalWorkloadGCV2(ctx context.Context, store kv.Storage, dom *domain.Domain, mgr extworkload.Manager) {
	if diagnosticmode.Enabled() || !extworkload.IsMaster(mgr) || !pd.IsKeyspaceUsingKeyspaceLevelGC(mgr.Meta()) {
		return
	}
	se, err := CreateSession(store)
	if err != nil {
		logutil.BgLogger().Warn("failed to open session for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachThinExternalWorkloadManager(store, dom, mgr)
		return
	}
	defer se.Close()
	gcLifeTimeVal, err := variable.GetSysVar(vardef.TiDBGCLifetime).GetGlobalFromHook(ctx, se.GetSessionVars())
	if err != nil {
		logutil.BgLogger().Warn("failed to load GC life time for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachThinExternalWorkloadManager(store, dom, mgr)
		return
	}
	gcLifeTime, err := time.ParseDuration(gcLifeTimeVal)
	if err != nil {
		logutil.BgLogger().Warn("failed to parse GC life time for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachThinExternalWorkloadManager(store, dom, mgr)
		return
	}
	if err := mgr.InitializeGCV2(ctx, gcLifeTime); err != nil {
		logutil.BgLogger().Warn("failed to initialize external workload GCV2 task; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachThinExternalWorkloadManager(store, dom, mgr)
	}
}

func detachThinExternalWorkloadManager(store kv.Storage, dom *domain.Domain, mgr extworkload.Manager) {
	extworkload.SetManagerForStore(store, nil)
	if dom != nil {
		dom.SetExternalWorkloadManager(nil)
	}
	if mgr != nil {
		if err := mgr.Close(); err != nil {
			logutil.BgLogger().Warn("failed to close detached external workload manager", zap.Error(err))
		}
	}
}

// classifyThinQuery classifies a user SQL statement for per-keyspace
// concurrency admission:
//   - guard=false: transaction/session lifecycle statements bypass limiting so
//     active transactions can always commit or roll back without deadlocking.
//   - guard=true, heavy=false: fast single-table OLTP lookups, SHOW, EXPLAIN,
//     and simple DML use reserved fast slots so heavy analytical queries within
//     the same tenant cannot starve its own online point queries.
//   - guard=true, heavy=true: joins, aggregations, sorting, unions, subqueries,
//     and batch operations compete for the bounded heavy-query semaphore.
func classifyThinQuery(stmtNode ast.StmtNode) (guard bool, heavy bool) {
	switch st := stmtNode.(type) {
	case *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt, *ast.SetStmt, *ast.UseStmt, *ast.DeallocateStmt, *ast.KillStmt, *ast.PrepareStmt:
		return false, false
	case *ast.ShowStmt, *ast.ExplainStmt:
		return true, false
	case *ast.SelectStmt:
		if containsSubqueryOrAgg(st) {
			return true, true
		}
		if st.From == nil || st.From.TableRefs == nil {
			return true, false
		}
		if st.From.TableRefs.Right != nil || st.GroupBy != nil || st.Having != nil || st.OrderBy != nil || st.Distinct || len(st.WindowSpecs) > 0 {
			return true, true
		}
		// Unbounded full-table scan without WHERE or LIMIT -> heavy.
		if st.Where == nil && st.Limit == nil {
			return true, true
		}
		// Subquery in FROM (derived table), TABLESAMPLE, or non-simple table source -> heavy.
		if ts, ok := st.From.TableRefs.Left.(*ast.TableSource); ok {
			tn, isTable := ts.Source.(*ast.TableName)
			if !isTable || tn.TableSample != nil {
				return true, true
			}
		}
		return true, false
	case *ast.InsertStmt:
		return true, st.Select != nil
	case *ast.UpdateStmt:
		if st.MultipleTable || st.Order != nil {
			return true, true
		}
		if st.Where != nil && containsSubquery(st.Where) {
			return true, true
		}
		return true, false
	case *ast.DeleteStmt:
		if st.IsMultiTable || st.Order != nil {
			return true, true
		}
		if st.Where != nil && containsSubquery(st.Where) {
			return true, true
		}
		return true, false
	default:
		return true, true
	}
}

type subqueryFinder struct {
	found    bool
	checkAgg bool
}

func (f *subqueryFinder) Enter(n ast.Node) (ast.Node, bool) {
	switch n.(type) {
	case *ast.SubqueryExpr:
		f.found = true
		return n, true
	case *ast.AggregateFuncExpr, *ast.WindowFuncExpr:
		if f.checkAgg {
			f.found = true
			return n, true
		}
	}
	return n, f.found
}

func (f *subqueryFinder) Leave(n ast.Node) (ast.Node, bool) {
	return n, !f.found
}

func containsSubquery(expr ast.ExprNode) bool {
	var f subqueryFinder
	expr.Accept(&f)
	return f.found
}

func containsSubqueryOrAgg(node ast.Node) bool {
	f := subqueryFinder{checkAgg: true}
	node.Accept(&f)
	return f.found
}

type thinGuardedRecordSet struct {
	sqlexec.RecordSet
	release func()
}

func (r *thinGuardedRecordSet) Close() error {
	defer r.release()
	return r.RecordSet.Close()
}

// checkAndInitThinMDL enforces homogeneous MDL=ON admission across co-hosted
// keyspaces in a multi-keyspace TiDB pool. Uninitialized keyspaces persist
// MDL=ON; legacy keyspaces with persisted MDL=OFF are rejected (Fail-Closed)
// without mutating the process-wide vardef.IsMDLEnabled() state.
func checkAndInitThinMDL(store kv.Storage) error {
	enable := false
	err := kv.RunInNewTxn(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), store, true, func(_ context.Context, txn kv.Transaction) error {
		t := meta.NewMutator(txn)
		var isNull bool
		var getErr error
		enable, isNull, getErr = t.GetMetadataLock()
		if getErr != nil {
			return getErr
		}
		if isNull {
			enable = true
			logutil.BgLogger().Info("metadata lock is null, set to enabled",
				zap.String("keyspace", store.GetKeyspace()))
			return t.SetMetadataLock(true)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !enable {
		return errors.Errorf(
			"cannot hydrate keyspace %q in shared multi-keyspace pool: persisted tidb_enable_metadata_lock is OFF (route heterogeneous keyspace to a dedicated TiDB instance)",
			store.GetKeyspace(),
		)
	}
	vardef.SetEnableMDL(true)
	return nil
}

// validateAndInitThinSystemDBBaseline verifies that the hydrating keyspace's
// persisted new_collation_enabled matches the Pod baseline (Fail-Closed without
// mutating collate.NewCollationEnabled()), and initializes process-wide
// system_time_zone once without creating a throwaway temporary Domain.
func validateAndInitThinSystemDBBaseline(ctx context.Context, store kv.Storage, dom *domain.Domain) error {
	sess, err := createSessionWithOpt(store, dom, dom.GetSchemaValidator(), dom.InfoCache(), nil)
	if err != nil {
		return err
	}
	defer sess.Close()

	ksNewCollation, err := loadCollationParameter(ctx, sess)
	if err != nil {
		return err
	}
	podNewCollation := collate.NewCollationEnabled()
	if ksNewCollation != podNewCollation {
		return errors.Errorf(
			"cannot hydrate keyspace %q in shared multi-keyspace pool: persisted new_collation_enabled=%v mismatches pod baseline %v (route heterogeneous keyspace to a dedicated TiDB instance)",
			store.GetKeyspace(), ksNewCollation, podNewCollation,
		)
	}

	thinProcessInitMu.Lock()
	needPodInit := !thinProcessInitDone
	thinProcessInitMu.Unlock()
	if needPodInit {
		tz, err := sess.getTableValue(ctx, mysql.TiDBTable, tidbSystemTZ)
		if err != nil {
			return err
		}
		thinProcessInitMu.Lock()
		if !thinProcessInitDone {
			// Synchronize charset default collations (e.g. gbk_chinese_ci /
			// gb18030_chinese_ci) with the Pod's new-collation baseline, matching
			// single-tenant initGlobalVarFromSystemDB.
			collate.SetNewCollationEnabledForTest(podNewCollation)
			timeutil.SetSystemTZ(tz)
			if sysTZ, tzErr := timeutil.GetSystemTZ(); tzErr == nil {
				variable.SetSysVar(vardef.SystemTimeZone, sysTZ)
			}
			thinProcessInitDone = true
		}
		thinProcessInitMu.Unlock()
	}
	return nil
}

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
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/util/chunk"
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

// ThinBootstrapOptions supplies the services owned by a tenant runtime.
type ThinBootstrapOptions struct {
	GlobalHeavyQuerySem chan struct{}
	RunDDL              bool
	LazyDDL             bool
	ExtWorkloadMgr      extworkload.Manager
	EtcdPool            *kvstore.EtcdPool
	SessionMgr          sessmgr.Manager
	SessionMgrFactory   func(*domain.Domain) sessmgr.Manager
}

// BootstrapThinKeyspaceSession starts a tenant domain outside the global domain map.
func BootstrapThinKeyspaceSession(ctx context.Context, store kv.Storage, opts ThinBootstrapOptions) (_ *domain.Domain, err error) {
	if err = initLegacyECDSASessionToken(store, false); err != nil {
		return nil, err
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnBootstrap)
	ver, err := getStoreBootstrapVersionWithCache(store)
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
	domOpts := domainCreateOptions{
		thinMode:       true,
		extWorkloadMgr: opts.ExtWorkloadMgr,
		etcdPool:       opts.EtcdPool,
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
	} else if err = checkAndInitThinMDL(store); err != nil {
		return nil, err
	}

	dom, err := newDomain(store, nil, nil, domOpts)
	if err != nil {
		return nil, err
	}
	if opts.SessionMgrFactory != nil {
		opts.SessionMgr = opts.SessionMgrFactory(dom)
	}
	if opts.SessionMgr != nil && dom.InfoSyncer() != nil {
		dom.InfoSyncer().SetSessionManager(opts.SessionMgr)
	}
	defer func() {
		if err != nil {
			dom.Close()
		}
	}()

	if err = validateAndInitThinSystemDBBaseline(ctx, store, dom); err != nil {
		return nil, err
	}

	if err = dom.StartThin(opts.RunDDL, opts.LazyDDL, opts.GlobalHeavyQuerySem); err != nil {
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
	InitializeExternalWorkloadGCV2(ctx, store, dom, opts.ExtWorkloadMgr)
	return dom, nil
}

// InitializeExternalWorkloadGCV2 initializes the keyspace-level GCV2 task on
// the external workload controller using the store's effective tidb_gc_life_time,
// detaching and closing mgr on failure so TiDB continues without external coordination.
func InitializeExternalWorkloadGCV2(ctx context.Context, store kv.Storage, dom *domain.Domain, mgr extworkload.Manager) {
	if diagnosticmode.Enabled() || !extworkload.IsMaster(mgr) || !pd.IsKeyspaceUsingKeyspaceLevelGC(mgr.Meta()) {
		return
	}
	se, err := CreateSessionWithDomain(store, dom)
	if err != nil {
		logutil.BgLogger().Warn("failed to open session for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
		return
	}
	defer se.Close()
	gcLifeTimeVal, err := variable.GetSysVar(vardef.TiDBGCLifetime).GetGlobalFromHook(ctx, se.GetSessionVars())
	if err != nil {
		logutil.BgLogger().Warn("failed to load GC life time for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
		return
	}
	gcLifeTime, err := time.ParseDuration(gcLifeTimeVal)
	if err != nil {
		logutil.BgLogger().Warn("failed to parse GC life time for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
		return
	}
	if err := mgr.InitializeGCV2(ctx, gcLifeTime); err != nil {
		logutil.BgLogger().Warn("failed to initialize external workload GCV2 task; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
	}
}

func detachExternalWorkloadManager(dom *domain.Domain, mgr extworkload.Manager) {
	dom.SetExternalWorkloadManager(nil)
	if err := mgr.Close(); err != nil {
		logutil.BgLogger().Warn("failed to close detached external workload manager", zap.Error(err))
	}
}

// classifyThinQuery classifies a user SQL statement for per-keyspace
// concurrency admission:
//   - guard=false: transaction/session lifecycle statements and DDL bypass limiting.
//     DDL can wait for MDL held by a transaction that needs another query slot.
//   - guard=true, heavy=false: fast single-table OLTP lookups, SHOW, EXPLAIN,
//     and simple DML use reserved fast slots so heavy analytical queries within
//     the same tenant cannot starve its own online point queries.
//   - guard=true, heavy=true: joins, aggregations, sorting, unions, subqueries,
//     and batch operations compete for the bounded heavy-query semaphore.
func classifyThinQuery(stmtNode ast.StmtNode, vars *variable.SessionVars) (guard bool, heavy bool) {
	if exec, ok := stmtNode.(*ast.ExecuteStmt); ok {
		// Binary execution carries the prepared statement directly. SQL EXECUTE may only have its name.
		prepared := exec.PrepStmt
		if prepared == nil && exec.Name != "" && vars != nil {
			var err error
			prepared, err = vars.GetPreparedStmtByName(exec.Name)
			if err != nil {
				return true, true
			}
		}
		if plan, ok := prepared.(*plannercore.PlanCacheStmt); ok && plan != nil && plan.PreparedAst != nil && plan.PreparedAst.Stmt != nil {
			stmtNode = plan.PreparedAst.Stmt
		}
	}
	switch st := stmtNode.(type) {
	case ast.DDLNode, *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt, *ast.SetStmt, *ast.UseStmt, *ast.DeallocateStmt, *ast.KillStmt, *ast.PrepareStmt:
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
		if st.Where == nil && st.Limit == nil {
			return true, true
		}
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

// A detached cursor retains the admission policy but owns no slot between fetches.
type thinQuerySlot struct {
	dom       *domain.Domain
	heavy     bool
	releaseFn func()
}

func (s *thinQuerySlot) release() {
	if s != nil {
		s.releaseFn()
	}
}

func (s *thinQuerySlot) wrapDetached(rs sqlexec.RecordSet) sqlexec.RecordSet {
	if s == nil {
		return rs
	}
	return &admittedCursorRecordSet{RecordSet: rs, dom: s.dom, heavy: s.heavy}
}

type admittedCursorRecordSet struct {
	sqlexec.RecordSet
	dom   *domain.Domain
	heavy bool
}

func (r *admittedCursorRecordSet) Next(ctx context.Context, req *chunk.Chunk) error {
	release, err := r.dom.AcquireThinQuerySlot(ctx, r.heavy)
	if err != nil {
		return err
	}
	defer release()
	return r.RecordSet.Next(ctx, req)
}

// The point-get fast path returns the executor result directly, bypassing execStmtResult.
type pointGetResult interface {
	sqlexec.DetachableRecordSet
	Finish() error
	OnFetchReturned()
	GetExecutor4Test() any
}

type thinPointGetResult struct {
	pointGetResult
	slot *thinQuerySlot
}

func (r *thinPointGetResult) Close() error {
	defer r.slot.release()
	return r.pointGetResult.Close()
}

func (r *thinPointGetResult) TryDetach() (sqlexec.RecordSet, bool, error) {
	detached, ok, err := r.pointGetResult.TryDetach()
	if !ok || err != nil {
		return detached, ok, err
	}
	r.slot.release()
	return r.slot.wrapDetached(detached), true, nil
}

// checkAndInitThinMDL enforces homogeneous MDL=ON admission across co-hosted
// keyspaces in a multi-keyspace TiDB pool.
func checkAndInitThinMDL(store kv.Storage) error {
	_, err := initMDLVariable(store, mdlInitRequireEnabled)
	return err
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

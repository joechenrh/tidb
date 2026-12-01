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

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"go.uber.org/zap"
)

var (
	thinProcessInitMu   sync.Mutex
	thinProcessInitDone bool
)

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
	ver := getStoreBootstrapVersionWithCache(store)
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
	if ver < currentBootstrapVersion {
		logutil.BgLogger().Info("bootstrapping new keyspace in thin multi-keyspace mode",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Int64("currVer", ver),
			zap.Int64("targetVer", currentBootstrapVersion))
		if err = runInBootstrapSession(store, ver, domainCreateOptions{thinMode: true}); err != nil {
			return nil, err
		}
		if err = initLegacyECDSASessionToken(store, false); err != nil {
			return nil, err
		}
	}

	if _, err = initMDLVariable(store, mdlInitEnableOnNull); err != nil {
		return nil, err
	}

	// Process-wide timezone and collation flags only need to be initialized once
	// across co-hosted keyspaces, avoiding a throwaway temporary Domain on every
	// cold-wake hydration.
	thinProcessInitMu.Lock()
	needGlobalInit := !thinProcessInitDone
	thinProcessInitMu.Unlock()
	if needGlobalInit {
		if err = initGlobalVarFromSystemDB(ctx, store); err != nil {
			return nil, err
		}
		thinProcessInitMu.Lock()
		thinProcessInitDone = true
		thinProcessInitMu.Unlock()
	}

	dom, err := domap.getWithEtcdClient(store, nil, nil, domainCreateOptions{thinMode: true})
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
	dom.InitInstancePlanCacheThin()
	return dom, nil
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

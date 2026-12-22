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

package multiks

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/parser/ast"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"go.uber.org/zap"
)

type tenantGuard struct {
	memTracker          *memory.Tracker
	querySem            chan struct{}
	heavyQuerySem       chan struct{}
	globalHeavyQuerySem chan struct{}
	totalQueries        atomic.Int64
	heavyQueries        atomic.Int64
	activeQueries       atomic.Int64
	rejectedQueries     atomic.Int64
}

func newTenantGuard(keyspace string, globalHeavyQuerySem chan struct{}) *tenantGuard {
	g := &tenantGuard{globalHeavyQuerySem: globalHeavyQuerySem}
	mk := config.GetGlobalConfig().MultiKeyspace
	if mk.PerKeyspaceMemQuotaMB > 0 {
		quotaBytes := mk.PerKeyspaceMemQuotaMB << 20
		tracker := memory.NewTracker(memory.LabelForSession, quotaBytes)
		tracker.SetActionOnExceed(&keyspaceMemExceedAction{keyspace: keyspace})
		g.memTracker = tracker
	}
	if mk.PerKeyspaceMaxConcurrency > 0 {
		// Reserve dedicated fast-query headroom above the heavy-query cap so
		// analytical JOINs/aggregations within a tenant cannot starve that same
		// tenant's fast primary-key point lookups or SHOW statements.
		fastReserve := max(2, mk.PerKeyspaceMaxConcurrency)
		g.heavyQuerySem = make(chan struct{}, mk.PerKeyspaceMaxConcurrency)
		g.querySem = make(chan struct{}, mk.PerKeyspaceMaxConcurrency+fastReserve)
	}
	return g
}

func (g *tenantGuard) MemTracker() *memory.Tracker { return g.memTracker }

func (g *tenantGuard) Admit(ctx context.Context, stmt ast.StmtNode, vars *variable.SessionVars) (domain.QuerySlot, error) {
	if vars.InRestrictedSQL {
		return nil, nil
	}
	guarded, heavy := classifyMultiKSQuery(stmt, vars)
	if !guarded {
		return nil, nil
	}
	release, err := g.acquire(ctx, heavy)
	if err != nil || release == nil {
		return nil, err
	}
	return &multiKSQuerySlot{guard: g, heavy: heavy, releaseFn: release}, nil
}

// acquire limits heavy queries per keyspace and across the pool.
// Fast queries only compete for the keyspace's total query slots.
func (g *tenantGuard) acquire(ctx context.Context, heavy bool) (func(), error) {
	g.totalQueries.Add(1)
	if heavy {
		g.heavyQueries.Add(1)
	}
	if g.querySem == nil && (!heavy || g.globalHeavyQuerySem == nil) {
		return nil, nil
	}

	// Wait for heavy capacity before consuming any fast-query headroom.
	sems := [3]chan struct{}{g.querySem}
	if heavy {
		sems = [3]chan struct{}{g.heavyQuerySem, g.globalHeavyQuerySem, g.querySem}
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
			g.rejectedQueries.Add(1)
			return nil, ctx.Err()
		}
	}
	g.activeQueries.Add(1)
	return sync.OnceFunc(func() {
		g.activeQueries.Add(-1)
		release(len(sems))
	}), nil
}

// queryTotals counts query attempts, including rejected queries.
func (g *tenantGuard) queryTotals() (totalQueries, heavyQueries int64) {
	return g.totalQueries.Load(), g.heavyQueries.Load()
}

// metrics returns lightweight per-keyspace observability counters for
// /multi-keyspace/status.
func (g *tenantGuard) metrics() (activeQueries, rejectedQueries, memConsumed int64) {
	activeQueries = g.activeQueries.Load()
	rejectedQueries = g.rejectedQueries.Load()
	if g.memTracker != nil {
		memConsumed = g.memTracker.BytesConsumed()
	}
	return activeQueries, rejectedQueries, memConsumed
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

// classifyMultiKSQuery classifies a user SQL statement for per-keyspace
// concurrency admission:
//   - guard=false: transaction/session lifecycle statements and DDL bypass limiting.
//     DDL can wait for MDL held by a transaction that needs another query slot.
//   - guard=true, heavy=false: fast single-table OLTP lookups, SHOW, EXPLAIN,
//     and simple DML use reserved fast slots so heavy analytical queries within
//     the same tenant cannot starve its own online point queries.
//   - guard=true, heavy=true: joins, aggregations, sorting, unions, subqueries,
//     and batch operations compete for the bounded heavy-query semaphore.
func classifyMultiKSQuery(stmtNode ast.StmtNode, vars *variable.SessionVars) (guard bool, heavy bool) {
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
		if st.Limit != nil {
			count, ok := st.Limit.Count.(ast.ValueExpr)
			if !ok {
				return true, true
			}
			n, ok := count.GetValue().(uint64)
			if !ok || n > 1000 {
				return true, true
			}
		}
		if st.With != nil || containsSubqueryOrAgg(st) {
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
		return true, st.Select != nil || len(st.Lists) > 100
	case *ast.UpdateStmt:
		if st.MultipleTable || st.Order != nil {
			return true, true
		}
		if st.Where == nil || containsSubquery(st.Where) {
			return true, true
		}
		return true, false
	case *ast.DeleteStmt:
		if st.IsMultiTable || st.Order != nil {
			return true, true
		}
		if st.Where == nil || containsSubquery(st.Where) {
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
type multiKSQuerySlot struct {
	guard     *tenantGuard
	heavy     bool
	releaseFn func()
}

func (s *multiKSQuerySlot) Release() {
	s.releaseFn()
}

func (s *multiKSQuerySlot) WrapDetached(rs sqlexec.RecordSet) sqlexec.RecordSet {
	return &admittedCursorRecordSet{RecordSet: rs, guard: s.guard, heavy: s.heavy}
}

type admittedCursorRecordSet struct {
	sqlexec.RecordSet
	guard *tenantGuard
	heavy bool
}

func (r *admittedCursorRecordSet) Next(ctx context.Context, req *chunk.Chunk) error {
	release, err := r.guard.acquire(ctx, r.heavy)
	if err != nil {
		return err
	}
	defer release()
	return r.RecordSet.Next(ctx, req)
}

// Point gets bypass the session's normal result wrapper.
func (s *multiKSQuerySlot) WrapPointGet(rs domain.PointGetResult) domain.PointGetResult {
	return &multiKSPointGetResult{PointGetResult: rs, slot: s}
}

type multiKSPointGetResult struct {
	domain.PointGetResult
	slot *multiKSQuerySlot
}

func (r *multiKSPointGetResult) Close() error {
	defer r.slot.Release()
	return r.PointGetResult.Close()
}

func (r *multiKSPointGetResult) TryDetach() (sqlexec.RecordSet, bool, error) {
	detached, ok, err := r.PointGetResult.TryDetach()
	if !ok || err != nil {
		return detached, ok, err
	}
	r.slot.Release()
	return r.slot.WrapDetached(detached), true, nil
}

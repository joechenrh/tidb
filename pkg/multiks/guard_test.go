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
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

func TestMultiKSQueryResult(t *testing.T) {
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer store.Close()
	heavy := make(chan struct{}, 1)
	guard := newTenantGuard("test", heavy)
	dom, err := session.BootstrapSessionMultiKS(t.Context(), store, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true, QueryGuard: guard})
	require.NoError(t, err)
	defer dom.Close()
	se, err := session.CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer se.Close()

	se.SetConnectionID(12345)
	checkActive := func(t *testing.T, want int64) {
		t.Helper()
		active, _, _ := guard.metrics()
		require.Equal(t, want, active)
	}

	session.MustExec(t, se, "create table test.t (a int primary key)")
	rs := session.MustExecToRecodeSet(t, se, "select * from test.t")
	checkActive(t, 1)
	require.Implements(t, (*sqlexec.DetachableRecordSet)(nil), rs)
	se.GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, true)
	cursor, detached, err := rs.(sqlexec.DetachableRecordSet).TryDetach()
	require.NoError(t, err)
	require.True(t, detached)
	checkActive(t, 0)
	require.Empty(t, heavy)
	t.Run("lazy cursor", func(t *testing.T) {
		chk := cursor.NewChunk(nil)
		heavy <- struct{}{}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := cursor.Next(ctx, chk)
		<-heavy
		require.ErrorIs(t, err, context.Canceled)
		checkActive(t, 0)
		_, before := guard.queryTotals()
		require.NoError(t, cursor.Next(t.Context(), chk))
		_, after := guard.queryTotals()
		require.Equal(t, before+1, after)
		require.Empty(t, heavy)
		checkActive(t, 0)
	})
	require.NoError(t, cursor.Close())
	se.GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, false)
	checkActive(t, 0)

	t.Run("point get detach", func(t *testing.T) {
		release, err := guard.acquire(t.Context(), true)
		require.NoError(t, err)
		defer release()
		mock := &detachablePointGet{onNext: func() {
			checkActive(t, 1)
			require.Len(t, heavy, 1)
		}}
		slot := &multiKSQuerySlot{guard: guard, heavy: true, releaseFn: release}
		result := slot.WrapPointGet(mock)
		cursor, ok, err := result.TryDetach()
		require.NoError(t, err)
		require.True(t, ok)
		checkActive(t, 0)
		require.Empty(t, heavy)
		require.NoError(t, cursor.Next(t.Context(), nil))
		checkActive(t, 0)
		require.Empty(t, heavy)
	})

	t.Run("point get error", func(t *testing.T) {
		id, _, _, err := se.PrepareStmt("select * from test.t where a = 1")
		require.NoError(t, err)
		rs, err := se.ExecutePreparedStmt(t.Context(), id, nil)
		require.NoError(t, err)
		require.NoError(t, rs.Close())
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/statementRUPointGetErrorForTest", "return(12345)")
		rs, err = se.ExecutePreparedStmt(t.Context(), id, nil)
		require.ErrorContains(t, err, "statement RU PointGet test error")
		checkActive(t, 0)
		require.True(t, rs == nil)
	})

	rs = session.MustExecToRecodeSet(t, se, "select 1")
	checkActive(t, 1)
	type resultFinisher interface{ Finish() error }
	finisher, ok := rs.(resultFinisher)
	require.True(t, ok)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/finishStmtError", "return(12345)")
	require.ErrorContains(t, finisher.Finish(), "occur an error after finishStmt")
	checkActive(t, 1)
	for range 2 {
		require.NoError(t, rs.Close())
		checkActive(t, 0)
	}
}

type detachablePointGet struct {
	domain.PointGetResult
	onNext func()
}

func (r *detachablePointGet) TryDetach() (sqlexec.RecordSet, bool, error) {
	return r, true, nil
}

func (r *detachablePointGet) Next(context.Context, *chunk.Chunk) error {
	r.onNext()
	return nil
}

func TestClassifyMultiKSDDL(t *testing.T) {
	p := parser.New()
	for _, sql := range []string{
		"ALTER TABLE t ADD COLUMN a INT",
		"CREATE TABLE t (a INT)",
		"CREATE INDEX idx ON t (a)",
		"DROP TABLE t",
	} {
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		guard, heavy := classifyMultiKSQuery(stmt, nil)
		require.False(t, guard, sql)
		require.False(t, heavy, sql)
	}
}

func TestClassifyMultiKSQuery(t *testing.T) {
	p := parser.New()
	for _, tc := range []struct {
		sql   string
		heavy bool
	}{
		{"SELECT v FROM t WHERE id = ?", false},
		{"INSERT INTO t VALUES (?, ?)", false},
		{"UPDATE t SET v=1", true},
		{"DELETE FROM t", true},
		{"SELECT * FROM t LIMIT 1000", false},
		{"SELECT * FROM t LIMIT 1001", true},
		{"SELECT * FROM t LIMIT ?", true},
		{"WITH u AS (SELECT 1) SELECT * FROM u LIMIT 1", true},
		{"INSERT INTO t VALUES " + strings.Repeat("(1),", 100) + "(1)", true},
		{"INSERT INTO t SELECT * FROM u", true},
		{"SELECT t.v FROM t JOIN u ON t.id = u.id WHERE t.id = ?", true},
		{"SELECT COUNT(*) FROM t WHERE id = ?", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := p.ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)
			prepared := &plannercore.PlanCacheStmt{PreparedAst: &ast.Prepared{Stmt: stmt}}
			vars := &variable.SessionVars{
				PreparedStmts:        map[uint32]any{1: prepared},
				PreparedStmtNameToID: map[string]uint32{"s": 1},
			}
			for name, exec := range map[string]*ast.ExecuteStmt{
				"binary": {PrepStmt: prepared},
				"named":  {Name: "s"},
			} {
				t.Run(name, func(t *testing.T) {
					guard, heavy := classifyMultiKSQuery(exec, vars)
					require.True(t, guard)
					require.Equal(t, tc.heavy, heavy)
				})
			}
		})
	}
}

func TestMultiKSQueryTotalsWithoutLimits(t *testing.T) {
	guard := &tenantGuard{}
	for _, heavy := range []bool{false, true} {
		release, err := guard.acquire(t.Context(), heavy)
		require.NoError(t, err)
		require.Nil(t, release)
	}
	total, heavy := guard.queryTotals()
	require.Equal(t, int64(2), total)
	require.Equal(t, int64(1), heavy)
}
func TestGlobalHeavyQueryLimit(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 1
	})

	shared := make(chan struct{}, 1)
	first, second := newTenantGuard("first", shared), newTenantGuard("second", shared)
	release, err := first.acquire(t.Context(), true)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	fast, err := second.acquire(ctx, false)
	require.NoError(t, err)
	fast()

	wait, stop := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer stop()
	_, err = second.acquire(wait, true)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	active, rejected, _ := second.metrics()
	require.Zero(t, active)
	require.Equal(t, int64(1), rejected)

	release()
	retry, err := second.acquire(ctx, true)
	require.NoError(t, err)
	release()
	require.Len(t, shared, 1)
	retry()
	require.Empty(t, shared)
}

func TestTenantGuardLimits(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.PerKeyspaceMemQuotaMB = 1
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 2
	})
	guard := newTenantGuard("test", nil)
	// Per-keyspace concurrency admission control blocks above limit and respects ctx timeout.
	rel1, err := guard.acquire(context.Background(), true)
	require.NoError(t, err)
	rel2, err := guard.acquire(context.Background(), true)
	require.NoError(t, err)

	shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, err = guard.acquire(shortCtx, true)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	rel1()
	rel3, err := guard.acquire(context.Background(), true)
	require.NoError(t, err)
	rel2()
	rel3()

	// Per-keyspace aggregate MemTracker enforces quota cleanly via ErrMemoryExceedForInstance panic.
	ksTracker := guard.MemTracker()
	require.NotNil(t, ksTracker)
	require.Equal(t, int64(1<<20), ksTracker.GetBytesLimit())
	require.Panics(t, func() {
		ksTracker.Consume(2 << 20)
	})
	ksTracker.Consume(-(2 << 20))
}
func TestIntraTenantFastVsHeavyQueryIsolation(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 2
	})

	guard := newTenantGuard("test", nil)
	// Saturate heavy slots (cap = 2).
	h1, err := guard.acquire(context.Background(), true)
	require.NoError(t, err)
	h2, err := guard.acquire(context.Background(), true)
	require.NoError(t, err)

	// 3rd heavy query must block and time out.
	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = guard.acquire(shortCtx, true)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Fast OLTP queries within the SAME keyspace must still succeed immediately!
	f1, err := guard.acquire(context.Background(), false)
	require.NoError(t, err)
	f2, err := guard.acquire(context.Background(), false)
	require.NoError(t, err)

	activeQ, rejectedQ, _ := guard.metrics()
	require.Equal(t, int64(4), activeQ)
	require.Equal(t, int64(1), rejectedQ)

	f1()
	f2()
	h1()
	h2()
	activeQ, _, _ = guard.metrics()
	require.Equal(t, int64(0), activeQ)
}

func TestAuditMultiKSQueryClassifierCatchesHeavySelectVariants(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 1
	})

	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	guard := newTenantGuard("test", nil)
	dom, err := session.BootstrapSessionMultiKS(context.Background(), store, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true, QueryGuard: guard})
	require.NoError(t, err)
	defer dom.Close()

	sInit, err := session.CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	_, err = sInit.Execute(context.Background(), "CREATE DATABASE IF NOT EXISTS qtest")
	require.NoError(t, err)
	_, err = sInit.Execute(context.Background(), "CREATE TABLE qtest.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = sInit.Execute(context.Background(), "INSERT INTO qtest.t VALUES (1, 10), (2, 20), (3, 30)")
	require.NoError(t, err)
	sInit.Close()

	// Saturate the single heavy slot (max-concurrency=1).
	releaseHeavy, err := guard.acquire(context.Background(), true)
	require.NoError(t, err)
	defer releaseHeavy()

	// All of the following heavy SQL shapes MUST be classified as heavy and block on heavyQuerySem:
	// 1) Full-table aggregation without GROUP BY: SELECT SUM(v), COUNT(*) FROM qtest.t
	// 2) Scalar subquery in SELECT projection: SELECT (SELECT SUM(v) FROM qtest.t)
	// 3) UNION / SetOprStmt: SELECT id FROM qtest.t UNION ALL SELECT id FROM qtest.t
	heavySQLs := []string{
		"SELECT SUM(v), COUNT(*) FROM qtest.t",
		"SELECT (SELECT SUM(v) FROM qtest.t)",
		"SELECT id FROM qtest.t UNION ALL SELECT id FROM qtest.t",
	}
	p := parser.New()
	for _, sqlStr := range heavySQLs {
		_, err := p.ParseOneStmt(sqlStr, "", "")
		require.NoError(t, err)
		se, err := session.CreateSessionWithDomain(store, dom)
		require.NoError(t, err)
		ctxTimeout, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_, execErr := se.Execute(ctxTimeout, sqlStr)
		cancel()
		se.Close()
		require.Error(t, execErr, "heavy SQL %q bypassed heavyQuerySem when heavy slot was saturated!", sqlStr)
	}

	// Meanwhile a true fast point lookup MUST still succeed via reserved fast headroom!
	seFast, err := session.CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer seFast.Close()
	ctxFast, cancelFast := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelFast()
	rs, err := seFast.Execute(ctxFast, "SELECT v FROM qtest.t WHERE id = 1")
	require.NoError(t, err)
	rows, err := session.ResultSetToStringSlice(ctxFast, seFast, rs[0])
	require.NoError(t, err)
	require.Equal(t, [][]string{{"10"}}, rows)
}
